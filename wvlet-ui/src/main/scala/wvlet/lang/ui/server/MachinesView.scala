/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.ui.server

import org.scalajs.dom
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobKind
import wvlet.lang.api.v1.job.JobList
import wvlet.lang.api.v1.job.JobListRequest
import wvlet.lang.api.v1.job.JobRequest
import wvlet.lang.api.v1.job.JobRetryRequest
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.monitor.CiJob
import wvlet.lang.api.v1.monitor.CiRun
import wvlet.lang.api.v1.monitor.MachineTask
import wvlet.lang.api.v1.monitor.MonitorLogRequest
import wvlet.lang.api.v1.monitor.MonitorRequest
import wvlet.lang.api.v1.monitor.MonitoredCi
import wvlet.lang.api.v1.monitor.MonitoredMachines
import wvlet.uni.dom.HtmlTags
import wvlet.uni.dom.RxElement
import wvlet.uni.dom.all.{*, given}
import wvlet.uni.rx.Rx
import wvlet.uni.ui.Button
import wvlet.uni.ui.ButtonSize
import wvlet.uni.ui.ButtonVariant

import java.time.Instant
import scala.collection.mutable

/**
  * The machines and the CI that the monitor watches, each as a track over time. The height of a
  * machine's track is its CPU in use, a frame on it is a task that held it, and a dotted line under
  * it a task that waits. Opens [[LiveData.monitored]] in a sheet at the bottom
  */
class MachinesView(conn: ServerConnection, live: LiveData) extends Polling:
  import MachinesView.*

  private val range     = Rx.variable(HistoryRange.Hour)
  private val drawing   = Rx.variable(Option.empty[Drawing])
  private val error     = Rx.variable(Option.empty[String])
  private val selection = Rx.variable(live.monitored.get)
  private val allCi     = Rx.variable(false)
  private val filter    = Rx.variable(TaskFilter())

  private var machines = Option.empty[Received[MonitoredMachines]]
  private var ci       = Option.empty[Received[MonitoredCi]]
  // Its `knownAt` is by the browser's clock
  private var queue        = MachineQueue()
  private var queueHistory = JobList(Nil)
  private var queueLoads   = 0L
  // The sources that gave an answer or an error
  private var answered = Set.empty[String]
  // Apart from `drawing`, so that a redraw leaves what the reader has open as it is
  private val opened = Rx.variable(Option.empty[Opened])
  private val pane   = Rx.variable(Option.empty[LogView])

  private var ticks = 0L

  // Since when a call has run, so that slow answers don't pile up
  private var machinesSince = Option.empty[Long]
  private var ciSince       = Option.empty[Long]
  private var queueSince    = Option.empty[Long]

  // The action of the open task: whether it runs, and what came of it, an error on the left
  private val busy    = Rx.variable(false)
  private val outcome = Rx.variable(Option.empty[Either[String, String]])

  override protected def refresh(): Unit =
    if ticks % MachinesEveryTicks == 0 then
      loadMachines()
      loadQueue(withHistory = ticks % CiEveryTicks == 0)
      // Also when no answer comes: what was fresh then no longer is
      draw()
    if ticks % CiEveryTicks == 0 then
      loadCi()
    if ticks % LogEveryTicks == 0 then
      pane.get.foreach(_.log.refresh())
    ticks += 1

  private def isFree(since: Option[Long]): Boolean = since.forall(
    System.currentTimeMillis() - _ > PollTimeoutMillis
  )

  // By the server's clock, once it is known
  private def request: MonitorRequest =
    val now = machines.map(_.now).orElse(ci.map(_.now)).getOrElse(System.currentTimeMillis())
    MonitorRequest(now - range.get.millis)

  // The error of each source, as one that works must not hide that another one doesn't
  private val errors = mutable.LinkedHashMap.empty[String, String]

  private def report(source: String, e: Option[Throwable]): Unit =
    answered += source
    e match
      case Some(x) =>
        errors(source) = conn.errorMessage(x)
      case None =>
        errors -= source
    error := errors.values.headOption

  private def loadMachines(): Unit =
    if isFree(machinesSince) then
      machinesSince = Some(System.currentTimeMillis())
      val r = range.get
      conn
        .rpc
        .MonitorApi
        .getMachines(request)
        .map { m =>
          if r == range.get then
            machinesSince = None
            report("machines", None)
            machines = Some(Received(m, m.nowMillis))
            draw()
        }
        .recover { case e: Throwable =>
          machinesSince = None
          report("machines", Some(e))
          draw()
        }
        .run()

  /**
    * The tasks of the server's own queue: the unfinished ones each time, and less often those of
    * the time range, for which the server reads through all its jobs
    */
  private def loadQueue(withHistory: Boolean): Unit =
    if isFree(queueSince) then
      queueSince = Some(System.currentTimeMillis())
      queueLoads += 1
      val load  = queueLoads
      val jobs  = conn.rpc.JobApi
      val tasks = JobListRequest(kinds = Seq(JobKind.TASK), limit = JobListRequest.MaxLimit)
      // One that waited or ran for long was submitted before the range
      val from = Instant.ofEpochMilli(request.sinceMillis - MaxTaskMillis)
      conn
        .rpc
        .MachineApi
        .listMachines()
        .flatMap { m =>
          if m.machines.isEmpty then
            Rx.single((m, JobList(Nil), Option.empty[JobList]))
          else
            // Before the unfinished ones, so that a task that ends meanwhile is in one of them
            val history =
              if withHistory then
                jobs.listJobs(tasks.copy(createdAfter = Some(from))).map(Option(_))
              else
                Rx.single(Option.empty[JobList])
            history.flatMap(h =>
              jobs
                .listJobs(tasks.copy(states = Seq(JobState.QUEUED, JobState.RUNNING)))
                .map(live => (m, live, h))
            )
        }
        .map { (m, live, history) =>
          // An older answer must not replace what an action has changed
          if load == queueLoads then
            queueSince = None
            history.foreach(h => queueHistory = h)
            val liveIds = live.jobs.map(_.jobId).toSet
            val ended   = queueHistory.jobs.filterNot(j => liveIds.contains(j.jobId))
            queue = MachineQueue(
              m.machines,
              live.jobs ++ ended,
              System.currentTimeMillis(),
              queueHistory.nextPageToken.isDefined
            )
            report("queue", None)
            draw()
            // One that was live has ended since the history was read
            if !withHistory && ended.exists(!_.state.isFinished) then
              loadQueue(withHistory = true)
        }
        .recover { case e: Throwable =>
          if load == queueLoads then
            queueSince = None
            report("queue", Some(e))
        }
        .run()

  private def loadCi(): Unit =
    if isFree(ciSince) then
      ciSince = Some(System.currentTimeMillis())
      val r = range.get
      conn
        .rpc
        .MonitorApi
        .getCi(request)
        .map { c =>
          if r == range.get then
            ciSince = None
            report("ci", None)
            ci = Some(Received(c, c.nowMillis))
            draw()
        }
        .recover { case e: Throwable =>
          ciSince = None
          report("ci", Some(e))
        }
        .run()

  private def draw(): Unit =
    // Without the monitor, the page still has what the queue knows
    val monitored = machines.orElse {
      val at = System.currentTimeMillis()
      Option.when(queue.machines.nonEmpty)(
        Received(MonitoredMachines(at, at - range.get.millis, LoadPointMillis), at)
      )
    }
    monitored.foreach(drawNow)

  private def drawNow(m: Received[MonitoredMachines]): Unit =
    val now   = m.now
    val known = queue.copy(knownAt = now - (System.currentTimeMillis() - queue.knownAt))
    val all   = known.addTo(m.data.copy(nowMillis = now))
    val data  = all.copy(tasks =
      TaskLabel.withPullRequests(all.tasks, ci.toSeq.flatMap(_.data.runs))
    )
    Widgets.keepFocus {
      drawing :=
        Some(
          Drawing(
            now,
            TimeWindow(now - range.get.millis, now),
            MachineNow.of(data, now),
            data,
            known,
            ci.map(_.data),
            ci.map(c => CiChange.of(c.data)).getOrElse(Nil),
            Set("machines", "queue").subsetOf(answered)
          )
        )
    }
    updateSheet()

  private def show(r: HistoryRange): Unit =
    range := r
    machinesSince = None
    ciSince = None
    queueSince = None
    draw()
    loadMachines()
    loadQueue(withHistory = true)
    loadCi()

  /** Runs an action of the open task. Its outcome shows only there, not on one opened since */
  private def act[A](call: Rx[A])(done: A => Unit): Unit =
    if !busy.get then
      val from = selection.get
      busy    := true
      outcome := None
      call
        .map { r =>
          busy := false
          // The user may have opened another page, which must stay
          if isMounted && selection.get == from then
            done(r)
          queueSince = None
          loadQueue(withHistory = true)
        }
        .recover { case e: Throwable =>
          busy := false
          if selection.get == from then
            outcome := Some(Left(conn.errorMessage(e)))
        }
        .run()

  private def cancel(j: JobInfo): Unit =
    // The task itself shows what came of it
    act(conn.rpc.JobApi.cancelJob(JobRequest(j.jobId)))(_ => ())

  private def retry(j: JobInfo): Unit =
    act(conn.rpc.JobApi.retryJob(JobRetryRequest(j.jobId))) { r =>
      select(Some(MonitorSelection.Task(r.jobId)))
      outcome := Some(Right("Runs again as this task."))
    }

  private def select(s: Option[MonitorSelection]): Unit =
    if selection.get != s then
      outcome      := None
    live.monitored := s
    selection      := s
    updateSheet()
    Page.go(Page.Machines(s))

  // ---- shared pieces ----

  private def percent(x: Double): String = f"${x * 100}%.3f%%"

  private def place(d: Drawing, from: Long, to: Long): String =
    val left = d.window.at(from)
    s"left: ${percent(left)}; width: ${percent((d.window.at(to) - left).max(0))}"

  private def opener(
      s: MonitorSelection,
      name: String,
      text: String,
      style: String,
      content: RxElement*
  ): RxElement = openerIn("track", s, name, text, style, content*)

  // Something can be open from the track and from the sheet, and the focus returns to where it was
  private def openerIn(
      area: String,
      s: MonitorSelection,
      name: String,
      text: String,
      style: String,
      content: RxElement*
  ): RxElement = button(
    tpe -> "button",
    cls ->
      selection.map(c =>
        if c.contains(s) then
          s"${name} wv-track--open"
        else
          name
      ),
    data("key") -> s"${area}:${s.path}",
    titleAttr   -> text,
    ariaLabel   -> text,
    styleAttr   -> style,
    onclick     -> { (_: dom.MouseEvent) =>
      select(Some(s))
    },
    content
  )

  private def find(f: TaskFilter): Unit =
    filter := f
    draw()

  // Tasks that the reader doesn't look for stay in their place, but fade
  private def faded(t: MachineTask): Option[String] =
    Option.when(!filter.get.accepts(t))("wv-track--faded")

  private def labelButton(area: String, key: String, value: String): RxElement = button(
    tpe         -> "button",
    cls         -> "wv-track__tag",
    data("key") -> s"${area}:${key}=${value}",
    titleAttr   -> s"Find tasks with ${key}=${value}",
    onclick     -> { (_: dom.MouseEvent) =>
      find(filter.get.withLabel(key, value))
    },
    TaskLabel(key, value)
  )

  private def pageOf(key: String, value: String): Option[String] = Option
    .when(key == TaskLabel.PullRequest)(value)
    .flatMap(GitHubPage.ofPullRequest)

  private def pullRequestLink(area: String, page: String, pr: String, shown: String): RxElement = a(
    href        -> page,
    target      -> "_blank",
    rel         -> "noopener noreferrer",
    cls         -> "wv-track__tag",
    data("key") -> s"${area}:open:${pr}",
    titleAttr   -> s"Open ${pr} on GitHub",
    shown
  )

  private def mainLabel(area: String, t: MachineTask): Seq[RxElement] = TaskLabel
    .main(t.labels)
    .toSeq
    .map { (k, v) =>
      val place = s"${area}:${t.id}"
      pageOf(k, v).fold(labelButton(place, k, v))(pullRequestLink(place, _, v, TaskLabel(k, v)))
    }

  // With room for both the page of a pull request and the tasks of it
  private def sheetLabel(key: String, value: String): Seq[RxElement] =
    pageOf(key, value) match
      case Some(page) =>
        Seq(
          pullRequestLink("sheet", page, value, value),
          button(
            tpe         -> "button",
            cls         -> "wv-track__tag",
            data("key") -> s"sheet:${key}=${value}",
            onclick     -> { (_: dom.MouseEvent) =>
              find(filter.get.withLabel(key, value))
            },
            "Find its tasks"
          )
        )
      case None =>
        Seq(labelButton("sheet", key, value))

  private def waited(t: MachineTask, now: Long): Long =
    t.startedAt.orElse(t.endedAt).getOrElse(now) - t.queuedAt.orElse(t.startedAt).getOrElse(now)

  private def ran(t: MachineTask, now: Long): Long =
    t.endedAt.getOrElse(now) - t.startedAt.getOrElse(now)

  private def axis(d: Drawing): RxElement = div(
    cls        -> "wv-track__axis",
    ariaHidden -> "true",
    JobTimeline
      .ticks(d.window, range.get.tick, Fmt.zoneOffset(d.now))
      .filter(t => d.window.at(t) > 0.02 && d.window.at(t) < 0.94)
      .map(t => span(styleAttr -> s"left: ${percent(d.window.at(t))}", Fmt.hhmm(t))),
    span(styleAttr -> "left: 100%", "now")
  )

  // ---- machines ----

  private def curve(d: Drawing, m: MachineNow): Seq[RxElement] =
    val c                    = LoadCurve.of(m.points, d.window, d.machines.pointMillis)
    def x(t: Long)           = f"${d.window.at(t) * 1000}%.2f"
    def y(p: Option[Double]) = f"${100 - p.getOrElse(0.0)}%.2f"
    val lines = c.runs.map(_.map(p => s"${x(p.at)},${y(p.cpuPercent)}").mkString("L"))
    val areas = c.runs.zip(lines).map((r, l) => s"M${x(r.head.at)},100L${l}L${x(r.last.at)},100Z")
    svg(
      cls                                  -> "wv-track__curve",
      viewBox                              -> "0 0 1000 100",
      HtmlTags.attr("preserveAspectRatio") -> "none",
      ariaHidden                           -> "true",
      path(cls -> "wv-track__area", wvlet.uni.dom.all.d -> areas.mkString),
      path(cls -> "wv-track__line", wvlet.uni.dom.all.d -> lines.map(l => s"M${l}").mkString)
    ) +:
      c.gaps
        .map { (from, to) =>
          div(
            cls       -> "wv-track__gap",
            styleAttr -> place(d, from, to),
            titleAttr -> s"Load not recorded from ${Fmt.hhmm(from)} to ${Fmt.hhmm(to)}",
            if d.window.at(to) - d.window.at(from) > 0.16 then
              span("Load not recorded")
            else
              span()
          )
        }

  end curve

  private def hold(d: Drawing, m: MachineNow, t: MachineTask): RxElement =
    val end  = t.endedAt.getOrElse(d.knownUntil(m, t))
    val from = t.startedAt.getOrElse(end)
    val name = TaskText.name(t)
    val time = Fmt.duration(end - from)
    val wide = d.window.at(end) - d.window.at(from) > 0.08
    opener(
      MonitorSelection.Task(t.id),
      Seq(
        Some("wv-track__hold"),
        Option.when(t.state == "ended")("wv-track__hold--ended"),
        Option.when(!TaskText.isExclusive(t))("wv-track__hold--shared"),
        faded(t)
      ).flatten.mkString(" "),
      s"${name}, ${where(d, t)}, ran ${time}",
      place(d, from, end),
      if wide then
        span(
          cls -> "wv-track__label",
          span(cls -> "wv-track__name", name),
          span(
            cls -> "wv-muted",
            (time +: TaskLabel.main(t.labels).map(TaskLabel(_, _)).toSeq).mkString(", ")
          )
        )
      else
        span()
    )

  /** The wait of a task that has started since */
  private def pastWait(d: Drawing, t: MachineTask): RxElement = div(
    cls       -> "wv-track__wait wv-track__wait--past",
    titleAttr -> s"${TaskText.name(t)} waited ${Fmt.duration(waited(t, d.now))}",
    styleAttr -> place(d, t.queuedAt.getOrElse(d.now), t.startedAt.getOrElse(d.now))
  )

  private def nowRunning(d: Drawing, m: MachineNow): RxElement =
    val content: Seq[RxElement] =
      val running = m.runningNow
      if running.isEmpty && (!m.isFresh || m.tasksHidden) then
        Seq(span(cls -> "wv-track__unknown", "Unknown"))
      else if running.isEmpty then
        Seq(span(cls -> "wv-muted", "Free"))
      else
        val more = running.size - MaxRunning
        filter
          .get
          .first(MaxRunning, running)
          .map { t =>
            div(
              faded(t).map(c => cls -> c),
              div(
                cls -> "wv-track__title",
                span(cls -> "wv-track__name", titleAttr -> TaskText.name(t), TaskText.name(t)),
                mainLabel("running", t)
              ),
              div(
                cls -> "wv-muted",
                s"${where(d, t)}, for ${Fmt.duration(ran(t, d.knownUntil(m, t)))}"
              )
            )
          } ++ Option.when(more > 0)(div(cls -> "wv-muted", s"and ${more} more"))
    div(cls -> "wv-track__now", content)

  private def health(m: MachineNow, now: Long): RxElement =
    m.health match
      case SourceHealth.Fresh =>
        span()
      case h =>
        p(cls -> "wv-track__unknown", healthText(h, now))

  private def healthText(h: SourceHealth, now: Long): String =
    h match
      case SourceHealth.Fresh =>
        ""
      case SourceHealth.Unreachable(e) =>
        s"Can’t be reached: ${e}"
      case SourceHealth.Silent(None) =>
        "Not recorded yet: the collector is off"
      case SourceHealth.Silent(Some(t)) =>
        s"No word for ${Fmt.duration(now - t)}: the collector is off"

  private def machine(d: Drawing, m: MachineNow): RxElement =
    // A task that started later is on top, so that a longer one doesn't hide it
    val started = (m.ended ++ m.running)
      .filter(t =>
        t.startedAt.exists(_ < d.knownUntil(m, t)) && t.endedAt.forall(_ > d.window.from)
      )
      .sortBy(_.startedAt)
    val past = started.filter(t =>
      waited(t, d.now) > MinWaitMillis && t.startedAt.exists(_ > d.window.from)
    )
    val waiting = m.waitingNow
    val shown   = filter.get.first(MaxWaiting, waiting)
    val use     = Seq(
      m.load
        .flatMap(_.memoryUsedBytes)
        .zip(m.source.memoryBytes)
        .map((used, all) => s"${gb(used)} of ${gb(all)} GB"),
      m.load.flatMap(_.gpuPercent).map(g => s"GPU ${math.round(g)}%")
    ).flatten.mkString(", ")
    section(
      cls       -> "wv-track",
      ariaLabel -> m.name,
      div(
        cls -> "wv-track__who",
        h2(heading(m)),
        if m.isAny then
          p(cls -> "wv-muted", "Tasks that start where there is room first")
        else if m.isFresh then
          div(
            p(m.cores.map(c => s"${Fmt.cores(c)} of ${m.cpus} cores").getOrElse("Load unknown")),
            p(cls -> "wv-muted", use)
          )
        else
          health(m, d.now)
      ),
      div(
        cls -> "wv-track__field",
        if m.isAny then
          span()
        else
          div(cls -> "wv-track__plot", curve(d, m), started.map(hold(d, m, _)))
        ,
        if past.isEmpty then
          span()
        else
          div(cls -> "wv-track__past", past.map(pastWait(d, _)))
        ,
        shown.map(t =>
          div(
            cls -> ("wv-track__row" +: faded(t).toSeq).mkString(" "),
            div(
              cls       -> "wv-track__wait",
              styleAttr -> s"left: ${percent(d.window.at(t.queuedAt.getOrElse(d.now)))}"
            )
          )
        ),
        axis(d)
      ),
      div(
        cls -> "wv-track__right",
        if m.isAny then
          span()
        else
          nowRunning(d, m)
        ,
        if past.isEmpty then
          span()
        else
          div(cls -> "wv-track__past")
        ,
        shown.map { t =>
          val time = Fmt.duration(waited(t, d.now))
          val need =
            if TaskText.isExclusive(t) then
              "needs it alone"
            else
              where(d, t)
          div(
            cls -> ("wv-track__row wv-track__waiter" +: faded(t).toSeq).mkString(" "),
            opener(
              MonitorSelection.Task(t.id),
              "wv-track__name",
              s"${TaskText.name(t)} waits for ${time}, ${need}",
              "",
              TaskText.name(t)
            ),
            mainLabel("waiting", t),
            span(cls -> "wv-track__need", titleAttr -> need, need),
            span(cls -> "wv-track__time", time)
          )
        },
        if waiting.size > shown.size then
          p(cls -> "wv-muted", s"and ${waiting.size - shown.size} more wait")
        else
          span()
      )
    )

  end machine

  // ---- CI ----

  private def segments(d: Drawing, j: CiJob): Seq[RxElement] =
    val name  = s"${j.workflow} / ${j.name}"
    val began = j.startedAt.orElse(j.endedAt).getOrElse(d.ciUntil)
    val sent  = j.queuedAt.getOrElse(began)
    val wait  =
      Option.when(began - sent > MinCiWaitMillis)(
        div(
          cls       -> "wv-ci__wait",
          titleAttr -> s"${name} waited ${Fmt.duration(began - sent)} for a runner",
          styleAttr -> place(d, sent, began)
        )
      )
    val run = j
      .startedAt
      .map { from =>
        val to   = j.endedAt.getOrElse(d.ciUntil)
        val tone =
          if CiChange.isFailed(j) then
            " wv-ci__job--bad"
          else if j.state == "running" then
            " wv-ci__job--running"
          else if j.conclusion == "cancelled" then
            " wv-ci__job--canceled"
          else
            ""
        opener(
          MonitorSelection.Job(j.jobId),
          s"wv-ci__job${tone}",
          s"${name}: ${resultOf(j)}, ${Fmt.duration(to - from)}",
          place(d, from, to)
        )
      }
    wait.toSeq ++ run

  end segments

  private def change(d: Drawing, c: CiChange): Seq[RxElement] =
    val failed = c.failed.size
    val state  =
      if failed > 0 then
        s"${failed} failed: "
      else if c.isLive && d.isCiFresh then
        "Running: "
      else if c.isLive then
        "Last seen running: "
      else
        ""
    Seq(
      div(cls -> "wv-ci__name", titleAttr -> c.branch, c.pr.map(n => s"#${n}").getOrElse(c.branch)),
      div(cls -> "wv-ci__lane", c.jobs.flatMap(segments(d, _))),
      opener(
        MonitorSelection.Change(c.key),
        if failed > 0 then
          "wv-ci__title wv-ci__title--bad"
        else
          "wv-ci__title"
        ,
        s"${state}${c.title}",
        "",
        span(s"${state}${c.title}")
      )
    )

  private def ciTrack(d: Drawing): RxElement = d
    .ci
    .filter(c => c.sources.nonEmpty || c.missing.nonEmpty)
    .map { c =>
      val changes = d.changes.filter(x => x.isLive || x.lastMillis > d.window.from)
      val running = c.jobs.count(_.state == "running")
      val waiting = c.jobs.count(_.state == "waiting")
      section(
        cls       -> "wv-ci",
        ariaLabel -> "GitHub Actions",
        h2("GitHub Actions"),
        if c.missing.exists(Set("ci_runs", "ci_jobs").contains) then
          p(cls -> "wv-track__unknown", "The runs aren’t shown to you.")
        else if !d.isCiFresh then
          p(
            cls -> "wv-track__unknown",
            d.ciHealth.map(healthText(_, d.now)).getOrElse("Not recorded")
          )
        else
          p(
            cls -> "wv-muted",
            s"${running} ${Attention.plural(
                running,
                "job runs",
                "jobs run"
              )}, ${waiting} ${Attention.plural(
                waiting,
                "waits",
                "wait"
              )} for a runner. One row per change; thin amber is the wait."
          )
        ,
        allCi.map { all =>
          val shown =
            if all then
              changes
            else
              changes.take(MaxChanges)
          div(
            div(cls -> "wv-ci__rows", shown.flatMap(change(d, _))),
            if changes.size > shown.size then
              button(
                tpe         -> "button",
                cls         -> "wv-ci__more",
                data("key") -> "ci-more",
                onclick     -> { (_: dom.MouseEvent) =>
                  allCi := true
                },
                s"Show all ${changes.size} changes"
              )
            else
              span()
          )
        }
      )
    }
    .getOrElse(span())

  // ---- sheet ----

  private def sheet(title: String, facts: Seq[String], content: RxElement*): RxElement = div(
    cls -> "wv-sheet__main",
    div(
      cls -> "wv-sheet__head",
      h2(title),
      facts.filter(_.nonEmpty).map(f => span(cls -> "wv-muted", f)),
      div(cls -> "wv-grow"),
      button(
        tpe         -> "button",
        cls         -> "wv-sheet__close",
        data("key") -> "sheet:close",
        ariaLabel   -> "Close details",
        onclick     -> { (_: dom.MouseEvent) =>
          select(None)
        },
        "✕"
      )
    ),
    div(cls -> "wv-sheet__body", content)
  )

  /** The log that the open task or job has, and whether it can still grow */
  private def logOf(s: MonitorSelection, d: Drawing): Option[LogTarget] =
    s match
      case MonitorSelection.Task(id) =>
        d.task(id)
          .map(_._2)
          .filter(hasLog)
          .map(t =>
            if t.kind == MachineQueue.Kind then
              LogTarget.Queue(id)
            else
              LogTarget.Monitor(
                MonitorLogRequest(taskId = Some(id)),
                t.state == "running",
                t.endedAt
              )
          )
      case MonitorSelection.Job(id) =>
        d.job(id)
          .filter(_._2.state == "ended")
          .map(_ => LogTarget.Monitor(MonitorLogRequest(jobId = Some(id)), isRunning = false, None))
      case MonitorSelection.Change(_) =>
        None

  private def openedOf(s: MonitorSelection, d: Drawing): Opened =
    s match
      case MonitorSelection.Task(id) =>
        val found = d.task(id)
        val live  = found.exists((m, t) => t.state != "ended" && d.knownUntil(m, t) == d.now)
        Opened(
          s,
          found.map((m, t) => (m.isFresh, t, d.queue.job(id))),
          Option.when(live)(d.now),
          d.isLoading(s)
        )
      case MonitorSelection.Job(id) =>
        val found = d.job(id)
        Opened(
          s,
          found,
          Option.when(found.exists(_._2.state != "ended"))(d.ciUntil),
          d.isLoading(s)
        )
      case MonitorSelection.Change(key) =>
        val found = d.changes.find(_.key == key)
        Opened(s, found, Option.when(found.exists(_.isLive))(d.ciUntil), d.isLoading(s))

  /** Draws the sheet if what it shows has changed, and opens the log of the selection */
  private def updateSheet(): Unit = drawing
    .get
    .foreach { d =>
      val next = selection.get.map(openedOf(_, d))
      if next != opened.get then
        def body   = Option(dom.document.querySelector(".wv-sheet__body"))
        val scroll = body
          .filter(_ => next.map(_.selection) == opened.get.map(_.selection))
          .map(_.scrollTop)
        Widgets.keepFocus(opened := next)
        scroll.foreach(top => dom.window.setTimeout(() => body.foreach(_.scrollTop = top), 0))
      val log = selection.get.flatMap(logOf(_, d))
      if pane.get.map(_.target) != log then
        pane := log.map(l => LogView(l, MonitorLogPane(conn, l)))
        pane.get.foreach(_.log.refresh())
    }

  private def actions(j: JobInfo): RxElement = div(
    cls -> "wv-sheet__actions",
    busy.map { b =>
      if !j.state.isFinished then
        Button("Cancel task")
          .withSize(ButtonSize.Small)
          .withVariant(ButtonVariant.Danger)
          .withDisabled(b || j.cancelRequestedAt.isDefined)
          .onClick(() => cancel(j))
      else if QueueBoard.canRetry(j) then
        Button("Run again")
          .withSize(ButtonSize.Small)
          .withVariant(ButtonVariant.Primary)
          .withDisabled(b)
          .onClick(() => retry(j))
      else
        span()
    },
    outcome.map {
      case Some(Left(e)) =>
        span(cls -> "wv-track__unknown", role -> "alert", e)
      case Some(Right(text)) =>
        span(cls -> "wv-muted", role -> "status", text)
      case None if j.cancelRequestedAt.isDefined && !j.state.isFinished =>
        span(cls -> "wv-muted", "Cancel requested. The task ends once its machine has stopped it.")
      case None =>
        span()
    }
  )

  private def heading(m: MachineNow): String =
    if m.isAny then
      m.title.capitalize
    else
      m.name

  /**
    * Where a task runs, or what one of the queue set aside there. The CPUs and memory of one that
    * has the machine alone say nothing
    */
  private def where(d: Drawing, t: MachineTask): String = d
    .queue
    .job(t.id)
    .map(j =>
      if TaskText.isExclusive(t) then
        "alone"
      else
        needs(j)
    )
    .getOrElse {
      val place = TaskText.place(t)
      if TaskText.isExclusive(t) then
        s"${place}, alone"
      else
        place
    }

  private def needs(j: JobInfo): String = j
    .spec
    .task
    .map(t => s"${t.cpus} ${Attention.plural(t.cpus, "CPU", "CPUs")}, ${Fmt.bytes(t.memoryBytes)}")
    .getOrElse("")

  private def taskSheet(d: Drawing, m: MachineNow, t: MachineTask): RxElement =
    val job   = d.queue.job(t.id)
    val until = d.knownUntil(m, t)
    val facts = Seq(
      heading(m),
      if job.isDefined && TaskText.isExclusive(t) then
        if t.startedAt.isEmpty then
          "needs the machine alone"
        else if t.endedAt.isEmpty then
          "has the machine alone"
        else
          "had the machine alone"
      else
        where(d, t)
      ,
      // Its benchmark cores, which are a part of the machine in the heading
      job
        .flatMap(_.spec.task)
        .flatMap(_.machine)
        .filter(_ != t.host)
        .map(m => s"on ${m}")
        .getOrElse(""),
      if t.startedAt.isEmpty && t.endedAt.isDefined then
        s"waited ${Fmt.duration(waited(t, until))}"
      else if t.startedAt.isEmpty then
        s"waits for ${Fmt.duration(waited(t, until))}"
      else
        s"waited ${Fmt.duration(waited(t, until))}, ran ${Fmt.duration(ran(t, until))}"
      ,
      TaskText
        .coresUsed(t, m.points, m.cpus)
        .map(c => s"${Fmt.cores(c)} of ${m.cpus} cores in use meanwhile")
        .getOrElse(""),
      t.result.getOrElse(""),
      job.map(_.ownerUser).getOrElse("")
    )
    sheet(
      TaskText.name(t),
      facts,
      if t.labels.isEmpty then
        span()
      else
        dl(
          cls -> "wv-sheet__labels",
          t.labels.toSeq.sorted.flatMap((k, v) => Seq(dt(k), dd(sheetLabel(k, v))))
        )
      ,
      if t.state == "waiting" && (m.isFresh || job.isDefined) then
        p(TaskText.whyWaiting(t, m.running))
      else
        span()
      ,
      job
        .filter(j => j.state == JobState.LOST || j.state == JobState.FAILED && j.exitCode.isEmpty)
        .flatMap(_.error)
        .map(e => p(cls -> "wv-track__unknown", e))
        .getOrElse(span()),
      p(cls -> "wv-mono wv-sheet__command", t.command),
      job.map(actions).getOrElse(span()),
      if t.startedAt.isEmpty || hasLog(t) then
        span()
      else
        p(cls -> "wv-note", "This task writes to its own terminal, so it has no log here.")
    )

  end taskSheet

  private def gitHub(r: CiRun, path: String, label: String): RxElement =
    GitHubPage
      .of(r.repository, path)
      .fold(span())(page =>
        a(
          href        -> page,
          target      -> "_blank",
          data("key") -> "sheet:github",
          rel         -> "noopener noreferrer",
          label
        )
      )

  private def jobTimes(j: CiJob, now: Long): String =
    val end   = j.endedAt.getOrElse(now)
    val began = j.startedAt.getOrElse(end)
    val wait  = Fmt.duration(began - j.queuedAt.getOrElse(began))
    if j.startedAt.isEmpty then
      s"waited ${wait}"
    else
      s"waited ${wait}, ran ${Fmt.duration(end - began)}"

  private def jobSheet(d: Drawing, r: CiRun, j: CiJob): RxElement = sheet(
    j.name,
    Seq(j.workflow, r.branch, jobTimes(j, d.ciUntil), resultOf(j)),
    gitHub(r, s"actions/runs/${r.runId}/job/${j.jobId}", "Open on GitHub"),
    if j.state == "ended" then
      span()
    else
      p(cls -> "wv-note", "GitHub gives out the log once the job has ended.")
  )

  private def changeSheet(d: Drawing, c: CiChange): RxElement =
    val run = d.ci.toSeq.flatMap(_.runs).find(r => c.jobs.exists(_.runId == r.runId))
    sheet(
      c.title,
      Seq(c.branch),
      run
        .zip(c.pr)
        .map((r, n) => gitHub(r, s"pull/${n}", s"Pull request #${n} on GitHub"))
        .getOrElse(span()),
      div(
        cls -> "wv-sheet__jobs",
        c.jobs
          .reverse
          .map { j =>
            openerIn(
              "sheet",
              MonitorSelection.Job(j.jobId),
              if CiChange.isFailed(j) then
                "wv-sheet__job wv-sheet__job--bad"
              else
                "wv-sheet__job"
              ,
              s"${j.workflow} / ${j.name}",
              "",
              span(s"${j.workflow} / ${j.name}"),
              span(resultOf(j)),
              span(cls -> "wv-muted", jobTimes(j, d.ciUntil))
            )
          }
      )
    )

  end changeSheet

  private def details(s: MonitorSelection, d: Drawing): RxElement =
    val found =
      s match
        case MonitorSelection.Task(id) =>
          d.task(id).map(taskSheet(d, _, _))
        case MonitorSelection.Job(id) =>
          d.job(id).map(jobSheet(d, _, _))
        case MonitorSelection.Change(key) =>
          d.changes.find(_.key == key).map(changeSheet(d, _))
    found.getOrElse(
      if d.isLoading(s) then
        sheet("Loading…", Nil)
      else
        sheet("Not in this time range", Nil, p("Choose a longer range to find it."))
    )

  // ---- page ----

  private def ranges: RxElement = div(
    cls       -> "wv-segment",
    role      -> "group",
    ariaLabel -> "Time range",
    Ranges.map { r =>
      button(
        tpe -> "button",
        cls ->
          range.map(c =>
            if c == r then
              "wv-segment__item wv-segment__item--on"
            else
              "wv-segment__item"
          ),
        aria("pressed") -> range.map(c => (c == r).toString),
        onclick         -> { (_: dom.MouseEvent) =>
          show(r)
        },
        r.label
      )
    }
  )

  private def finder: RxElement = div(
    cls -> "wv-machines__find",
    filter
      .map(_.label)
      .map {
        case Some((k, v)) =>
          button(
            tpe         -> "button",
            cls         -> "wv-machines__label",
            data("key") -> "filter:label",
            ariaLabel   -> s"Stop looking for ${k}=${v}",
            onclick     -> { (_: dom.MouseEvent) =>
              find(filter.get.noLabel())
              // The button is gone, and the focus with it
              dom.document.querySelector(".wv-machines__text") match
                case e: dom.HTMLElement =>
                  e.focus()
                case _ =>
            },
            s"${k}=${v} ✕"
          )
        case None =>
          span()
      },
    input(
      tpe         -> "search",
      cls         -> "wv-machines__text",
      placeholder -> "Find by name or label",
      ariaLabel   -> "Find tasks by name or label",
      oninput     -> { (e: dom.Event) =>
        find(filter.get.withText(e.target.asInstanceOf[dom.html.Input].value))
      }
    )
  )

  private def lede(d: Drawing): String =
    val longest = d
      .hosts
      .filter(_.isFresh)
      .flatMap(_.waiting)
      .map(waited(_, d.now))
      .maxOption
      .map(w => s"The longest has waited ${Fmt.duration(w)}. ")
      .getOrElse("")
    val cut =
      if d.machines.truncated then
        " Older tasks of this range aren’t shown."
      else
        ""
    s"${longest}Height is CPU in use: an empty frame is a machine that is held but idle.${cut}"

  private def content(d: Drawing): RxElement =
    if d.hosts.isEmpty && d.ci.isEmpty then
      p(cls -> "wv-note", role -> "status", "Loading…")
    else if d.hosts.isEmpty && !d.ci.exists(_.sources.nonEmpty) then
      div(
        h1("No machine is watched"),
        p(cls -> "wv-muted", "This server has no monitor, or you may not see what it records.")
      )
    else
      div(
        h1(MachineNow.headline(d.hosts)),
        p(cls -> "wv-muted", lede(d)),
        d.hosts.filter(m => !m.isAny || m.waitingNow.nonEmpty).map(machine(d, _)),
        // Without a monitor there is no CI to show
        if ci.exists(_.data.sources.isEmpty) && machines.forall(_.data.sources.isEmpty) then
          span()
        else
          ciTrack(d)
      )

  override def render: RxElement = div(
    cls -> "wv-machines",
    div(cls -> "wv-machines__tools", finder, ranges),
    Widgets.errorLine(error),
    drawing.map {
      case None =>
        p(cls -> "wv-note", role -> "status", "Loading…")
      case Some(d) =>
        content(d)
    },
    selection.map {
      case Some(s) =>
        aside(
          cls       -> "wv-sheet",
          ariaLabel -> "Details",
          opened.map(o =>
            drawing.get.filter(_ => o.isDefined).map(details(s, _)).getOrElse(span())
          ),
          pane.map(_.map(p => div(cls -> "wv-sheet__log", p.log.render)).getOrElse(span()))
        )
      case None =>
        span()
    }
  )

end MachinesView

object MachinesView:
  private val Ranges = Seq(HistoryRange.Hour, HistoryRange.SixHours, HistoryRange.Day)

  // Machines are sampled every 10 s, and CI is recorded every minute
  private val MachinesEveryTicks = 5L
  private val CiEveryTicks       = 15L
  private val LogEveryTicks      = 2L

  private val PollTimeoutMillis = 15_000L
  private val MinWaitMillis     = 30_000L
  private val MinCiWaitMillis   = 15_000L
  private val MaxRunning        = 3
  private val MaxWaiting        = 12
  private val MaxChanges        = 16
  private val MaxTaskMillis     = 86_400_000L
  private val LoadPointMillis   = 60_000L

  /** An answer, with how far the server's clock is ahead of the browser's */
  private case class Received[A](data: A, serverMillis: Long):
    private val ahead = serverMillis - System.currentTimeMillis()
    def now: Long     = System.currentTimeMillis() + ahead

  private case class Drawing(
      now: Long,
      window: TimeWindow,
      hosts: Seq[MachineNow],
      machines: MonitoredMachines,
      queue: MachineQueue,
      ci: Option[MonitoredCi],
      changes: Seq[CiChange],
      areTasksKnown: Boolean
  ):
    private def ciSource               = ci.flatMap(_.sources.headOption)
    def ciHealth: Option[SourceHealth] = ciSource.map(SourceHealth.of(_, now))
    def isCiFresh: Boolean             = ciHealth.contains(SourceHealth.Fresh)

    /** Whether what may know `s` hasn't answered yet */
    def isLoading(s: MonitorSelection): Boolean =
      s match
        case MonitorSelection.Task(_) =>
          !areTasksKnown
        case _ =>
          ci.isEmpty

    /** Until when a task of `m` is known. The server itself knows those of its queue */
    def knownUntil(m: MachineNow, t: MachineTask): Long =
      if t.kind == MachineQueue.Kind then
        queue.knownUntil(now)
      else
        m.knownUntil(now)

    /** Until when the CI jobs here are known */
    def ciUntil: Long =
      if isCiFresh then
        now
      else
        ciSource.flatMap(_.lastSeenAt).getOrElse(0L)

    def task(id: String): Option[(MachineNow, MachineTask)] = hosts
      .iterator
      .flatMap(m => (m.running ++ m.waiting ++ m.ended).find(_.id == id).map(m -> _))
      .nextOption()

    def job(id: Long): Option[(CiRun, CiJob)] =
      for
        c <- ci
        j <- c.jobs.find(_.jobId == id)
        r <- c.runs.find(_.runId == j.runId)
      yield (r, j)

  end Drawing

  /** What the sheet shows, with the time only if it changes with it */
  private case class Opened(
      selection: MonitorSelection,
      content: Option[Any],
      now: Option[Long],
      isLoading: Boolean = false
  )

  private case class LogView(target: LogTarget, log: MonitorLogPane)

  /** Only the test runner and the queue keep what a task prints */
  private def hasLog(t: MachineTask): Boolean =
    (t.kind == "remote-test" || t.kind == MachineQueue.Kind) && t.startedAt.isDefined

  private def gb(bytes: Long): Long = math.round(bytes / 1073741824.0)

  private def resultOf(j: CiJob): String =
    if j.conclusion.nonEmpty then
      j.conclusion.replace('_', ' ')
    else
      j.state

end MachinesView
