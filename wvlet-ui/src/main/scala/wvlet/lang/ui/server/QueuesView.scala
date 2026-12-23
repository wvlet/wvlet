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
import wvlet.lang.api.v1.job.JobActionResult
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobKind
import wvlet.lang.api.v1.job.JobListRequest
import wvlet.lang.api.v1.job.JobRequest
import wvlet.lang.api.v1.job.JobRetryRequest
import wvlet.lang.api.v1.job.JobStages
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.job.QueueInfo
import wvlet.lang.api.v1.job.QueueLimitsRequest
import wvlet.uni.dom.RxElement
import wvlet.uni.dom.all.{*, given}
import wvlet.uni.rx.Rx
import wvlet.uni.rx.RxVar
import wvlet.uni.ui.Button
import wvlet.uni.ui.ButtonSize
import wvlet.uni.ui.ButtonVariant
import wvlet.uni.ui.IconButton
import wvlet.uni.ui.Input

/** What the drawer of the Queues view shows */
private enum QueueSelection:
  case Job(id: String)
  case Queue(path: String)

/**
  * Why a job waits: every queue is a gate, with the jobs that wait on its left and the slots it
  * fills on its right. A closed gate says what it waits for. Opens [[LiveData.job]] in a drawer
  */
class QueuesView(conn: ServerConnection, live: LiveData) extends Polling:
  import QueuesView.*

  private case class Board(queues: Seq[QueueInfo], jobs: Seq[JobInfo])

  private val board     = Rx.variable(Option.empty[Board])
  private val finished  = Rx.variable(Seq.empty[JobInfo])
  private val error     = Rx.variable(Option.empty[String])
  private val clock     = Rx.variable(System.currentTimeMillis())
  private val selection = Rx.variable(live.job.get.map(QueueSelection.Job(_)))

  private val job      = Rx.variable(Option.empty[JobInfo])
  private val jobError = Rx.variable(Option.empty[String])
  private val stages   = Rx.variable(Option.empty[JobStages])
  private val busy     = Rx.variable(false)
  private val rerunOf  = Rx.variable(Option.empty[JobInfo])
  private val outcome  = Rx.variable(Option.empty[Either[String, String]])

  private val timeline = QueueTimeline(
    conn,
    id => selection.map(_.contains(QueueSelection.Job(id))),
    openJob,
    keepFocus
  )

  private var ticks        = 0L
  private var stagesLoaded = false

  /** The job of the URL, which the history has yet to move to */
  private var toReveal = live.job.get

  // The poll under way, so that slow answers neither pile up nor overwrite newer ones
  private var pollSeq   = 0L
  private var pollSince = Option.empty[Long]

  // Jobs seen to end, since the server lists jobs by when they were sent, not when they ended
  private var ended  = Seq.empty[JobInfo]
  private var recent = Seq.empty[JobInfo]

  private def failed(e: Throwable): Unit = error := Some(conn.errorMessage(e))

  override protected def refresh(): Unit =
    clock := System.currentTimeMillis()
    if pollSince.forall(clock.get - _ > PollTimeoutMillis) then
      loadBoard()
    if ticks % FinishedEveryTicks == 0 then
      loadFinished()
    loadJob()
    ticks += 1

  private def loadBoard(): Unit =
    pollSeq += 1
    pollSince = Some(clock.get)
    val seq = pollSeq
    val api = conn.rpc
    api
      .QueueApi
      .listQueues
      .flatMap { qs =>
        api
          .JobApi
          .listJobs(
            JobListRequest(
              states = Seq(JobState.QUEUED, JobState.RUNNING),
              limit = JobListRequest.MaxLimit
            )
          )
          .map(js => Board(qs.queues, js.jobs))
      }
      .map { b =>
        if seq == pollSeq then
          pollSince = None
          error := None
          val left = board.get.toSeq.flatMap(_.jobs).map(_.jobId).diff(b.jobs.map(_.jobId))
          keepFocus(board := Some(b))
          if live.jobHistory.get then
            timeline.refresh(b.queues, b.jobs)
          left.take(MaxLeft).foreach(loadEnded)
      }
      .recover { case e: Throwable =>
        if seq == pollSeq then
          pollSince = None
          failed(e)
      }
      .run()

  end loadBoard

  private def loadEnded(id: String): Unit = conn
    .rpc
    .JobApi
    .getJob(JobRequest(id))
    .map { j =>
      ended = (j +: ended).take(MaxLeft)
      showLeft()
    }
    .recover { case e: Throwable =>
      failed(e)
    }
    .run()

  private def showLeft(): Unit = keepFocus(
    finished := QueueBoard.justLeft((ended ++ recent).distinctBy(_.jobId), MaxLeft)
  )

  /** Runs a change that draws buttons anew, and focuses the new button of the same job or queue */
  private def keepFocus(change: => Unit): Unit =
    val key = Option(dom.document.activeElement).flatMap(e => Option(e.getAttribute("data-key")))
    change
    key.foreach { k =>
      dom
        .window
        .setTimeout(
          () =>
            if dom.document.activeElement == dom.document.body then
              dom
                .document
                .querySelectorAll("[data-key]")
                .find(_.getAttribute("data-key") == k)
                .foreach(_.asInstanceOf[dom.html.Element].focus()),
          0
        )
    }

  private def loadFinished(): Unit = conn
    .rpc
    .JobApi
    .listJobs(JobListRequest(states = JobState.values.toSeq.filter(_.isFinished), limit = 50))
    .map { l =>
      recent = l.jobs
      showLeft()
    }
    .recover { case e: Throwable =>
      failed(e)
    }
    .run()

  private def isShown(id: String): Boolean = selection.get.contains(QueueSelection.Job(id))

  /** Reads the open job until it has ended, and then its cluster stages once */
  private def loadJob(): Unit =
    selection.get match
      case Some(QueueSelection.Job(id)) if job.get.exists(_.state.isFinished) =>
        if !stagesLoaded then
          loadStages(id)
      case Some(QueueSelection.Job(id)) =>
        conn
          .rpc
          .JobApi
          .getJob(JobRequest(id))
          .map { j =>
            // Another job may have been opened meanwhile, or a later answer arrived first
            if isShown(id) && !job.get.exists(_.state.isFinished) then
              jobError := None
              job      := Some(j)
              if live.jobHistory.get && toReveal.contains(id) then
                timeline.reveal(j)
              toReveal = None
              if j.state.isFinished then
                loadStages(id)
          }
          .recover { case e: Throwable =>
            if isShown(id) then
              val m = conn.errorMessage(e)
              jobError :=
                Some(
                  if m.equalsIgnoreCase("not found") then
                    "No job with this id. The server may no longer keep it, or you may not see it."
                  else
                    m
                )
          }
          .run()
      case _ =>

  private def loadStages(id: String): Unit = conn
    .rpc
    .JobApi
    .getJobStages(JobRequest(id))
    .map { s =>
      if isShown(id) then
        stagesLoaded = true
        jobError := None
        stages   := Some(s).filter(_.clusterQueries.nonEmpty)
    }
    .recover { case e: Throwable =>
      if isShown(id) then
        jobError := Some(conn.errorMessage(e))
    }
    .run()

  private def select(s: Option[QueueSelection]): Unit =
    if selection.get != s then
      stagesLoaded = false
      job       := None
      jobError  := None
      stages    := None
      outcome   := None
      rerunOf   := None
      selection := s
      live.job  :=
        s.collect { case QueueSelection.Job(id) =>
          id
        }
      Page.go(Page.Queues(live.job.get, live.jobHistory.get))
      loadJob()
      if s.isDefined && dom.window.matchMedia("(max-width: 860px)").matches then
        // The drawer is above the queues there
        dom
          .window
          .setTimeout(
            () => Option(dom.document.querySelector(".wv-drawer")).foreach(_.scrollIntoView()),
            0
          )

  private def openJob(j: JobInfo): Unit =
    select(Some(QueueSelection.Job(j.jobId)))
    if job.get.isEmpty then
      job := Some(j)
      loadJob()

  /** Runs an action of the open drawer. Its outcome shows only there, not in one opened since */
  private def act[A](call: Rx[A])(done: A => Unit): Unit =
    if !busy.get then
      val from = selection.get
      busy    := true
      outcome := None
      call
        .map { r =>
          busy := false
          if selection.get == from then
            done(r)
          refresh()
          loadFinished()
        }
        .recover { case e: Throwable =>
          busy := false
          if selection.get == from then
            outcome := Some(Left(conn.errorMessage(e)))
        }
        .run()

  private def cancel(id: String): Unit =
    act(conn.rpc.JobApi.cancelJob(JobRequest(id))) { r =>
      outcome :=
        Some(
          if r.state == JobState.CANCELED then
            Right("Canceled.")
          else
            Right("Cancel requested.")
        )
    }

  private def retry(old: JobInfo): Unit =
    act(conn.rpc.JobApi.retryJob(JobRetryRequest(old.jobId))) { r =>
      select(Some(QueueSelection.Job(r.jobId)))
      rerunOf := Some(old)
    }

  // The rules may choose another queue than the one a client tag had chosen
  private def rerunLine(j: JobInfo): RxElement = rerunOf.map {
    case Some(old) if old.queue != j.queue =>
      p(
        cls  -> "wv-gate__reason",
        role -> "status",
        s"Runs again as this job, in queue ${nameOf(j.queue)} instead of ${nameOf(old.queue)}."
      )
    case Some(_) =>
      p(cls -> "wv-muted", role -> "status", "Runs again as this job.")
    case None =>
      span()
  }

  // ---- board ----

  private def since(from: Long): Rx[String] = clock.map(now => Fmt.duration(now - from))

  /** Whether to mark the caller's jobs: not when every job in view is theirs */
  private def isMine(j: JobInfo, b: Board): Boolean =
    conn.identity.get.exists(_.user == j.ownerUser) && b.jobs.exists(_.ownerUser != j.ownerUser)

  private def jobButton(
      j: JobInfo,
      name: String,
      time: Rx[String],
      mine: Boolean,
      label: String
  ): RxElement = button(
    tpe -> "button",
    cls ->
      selection.map { s =>
        Seq(
          Some(name),
          Option.when(mine)(s"${name}--mine"),
          Option.when(s.contains(QueueSelection.Job(j.jobId)))(s"${name}--open")
        ).flatten.mkString(" ")
      },
    data("key") -> s"job:${j.jobId}",
    titleAttr   -> s"${QueueBoard.title(j)}\n${j.ownerUser} · ${j.jobId}",
    ariaLabel   -> s"${label}: ${QueueBoard.title(j)}",
    onclick     -> { (_: dom.MouseEvent) =>
      openJob(j)
    },
    span(cls -> "wv-gate__job", QueueBoard.shortTitle(j)),
    span(
      cls -> "wv-gate__time",
      if mine then
        "yours · "
      else
        ""
      ,
      if j.state == JobState.QUEUED && !mine then
        span(cls -> "wv-gate__word", "waits ")
      else
        ""
      ,
      time
    )
  )

  private def waitingLine(l: QueueLane, mine: JobInfo => Boolean): RxElement =
    val (shown, rest) = l.waiting.splitAt(MaxWaiting)
    // A person looks for their own job first
    val more = rest.filter(mine).take(1)
    val left = rest.size - more.size + l.otherWaiting
    div(
      cls -> "wv-gate__line",
      (shown ++ more).map(j =>
        jobButton(j, "wv-gate__chip", since(j.createdAt.toEpochMilli), mine(j), "Waiting")
      ),
      if left > 0 then
        button(
          tpe     -> "button",
          cls     -> "wv-gate__more",
          onclick -> { (_: dom.MouseEvent) =>
            select(Some(QueueSelection.Queue(l.queue.path)))
          },
          if shown.isEmpty then
            s"${left} waiting"
          else
            s"+${left} more"
        )
      else
        span()
    )

  end waitingLine

  private def slots(l: QueueLane, mine: JobInfo => Boolean): RxElement =
    val (docks, moreTaken, moreFree) = QueueBoard.docks(l)
    div(
      cls -> "wv-gate__docks",
      docks.map {
        case Dock.Taken(j) =>
          jobButton(
            j,
            "wv-gate__dock",
            since(j.startedAt.getOrElse(j.createdAt).toEpochMilli),
            mine(j),
            "Running"
          )
        case Dock.Other =>
          span(
            cls       -> "wv-gate__dock wv-gate__dock--other",
            titleAttr -> "A job that isn't in your list",
            span(cls -> "wv-gate__time", "taken")
          )
        case Dock.Free =>
          span(cls -> "wv-gate__dock wv-gate__dock--free", titleAttr -> "A free slot")
      },
      Seq(
        Option.when(moreTaken > 0)(s"+${moreTaken} running"),
        Option.when(moreFree > 0)(s"${moreFree} free"),
        Option.when(docks.isEmpty && l.queue.maxRunning.isEmpty)("Nothing runs")
      ).flatten.map(t => span(cls -> "wv-gate__rest", t))
    )

  private def queueName(q: QueueInfo): RxElement = button(
    tpe         -> "button",
    cls         -> "wv-gate__name",
    data("key") -> s"queue:${q.path}",
    ariaLabel   -> s"Limits of queue ${nameOf(q.path)}",
    onclick     -> { (_: dom.MouseEvent) =>
      select(Some(QueueSelection.Queue(q.path)))
    },
    nameOf(q.path)
  )

  private def gateText(g: Gate): String =
    g match
      case Gate.Open =>
        "Open: the next job starts at once"
      case Gate.Full =>
        "Full: the next job waits"
      case Gate.Shut =>
        "Closed: jobs wait"
      case Gate.Held =>
        "Held: the queue runs nothing"
      case Gate.Unknown =>
        "The limits of this queue aren't shown to you"

  private def lane(l: QueueLane, mine: JobInfo => Boolean): RxElement =
    val gate       = l.gate
    val stageNotes = Seq(
      Option.when(l.queue.runningStages > 0)(
        s"${l.queue.runningStages} flow ${Attention.plural(
            l.queue.runningStages,
            "stage runs",
            "stages run"
          )}"
      ),
      Option.when(l.queue.queuedStages > 0)(
        s"${l.queue.queuedStages} flow ${Attention.plural(
            l.queue.queuedStages,
            "stage waits",
            "stages wait"
          )}"
      )
    ).flatten.mkString(", ")
    val reason = l
      .queue
      .waitingReason
      .orElse(Option.when(gate == Gate.Held)("set to run nothing"))
      .orElse(l.fullAbove.map(q => s"${nameOf(q.path)} has no free slot"))
    div(
      cls -> s"wv-gate wv-gate--${gate.toString.toLowerCase}",
      div(
        cls -> "wv-gate__head",
        queueName(l.queue),
        div(
          cls -> "wv-gate__limit",
          if l.isListed then
            QueueBoard.limitText(l.queue)
          else
            "limits not shown"
        ),
        if stageNotes.nonEmpty then
          div(cls -> "wv-gate__limit", stageNotes)
        else
          span()
      ),
      div(
        cls -> "wv-gate__wait",
        waitingLine(l, mine),
        reason.map(r => div(cls -> "wv-gate__why", r)).getOrElse(span())
      ),
      div(
        cls       -> "wv-gate__bar",
        role      -> "img",
        ariaLabel -> gateText(gate),
        titleAttr -> gateText(gate)
      ),
      slots(l, mine)
    )

  end lane

  private def row(r: QueueRow, mine: JobInfo => Boolean): RxElement =
    r match
      case QueueRow.Lane(l) =>
        lane(l, mine)
      case QueueRow.Group(q) =>
        div(
          cls -> "wv-gate__group",
          queueName(q),
          span(
            cls -> "wv-muted",
            s"${usage(q)} together${
                if q.queued > 0 then
                  s", ${q.queued} waiting"
                else
                  ""
              }"
          )
        )
      case QueueRow.Template(q) =>
        div(
          cls -> "wv-gate__group wv-gate__group--template",
          queueName(q),
          span(cls -> "wv-muted", s"each ${QueueBoard.limitText(q)}, shown while it holds jobs")
        )

  private def usage(q: QueueInfo): String =
    q.maxRunning match
      case Some(m) =>
        s"${q.running} of ${m} running"
      case None =>
        s"${q.running} running"

  private def headline(b: Board): String =
    val lanes = QueueBoard
      .rows(b.queues, b.jobs)
      .collect { case QueueRow.Lane(l) =>
        l
      }
    val waiting = lanes.map(l => l.waiting.size + l.otherWaiting).sum
    val shut    = lanes.count(l => l.waiting.size + l.otherWaiting > 0)
    // Queues that the caller may not see hold jobs too
    val all = QueueBoard.server(b.queues).map(_.queued).getOrElse(0)
    if all > waiting then
      s"${all} ${Attention.plural(all, "job waits", "jobs wait")} on this server"
    else if waiting == 0 then
      "No job waits"
    else
      s"${waiting} ${Attention.plural(waiting, "job waits", "jobs wait")} in ${shut} ${Attention
          .plural(shut, "queue", "queues")}"

  private def left(js: Seq[JobInfo]): RxElement =
    if js.isEmpty then
      span()
    else
      val longest = js
        .map(j => QueueBoard.waitedMillis(j, 0) + QueueBoard.ranMillis(j, 0))
        .max
        .max(1L)
      def width(ms: Long) = f"width: ${ms * 100.0 / longest}%.2f%%"
      div(
        cls -> "wv-left",
        div(
          cls -> "wv-left__head",
          h2("Just left"),
          span(cls -> "wv-muted", "striped waited, solid ran")
        ),
        js.map { j =>
          val waited = QueueBoard.waitedMillis(j, 0)
          val ran    = QueueBoard.ranMillis(j, 0)
          val ok     = j.state == JobState.FINISHED
          val times  = s"waited ${Fmt.duration(waited)}, ran ${Fmt.duration(ran)}"
          button(
            tpe -> "button",
            cls ->
              selection.map(s =>
                if s.contains(QueueSelection.Job(j.jobId)) then
                  "wv-left__row wv-left__row--open"
                else
                  "wv-left__row"
              ),
            data("key") -> s"left:${j.jobId}",
            titleAttr   -> times,
            onclick     -> { (_: dom.MouseEvent) =>
              openJob(j)
            },
            span(cls -> "wv-left__time", j.finishedAt.map(Fmt.clock).getOrElse("")),
            span(cls -> "wv-left__job", QueueBoard.title(j)),
            span(cls -> "wv-left__queue", nameOf(j.queue)),
            span(
              cls -> "wv-left__track",
              span(cls -> "wv-left__waited", styleAttr -> width(waited)),
              if j.startedAt.isEmpty then
                span()
              else
                span(
                  cls -> (
                    if ok then
                      "wv-left__ran"
                    else
                      "wv-left__ran wv-left__ran--bad"
                  ),
                  styleAttr -> width(ran)
                )
            ),
            span(
              cls -> (
                if ok then
                  "wv-left__result"
                else
                  "wv-left__result wv-left__result--bad"
              ),
              if ok then
                Fmt.duration(ran)
              else
                j.state.toString.toLowerCase
            )
          )
        }
      )

  end left

  // ---- drawer ----

  private def facts(rows: Option[(String, RxElement)]*): RxElement = dl(
    cls -> "wv-dl",
    rows.flatten.flatMap((k, v) => Seq(dt(k), dd(v)))
  )

  private def drawer(sub: String, title: String, content: RxElement*): RxElement = aside(
    cls       -> "wv-drawer",
    ariaLabel -> s"Details of ${title}",
    div(
      cls -> "wv-drawer__head",
      div(div(cls -> "wv-eyebrow", sub), h2(cls -> "wv-drawer__title", title)),
      IconButton("Close details", span("✕")).onClick(() => select(None))
    ),
    content
  )

  private def outcomeLine: RxElement = outcome.map {
    case Some(Right(m)) =>
      p(cls -> "wv-muted", role -> "status", m)
    case Some(Left(m)) =>
      div(cls -> "wv-banner wv-banner--bad", role -> "alert", m)
    case None =>
      span()
  }

  private def jobDrawer(id: String): RxElement = Rx
    .join(job, stages, jobError)
    .map {
      case (None, _, Some(e)) =>
        drawer("Job", id, div(cls -> "wv-banner wv-banner--bad", e))
      case (None, _, None) =>
        drawer("Job", id, div(cls -> "wv-empty wv-empty--small", "Loading…"))
      case (Some(j), st, e) =>
        jobDetails(j, st, e)
    }

  private def jobDetails(j: JobInfo, st: Option[JobStages], failure: Option[String]): RxElement =
    val isFlow                     = j.kind == JobKind.FLOW_RUN
    def time(f: Long => Long)      = span(clock.map(now => Fmt.duration(f(now))))
    def text(s: String): RxElement = span(s)
    drawer(
      s"${j.kind.label.replace('_', ' ')} · ${j.state.toString.toLowerCase}",
      QueueBoard.title(j),
      failure
        .map(e => div(cls -> "wv-banner wv-banner--bad", role -> "alert", e))
        .getOrElse(span()),
      j.waitingReason
        .map(r => div(cls -> "wv-gate__reason", div(cls -> "wv-eyebrow", "Waits because"), r))
        .getOrElse(span()),
      j.error.map(e => div(cls -> "wv-banner wv-banner--bad", e)).getOrElse(span()),
      facts(
        Some("queue"  -> text(nameOf(j.queue))),
        Some("owner"  -> text(j.ownerUser + j.ownerOrg.map(o => s" (${o})").getOrElse(""))),
        Some("sent"   -> text(Fmt.dateTime(j.createdAt))),
        Some("waited" -> time(QueueBoard.waitedMillis(j, _))),
        j.startedAt.map(_ => "ran" -> time(QueueBoard.ranMillis(j, _))),
        j.resultRows.map(n => "rows" -> text(Fmt.count(n))),
        j.statusCode.map(c => "code" -> text(c)),
        // Any other job may still have sent some of its queries there
        Option.when(j.target == "cluster" || st.isDefined)("runs on" -> text("the cluster")),
        Some("id"                                                    -> text(j.jobId))
      ),
      div(
        cls -> "wv-drawer__actions",
        busy.map { b =>
          if !j.state.isFinished then
            Button("Cancel job")
              .withSize(ButtonSize.Small)
              .withVariant(ButtonVariant.Danger)
              .withDisabled(b)
              .onClick(() => cancel(j.jobId))
          else if QueueBoard.canRetry(j) then
            Button(
              if isFlow then
                "Resume run"
              else
                "Run again"
            ).withSize(ButtonSize.Small)
              .withVariant(ButtonVariant.Primary)
              .withDisabled(b)
              .onClick(() => retry(j))
          else
            span()
        },
        if isFlow then
          Button("Flow runs").withSize(ButtonSize.Small).onClick(() => Page.go(Page.Runs))
        else if j.state == JobState.RUNNING && j.target == "cluster" then
          Button("See it on the cluster")
            .withSize(ButtonSize.Small)
            .onClick(() => Page.go(Page.Cluster(Some(j.jobId))))
        else
          span()
      ),
      rerunLine(j),
      outcomeLine,
      j.spec
        .statement
        .map(s => div(div(cls -> "wv-eyebrow", "Text"), pre(cls -> "wv-pre wv-gate__text", s)))
        .getOrElse(span()),
      st.map(s =>
          div(
            cls -> "wv-gate__stages",
            div(cls -> "wv-eyebrow", "Stages on the cluster"),
            StageFlow(s.clusterQueries)
          )
        )
        .getOrElse(span())
    )

  end jobDetails

  private def queueDrawer(path: String): RxElement =
    // Drawn from what the board shows; the form is apart, so that polls keep what is typed
    div(
      cls -> "wv-gate__drawer",
      board.map(b =>
        b.flatMap(_.queues.find(_.path == path)) match
          case None =>
            drawer(
              "Queue",
              nameOf(path),
              p(cls -> "wv-muted", "This queue isn't in your list now.")
            )
          case Some(q) =>
            drawer(
              "Queue",
              nameOf(path),
              q.waitingReason
                .map { r =>
                  val holdsQueues = !b.exists(isLane(_, path))
                  val label       =
                    if holdsQueues then
                      "The first in line waits because"
                    else
                      "Waits because"
                  div(cls -> "wv-gate__reason", div(cls -> "wv-eyebrow", label), r)
                }
                .getOrElse(span()),
              facts(
                Some("running" -> span(usage(q))),
                Some(
                  "waiting" ->
                    span(s"${q.queued}${q.maxQueued.map(m => s" of at most ${m}").getOrElse("")}")
                ),
                Option.when(q.runningStages + q.queuedStages > 0)(
                  "flow stages" -> span(s"${q.runningStages} running, ${q.queuedStages} waiting")
                ),
                Option.when(path.nonEmpty)("weight"   -> span(q.weight.toString)),
                Option.when(path.nonEmpty)("priority" -> span(q.priority.toString)),
                Option.when(path.nonEmpty)(
                  "runs on" ->
                    span(
                      q.target match
                        case Some("cluster") =>
                          "the cluster"
                        case Some("local") =>
                          "this server"
                        case _ =>
                          "chosen for each query"
                    )
                ),
                Option.when(q.isChanged)("limits" -> span("changed by an admin"))
              ),
              waitingList(path)
            )
      ),
      conn
        .identity
        .map {
          case Some(w) if w.serverAdmin =>
            limitsForm(path)
          case _ =>
            span()
        }
    )

  end queueDrawer

  private def laneOf(b: Board, path: String): Option[QueueLane] = QueueBoard
    .rows(b.queues, b.jobs)
    .collectFirst {
      case QueueRow.Lane(l) if l.queue.path == path =>
        l
    }

  private def isLane(b: Board, path: String): Boolean = laneOf(b, path).isDefined

  private def waitingList(path: String): RxElement =
    val lane    = board.get.flatMap(laneOf(_, path))
    val waiting = lane.map(_.waiting).getOrElse(Nil)
    val others  = lane.map(_.otherWaiting).getOrElse(0)
    if waiting.isEmpty then
      span()
    else
      div(
        div(
          cls -> "wv-eyebrow",
          if others > 0 then
            "Waiting jobs you may see"
          else
            "Waiting, the first in line on top"
        ),
        waiting
          .take(MaxListed)
          .map(j =>
            button(
              tpe     -> "button",
              cls     -> "wv-gate__listed",
              onclick -> { (_: dom.MouseEvent) =>
                openJob(j)
              },
              span(cls -> "wv-gate__job", QueueBoard.title(j)),
              span(cls -> "wv-gate__time", since(j.createdAt.toEpochMilli))
            )
          ),
        if waiting.size > MaxListed then
          p(cls -> "wv-note", s"${waiting.size - MaxListed} more wait behind them.")
        else
          span()
        ,
        if others > 0 then
          p(cls -> "wv-note", s"${others} more, of other people.")
        else
          span()
      )
    end if

  end waitingList

  private def limitField(name: String, text: RxVar[String]): RxElement = label(
    cls -> "wv-limits__field",
    span(name),
    Input(text).withLabel(name).withPlaceholder("no limit")
  )

  private def limitsForm(path: String): RxElement = board
    .get
    .flatMap(_.queues.find(_.path == path))
    .map { q =>
      // What the fields were filled from: comparing with a later poll would undo another admin's
      // change of a field that wasn't touched here
      var filled                                          = q
      val start                                           = QueueBoard.LimitFields.of(q)
      val running                                         = Rx.variable(start.maxRunning)
      val queued                                          = Rx.variable(start.maxQueued)
      val weight                                          = Rx.variable(start.weight)
      val priority                                        = Rx.variable(start.priority)
      def send(r: QueueLimitsRequest, text: String): Unit =
        act(conn.rpc.QueueApi.setLimits(r)) { changed =>
          val f = QueueBoard.LimitFields.of(changed)
          filled = changed
          running  := f.maxRunning
          queued   := f.maxQueued
          weight   := f.weight
          priority := f.priority
          outcome  := Some(Right(text))
        }
      div(
        cls -> "wv-limits",
        div(cls -> "wv-eyebrow", "Change limits"),
        div(
          cls -> "wv-limits__fields",
          limitField("Running at once", running),
          limitField("Waiting at most", queued),
          if path.isEmpty then
            span()
          else
            limitField("Weight", weight)
          ,
          if path.isEmpty then
            span()
          else
            limitField("Priority", priority)
        ),
        p(
          cls -> "wv-note",
          "Applies at once and stays after a restart. Running jobs go on. 0 running at once holds every job."
        ),
        div(
          cls -> "wv-drawer__actions",
          busy.map(b =>
            Button("Apply")
              .withSize(ButtonSize.Small)
              .withVariant(ButtonVariant.Primary)
              .withDisabled(b)
              .onClick { () =>
                val typed = QueueBoard.LimitFields(
                  running.get,
                  queued.get,
                  weight.get,
                  priority.get
                )
                QueueBoard.limitChange(filled, typed) match
                  case Right(r) =>
                    send(r, "Limits changed.")
                  case Left(m) =>
                    outcome := Some(Left(m))
              }
          ),
          board.map(b =>
            if b.exists(_.queues.exists(o => o.path == path && o.isChanged)) then
              Button("Reset to the server's settings")
                .withSize(ButtonSize.Small)
                .onClick(() =>
                  send(QueueLimitsRequest(path, reset = true), "Back to the server's settings.")
                )
            else
              span()
          )
        ),
        outcomeLine
      )
    }
    .getOrElse(span())

  end limitsForm

  private def showHistory(on: Boolean): Unit =
    if live.jobHistory.get != on then
      live.jobHistory := on
      Page.go(Page.Queues(live.job.get, on))
      if on then
        timeline.load()
        job.get.foreach(timeline.reveal)

  private def modes: RxElement = div(
    cls       -> "wv-segment",
    role      -> "group",
    ariaLabel -> "What to show",
    Seq(false -> "Now", true -> "History").map { (history, label) =>
      button(
        tpe -> "button",
        cls ->
          live
            .jobHistory
            .map(on =>
              if on == history then
                "wv-segment__item wv-segment__item--on"
              else
                "wv-segment__item"
            ),
        aria("pressed") -> live.jobHistory.map(on => (on == history).toString),
        onclick         -> { (_: dom.MouseEvent) =>
          showHistory(history)
        },
        label
      )
    }
  )

  private def lede: RxElement = Rx
    .join(live.jobHistory, conn.identity)
    .map { (history, who) =>
      p(
        cls -> "wv-lede",
        if !history then
          "Jobs line up at the gate of their queue and move into a free slot. A closed gate says what it waits for."
        else if who.exists(!_.serverAdmin) then
          "Dashes wait, bars run, red failed, gray was canceled. Click a job for its details. Only jobs you may see are drawn, so a queue may have been busier."
        else
          "Dashes wait, bars run, red failed, gray was canceled. Click a job for its details."
      )
    }

  private def lanes(b: Board): RxElement =
    val mine = b.jobs.filter(isMine(_, b)).map(_.jobId).toSet
    div(
      cls -> "wv-gates",
      QueueBoard.rows(b.queues, b.jobs).map(row(_, j => mine.contains(j.jobId)))
    )

  private def now: RxElement = div(
    Rx.join(board, conn.identity)
      .map {
        case (Some(b), _) =>
          lanes(b)
        case (None, _) =>
          div(cls -> "wv-empty wv-empty--small", "Loading…")
      },
    finished.map(left)
  )

  private def serverButton: RxElement = div(
    board.map(
      _.flatMap(b => QueueBoard.server(b.queues))
        .map(q =>
          button(
            tpe     -> "button",
            cls     -> "wv-gate__server",
            onclick -> { (_: dom.MouseEvent) =>
              select(Some(QueueSelection.Queue("")))
            },
            s"Whole server: ${usage(q)}"
          )
        )
        .getOrElse(span())
    )
  )

  override def render: RxElement = div(
    cls -> "wv-view wv-queues",
    div(
      cls -> "wv-view__head",
      div(
        div(
          cls -> "wv-eyebrow",
          live
            .jobHistory
            .map(on =>
              if on then
                "Queues · job history"
              else
                "Queues · waiting → gate → running"
            )
        ),
        h1(
          live
            .jobHistory
            .map {
              case true =>
                span(timeline.headline)
              case false =>
                span(
                  board.map {
                    case Some(b) =>
                      headline(b)
                    case None =>
                      "Queues"
                  }
                )
            }
        ),
        lede
      ),
      div(
        cls -> "wv-view__tools wv-queues__tools",
        modes,
        live
          .jobHistory
          .map {
            case true =>
              timeline.tools
            case false =>
              serverButton
          }
      )
    ),
    Widgets.errorLine(error),
    div(
      cls ->
        Rx.join(selection, stages)
          .map { (s, st) =>
            if s.isEmpty then
              "wv-queues__body"
            else if st.isDefined then
              "wv-queues__body wv-queues__body--wide"
            else
              "wv-queues__body wv-queues__body--drawer"
          },
      div(
        cls -> "wv-queues__main",
        live
          .jobHistory
          .map {
            case true =>
              timeline.render
            case false =>
              now
          }
      ),
      selection.map {
        case Some(QueueSelection.Job(id)) =>
          jobDrawer(id)
        case Some(QueueSelection.Queue(p)) =>
          queueDrawer(p)
        case None =>
          span()
      }
    )
  )

end QueuesView

object QueuesView:
  private val FinishedEveryTicks = 5L
  private val MaxWaiting         = 3
  private val MaxListed          = 50
  private val MaxLeft            = 8
  private val PollTimeoutMillis  = 10_000L

  /** A queue's name on screen; the empty path is the whole server */
  private[server] def nameOf(path: String): String =
    if path.isEmpty then
      "whole server"
    else
      path.replace("/", " / ")

end QueuesView
