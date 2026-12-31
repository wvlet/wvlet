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
import wvlet.lang.api.v1.job.JobListRequest
import wvlet.lang.api.v1.job.JobRequest
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.job.QueueInfo
import wvlet.uni.dom.RxElement
import wvlet.uni.dom.all.{*, given}
import wvlet.uni.rx.Rx
import wvlet.uni.ui.Button
import wvlet.uni.ui.ButtonSize

import java.time.Instant

/**
  * The job history of the Queues view: a band over time for each queue, where a job is a dashed
  * line while it waits and a bar while it runs. Jobs load page by page, and stay for the next range
  *
  * @param isOpen
  *   whether the drawer shows the job of this id
  * @param keepFocus
  *   runs a change that draws the jobs anew without losing the keyboard focus
  * @param serverNow
  *   the time by the server's clock, once it is known
  */
class QueueTimeline(
    conn: ServerConnection,
    isOpen: String => Rx[Boolean],
    open: JobInfo => Unit,
    keepFocus: (=> Unit) => Unit,
    serverNow: () => Option[Long]
):
  import QueueTimeline.*

  private val range = Rx.variable(HistoryRange.Hour)

  /** Where the window ends; None: at the present, and moves with it */
  private val end     = Rx.variable(Option.empty[Long])
  private val drawing = Rx.variable(Option.empty[Drawing])
  private val isLive  = Rx.variable(true)
  private val loading = Rx.variable(Loading())

  private var jobs    = Map.empty[String, JobInfo]
  private var queues  = Seq.empty[QueueInfo]
  private var asked   = Set.empty[String]
  private var changed = false
  private var ticks   = 0L

  // Answers for a window left since are kept as jobs, but say nothing about this one
  private var loadSeq = 0L

  /** Every job sent before this has been read, for a window that ends at the present */
  private var readUntil = Option.empty[Long]

  private def window(now: Long): TimeWindow =
    val to = end.get.getOrElse(now)
    TimeWindow(to - range.get.millis, to)

  private def add(js: Iterable[JobInfo]): Unit = js.foreach { j =>
    // A finished job never changes again, but an older answer may arrive after it
    val isNew = jobs.get(j.jobId).forall(o => o != j && !o.state.isFinished)
    if isNew then
      jobs += j.jobId -> j
      changed = true
  }

  private def draw(): Unit =
    val now = System.currentTimeMillis()
    val w   = window(now)
    changed = false
    if jobs.size > MaxKept then
      // A page may stay open for days
      jobs = jobs.filter((_, j) => JobTimeline.isIn(j, w, now))
    // Jobs kept from another window would fill only some of the time that isn't loaded
    val from  = loading.get.rest.flatMap(_ => loading.get.back)
    val shown = jobs
      .values
      .filter(j => !j.state.isFinished || from.forall(j.createdAt.toEpochMilli >= _))
    keepFocus {
      drawing := Some(Drawing(w, end.get.isEmpty, JobTimeline.bands(queues, shown, w, now)))
    }

  /** Loads the window. Called when it opens, and after each move */
  def load(): Unit =
    loadSeq += 1
    readUntil = None
    val w = window(System.currentTimeMillis())
    draw()
    loading := Loading()
    loadPages(
      loadSeq,
      JobListRequest(
        kinds = QueueBoard.Kinds,
        createdAfter = Some(Instant.ofEpochMilli(w.from - LeadMillis)),
        createdBefore = end.get.map(Instant.ofEpochMilli),
        limit = JobListRequest.MaxLimit
      ),
      MaxPages
    )

  private def loadPages(seq: Long, request: JobListRequest, pages: Int): Unit =
    loading := loading.get.copy(busy = true, failure = None, rest = Some(request))
    val askedAt = serverNow()
    conn
      .rpc
      .JobApi
      .listJobs(request)
      .map { l =>
        add(l.jobs)
        if seq == loadSeq then
          if request.pageToken.isEmpty && isLive.get then
            // The older pages are read below
            readUntil = JobTimeline.readUntil(
              askedAt,
              l.jobs,
              request.createdAfter.map(_.toEpochMilli)
            )
          // A page may hold none of the caller's jobs
          val back = l.jobs.lastOption.map(_.createdAt.toEpochMilli).orElse(loading.get.back)
          val rest = l.nextPageToken.map(t => request.copy(pageToken = Some(t)))
          loading := Loading(busy = false, back = back, rest = rest)
          draw()
          val isInLead = back.exists(_ <= window(System.currentTimeMillis()).from)
          val left     =
            if isInLead then
              (pages - 1).min(LeadPages)
            else
              pages - 1
          if left > 0 then
            rest.foreach(loadPages(seq, _, left))
      }
      .recover { case e: Throwable =>
        if seq == loadSeq then
          loading := loading.get.copy(busy = false, failure = Some(conn.errorMessage(e)))
      }
      .run()

  end loadPages

  /** Takes over the queues and unfinished jobs just read, and draws what changed since */
  def refresh(qs: Seq[QueueInfo], unfinished: Seq[JobInfo]): Unit =
    queues = QueueBoard
      .rows(qs, Nil)
      .collect {
        case QueueRow.Lane(l) =>
          l.queue
        case QueueRow.Template(q) =>
          q
      }
    add(unfinished)
    // The page may have opened with the history
    if loadSeq == 0 then
      load()
    val ids  = unfinished.map(_.jobId).toSet
    val gone =
      jobs
        .valuesIterator
        .filter(j => !j.state.isFinished && !ids.contains(j.jobId) && !asked.contains(j.jobId))
        .map(_.jobId)
        .toIndexedSeq
    // The poll lists only so many jobs, so some of these may still wait: take turns
    val first = (ticks * MaxAsked % gone.size.max(1)).toInt
    (gone.drop(first) ++ gone.take(first)).take(MaxAsked).foreach(loadEnded)
    if end.get.isEmpty && ticks % NewEveryTicks == 0 then
      loadNew()
    ticks += 1
    val isStale = drawing
      .get
      .forall(d => d.isLive && System.currentTimeMillis() - d.window.to >= range.get.redraw)
    if changed || isStale then
      draw()

  end refresh

  private def loadEnded(id: String): Unit =
    asked += id
    conn
      .rpc
      .JobApi
      .getJob(JobRequest(id))
      .map { j =>
        asked -= id
        add(Seq(j))
      }
      .recover { case e: Throwable =>
        asked -= id
        if ServerConnection.isNotFound(e) then
          jobs -= id
          changed = true
      }
      .run()

  /** Jobs that were sent and ended between two polls never show as unfinished */
  private def loadNew(): Unit = readUntil.foreach { t =>
    val seq     = loadSeq
    val askedAt = serverNow()
    conn
      .rpc
      .JobApi
      .listJobs(
        JobListRequest(
          kinds = QueueBoard.Kinds,
          createdAfter = Some(Instant.ofEpochMilli(t - NewOverlapMillis)),
          limit = JobListRequest.MaxLimit
        )
      )
      .map { l =>
        add(l.jobs)
        if seq == loadSeq then
          if l.nextPageToken.isDefined then
            // Too much happened since, such as while the computer slept
            load()
          else
            readUntil = JobTimeline.readUntil(askedAt, l.jobs, Some(t))
      }
      .recover { case _: Throwable =>
        // The next one reads from the same time, and the poll of the board shows a lost connection
        ()
      }
      .run()
  }

  // ---- moves ----

  /** Moves to the time of a job, unless the window shows it */
  def reveal(j: JobInfo): Unit =
    val now = System.currentTimeMillis()
    if !JobTimeline.isIn(j, window(now), now) then
      val from = j.createdAt.toEpochMilli
      val to   = j.finishedAt.map(_.toEpochMilli).getOrElse(now)
      zoom(HistoryRange.around(to - from), (from + to) / 2)

  private def show(r: HistoryRange, to: Option[Long]): Unit =
    range := r
    // The present moved on since the view left it, by less than this
    end    := to.filter(_ < System.currentTimeMillis() - r.millis / 4)
    isLive := end.get.isEmpty
    load()

  /** Moves by half a window, so that a job at the edge stays in view */
  private def move(direction: Int): Unit =
    val now = System.currentTimeMillis()
    show(range.get, Some(end.get.getOrElse(now) + direction * range.get.millis / 2))

  private def zoom(r: HistoryRange, t: Long): Unit = show(r, Some(t + r.millis / 2))

  def tools: RxElement = div(
    cls -> "wv-time__tools",
    Button("‹ Older").withSize(ButtonSize.Small).onClick(() => move(-1)),
    isLive.map { live =>
      span(
        Button("Newer ›").withSize(ButtonSize.Small).withDisabled(live).onClick(() => move(1)),
        Button("Latest")
          .withSize(ButtonSize.Small)
          .withDisabled(live)
          .onClick(() => show(range.get, None))
      )
    },
    div(
      cls       -> "wv-segment",
      role      -> "group",
      ariaLabel -> "Time range",
      HistoryRange
        .values
        .toSeq
        .map { r =>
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
              show(r, end.get)
            },
            r.label
          )
        }
    )
  )

  /** The time of the window that is not loaded yet, which must not look idle */
  private def missingUntil(w: TimeWindow, l: Loading): Option[Long] =
    if l.rest.isEmpty then
      None
    else
      l.back.orElse(l.failure.map(_ => w.to)).filter(_ > w.from)

  def headline: Rx[String] = drawing
    .join(loading)
    .map {
      case (None, _) =>
        "Job history"
      case (Some(d), s) =>
        val n      = d.bands.map(_.jobs).sum
        val failed = d.bands.map(_.failed).sum
        val when   =
          if d.isLive then
            s"in the last ${range.get.label.stripPrefix("1 ")}"
          else
            s"from ${dayTime(d.window.from)} to ${endTime(d.window)}"
        val newest =
          if missingUntil(d.window, s).isDefined then
            "Newest "
          else
            ""
        val count = s"${newest}${Fmt.count(n)} ${Attention.plural(n, "job", "jobs")} ${when}"
        if failed > 0 then
          s"${count}, ${Fmt.count(failed)} failed"
        else
          count
    }

  // ---- drawing ----

  private def percent(x: Double): String = f"${x * 100}%.3f%%"

  private def summary(b: QueueBand): String = Seq(
    b.queue.map(QueueBoard.limitText),
    Some(s"${Fmt.count(b.jobs)} ${Attention.plural(b.jobs, "job", "jobs")}"),
    Option.when(b.longestWait >= 1000)(s"longest wait ${Fmt.duration(b.longestWait)}"),
    Option.when(b.failed > 0)(s"${Fmt.count(b.failed)} failed")
  ).flatten.mkString(" · ")

  private def barText(j: JobInfo, now: Long): String =
    val times = Seq(
      Some(s"waited ${Fmt.duration(QueueBoard.waitedMillis(j, now))}"),
      j.startedAt.map(_ => s"ran ${Fmt.duration(QueueBoard.ranMillis(j, now))}")
    ).flatten.mkString(", ")
    s"${QueueBoard.title(j)}\n${j.state.toString.toLowerCase} · ${times}\n${Fmt.clock(
        j.createdAt
      )} · ${j.ownerUser}"

  private def bar(b: JobBar, isLast: Boolean, now: Long): RxElement =
    val j    = b.job
    val kind =
      if JobTimeline.isFailed(j) then
        "bad"
      else if j.state == JobState.CANCELED then
        "canceled"
      else if j.state == JobState.RUNNING then
        "running"
      else
        "done"
    val text = barText(j, now)
    button(
      tpe -> "button",
      cls ->
        isOpen(j.jobId).map(o =>
          Seq(
            Some("wv-time__job"),
            Option.when(o)("wv-time__job--open"),
            Option.when(j.state == JobState.CANCELED)("wv-time__job--canceled")
          ).flatten.mkString(" ")
        ),
      // One stop of the Tab key per queue; the arrow keys move between its jobs
      tabindex -> (
        if isLast then
          "0"
        else
          "-1"
      ),
      data("key") -> s"job:${j.jobId}",
      titleAttr   -> text,
      ariaLabel   -> text.replace("\n", ", "),
      styleAttr   ->
        s"left: ${percent(b.sent)}; width: ${percent(b.end - b.sent)}; top: ${b.row * RowHeight}px",
      onclick -> { (_: dom.MouseEvent) =>
        open(j)
      },
      span(
        cls       -> "wv-time__wait",
        styleAttr -> s"width: ${percent(ratio(b.began - b.sent, b.end - b.sent))}"
      ),
      if j.state == JobState.CANCELED && j.startedAt.isEmpty then
        span(cls -> "wv-time__cross", "×")
      else if j.state == JobState.QUEUED then
        span(cls -> "wv-time__name wv-time__name--waits", QueueBoard.shortTitle(j))
      else if j.state == JobState.RUNNING then
        span(
          span(cls -> "wv-time__run wv-time__run--running"),
          span(cls -> "wv-time__name", QueueBoard.shortTitle(j))
        )
      else
        span(cls -> s"wv-time__run wv-time__run--${kind}")
    )

  end bar

  private def isColumns(c: BandContent): Boolean =
    c match
      case BandContent.Columns(_) =>
        true
      case _ =>
        false

  private def ratio(part: Double, whole: Double): Double =
    if whole <= 0 then
      0.0
    else
      part / whole

  /** Moves the focus to the job before or after in the band */
  private def onArrow(e: dom.KeyboardEvent): Unit =
    val step =
      e.key match
        case "ArrowLeft" =>
          -1
        case "ArrowRight" =>
          1
        case _ =>
          0
    if step != 0 then
      e.preventDefault()
      val all = e
        .currentTarget
        .asInstanceOf[dom.Element]
        .querySelectorAll("button")
        .toSeq
        .map(_.asInstanceOf[dom.html.Element])
      val i = all.indexWhere(_ == dom.document.activeElement)
      all.lift(i + step).foreach(_.focus())

  private def columns(path: String, cs: Seq[LoadColumn], limit: Option[Int]): RxElement =
    val closer = HistoryRange.closer(range.get)
    val peak   = cs.map(c => c.running + c.waiting).max.max(1)
    // A limit far above the load would flatten it
    val line      = limit.filter(m => m > 0 && m <= peak * 2)
    val top       = line.fold(peak)(_.max(peak)).toDouble
    def h(n: Int) = s"height: ${percent(n / top)}"
    div(
      cls       -> "wv-time__columns",
      onkeydown -> onArrow,
      cs.zipWithIndex
        .map { (c, i) =>
          val text =
            s"${Fmt.hhmm(c.from)} to ${Fmt.hhmm(c.to)}: ${Fmt.count(c.jobs)} ${Attention.plural(
                c.jobs,
                "job",
                "jobs"
              )}, up to ${c.running} running with ${c.waiting} waiting, ${c.failed} failed"
          button(
            tpe         -> "button",
            cls         -> "wv-time__column",
            data("key") -> s"column:${path}:${i}",
            disabled    -> closer.isEmpty,
            tabindex    -> (
              if i == cs.size - 1 then
                "0"
              else
                "-1"
            ),
            titleAttr -> text,
            ariaLabel -> text,
            onclick   -> { (_: dom.MouseEvent) =>
              closer.foreach(zoom(_, (c.from + c.to) / 2))
            },
            span(cls -> "wv-time__load wv-time__load--waits", styleAttr -> h(c.waiting)),
            span(cls -> "wv-time__load", styleAttr                      -> h(c.running)),
            if c.failed > 0 then
              span(cls -> "wv-time__failed")
            else
              span()
          )
        },
      line
        .map(m =>
          div(
            cls       -> "wv-time__limit",
            styleAttr -> s"bottom: ${percent(m / top)}",
            span(s"${m} at once")
          )
        )
        .getOrElse(span())
    )

  end columns

  private def band(b: QueueBand, now: Long): RxElement = div(
    cls -> "wv-time__band",
    div(
      cls -> "wv-time__head",
      span(cls -> "wv-time__queue", QueuesView.nameOf(b.path)),
      span(cls -> "wv-muted", summary(b))
    ),
    b.content match
      case BandContent.Bars(bs, rows) =>
        div(
          cls       -> "wv-time__track",
          styleAttr -> s"height: ${rows * RowHeight}px",
          onkeydown -> onArrow,
          bs.zipWithIndex.map((x, i) => bar(x, i == bs.size - 1, now))
        )
      case BandContent.Columns(cs) =>
        div(cls -> "wv-time__track", columns(b.path, cs, b.queue.flatMap(_.maxRunning)))
  )

  private def axis(d: Drawing): RxElement = div(
    cls        -> "wv-time__axis",
    ariaHidden -> "true",
    loading.map(l =>
      missingUntil(d.window, l)
        .map(t =>
          div(
            cls       -> "wv-time__missing",
            styleAttr -> s"width: ${percent(d.window.at(t))}",
            span("not loaded")
          )
        )
        .getOrElse(span())
    ),
    JobTimeline
      .ticks(d.window, range.get.tick, Fmt.zoneOffset(d.window.to))
      // The label of now needs the room
      .filter(t => !d.isLive || d.window.at(t) < 0.88)
      .map(t =>
        span(
          cls       -> "wv-time__tick",
          styleAttr -> s"left: ${percent(d.window.at(t))}",
          span(Fmt.hhmm(t))
        )
      ),
    if d.isLive then
      span(
        cls       -> "wv-time__tick wv-time__tick--now",
        styleAttr -> "left: 100%",
        span(s"now ${Fmt.hhmm(d.window.to)}")
      )
    else
      span()
  )

  private def status: RxElement = Rx
    .join(drawing, loading)
    .map {
      case (_, l) if l.failure.isDefined =>
        div(
          cls  -> "wv-banner wv-banner--bad",
          role -> "alert",
          l.failure.getOrElse(""),
          Button("Try again").withSize(ButtonSize.Small).onClick(() => loadRest())
        )
      case (_, l) if l.busy =>
        p(cls -> "wv-note", role -> "status", "Loading jobs…")
      case (Some(d), l) if missingUntil(d.window, l).isDefined =>
        p(
          cls  -> "wv-note",
          role -> "status",
          s"Drawn back to ${dayTime(
              l.back.getOrElse(d.window.to)
            )}. Older jobs of this time are not loaded. ",
          Button("Load more").withSize(ButtonSize.Small).onClick(() => loadRest())
        )
      case (_, Loading(_, _, Some(back), Some(_))) =>
        p(
          cls  -> "wv-note",
          role -> "status",
          s"Jobs sent before ${dayTime(
              back
            )} are not loaded, though some may have run in this time. ",
          Button("Load more").withSize(ButtonSize.Small).onClick(() => loadRest())
        )
      case _ =>
        span()
    }

  private def loadRest(): Unit = loading.get.rest.foreach(loadPages(loadSeq, _, MaxPages))

  def render: RxElement = div(
    cls -> "wv-time",
    div(cls -> "wv-time__status", status),
    drawing.map {
      case None =>
        span()
      case Some(d) if d.bands.isEmpty =>
        div(
          loading.map(l =>
            if !l.busy && l.failure.isEmpty then
              div(cls -> "wv-empty wv-empty--small", "No job in this time.")
            else
              span()
          )
        )
      case Some(d) =>
        val now = System.currentTimeMillis()
        div(
          div(cls -> "wv-time__chart", axis(d), d.bands.map(band(_, now))),
          if d.bands.exists(b => isColumns(b.content)) then
            p(
              cls -> "wv-time__hint",
              "Columns stand for a queue with too many jobs to draw one by one: solid ran, light waited, and a dot marks failed ones.",
              if HistoryRange.closer(range.get).isDefined then
                " Click a column to look closer."
              else
                ""
            )
          else
            span()
        )
    }
  )

end QueueTimeline

object QueueTimeline:
  private val RowHeight = 16

  private val MaxPages = 5
  private val MaxKept  = 20_000
  private val MaxAsked = 8

  private val NewEveryTicks    = 5L
  private val NewOverlapMillis = 10_000L

  /**
    * The list goes by when jobs were sent: this finds those sent before the window that ran into it
    */
  private val LeadMillis = 24 * 3_600_000L
  private val LeadPages  = 2

  private case class Drawing(window: TimeWindow, isLive: Boolean, bands: Seq[QueueBand])

  /**
    * How far the window is loaded, from its end back
    *
    * @param back
    *   the time of the oldest job read
    * @param rest
    *   what to ask for next; None when all is loaded
    */
  private case class Loading(
      busy: Boolean = true,
      failure: Option[String] = None,
      back: Option[Long] = None,
      rest: Option[JobListRequest] = None
  )

  /** With the day, if the window starts on another one */
  private def endTime(w: TimeWindow): String =
    def day(t: Long) = Fmt.dateTime(Instant.ofEpochMilli(t)).take(10)
    if day(w.from) == day(w.to) then
      Fmt.hhmm(w.to)
    else
      s"${day(w.to)} ${Fmt.hhmm(w.to)}"

  /** With the day, unless it is today */
  private def dayTime(t: Long): String =
    val day = Fmt.dateTime(Instant.ofEpochMilli(t)).take(10)
    if day == Fmt.dateTime(Instant.now()).take(10) then
      Fmt.hhmm(t)
    else
      s"${day} ${Fmt.hhmm(t)}"

end QueueTimeline
