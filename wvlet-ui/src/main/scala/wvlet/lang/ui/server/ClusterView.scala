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
import wvlet.lang.api.v1.frontend.ClusterActivity
import wvlet.lang.api.v1.frontend.ClusterActivityRequest
import wvlet.lang.api.v1.frontend.ClusterTaskSpan
import wvlet.lang.api.v1.query.ClusterTaskStatus
import wvlet.uni.dom.RxElement
import wvlet.uni.dom.all.{*, given}
import wvlet.uni.rx.Rx

/**
  * What every slot of the cluster did while one query ran: idle slots, a lost worker, and the task
  * or the machine that holds the query. Shows `selected`, or the newest query on the cluster
  */
class ClusterView(conn: ServerConnection, selected: Option[String], openStages: String => Unit)
    extends Polling:
  private val activity = Rx.variable(Option.empty[ClusterActivity])
  private val error    = Rx.variable(Option.empty[String])
  // Outside the chart, so that a poll doesn't clear what the pointer is on
  private val pointed = Rx.variable(Option.empty[String])
  private var ticks   = 0L

  override protected def refresh(): Unit =
    val finished = activity.get.exists(a => a.query.isDefined && !ClusterTimeline.isRunning(a))
    if !finished || ticks % ClusterView.FinishedEveryTicks == 0 then
      conn
        .rpc
        .FrontendApi
        .getClusterActivity(ClusterActivityRequest(selected))
        .map { a =>
          error    := None
          activity := Some(a)
        }
        .recover { case e: Throwable =>
          error := Some(conn.errorMessage(e))
        }
        .run()
    ticks += 1

  private def pct(millis: Long, a: ClusterActivity): Double =
    ((millis - a.fromMillis) * 100.0 / (a.toMillis - a.fromMillis).max(1L)).max(0.0).min(100.0)

  private def box(from: Long, to: Long, a: ClusterActivity): String =
    val l = pct(from, a)
    f"left: ${l}%.3f%%; width: ${pct(to, a) - l}%.3f%%"

  private def describe(b: SlotBar, a: ClusterActivity): String =
    val s    = b.span
    val time = Fmt.duration(s.endedMillis.getOrElse(a.toMillis) - s.startedMillis)
    if b.tone == SlotTone.Other then
      s"Another query's task on ${s.worker}: ${time}"
    else
      val label = ClusterTimeline
        .stagesById(a)
        .get((s.clusterQueryId, s.stage))
        .map(st => s" (${StageFlow.name(st)})")
        .getOrElse("")
      val outcome =
        if s.lost then
          ", its worker was lost"
        else if s.status == ClusterTaskStatus.RUNNING then
          " so far"
        else if s.status == ClusterTaskStatus.STOPPED then
          ", stopped"
        else
          ""
      val attempt =
        if s.attempt > 1 then
          s", attempt ${s.attempt}"
        else
          ""
      s"Stage ${s.stage}${label}, task ${s.task}${attempt} on ${s.worker}: ${time}${outcome}"

  private def bar(b: SlotBar, a: ClusterActivity): RxElement =
    val s = b.span
    span(
      cls          -> s"wv-slot__bar wv-slot__bar--${b.tone.toString.toLowerCase}",
      styleAttr    -> box(s.startedMillis, s.endedMillis.getOrElse(a.toMillis), a),
      onmouseenter -> { (_: dom.MouseEvent) =>
        pointed := Some(describe(b, a))
      },
      b.tone match
        case SlotTone.Holding =>
          s"▲ stage ${s.stage}, task ${s.task}: ${Fmt.duration(
              s.endedMillis.getOrElse(a.toMillis) - s.startedMillis
            )}"
        case SlotTone.Again =>
          s"↻ ${s.stage}"
        case SlotTone.Lost =>
          s"✕ ${s.stage}"
        case SlotTone.Other =>
          ""
        case _ =>
          s.stage.toString
    )

  private def worker(r: WorkerRow, a: ClusterActivity): RxElement = div(
    cls -> "wv-slots__worker",
    div(
      cls -> "wv-slots__name",
      div(cls -> "wv-slots__id", titleAttr -> r.id, r.id),
      div(
        cls -> (
          if r.lost then
            "wv-slots__note wv-slots__note--bad"
          else
            "wv-slots__note"
        ),
        r.note
      )
    ),
    div(
      cls -> "wv-slots__lanes",
      (0 until r.lanes).map { i =>
        div(
          cls -> "wv-slot",
          span(
            cls       -> "wv-slot__track",
            styleAttr -> box(r.sinceMillis, r.endMillis.getOrElse(a.toMillis), a)
          ),
          r.bars.filter(_.lane == i).map(bar(_, a))
        )
      },
      r.endMillis
        .filter(_ => r.lost)
        .map { t =>
          val text = s"✕ No heartbeat since ${Fmt.clock(java.time.Instant.ofEpochMilli(t))}"
          div(
            cls       -> "wv-slots__lost",
            styleAttr -> box(t.max(a.fromMillis), a.toMillis, a),
            titleAttr -> text,
            text
          )
        }
        .getOrElse(span())
    )
  )

  private def legend(rows: Seq[WorkerRow]): RxElement =
    val tones = rows.flatMap(_.bars.map(_.tone)).toSet
    val names = Seq(
      SlotTone.Scan    -> "reads a table",
      SlotTone.Work    -> "reads other stages",
      SlotTone.Again   -> "↻ ran again",
      SlotTone.Holding -> "▲ holds the query",
      SlotTone.Lost    -> "✕ lost with its worker",
      SlotTone.Other   -> "another query"
    )
    div(
      cls -> "wv-slots__legend",
      names
        .filter((t, _) => tones.contains(t))
        .map { (t, name) =>
          span(span(cls -> s"wv-slots__key wv-slot__bar--${t.toString.toLowerCase}"), name)
        }
    )

  private def timeline(a: ClusterActivity): RxElement =
    val rows  = ClusterTimeline.rows(a)
    val total = a.toMillis - a.fromMillis
    div(
      cls -> "wv-panel wv-slots",
      h2("What each slot worked on"),
      p(
        cls -> "wv-muted",
        "One row per slot, one bar per task with its stage number. Gaps are idle time."
      ),
      div(
        cls        -> "wv-slots__axis",
        ariaHidden -> "true",
        ClusterTimeline
          .ticks(total)
          .map(t =>
            span(
              styleAttr -> f"left: ${t * 100.0 / total.max(1L)}%.3f%%",
              if t == 0 then
                "0"
              else
                Fmt.duration(t)
            )
          )
      ),
      div(
        onmouseleave -> { (_: dom.MouseEvent) =>
          pointed := None
        },
        rows.map(worker(_, a))
      ),
      a.cluster
        .toSeq
        .flatMap(_.workers)
        .flatMap(w => w.statusReason.map(w.id -> _))
        .map((id, reason) => p(cls -> "wv-note", s"▲ ${id} gets no new tasks for now: ${reason}.")),
      a.cluster.flatMap(ClusterStory.scaling).map(t => p(cls -> "wv-muted", t)).toSeq,
      div(cls -> "wv-slots__pointed", pointed.map(_.getOrElse("Point at a bar to see its task."))),
      legend(rows),
      if a.omittedSpans > 0 then
        p(cls -> "wv-note", s"${Fmt.count(a.omittedSpans)} shorter tasks are not drawn.")
      else
        span()
    )

  end timeline

  private def behind(a: ClusterActivity): RxElement =
    val waiting = a
      .parts
      .filter(_.running)
      .flatMap(_.stages)
      .filter(_.status == ClusterTaskStatus.PLANNED)
    val queued = a.cluster.map(_.queuedTasks).getOrElse(0)
    val others = a.cluster.map(_.runningQueries - 1).getOrElse(0).max(0)
    val items  =
      Seq(
        Option.when(waiting.nonEmpty)(
          waiting
            .map(s => s"stage ${s.id} (${StageFlow.name(s)})")
            .mkString("Not started: ", ", ", "")
        ),
        Option.when(queued > 0)(s"${queued} tasks queued on the cluster"),
        Option.when(others > 0)(
          if others == 1 then
            "1 other query runs on the cluster"
          else
            s"${others} other queries run on the cluster"
        )
      ).flatten
    if !ClusterTimeline.isRunning(a) || items.isEmpty then
      span()
    else
      div(cls -> "wv-panel wv-slots", h2("Waiting"), items.map(i => p(cls -> "wv-muted", i)))

  private def recent(a: ClusterActivity): RxElement =
    if a.recentQueries.size < 2 then
      span()
    else
      div(
        cls -> "wv-panel wv-slots",
        h2("Queries on the cluster"),
        a.recentQueries
          .map { q =>
            val shown = a.query.exists(_.queryId == q.queryId)
            queryLink(q.queryId, q.queryHead, q.status.toString.toLowerCase, q.runMillis, shown)
          }
      )

  private def queryLink(
      id: String,
      text: String,
      status: String,
      millis: Option[Long],
      shown: Boolean
  ): RxElement = Widgets.link(
    Page.Cluster(Some(id)),
    cls -> (
      if shown then
        "wv-slots__query wv-slots__query--shown"
      else
        "wv-slots__query"
    ),
    aria("current") -> shown.toString,
    span(cls -> s"wv-dot wv-dot--${status}"),
    span(cls -> s"wv-status wv-status--${status}", status),
    span(cls -> "wv-mono wv-slots__text", text),
    span(cls -> "wv-muted", millis.map(Fmt.duration).getOrElse("-"))
  )

  private def body(a: ClusterActivity): RxElement =
    val story = ClusterStory.of(a)
    div(
      div(
        cls -> "wv-eyebrow",
        a.query
          .map(q => s"Cluster / ${q.queryId} · ${q.status.toString.toLowerCase}")
          .getOrElse("Cluster")
      ),
      h1(story.headline),
      p(cls -> "wv-lede", story.detail),
      a.query
        .map { q =>
          div(
            cls -> "wv-slots__actions",
            button(
              tpe     -> "button",
              cls     -> "wv-button",
              onclick -> { (_: dom.MouseEvent) =>
                openStages(q.queryId)
              },
              "Stages of this query"
            )
          )
        }
        .getOrElse(span()),
      if a.query.isDefined then
        timeline(a)
      else
        span()
      ,
      behind(a),
      recent(a)
    )

  end body

  override def render: RxElement = div(
    cls -> "wv-page",
    Widgets.errorLine(error),
    activity.map {
      case Some(a) =>
        body(a)
      case None =>
        div(cls -> "wv-empty wv-empty--small", "Loading…")
    }
  )

end ClusterView

object ClusterView:
  /** A finished query changes no more; poll it only to notice newer ones */
  val FinishedEveryTicks: Long = 5
