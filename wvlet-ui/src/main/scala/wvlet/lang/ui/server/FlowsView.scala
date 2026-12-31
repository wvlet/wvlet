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
import wvlet.lang.api.v1.flow.FlowApi.FlowGraphFlow
import wvlet.lang.api.v1.flow.FlowApi.FlowRunSummary
import wvlet.lang.api.v1.flow.FlowApi.StageRunInfo
import wvlet.uni.dom.RxElement
import wvlet.uni.dom.all.{*, given}
import wvlet.uni.rx.Rx
import wvlet.uni.rx.RxVar
import wvlet.uni.ui.Badge
import wvlet.uni.ui.BadgeTone
import wvlet.uni.ui.Button
import wvlet.uni.ui.ButtonSize
import wvlet.uni.ui.ButtonVariant
import wvlet.uni.ui.IconButton
import wvlet.uni.ui.Tab
import wvlet.uni.ui.TabList
import wvlet.uni.ui.Tooltip

/** What the Flows drawer shows */
enum FlowSelection:
  case Lane(flow: FlowKey)
  case Node(flow: FlowKey, node: String)

/** Which lanes the Flows view shows */
enum LaneFilter:
  case All,
    Attention

/**
  * Flows of the server's work folder, one horizontal lane each: the tables a flow reads on the
  * left, then its stages, colored by the latest run. A lane's gutter shows the latest run time
  * against the flow's usual band and a strip of recent runs. Selecting a lane or a stage opens its
  * details on the right
  */
class FlowsView(live: LiveData) extends RxElement:
  import FlowsView.*

  private val selection: RxVar[Option[FlowSelection]] = Rx.variable(
    live.flowFocus.get.map(FlowSelection.Lane(_))
  )

  private val filter: RxVar[LaneFilter] = Rx.variable(LaneFilter.All)

  override def onMount(node: Any): Unit =
    live
      .flowFocus
      .get
      .foreach { f =>
        dom
          .window
          .setTimeout(
            () =>
              Option(dom.document.getElementById(laneId(f))).foreach(
                _.asInstanceOf[scala.scalajs.js.Dynamic]
                  .scrollIntoView(scala.scalajs.js.Dynamic.literal(block = "center"))
              ),
            50
          )
      }
    live.flowFocus := None

  /** A flow defined in the folder, or one known only from recorded runs (e.g. `build`) */
  private case class Lane(
      flow: FlowKey,
      graph: Option[FlowGraphFlow],
      history: Option[FlowHistory]
  ):
    def latest: Option[FlowRunSummary]         = history.flatMap(_.latest)
    lazy val stages: Map[String, StageHistory] = StageStats.histories(
      history.map(_.runs).getOrElse(Nil)
    )

    def needsAttention(nowMs: Long): Boolean = latest.exists { r =>
      r.state == "failed" ||
      history.flatMap(_.baseline).exists(b => b.isFarOver(Workload.runMillis(r, nowMs).toDouble))
    }

  private def lanes: Seq[Lane] =
    val histories = live.histories
    val defined   = live.graph.get.map(_.flows).getOrElse(Nil)
    // The definitions are those of the work folder, not of a project
    val graphs = defined.map(f => FlowKey(f.name) -> f).toMap
    val flows  = (defined.map(f => FlowKey(f.name)) ++ histories.keys.toSeq.sorted).distinct
    flows.map(f => Lane(f, graphs.get(f), histories.get(f)))

  private def stageState(lane: Lane, stage: String): Option[StageRunInfo] = lane
    .latest
    .flatMap(_.stages.find(_.name == stage))

  private def stateTone(state: String): String =
    state match
      case "success" =>
        "ok"
      case "failed" =>
        "bad"
      case "running" =>
        "run"
      case "cancelled" | "skipped" =>
        "muted"
      case _ =>
        "idle"

  // ---- lane gutter ----

  private def runStrip(lane: Lane, nowMs: Long): RxElement =
    val rs  = lane.history.map(_.runs.take(StripRuns).reverse).getOrElse(Nil)
    val max = rs.map(r => Workload.runMillis(r, nowMs)).maxOption.getOrElse(1L).max(1L)
    div(
      cls       -> "wv-runstrip",
      role      -> "img",
      ariaLabel -> s"${rs.size} recent runs",
      rs.map { r =>
        val ms   = Workload.runMillis(r, nowMs)
        val tone =
          if r.state == "success" then
            lane.history.flatMap(_.baseline).map(_.deviation(ms.toDouble).cssName).getOrElse("ok")
          else
            stateTone(r.state)
        span(
          cls       -> s"wv-runstrip__bar wv-tone--${tone}",
          styleAttr -> f"height: ${(ms.toDouble / max * 100).max(8.0)}%.0f%%",
          titleAttr ->
            s"${r.state} · ${Fmt.duration(ms)} · started ${Fmt.ago(
                java.time.Instant.ofEpochMilli(r.startedAtMillis),
                live.now.get
              )}"
        )
      }
    )

  private def gutter(lane: Lane, nowMs: Long): RxElement =
    val schedule = lane.graph.flatMap(_.config.get("schedule"))
    button(
      tpe     -> "button",
      cls     -> "wv-lane__gutter",
      onclick -> { (_: dom.MouseEvent) =>
        selection := Some(FlowSelection.Lane(lane.flow))
      },
      div(cls -> "wv-lane__name", lane.flow.toString),
      div(
        cls -> "wv-lane__meta",
        clock(lane.latest.exists(Workload.isLive)).map { now =>
          Seq(
            schedule.map(s => s"schedule ${s}"),
            lane
              .graph
              .map(g => s"${g.stages.size} ${Attention.plural(g.stages.size, "stage", "stages")}"),
            lane.latest.map(r => s"${r.state} ${ago(r.startedAtMillis, now)}"),
            Option.when(lane.latest.isEmpty)("never run")
          ).flatten.mkString(" · ")
        }
      ),
      lane.latest.map(r => runSlo(r, lane.history.flatMap(_.baseline), nowMs)).getOrElse(span()),
      runStrip(lane, nowMs)
    )

  end gutter

  // ---- lane graph ----

  private def graphOf(lane: Lane, flow: FlowGraphFlow, sel: Option[FlowSelection]): RxElement =
    val nowMs  = live.now.get.toEpochMilli
    val layout = FlowLayout.of(flow)
    val w      = PadX * 2 + layout.columns * ColW - (ColW - NodeW)
    val h      = PadY * 2 + layout.rows * RowH - (RowH - NodeH)
    val pos    = layout.nodes.map(n => n.id -> (PadX + n.column * ColW, PadY + n.row * RowH)).toMap
    val states = layout.nodes.map(n => n.id -> stageState(lane, n.id)).toMap

    def edge(e: LaneEdge): RxElement =
      val (x1, y1) = pos(e.from)
      val (x2, y2) = pos(e.to)
      val sx       = x1 + NodeW
      val sy       = y1 + NodeH / 2
      val ty       = y2 + NodeH / 2
      val mx       = (sx + x2) / 2
      val into     = states.get(e.to).flatten.map(_.state).getOrElse("")
      val classes  = Seq(
        "wv-edge",
        if e.isControl then
          "wv-edge--control"
        else
          ""
        ,
        if into == "running" then
          "wv-edge--live"
        else if into == "failed" then
          "wv-edge--bad"
        else
          ""
      ).filter(_.nonEmpty).mkString(" ")
      // Width is data volume; a control-only edge carries none
      val rows =
        if e.isControl then
          None
        else
          lane.stages.get(e.from).flatMap(_.lastRows)
      path(
        cls       -> classes,
        styleAttr -> f"stroke-width: ${StageStats.edgeWidth(rows)}%.2f",
        d         -> s"M ${sx} ${sy} C ${mx} ${sy}, ${mx} ${ty}, ${x2} ${ty}",
        svgTitle(s"${e.from} → ${e.to}" + rows.map(n => s" · ${Fmt.count(n)} rows").getOrElse(""))
      )
    end edge

    // The input rates of a running stage, in the gap left of it. With many inputs, their total
    def rateLabels(n: LaneNode): Seq[RxElement] =
      val to     = states.get(n.id).flatten
      val inputs = layout
        .edges
        .filter(e => e.to == n.id && !e.isControl)
        .sortBy(e => pos(e.from)._2)
        .flatMap(e => states.get(e.from).flatten)
        .filter(_.rows.isDefined)
      val groups =
        if inputs.size > FlowLayout.MaxRateLabels then
          Seq(inputs)
        else
          inputs.map(Seq(_))
      if !to.exists(_.state == "running") then
        Nil
      else
        val (x0, y0) = pos(n.id)
        val lx       = x0 - (ColW - NodeW) / 2
        groups
          .zip(FlowLayout.rateLabelOffsets(groups.size))
          .map { (ins, offset) =>
            val ly                                    = y0 + NodeH / 2 + offset
            def text(f: Double => String): Rx[String] = clock(active = true).map { now =>
              val rates = ins.flatMap(in => StageStats.inputRate(Some(in), to, now))
              if rates.isEmpty then
                ""
              else
                f(rates.sum)
            }
            g(
              cls -> "wv-edge__rate",
              svgText(x -> lx, y -> (ly - 3), text(v => Fmt.compact(v.toLong))),
              svgText(x -> lx, y -> (ly + 9), text(_ => "rows/s in"))
            )
          }

    end rateLabels

    def node(n: LaneNode): RxElement =
      val (x0, y0) = pos(n.id)
      val st       = states.get(n.id).flatten
      val tone     =
        if n.isSource then
          "source"
        else
          st.map(s => stateTone(s.state)).getOrElse("idle")
      def describe(now: Long, full: Boolean): String =
        if n.isSource then
          "table"
        else
          StageStats.describe(st, now, full)
      val time     = clock(st.exists(isActive))
      val selected = sel.contains(FlowSelection.Node(lane.flow, n.id))
      g(
        cls ->
          s"wv-node wv-tone--${tone}${
              if selected then
                " wv-node--selected"
              else
                ""
            }",
        svgTransform -> s"translate(${x0}, ${y0})",
        tabindex     -> 0,
        role         -> "button",
        ariaLabel    -> time.map(now => s"${n.id}: ${describe(now, full = true)}"),
        onclick      -> { (_: dom.MouseEvent) =>
          selection := Some(FlowSelection.Node(lane.flow, n.id))
        },
        onkeydown -> { (e: dom.KeyboardEvent) =>
          if e.key == "Enter" || e.key == " " then
            e.preventDefault()
            selection := Some(FlowSelection.Node(lane.flow, n.id))
        },
        rect(cls -> "wv-node__box", width -> NodeW, height -> NodeH, rx -> 8),
        rect(
          cls    -> "wv-node__stripe",
          width  -> 3,
          height -> (NodeH - 20),
          x      -> 0,
          y      -> 10,
          rx     -> 1.5
        ),
        svgText(cls -> "wv-node__name", x -> 14, y -> 23, truncate(n.id, 22)),
        svgText(
          cls -> "wv-node__kind",
          x   -> 14,
          y   -> 41,
          time.map(now => truncate(describe(now, full = false), 28))
        ),
        stageBar(lane, n, st, nowMs),
        if n.isOutput && !n.isSource then
          g(
            rect(
              cls    -> "wv-node__tag",
              x      -> (NodeW - 54),
              y      -> 8,
              width  -> 46,
              height -> 16,
              rx     -> 4
            ),
            svgText(cls -> "wv-node__tagtext", x -> (NodeW - 31), y -> 20, "output")
          )
        else
          g()
      )
    end node

    div(
      cls -> "wv-lane__canvas",
      svg(
        cls       -> "wv-lane__svg",
        viewBox   -> s"0 0 ${w} ${h}",
        styleAttr ->
          s"width: 100%; max-width: ${w}px; min-width: ${(w * 0.6).toInt}px; height: auto",
        role      -> "img",
        ariaLabel -> s"Stages of ${lane.flow}",
        g(layout.edges.map(edge)),
        g(layout.nodes.map(node)),
        g(layout.nodes.flatMap(rateLabels))
      )
    )

  end graphOf

  private def isActive(s: StageRunInfo): Boolean = s.state == "running" || s.state == "retrying"

  /**
    * The time to draw with, following the clock while what is drawn is `active`. Polls that bring
    * nothing new don't redraw the view, and binding only texts and widths to the clock keeps the
    * focus, selection, and tooltips of the elements around them
    */
  private def clock(active: Boolean): Rx[Long] =
    if active then
      live.now.map(_.toEpochMilli)
    else
      Rx.const(live.now.get.toEpochMilli)

  private def ago(millis: Long, now: Long): String = Fmt.ago(
    java.time.Instant.ofEpochMilli(millis),
    java.time.Instant.ofEpochMilli(now)
  )

  /** The run time of a flow run against the flow's usual band */
  private def runSlo(r: FlowRunSummary, b: Option[Baseline], nowMs: Long): RxElement =
    if r.state == "running" then
      SloBar.live(clock(active = true).map(Workload.runMillis(r, _)), b)
    else
      SloBar(Workload.runMillis(r, nowMs), b, failed = r.state == "failed")

  private def usual(b: Option[Baseline]): Option[(String, String)] = b
    .filter(_.isUsable)
    .map(x => "usual" -> s"${Fmt.duration(x.median.toLong)} ± ${Fmt.duration(x.mad.toLong)}")

  private def bandNote(b: Option[Baseline]): RxElement = span(
    cls -> "wv-muted",
    if b.exists(_.isUsable) then
      "band = median ± MAD"
    else
      "too few runs for a band"
  )

  /** The stage's run time against its usual band, inside its node */
  private def stageBar(lane: Lane, n: LaneNode, st: Option[StageRunInfo], nowMs: Long): RxElement =
    st.filterNot(_ => n.isSource)
      .flatMap(s => s.elapsedMillis(nowMs).map(ms => (s, ms)))
      .map { (s, ms) =>
        foreignObject(
          x      -> 14,
          y      -> 50,
          width  -> (NodeW - 28),
          height -> 10,
          stageSlo(s, ms, lane.stages.get(n.id).flatMap(_.baseline))
        )
      }
      .getOrElse(g())

  private def stageSlo(s: StageRunInfo, ms: Long, b: Option[Baseline]): RxElement =
    if isActive(s) then
      SloBar.live(
        clock(active = true).map(now => s.elapsedMillis(now).getOrElse(0L)),
        b,
        tint = true
      )
    else
      SloBar(ms, b, failed = s.state == "failed")

  private def lane(l: Lane, sel: Option[FlowSelection], nowMs: Long): RxElement =
    val selected = sel.exists {
      case FlowSelection.Lane(f) =>
        f == l.flow
      case FlowSelection.Node(f, _) =>
        f == l.flow
    }
    div(
      id  -> laneId(l.flow),
      cls ->
        s"wv-lane${
            if selected then
              " wv-lane--selected"
            else
              ""
          }",
      gutter(l, nowMs),
      l.graph match
        case Some(flow) =>
          graphOf(l, flow, sel)
        case None =>
          div(
            cls -> "wv-lane__canvas wv-lane__canvas--empty",
            if live.graph.get.exists(_.errors.nonEmpty) then
              "No stage graph: this flow's definition is missing, or its file did not compile (see the error above)."
            else if l.flow.project.isDefined then
              "No stage graph: this flow belongs to a deployed project."
            else
              "No stage graph: this flow's definition is not in the server's work folder."
          )
    )

  end lane

  // ---- drawer ----

  private def facts(rows: (String, RxElement | String)*): RxElement = dl(
    cls -> "wv-dl",
    rows.flatMap { (k, v) =>
      Seq(
        dt(k),
        v match
          case s: String =>
            dd(s)
          case e: RxElement =>
            dd(e)
      )
    }
  )

  private def laneDrawer(l: Lane, nowMs: Long): RxElement =
    val b = l.history.flatMap(_.baseline)
    div(
      facts(
        Seq(
          l.graph.map(g => "file" -> g.file),
          l.graph.flatMap(_.config.get("schedule")).map("schedule" -> _),
          Some("runs" -> l.history.map(_.runs.size.toString).getOrElse("0")),
          usual(b)
        ).flatten*
      ),
      div(
        cls -> "wv-drawer__actions",
        l.latest
          .filter(r => r.state == "failed" || r.state == "cancelled")
          .map(r =>
            Button("Resume latest run")
              .withSize(ButtonSize.Small)
              .withVariant(ButtonVariant.Primary)
              .onClick(() => live.resume(r.runId))
          )
          .getOrElse(span()),
        l.latest
          .filter(Workload.isLive)
          .map(r =>
            Button("Cancel run")
              .withSize(ButtonSize.Small)
              .withVariant(ButtonVariant.Danger)
              .onClick(() => live.cancelRun(r.runId))
          )
          .getOrElse(span()),
        Button("All runs").withSize(ButtonSize.Small).onClick(() => Page.go(Page.Runs))
      ),
      div(cls -> "wv-section-head", h2("Recent runs"), bandNote(b)),
      div(
        cls -> "wv-hist",
        l.history
          .map(_.runs.take(12))
          .getOrElse(Nil)
          .map { r =>
            div(
              cls -> "wv-hist__row",
              span(
                cls -> "wv-hist__when",
                Fmt.ago(java.time.Instant.ofEpochMilli(r.startedAtMillis), live.now.get)
              ),
              runSlo(r, b, nowMs),
              span(
                cls -> s"wv-hist__dur wv-tone-text--${stateTone(r.state)}",
                clock(Workload.isLive(r)).map(now => Fmt.duration(Workload.runMillis(r, now)))
              )
            )
          }
      )
    )

  end laneDrawer

  private def nodeDrawer(l: Lane, node: String, nowMs: Long): RxElement =
    val stage = l.graph.flatMap(_.stages.find(_.name == node))
    val st    = stageState(l, node)
    stage match
      case None =>
        val readers = l.graph.toSeq.flatMap(_.stages.filter(_.inputs.contains(node)).map(_.name))
        facts("kind" -> "table or model", "read by" -> readers.mkString(", "))
      case Some(s) =>
        val history = l.stages.get(node)
        val time    = clock(st.exists(isActive))
        val timed   = history.toSeq.flatMap(_.runs).filter(_.stage.startedAtMillis.isDefined)
        div(
          facts(
            Seq(
              Some("state" -> st.map(_.state).getOrElse("no run yet")),
              st.map(x => "attempts" -> x.attempts.toString),
              st.flatMap(_.startedAtMillis).map(t => "started" -> span(time.map(ago(t, _)))),
              st.filter(_.startedAtMillis.isDefined)
                .map(x =>
                  "duration" ->
                    span(time.map(now => x.elapsedMillis(now).map(Fmt.duration).getOrElse("")))
                ),
              st.flatMap(_.rows).map("rows" -> Fmt.count(_)),
              usual(history.flatMap(_.baseline)),
              Option.when(s.inputs.nonEmpty)("reads"        -> s.inputs.mkString(", ")),
              Option.when(s.dependsOn.nonEmpty)("waits for" -> s.dependsOn.mkString(", ")),
              st.flatMap(_.waitingSinceMillis)
                .map(w => "waiting since" -> span(time.map(ago(w, _))))
            ).flatten*
          ),
          st.flatMap(_.error).map(e => pre(cls -> "wv-error-block", e)).getOrElse(span()),
          if st.exists(_.startedAtMillis.isEmpty) && st.exists(_.attempts > 0) then
            p(cls -> "wv-note", "No timings recorded for this run.")
          else
            span()
          ,
          if timed.isEmpty then
            span()
          else
            div(
              div(
                cls -> "wv-section-head",
                h2("Recent runs of this stage"),
                bandNote(history.flatMap(_.baseline))
              ),
              div(cls -> "wv-hist", timed.map(r => stageRunRow(r, history, nowMs)))
            )
        )
    end match

  end nodeDrawer

  private def stageRunRow(r: StageRun, history: Option[StageHistory], nowMs: Long): RxElement =
    val s    = r.stage
    val ms   = s.elapsedMillis(nowMs).getOrElse(0L)
    val time = clock(isActive(s))
    div(
      cls -> "wv-hist__row wv-hist__row--stage",
      span(
        cls -> "wv-hist__when",
        time.map(ago(s.startedAtMillis.getOrElse(r.run.startedAtMillis), _))
      ),
      stageSlo(s, ms, history.flatMap(_.baseline)),
      span(
        cls -> s"wv-hist__dur wv-tone-text--${stateTone(s.state)}",
        time.map(now => Fmt.duration(s.elapsedMillis(now).getOrElse(0L)))
      ),
      span(
        cls       -> "wv-hist__rows",
        titleAttr -> s.rows.map(n => s"${Fmt.count(n)} rows").getOrElse("no row count"),
        s.rows.map(Fmt.compact).getOrElse("–")
      )
    )

  private def drawer(all: Seq[Lane], sel: Option[FlowSelection], nowMs: Long): RxElement =
    sel match
      case None =>
        span()
      case Some(s) =>
        val (flow, title, sub) =
          s match
            case FlowSelection.Lane(f) =>
              (f, f.toString, "flow")
            case FlowSelection.Node(f, n) =>
              (f, n, s"stage of ${f}")
        all.find(_.flow == flow) match
          case None =>
            span()
          case Some(l) =>
            aside(
              cls       -> "wv-drawer",
              ariaLabel -> s"Details of ${title}",
              div(
                cls -> "wv-drawer__head",
                div(div(cls -> "wv-eyebrow", sub), h2(cls -> "wv-drawer__title", title)),
                IconButton("Close details", span("✕")).onClick(() => selection := None)
              ),
              s match
                case FlowSelection.Lane(_) =>
                  laneDrawer(l, nowMs)
                case FlowSelection.Node(_, n) =>
                  nodeDrawer(l, n, nowMs)
            )

  override def render: RxElement =
    val tabs = TabList(
      filter,
      "Lanes",
      Seq(Tab(LaneFilter.All, "All flows"), Tab(LaneFilter.Attention, "Needs attention"))
    )
    div(
      cls -> "wv-view wv-flows",
      div(
        cls -> "wv-view__head",
        div(
          div(cls -> "wv-eyebrow", "Flows · sources → stages → outputs"),
          h1("Data flows"),
          p(
            cls -> "wv-lede",
            "One lane per flow, read left to right. Stages take the color of the latest run. Bars compare the latest run time of a flow or a stage with its usual band (median ± MAD of earlier successful runs). Thicker edges carry more rows."
          )
        ),
        div(
          cls -> "wv-view__tools",
          tabs,
          Button("Reload definitions").withSize(ButtonSize.Small).onClick(() => live.reloadGraph())
        )
      ),
      legend,
      live
        .graph
        .join(live.runs)
        .join(selection)
        .join(filter)
        .map { case (((graph, _), sel), f) =>
          val nowMs = live.now.get.toEpochMilli
          val all   = lanes
          val shown =
            f match
              case LaneFilter.All =>
                all
              case LaneFilter.Attention =>
                all.filter(_.needsAttention(nowMs))
          val errors = graph.map(_.errors).getOrElse(Nil)
          div(
            cls -> (
              if sel.nonEmpty then
                "wv-flows__body wv-flows__body--drawer"
              else
                "wv-flows__body"
            ),
            div(
              cls -> "wv-lanes",
              errors.map(e => div(cls -> "wv-banner wv-banner--bad", e)),
              if graph.isEmpty then
                div(cls -> "wv-empty", "Reading flow definitions…")
              else if all.isEmpty then
                div(
                  cls -> "wv-empty",
                  div(cls -> "wv-empty__title", "No flows in this work folder yet."),
                  div(
                    cls -> "wv-muted",
                    "Define one in a .wv file, e.g. flow daily = { stage raw = from orders; stage summary = from raw | group by day }, then press Reload definitions."
                  )
                )
              else if shown.isEmpty then
                div(cls -> "wv-empty wv-empty--calm", "Every flow ran as usual on its latest run.")
              else
                shown.map(l => lane(l, sel, nowMs))
            ),
            drawer(all, sel, nowMs)
          )
        }
    )

  end render

  private def legend: RxElement = div(
    cls -> "wv-flow-legend",
    span(span(cls -> "wv-flow-legend__swatch wv-tone--ok"), "succeeded / usual"),
    span(span(cls -> "wv-flow-legend__swatch wv-tone--warn"), "1–3 MAD slower"),
    span(span(cls -> "wv-flow-legend__swatch wv-tone--bad"), "failed / over 3 MAD"),
    span(span(cls -> "wv-flow-legend__swatch wv-tone--run"), "running"),
    span(span(cls -> "wv-flow-legend__line"), "reads (thicker: more rows)"),
    span(span(cls -> "wv-flow-legend__line wv-flow-legend__line--control"), "waits for")
  )

end FlowsView

object FlowsView:
  val NodeW: Int     = 196
  val NodeH: Int     = 66
  val ColW: Int      = 256
  val RowH: Int      = 80
  val PadX: Int      = 12
  val PadY: Int      = 12
  val StripRuns: Int = 24

  def laneId(flow: FlowKey): String = s"wv-lane-${flow.toString.replaceAll("[^A-Za-z0-9_-]", "_")}"

  def truncate(s: String, n: Int): String =
    if s.length > n then
      s.take(n - 1) + "…"
    else
      s

end FlowsView
