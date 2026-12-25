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

import wvlet.lang.api.v1.query.ClusterQuery
import wvlet.lang.api.v1.query.ClusterStage
import wvlet.lang.api.v1.query.ClusterTaskStatus
import wvlet.uni.dom.RxElement
import wvlet.uni.dom.all.{*, given}

/** Where the stages of a cluster query go: a stage is one column right of the last one it reads */
case class StageLayout(cells: Map[Int, (Int, Int)]):
  def columns: Int = cells.values.map(_._1 + 1).maxOption.getOrElse(0)
  def rows: Int    = cells.values.map(_._2 + 1).maxOption.getOrElse(0)

object StageLayout:
  def of(stages: Seq[ClusterStage]): StageLayout =
    val columns = scala.collection.mutable.Map.empty[Int, Int]
    // A stage reads only stages planned before it
    stages
      .sortBy(_.id)
      .foreach { s =>
        columns(s.id) = s.inputs.flatMap(columns.get).map(_ + 1).maxOption.getOrElse(0)
      }
    StageLayout(
      stages
        .sortBy(_.id)
        .groupBy(s => columns(s.id))
        .flatMap((c, ss) => ss.zipWithIndex.map((s, row) => s.id -> (c, row)))
    )

/** The stages of a query that ran on the cluster, from the tables they read to the result */
object StageFlow:
  private val NodeW = 232
  private val NodeH = 118
  private val ColW  = NodeW + 84
  private val RowH  = NodeH + 22
  private val Pad   = 6

  /**
    * A short name from the engine's label, such as `Filter orders` for `Filter <- Scan[orders]`.
    * The lines show which stages it reads, so those are left out
    */
  def name(s: ClusterStage): String =
    val i = s.label.indexOf(" <- ")
    if i < 0 then
      s.label
    else
      val source = s.label.substring(i + 4)
      val table  =
        if source.startsWith("Scan[") && !source.startsWith("Scan[exchange[") then
          s" ${source.stripPrefix("Scan[").stripSuffix("]")}"
        else
          ""
      s"${s.label.take(i)}${table}"

  def apply(parts: Seq[ClusterQuery]): RxElement = div(
    parts
      .zipWithIndex
      .map { (p, i) =>
        div(
          cls -> "wv-code",
          div(
            cls -> "wv-code__label",
            Seq(
              Option.when(parts.size > 1)(s"Part ${i + 1}"),
              Some(Fmt.duration(p.runMillis)),
              Option.when(p.attempt > 1)(s"↻ started over ${p.attempt - 1}× after losing a worker")
            ).flatten.mkString(" · ")
          ),
          // Re-planning can merge a stage into another, which leaves it without tasks
          graph(
            p.copy(stages =
              p.stages.filterNot(s => s.tasks == 0 && s.status == ClusterTaskStatus.FINISHED)
            )
          )
        )
      },
    p(
      cls -> "wv-note",
      "Line width is data moved. Each bar runs to the slowest task; the tick is the median."
    )
  )

  private def edgeWidth(bytes: Long, max: Long): Double =
    if max <= 0 then
      2.0
    else
      2.0 + 14.0 * bytes / max

  private def graph(q: ClusterQuery): RxElement =
    val layout = StageLayout.of(q.stages)
    val byId   = q.stages.map(s => s.id -> s).toMap
    val w      = Pad * 2 + layout.columns * ColW - (ColW - NodeW)
    val h      = Pad * 2 + layout.rows * RowH - (RowH - NodeH)
    val moved  = q.stages.map(_.outputBytes).maxOption.getOrElse(0L)
    // One scale for all bars, so that stages compare
    val slowest = q.stages.map(slowestMillis).maxOption.getOrElse(0L).max(1L)

    val holding = ClusterFinding.slowestStage(q.stages).map(_._1.id)

    def at(id: Int): (Int, Int) =
      val (c, r) = layout.cells(id)
      (Pad + c * ColW, Pad + r * RowH)

    val edges =
      for
        s <- q.stages
        i <- s.inputs
        f <- byId.get(i)
      yield
        val (x1, y1) = at(f.id)
        val (x2, y2) = at(s.id)
        val sx       = x1 + NodeW
        val sy       = y1 + NodeH / 2
        val ty       = y2 + NodeH / 2
        val mx       = (sx + x2) / 2
        g(
          path(
            cls -> (
              if s.status == ClusterTaskStatus.RUNNING then
                "wv-stage__edge wv-stage__edge--live"
              else
                "wv-stage__edge"
            ),
            styleAttr -> f"stroke-width: ${edgeWidth(f.outputBytes, moved)}%.1f",
            d         -> s"M ${sx} ${sy} C ${mx} ${sy}, ${mx} ${ty}, ${x2} ${ty}"
          ),
          svgText(
            cls -> "wv-stage__moved",
            x   -> (sx + 42),
            y   -> (sy - 12),
            Fmt.bytes(f.outputBytes)
          )
        )

    div(
      cls -> "wv-stages",
      svg(
        viewBox   -> s"0 0 ${w} ${h}",
        styleAttr -> s"width: 100%; max-width: ${w}px; min-width: ${(w * 0.7).toInt}px",
        role      -> "img",
        ariaLabel -> q.stages.map(describe).mkString("; "),
        g(edges),
        g(q.stages.map(s => node(s, at(s.id), slowest, holding.contains(s.id))))
      )
    )

  end graph

  /** The longest task so far, running ones included */
  private def slowestMillis(s: ClusterStage): Long =
    (s.maxTaskMillis +: s.notableTasks.map(_.runMillis)).max

  private def progress(s: ClusterStage): String =
    s.status match
      case ClusterTaskStatus.PLANNED =>
        s.inputs.mkString("waits for stage ", ", ", "")
      case ClusterTaskStatus.QUEUED =>
        s"${s.queuedTasks} of ${s.tasks} tasks wait for a slot"
      case _ =>
        s"${s.finishedTasks} / ${s.tasks} tasks · ${Fmt.compact(s.outputRows)} rows"

  private def describe(s: ClusterStage): String =
    s"Stage ${s.id}, ${name(s)}, ${s.status.toString.toLowerCase}, ${progress(s)}"

  /** The line under a stage: a slow task first, then work that ran again */
  private def remark(s: ClusterStage): Option[(String, String)] = ClusterFinding
    .slowTask(s)
    .map { t =>
      val ratio = t.runMillis.toDouble / s.medianTaskMillis.max(1L)
      val why   =
        if ClusterFinding.isSkewed(s, t) then
          ", skewed"
        else
          ""
      "warn" -> f"▲ Task ${t.task} is ${ratio}%.0f× slower${why}"
    }
    .orElse(
      Option.when(s.status == ClusterTaskStatus.STOPPED)("muted" -> "✕ Stopped before it finished")
    )
    .orElse(Option.when(s.retries > 0)("muted" -> s"↻ ${s.retries} ran again"))

  private def truncate(t: String, n: Int): String =
    if t.length > n then
      s"${t.take(n - 1)}…"
    else
      t

  private def node(s: ClusterStage, at: (Int, Int), slowest: Long, warn: Boolean): RxElement =
    val note  = remark(s)
    val barW  = NodeW - 28.0
    val max   = slowestMillis(s)
    val state = s.status.toString.toLowerCase
    g(
      cls ->
        s"wv-stage wv-stage--${state}${
            if warn then
              " wv-stage--warn"
            else
              ""
          }",
      svgTransform -> s"translate(${at._1}, ${at._2})",
      svgTitle(describe(s)),
      rect(cls    -> "wv-stage__box", width -> NodeW, height   -> NodeH, rx -> 8),
      svgText(cls -> "wv-stage__name", x    -> 14, y           -> 23, truncate(name(s), 26)),
      svgText(cls -> "wv-stage__id", x      -> (NodeW - 14), y -> 23, s.id.toString),
      svgText(cls -> "wv-stage__text", x    -> 14, y           -> 41, truncate(progress(s), 34)),
      rect(cls -> "wv-stage__track", x -> 14, y -> 53, width -> barW, height -> 8, rx -> 4),
      if max > 0 then
        g(
          rect(
            cls    -> "wv-stage__bar",
            x      -> 14,
            y      -> 53,
            width  -> (barW * max / slowest).max(4.0),
            height -> 8,
            rx     -> 4
          ),
          if s.finishedTasks > 0 then
            rect(
              cls    -> "wv-stage__median",
              x      -> (13 + barW * s.medianTaskMillis / slowest),
              y      -> 49,
              width  -> 2,
              height -> 16
            )
          else
            g()
          ,
          svgText(
            cls -> "wv-stage__text",
            x   -> 14,
            y   -> 81,
            s"median ${Fmt.duration(s.medianTaskMillis)} · slowest ${Fmt.duration(max)}"
          )
        )
      else
        g()
      ,
      note
        .map { (tone, text) =>
          svgText(cls -> s"wv-stage__note wv-stage__note--${tone}", x -> 14, y -> 103, text)
        }
        .getOrElse(g())
    )

  end node

end StageFlow
