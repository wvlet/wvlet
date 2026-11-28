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

import wvlet.lang.api.v1.flow.FlowApi.FlowRunSummary
import wvlet.lang.api.v1.flow.FlowApi.StageRunInfo

/** One run of a stage, within a flow run */
case class StageRun(run: FlowRunSummary, stage: StageRunInfo)

/**
  * The recorded runs of one stage, most recent first
  *
  * @param currentRun
  *   The flow's latest run, which is compared with the ones before it
  */
case class StageHistory(runs: Seq[StageRun], currentRun: Option[String]):
  def latest: Option[StageRun] = runs.headOption

  /**
    * The usual time of the stage: its earlier runs that succeeded, whatever became of the flow run
    * they belong to
    */
  lazy val baseline: Option[Baseline] = Baseline.of(
    runs
      .filterNot(r => currentRun.contains(r.run.runId))
      .map(_.stage)
      .filter(s => s.state == "success" && s.finishedAtMillis.isDefined)
      .flatMap(s => s.elapsedMillis(0L))
      .map(_.toDouble)
  )

  /** The most recent row count, so edges keep their width while a new run is under way */
  def lastRows: Option[Long] = runs.flatMap(_.stage.rows).headOption

end StageHistory

/** Per-stage numbers of the Flows view, from the stages listed with recent flow runs */
object StageStats:
  val MinEdgeWidth: Double     = 1.5
  val MaxEdgeWidth: Double     = 6.0
  val DefaultEdgeWidth: Double = 1.6

  /** The row count drawn at the full edge width; larger ones are drawn the same */
  private val MaxEdgeRowsLog10: Double = 9.0

  /** The history of each stage of one flow's `runs`, given most recent first */
  def histories(runs: Seq[FlowRunSummary]): Map[String, StageHistory] = runs
    .flatMap(r => r.stages.map(s => StageRun(r, s)))
    .groupBy(_.stage.name)
    .map((name, rs) => name -> StageHistory(rs, runs.headOption.map(_.runId)))

  /**
    * The width of an edge carrying `rows`, log-scaled so one large stage doesn't flatten the rest
    */
  def edgeWidth(rows: Option[Long]): Double =
    rows match
      case Some(n) =>
        val t = (math.log10(n.max(1L).toDouble) / MaxEdgeRowsLog10).min(1.0)
        MinEdgeWidth + (MaxEdgeWidth - MinEdgeWidth) * t
      case None =>
        DefaultEdgeWidth

  /**
    * The average rate at which a running stage takes in `input`'s rows: the input's rows over the
    * stage's time so far. None unless the input finished in this run and the stage is working, not
    * polling a `wait until` condition
    */
  def inputRate(
      input: Option[StageRunInfo],
      stage: Option[StageRunInfo],
      nowMillis: Long
  ): Option[Double] =
    for
      in <- input
      if in.state == "success"
      rows <- in.rows
      s    <- stage
      if s.state == "running" && s.waitingSinceMillis.isEmpty
      elapsed <- s.elapsedMillis(nowMillis)
      if elapsed > 0
    yield rows * 1000.0 / elapsed

  /**
    * A stage's state, run time, and rows in one line. The short form leaves the state out of a
    * success that has numbers to show, since the node's color already tells it
    */
  def describe(stage: Option[StageRunInfo], nowMillis: Long, full: Boolean): String =
    stage match
      case None =>
        "no run yet"
      case Some(s) =>
        // The time comes before the rest: the short form is cut at its end
        val facts =
          Seq(
            s.elapsedMillis(nowMillis).map(Fmt.duration),
            s.rows.map(n => s"${Fmt.compact(n)} rows"),
            Option.when(s.attempts > 1)(
              if full then
                s"${s.attempts} attempts"
              else
                s"×${s.attempts}"
            )
          ).flatten
        val parts =
          if !full && s.state == "success" && facts.nonEmpty then
            facts
          else
            s.state +: facts
        parts.mkString(" · ")

end StageStats
