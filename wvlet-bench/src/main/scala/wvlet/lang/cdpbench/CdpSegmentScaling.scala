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
package wvlet.lang.cdpbench

import java.nio.file.Files
import java.nio.file.Path
import scala.jdk.CollectionConverters.*

/**
  * Segmentation and insert-statistics cost of one strategy in one sweep cell (a number of audiences
  * at one segment complexity): the median per epoch of the segmentation time and of the
  * `statistics` step over the steady epochs ([[CdpSweepCell.timedEpochs]]), and for `B` the compile
  * time per epoch and the total text length and plan nodes of its segment queries at the last
  * epoch. Segmentation is the time of the audience flows and of `B`'s segment queries
  */
case class CdpSegmentScalingRow(
    fixtureId: String,
    intervalSec: Long,
    strategy: String,
    audiences: Int,
    complexity: String,
    churn: String,
    probes: String,
    epochs: Int,
    segmentationMs: Double,
    statisticsMs: Double,
    compileMs: Double,
    queryChars: Long,
    planNodes: Long
):
  /** The cells that differ from this one only in their number of audiences */
  def series: CdpSegmentSeries = CdpSegmentSeries(
    fixtureId,
    intervalSec,
    strategy,
    complexity,
    churn,
    probes
  )

/** What the cells of one growth exponent share */
case class CdpSegmentSeries(
    fixtureId: String,
    intervalSec: Long,
    strategy: String,
    complexity: String,
    churn: String,
    probes: String
)

/**
  * The scaling report over sweep cells: `segment_cells.tsv` has one [[CdpSegmentScalingRow]] per
  * cell and strategy, and `segment_scaling.tsv` adds, per strategy and workload, the growth
  * exponent of segmentation and statistics time against the number of audiences: the least-squares
  * slope of log time over log count (1 is linear growth)
  */
object CdpSegmentScaling:
  private val columns = Seq(
    "fixture_id",
    "interval_sec",
    "strategy",
    "audiences",
    "complexity",
    "churn",
    "probes",
    "epochs",
    "segmentation_ms",
    "statistics_ms",
    "compile_ms",
    "query_chars",
    "plan_nodes"
  )

  /** The rows of one sweep cell, one per strategy */
  def rows(fixtureId: String, cell: CdpSweepCell): Seq[CdpSegmentScalingRow] =
    val run                             = cell.run
    val (complexity, churn, probes)     = CdpJobCells.workloadOf(run)
    val epochs                          = run.clock.map(_.epoch)
    val timed                           = cell.timedEpochs
    def median(xs: Seq[Double]): Double = CdpBenchSweep.median(xs).getOrElse(0.0)
    cell
      .steps
      .map(_.strategy)
      .distinct
      .map { s =>
        val steps                                = cell.steps.filter(_.strategy == s)
        val flows                                = cell.flows.filter(_.strategy == s)
        def stepMs(name: String, e: Int): Double =
          steps.filter(m => m.step == name && m.epoch == e).map(m => m.compileMs + m.executeMs).sum
        def segmentation(e: Int): Double = CdpChurnReport.segmentationMs(flows, s, e)
        val costs                        = cell.segmentCosts.filter(_.strategy == s)
        val last                         = costs.filter(_.epoch == epochs.lastOption.getOrElse(0))
        CdpSegmentScalingRow(
          fixtureId,
          run.intervalSec,
          s,
          run.audiences,
          complexity,
          churn,
          probes,
          epochs.size,
          median(timed.map(segmentation)),
          median(timed.map(stepMs("statistics", _))),
          if costs.isEmpty then
            0.0
          else
            costs
              .filter(c => timed.contains(c.epoch))
              .map(c => c.compileMs + c.countCompileMs)
              .sum / timed.size
          ,
          last.map(_.queryChars.toLong).sum,
          last.map(_.planNodes.toLong).sum
        )
      }

  end rows

  /** The least-squares slope of log y over log x, when two or more counts have positive times */
  def exponent(points: Seq[(Int, Double)]): Option[Double] =
    val ps = points.filter((x, y) => x > 0 && y > 0).map((x, y) => (math.log(x), math.log(y)))
    if ps.map(_._1).distinct.size < 2 then
      None
    else
      val mx = ps.map(_._1).sum / ps.size
      val my = ps.map(_._2).sum / ps.size
      Some(ps.map((x, y) => (x - mx) * (y - my)).sum / ps.map((x, _) => (x - mx) * (x - mx)).sum)

  private def line(r: CdpSegmentScalingRow): String = Seq(
    r.fixtureId,
    r.intervalSec,
    r.strategy,
    r.audiences,
    r.complexity,
    r.churn,
    r.probes,
    r.epochs,
    f"${r.segmentationMs}%.1f",
    f"${r.statisticsMs}%.1f",
    f"${r.compileMs}%.1f",
    r.queryChars,
    r.planNodes
  ).mkString("\t")

  /**
    * Write `segment_cells.tsv` and `segment_scaling.tsv` to `dir`; returns the scaling report's
    * path. Of rows that measured the same cell, the last one counts
    */
  def write(dir: Path, measured: Seq[CdpSegmentScalingRow]): Path =
    val last = measured.map(r => (r.series, r.audiences) -> r).toMap
    val rows = measured.map(r => last((r.series, r.audiences))).distinct
    Files.createDirectories(dir)
    Files.writeString(
      dir.resolve("segment_cells.tsv"),
      (columns.mkString("\t") +: rows.map(line)).mkString("", "\n", "\n")
    )
    val sorted = rows.sortBy(r =>
      (r.fixtureId, r.intervalSec, r.strategy, r.complexity, r.churn, r.probes, r.audiences)
    )
    val slopes =
      rows
        .groupBy(_.series)
        .view
        .mapValues { rs =>
          (
            exponent(rs.map(r => (r.audiences, r.segmentationMs))),
            exponent(rs.map(r => (r.audiences, r.statisticsMs)))
          )
        }
        .toMap
    def fmt(v: Option[Double]): String = v.map(x => f"${x}%.2f").getOrElse("")
    val path                           = dir.resolve("segment_scaling.tsv")
    Files.writeString(
      path,
      (
        (columns ++ Seq("segmentation_exponent", "statistics_exponent")).mkString("\t") +:
          sorted.map { r =>
            val (seg, stats) = slopes(r.series)
            s"${line(r)}\t${fmt(seg)}\t${fmt(stats)}"
          }
      ).mkString("", "\n", "\n")
    )
    Files.writeString(dir.resolve("segment_scaling.md"), markdown(sorted, slopes))
    path

  end write

  /** `segment_scaling.md`: the cells and the growth exponents as tables */
  private def markdown(
      rows: Seq[CdpSegmentScalingRow],
      slopes: Map[CdpSegmentSeries, (Option[Double], Option[Double])]
  ): String =
    def fmt(v: Option[Double]): String = v.map(x => f"${x}%.2f").getOrElse("n/a")
    val md                             = StringBuilder()
    md ++= "# cdp-bench segment scaling\n\n"
    md ++=
      "Median ms per steady epoch of segmentation (the audience flows; for B also its segment " +
        "queries) and of the statistics step, by number of audiences. The exponent is the slope " +
        "of log time over log audiences: 1 is linear growth, 2 quadratic. The times of a sweep " +
        "whose every epoch follows a restart contain JIT compilation.\n"
    rows
      .groupBy(r => (r.fixtureId, r.intervalSec))
      .toSeq
      .sortBy(_._1)
      .foreach { case ((f, i), rs) =>
        md ++= s"\n## ${f}, interval ${CdpBenchSweep.label(i)}\n\n"
        md ++=
          "| strategy | complexity | churn | probes | audiences | segmentation ms | statistics ms | compile ms | " +
            "query chars |\n|---|---|---|---|---:|---:|---:|---:|---:|\n"
        rs.foreach { r =>
          md ++=
            f"| ${r.strategy} | ${r.complexity} | ${r.churn} | ${r.probes} | ${r.audiences} | ${r
                .segmentationMs}%.0f | ${r.statisticsMs}%.0f | ${r.compileMs}%.0f | ${r
                .queryChars} |\n"
        }
        md ++=
          "\n| strategy | complexity | churn | probes | segmentation exponent | statistics exponent |\n"
        md ++= "|---|---|---|---|---:|---:|\n"
        rs.map(_.series)
          .distinct
          .foreach { s =>
            val (seg, stats) = slopes(s)
            md ++=
              s"| ${s.strategy} | ${s.complexity} | ${s.churn} | ${s.probes} | ${fmt(seg)} | ${fmt(
                  stats
                )} |\n"
          }
      }
    md.result()

  end markdown

  /** The rows of a `segment_cells.tsv`, or none when the file is missing */
  def read(path: Path): Seq[CdpSegmentScalingRow] =
    if !Files.exists(path) then
      Nil
    else
      val lines = Files.readAllLines(path).asScala.toSeq.filter(_.nonEmpty)
      require(
        lines.headOption.contains(columns.mkString("\t")),
        s"${path} isn't a segment_cells.tsv of this version (header ${lines
            .headOption
            .getOrElse("")})"
      )
      lines
        .tail
        .map { l =>
          val f = l.split("\t", -1)
          CdpSegmentScalingRow(
            f(0),
            f(1).toLong,
            f(2),
            f(3).toInt,
            f(4),
            f(5),
            f(6),
            f(7).toInt,
            f(8).toDouble,
            f(9).toDouble,
            f(10).toDouble,
            f(11).toLong,
            f(12).toLong
          )
        }

end CdpSegmentScaling
