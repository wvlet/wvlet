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

import wvlet.lang.api.StatusCode

import java.nio.file.Files
import java.nio.file.Path

/**
  * The steady cost of one production job of one strategy in one sweep cell: the median per epoch
  * over `steadyEpochs` epochs (see [[CdpBenchSweep.steadyEpochs]]; epoch 1 when it is the only
  * one). `warm` is false when these epochs follow restarts, so the median contains JIT compilation.
  * `changeFraction` is the cell's change-set fraction, as in [[CdpSweepRow]]
  */
case class CdpJobCell(
    fixtureId: String,
    scaleFactor: Double,
    eventsPerDay: Long,
    intervalSec: Long,
    audiences: Int,
    complexity: String,
    churn: String,
    probes: String,
    strategy: String,
    job: String,
    steadyEpochs: Int,
    warm: Boolean,
    ms: Double,
    changeFraction: Double
):
  /** The workload of the cell, without its interval */
  def workload: CdpJobWorkload = CdpJobWorkload(
    scaleFactor,
    eventsPerDay,
    fixtureId,
    audiences,
    complexity,
    churn,
    probes
  )

/** The parameters of a cell that its intervals share */
case class CdpJobWorkload(
    scaleFactor: Double,
    eventsPerDay: Long,
    fixtureId: String,
    audiences: Int,
    complexity: String,
    churn: String,
    probes: String
):
  def label: String =
    val scale = java.math.BigDecimal.valueOf(scaleFactor).stripTrailingZeros.toPlainString
    val rules =
      if churn == CdpRuleChurn.none.name then
        ""
      else
        s", ${churn} churn"
    val probed =
      if probes == "off" then
        ""
      else
        s", probes ${probes}"
    s"sf${scale}, ${eventsPerDay} events/day, ${audiences} ${complexity} audiences${rules}${probed}"

/** The per-job costs of a sweep's cells, in `job_cells.tsv`, and their report over many sweeps */
object CdpJobCells:
  private val columns: Seq[String] = Seq(
    "fixture_id",
    "scale_factor",
    "events_per_day",
    "interval_sec",
    "audiences",
    "complexity",
    "churn",
    "probes",
    "strategy",
    "job",
    "steady_epochs",
    "warm",
    "steady_ms",
    "change_fraction"
  )

  val fileName: String = "job_cells.tsv"

  /** The jobs and the [[CdpJobReport.overhead]], in report order */
  private val jobs: Seq[String] = CdpJobReport.jobs :+ CdpJobReport.overhead

  /** The rows of one sweep cell, one per strategy and job */
  def rows(params: CdpGenParams, cell: CdpSweepCell): Seq[CdpJobCell] =
    val run    = cell.run
    val costs  = CdpJobReport.costs(cell.steps, cell.flows)
    val epochs =
      if run.epochs > 1 then
        cell.steadyEpochs
      else
        Seq(1)
    val warm     = !epochs.exists(cell.restartEpochs.contains)
    val fraction = CdpBenchSweep.changeFraction(cell)
    for
      s <- costs.map(_.strategy).distinct
      j <- jobs
    yield CdpJobCell(
      params.fixtureId,
      params.scaleFactor,
      params.eventsPerDay,
      run.intervalSec,
      run.audiences,
      run.segmentComplexity.name,
      run.ruleStream.fold(run.ruleChurn.name)(_ => "replay"),
      if run.probes then
        run.probeTarget
      else
        "off"
      ,
      s,
      j,
      epochs.size,
      warm,
      CdpBenchSweep
        .median(
          costs.filter(c => c.strategy == s && c.job == j && epochs.contains(c.epoch)).map(_.ms)
        )
        .getOrElse(0.0),
      fraction
    )

  end rows

  /** Write `job_cells.tsv` to `dir` */
  def write(dir: Path, rows: Seq[CdpJobCell]): Path =
    Files.createDirectories(dir)
    val lines = rows.map(r =>
      Seq(
        r.fixtureId,
        r.scaleFactor,
        r.eventsPerDay,
        r.intervalSec,
        r.audiences,
        r.complexity,
        r.churn,
        r.probes,
        r.strategy,
        r.job,
        r.steadyEpochs,
        r.warm,
        f"${r.ms}%.1f",
        f"${r.changeFraction}%.6g"
      ).mkString("\t")
    )
    Files.writeString(
      dir.resolve(fileName),
      (columns.mkString("\t") +: lines).mkString("", "\n", "\n")
    )

  /** The rows of a `job_cells.tsv`; none when the file is missing */
  def read(path: Path): Seq[CdpJobCell] =
    if !Files.exists(path) then
      return Nil
    val lines = Files.readString(path).linesIterator.filter(_.nonEmpty).toSeq
    if !lines.headOption.contains(columns.mkString("\t")) then
      throw StatusCode.INVALID_ARGUMENT.newException(s"${path} isn't a ${fileName} of this version")
    lines
      .tail
      .map { l =>
        val c = l.split("\t", -1)
        CdpJobCell(
          c(0),
          c(1).toDouble,
          c(2).toLong,
          c(3).toLong,
          c(4).toInt,
          c(5),
          c(6),
          c(7),
          c(8),
          c(9),
          c(10).toInt,
          c(11).toBoolean,
          c(12).toDouble,
          c(13).toDouble
        )
      }

  end read

  /**
    * The report's section: per workload, each job's steady time by interval and strategy with its
    * ratio to the reference, and the change-set fraction where that ratio reaches 1
    */
  def markdown(rows: Seq[CdpJobCell]): String =
    val ref = CdpStrategy.reference.name
    val md  = StringBuilder()
    md ++= "\n## Cost per job\n\n"
    md ++=
      s"Steady median ms per epoch of each job, with its ratio to ${ref}. `total` is the sum of " +
        "the medians. Crossover: the change-set fraction where the ratio reaches 1, interpolated " +
        "on log fraction; `> f` when the strategy costs less at every fraction run, `<= f` when " +
        s"at none. ${CdpStrategy.baseline.name}'s outputs may differ from ${ref}'s. `*`: every " +
        "epoch follows a restart, so the time contains JIT compilation.\n"
    rows
      .groupBy(_.workload)
      .toSeq
      .sortBy((w, _) => (w.scaleFactor, w.eventsPerDay, w.audiences, w.label))
      .foreach { (w, cells) =>
        val strategies = CdpStrategy
          .selectable
          .map(_.name)
          .filter(s => cells.exists(_.strategy == s))
        val others = strategies.filterNot(_ == ref)
        // A cell measured by several of the merged sweeps counts once, from the last one
        val byKey = cells.map(c => (c.intervalSec, c.strategy, c.job) -> c).toMap
        val total = "total"
        def ms(i: Long, s: String, j: String): Option[Double] =
          if j == total then
            Some(jobs.flatMap(ms(i, s, _))).filter(_.nonEmpty).map(_.sum)
          else
            byKey.get((i, s, j)).map(_.ms)
        def ratio(i: Long, s: String, j: String): Option[Double] =
          for
            x <- ms(i, s, j)
            y <- ms(i, ref, j)
            if y > 0
          yield x / y
        val intervals = cells.map(_.intervalSec).distinct.sorted
        md ++= s"\n### ${w.label}\n\n"
        md ++= s"| interval | change set | job | ${strategies.mkString(" | ")} |\n"
        md ++= s"|---|---:|---|${strategies.map(_ => "---:").mkString("|")}|\n"
        intervals.foreach { i =>
          val cell = cells.find(_.intervalSec == i).get
          (jobs :+ total).foreach { j =>
            val values = strategies.map { s =>
              val mark =
                if byKey.get((i, s, jobs.head)).exists(!_.warm) then
                  "*"
                else
                  ""
              val x = ratio(i, s, j).filter(_ => s != ref).map(r => f" (${r}%.2f)").getOrElse("")
              ms(i, s, j).fold("")(v => f"${v}%.0f${mark}${x}")
            }
            md ++=
              s"| ${CdpBenchSweep.label(i)} | ${CdpCapacity.percent(
                  cell.changeFraction
                )} | ${j} | ${values.mkString(" | ")} |\n"
          }
        }
        if others.nonEmpty then
          md ++= s"\n| crossover | ${others.mkString(" | ")} |\n"
          md ++= s"|---|${others.map(_ => "---:").mkString("|")}|\n"
          (jobs :+ total).foreach { j =>
            val points = others.map { s =>
              val ps = intervals.flatMap(i =>
                ratio(i, s, j).map(cells.find(_.intervalSec == i).get.changeFraction -> _)
              )
              CdpCapacity.crossover(ps).getOrElse("n/a")
            }
            md ++= s"| ${j} | ${points.mkString(" | ")} |\n"
          }
      }
    md.result()

  end markdown

end CdpJobCells
