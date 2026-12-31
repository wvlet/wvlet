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
    s"sf${scale}, ${eventsPerDay} events/day, ${audiences} ${complexity} audiences${rules}${probed} (${fixtureId})"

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

  /** The name of a preset, with every value after it when options changed one */
  private def presetName[A <: Product](name: String, value: A, presets: Seq[A]): String =
    if presets.contains(value) then
      name
    else
      s"${name}[${value.productIterator.drop(1).mkString(" ")}]"

  /** The names of a run's segment complexity, rule churn, and probe target */
  def workloadOf(run: CdpRun): (String, String, String) = (
    presetName(run.segmentComplexity.name, run.segmentComplexity, CdpSegmentComplexity.presets),
    run
      .ruleStream
      .fold(presetName(run.ruleChurn.name, run.ruleChurn, CdpRuleChurn.presets))(_ => "replay"),
    if run.probes then
      run.probeTarget
    else
      "off"
  )

  /** The rows of one sweep cell, one per strategy and job */
  def rows(params: CdpGenParams, cell: CdpSweepCell): Seq[CdpJobCell] =
    val run      = cell.run
    val costs    = CdpJobReport.costs(cell.steps, cell.flows)
    val epochs   = cell.timedEpochs
    val warm     = !epochs.exists(cell.restartEpochs.contains)
    val fraction = CdpBenchSweep.changeFraction(cell)

    val (complexity, churn, probes) = workloadOf(run)
    for
      s <- costs.map(_.strategy).distinct
      j <- jobs
    yield CdpJobCell(
      params.fixtureId,
      params.scaleFactor,
      params.eventsPerDay,
      run.intervalSec,
      run.audiences,
      complexity,
      churn,
      probes,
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
    * The report's section over the rows of each sweep: per workload, each job's steady time by
    * interval and strategy with its ratio to the reference, and the change-set fraction where that
    * ratio reaches 1. A strategy that several sweeps measured in a cell counts once, from the last
    * one, and its ratio is always to the reference of the same sweep
    */
  def markdown(sweeps: Seq[Seq[CdpJobCell]]): String =
    val ref = CdpStrategy.reference.name
    val md  = StringBuilder()
    md ++= "\n## Cost per job\n\n"
    md ++=
      s"Steady median ms per epoch of each job, with its ratio to ${ref}. `total` is the sum of " +
        "the medians. Crossover: the change-set fraction where the ratio reaches 1, interpolated " +
        "on log fraction; `> f` when the strategy costs less at every fraction run, `<= f` when " +
        s"at none. A ratio is to the ${ref} of the same sweep. ${CdpStrategy
            .baseline
            .name}'s outputs may differ from ${ref}'s. `*`: every " +
        "epoch follows a restart, so the time contains JIT compilation.\n"
    sweeps
      .zipWithIndex
      .flatMap((rows, sweep) => rows.map(_ -> sweep))
      .groupBy(_._1.workload)
      .toSeq
      .sortBy((w, _) => (w.scaleFactor, w.eventsPerDay, w.audiences, w.label))
      .foreach { (w, measured) =>
        val cells      = measured.map(_._1)
        val strategies = CdpStrategy
          .selectable
          .map(_.name)
          .filter(s => cells.exists(_.strategy == s))
        val others = strategies.filterNot(_ == ref)
        val byKey  = measured.map((c, n) => (n, c.intervalSec, c.strategy, c.job) -> c).toMap
        // The last sweep that measured strategy `s` at interval `i`
        val lastSweep: Map[(Long, String), Int] =
          measured.sortBy(_._2).map((c, n) => (c.intervalSec, c.strategy) -> n).toMap
        def cellOf(i: Long, s: String): Option[CdpJobCell] = lastSweep
          .get((i, s))
          .flatMap(n => byKey.get((n, i, s, jobs.head)))
        val total                                                       = "total"
        def msIn(n: Int, i: Long, s: String, j: String): Option[Double] =
          if j == total then
            Some(jobs.flatMap(msIn(n, i, s, _))).filter(_.nonEmpty).map(_.sum)
          else
            byKey.get((n, i, s, j)).map(_.ms)
        def ms(i: Long, s: String, j: String): Option[Double] = lastSweep
          .get((i, s))
          .flatMap(msIn(_, i, s, j))
        def ratio(i: Long, s: String, j: String): Option[Double] =
          for
            n <- lastSweep.get((i, s))
            x <- msIn(n, i, s, j)
            y <- msIn(n, i, ref, j)
            if y > 0
          yield x / y
        val intervals = cells.map(_.intervalSec).distinct.sorted
        md ++= s"\n### ${w.label}\n\n"
        md ++= s"| interval | change set | job | ${strategies.mkString(" | ")} |\n"
        md ++= s"|---|---:|---|${strategies.map(_ => "---:").mkString("|")}|\n"
        intervals.foreach { i =>
          val fraction = (ref +: others).flatMap(cellOf(i, _)).head.changeFraction
          (jobs :+ total).foreach { j =>
            val values = strategies.map { s =>
              val mark =
                if cellOf(i, s).exists(!_.warm) then
                  "*"
                else
                  ""
              val x = ratio(i, s, j).filter(_ => s != ref).map(r => f" (${r}%.2f)").getOrElse("")
              ms(i, s, j).fold("")(v => f"${v}%.0f${mark}${x}")
            }
            md ++=
              s"| ${CdpBenchSweep.label(i)} | ${CdpCapacity.percent(fraction)} | ${j} | ${values
                  .mkString(" | ")} |\n"
          }
        }
        if others.nonEmpty then
          md ++= s"\n| crossover | ${others.mkString(" | ")} |\n"
          md ++= s"|---|${others.map(_ => "---:").mkString("|")}|\n"
          (jobs :+ total).foreach { j =>
            val points = others.map { s =>
              val ps = intervals.flatMap(i =>
                ratio(i, s, j).flatMap(r => cellOf(i, s).map(_.changeFraction -> r))
              )
              CdpCapacity.crossover(ps).getOrElse("n/a")
            }
            md ++= s"| ${j} | ${points.mkString(" | ")} |\n"
          }
      }
    md.result()

  end markdown

end CdpJobCells
