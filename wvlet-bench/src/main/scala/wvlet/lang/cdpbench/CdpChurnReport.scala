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
  * One stream audience in one strategy: when it was added and retired (if it was), its lifetime up
  * to its retirement or the run's last cutoff, the epochs it was built in, the epochs a backfill
  * rebuilt it in, and the segmentation time charged to it (approximate: see [[CdpChurnReport]])
  */
case class CdpRuleLifetime(
    strategy: String,
    audience: String,
    addedSec: Long,
    retiredSec: Option[Long],
    lifetimeSec: Long,
    builtEpochs: Int,
    rebuilds: Int,
    costMs: Double
)

/**
  * One sweep cell and strategy under rule churn: the cell's interval, audiences, complexity, churn
  * preset, and probe target (`off` without probes), the epochs, the stream audiences built, the
  * total `rules`, backfill, prep, and probe times, the mean cost per built stream audience, and the
  * break-even lifetime against `B` (see [[CdpChurnReport.breakEven]])
  */
case class CdpChurnCell(
    fixtureId: String,
    intervalSec: Long,
    audiences: Int,
    complexity: String,
    churn: String,
    probes: String,
    strategy: String,
    epochs: Int,
    streamAudiences: Int,
    rulesMs: Double,
    backfillMs: Double,
    prepMs: Double,
    probesMs: Double,
    costPerAudienceMs: Double,
    breakEvenSec: Option[Long]
)

/**
  * The churn report: `rule_lifetimes.tsv` per run, and `churn_cells.tsv` per sweep.
  *
  * A stream audience's cost in a strategy is approximate. Each epoch's segmentation time (the
  * audience flows of its prep, and `B`'s segment statements), less `L1`'s backfill, is split over
  * the epoch's audiences by their share of rule rows; each backfill is split evenly over the
  * audiences it rebuilt. See plans/2026-12-13-cdp-bench-agent-segment-workloads.md
  */
object CdpChurnReport:

  /** The segmentation time of epoch `e` in strategy `s`, as [[CdpSegmentScaling]] reports it */
  def segmentationMs(
      steps: Seq[CdpStepMetric],
      flows: Seq[CdpFlowMetric],
      s: String,
      e: Int
  ): Double =
    val prep       = flows.filter(f => f.strategy == s && f.step == "prep" && f.epoch == e)
    val audiences  = prep.filter(f => CdpBenchSweep.application(f.flow) == "audiences")
    val flowMs     = audiences.map(_.runMs.toDouble).sum
    val statements =
      if s == CdpStrategy.B.name then
        val exec =
          steps
            .filter(m => m.strategy == s && m.step == "prep" && m.epoch == e)
            .map(_.executeMs)
            .sum
        math.max(0.0, exec - prep.map(_.runMs.toDouble).sum)
      else
        0.0
    flowMs + statements

  /** The time of `L1`'s backfill flows in epoch `e`'s prep in strategy `s`; 0 without a backfill */
  def backfillMs(flows: Seq[CdpFlowMetric], s: String, e: Int): Double =
    val prep = flows.filter(f => f.strategy == s && f.step == "prep" && f.epoch == e)
    val from = prep.indexWhere(_.flow == "cdp_audiences_backfill_stash")
    val to   = prep.indexWhere(_.flow == "cdp_audiences_backfill_finish")
    if from >= 0 && to >= from then
      prep.slice(from, to + 1).map(_.runMs.max(0L).toDouble).sum
    else
      0.0

  /**
    * The stream audiences of a run in every strategy of `steps`, from the rules after init
    * (`initial`) and the stream's changes applied per epoch
    */
  def lifetimes(
      run: CdpRun,
      stream: Seq[CdpRuleChange],
      initial: Seq[CdpAudienceRule],
      steps: Seq[CdpStepMetric],
      flows: Seq[CdpFlowMetric]
  ): Seq[CdpRuleLifetime] =
    if stream.isEmpty || run.clock.isEmpty then
      return Nil
    val first  = run.clock.head.cutoff
    val last   = run.clock.last.cutoff
    val epochs =
      run
        .clock
        .scanLeft((0, CdpRuleEpoch(initial, Nil, Nil, Nil))) { case ((_, prev), e) =>
          e.epoch ->
            CdpRuleStream.applyChanges(
              prev.rules,
              stream.filter(c =>
                c.timeSec > e.prevCutoff && c.timeSec <= e.cutoff && c.timeSec > first
              )
            )
        }
        .tail
    val added = stream.filter(_.change == "add").groupBy(_.audience).view.mapValues(_.head.timeSec)
    val retired = stream
      .filter(_.change == "retire")
      .groupBy(_.audience)
      .view
      .mapValues(_.head.timeSec)
    val names = stream.map(_.audience).distinct
    steps
      .map(_.strategy)
      .distinct
      .flatMap { s =>
        val cost     = collection.mutable.Map.empty[String, Double].withDefaultValue(0.0)
        val built    = collection.mutable.Map.empty[String, Int].withDefaultValue(0)
        val rebuilds = collection.mutable.Map.empty[String, Int].withDefaultValue(0)
        epochs
          .filter((e, _) => steps.exists(m => m.strategy == s && m.epoch == e && m.step == "prep"))
          .foreach { (e, r) =>
            val backfill = backfillMs(flows, s, e)
            val evalMs   = math.max(0.0, segmentationMs(steps, flows, s, e) - backfill)
            val rows     = r.rules.groupBy(_.audience).view.mapValues(_.size).toMap
            val total    = rows.values.sum.max(1)
            rows
              .keys
              .filter(_.startsWith(CdpRuleStream.prefix))
              .foreach { a =>
                cost(a) += evalMs * rows(a) / total
                built(a) += 1
              }
            // Only a strategy with a backfill rebuilds the audiences a change touches
            if backfill > 0 then
              r.rebuilt
                .foreach { a =>
                  cost(a) += backfill / r.rebuilt.size
                  rebuilds(a) += 1
                }
          }
        names.map { a =>
          val from = added.getOrElse(a, first)
          val to   = retired.get(a).filter(_ <= last)
          CdpRuleLifetime(s, a, from, to, to.getOrElse(last) - from, built(a), rebuilds(a), cost(a))
        }
      }

  end lifetimes

  /**
    * The break-even lifetime of a strategy against `B`: the shortest lifetime from which every
    * built stream audience living at least that long costs less in the strategy than in `B`; none
    * when the longest-lived one doesn't
    */
  def breakEven(strategy: Seq[CdpRuleLifetime], b: Seq[CdpRuleLifetime]): Option[Long] =
    val bCost = b.filter(_.builtEpochs > 0).map(l => l.audience -> l.costMs).toMap
    strategy
      .filter(l => l.builtEpochs > 0 && bCost.contains(l.audience))
      .groupBy(_.lifetimeSec)
      .toSeq
      .sortBy(-_._1)
      .takeWhile((_, ls) => ls.forall(l => l.costMs < bCost(l.audience)))
      .lastOption
      .map(_._1)

  /** The rows of one sweep cell, one per strategy */
  def cells(fixtureId: String, cell: CdpSweepCell): Seq[CdpChurnCell] =
    val run   = cell.run
    val lives = lifetimes(run, cell.ruleStream, cell.initialRules, cell.steps, cell.flows)
    val b     = lives.filter(_.strategy == CdpStrategy.B.name)
    cell
      .steps
      .map(_.strategy)
      .distinct
      .map { s =>
        def stepMs(name: String): Double =
          cell
            .steps
            .filter(m => m.strategy == s && m.step == name)
            .map(m => m.compileMs + m.executeMs)
            .sum
        val mine   = lives.filter(l => l.strategy == s && l.builtEpochs > 0)
        val epochs = run.clock.map(_.epoch)
        CdpChurnCell(
          fixtureId,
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
          epochs.size,
          mine.size,
          stepMs("rules"),
          epochs.map(backfillMs(cell.flows, s, _)).sum,
          stepMs("prep"),
          cell.probes.filter(_.strategy == s).map(p => p.compileMs + p.executeMs).sum,
          if mine.isEmpty then
            0.0
          else
            mine.map(_.costMs).sum / mine.size
          ,
          if s == CdpStrategy.B.name || b.isEmpty then
            None
          else
            breakEven(lives.filter(_.strategy == s), b)
        )
      }

  end cells

  private val lifetimeColumns = Seq(
    "strategy",
    "audience",
    "added_sec",
    "retired_sec",
    "lifetime_sec",
    "built_epochs",
    "rebuilds",
    "approx_cost_ms"
  )

  /** Write `rule_lifetimes.tsv` to `path` */
  def writeLifetimes(path: Path, rows: Seq[CdpRuleLifetime]): Unit = Files.writeString(
    path,
    (
      lifetimeColumns.mkString("\t") +:
        rows.map(l =>
          f"${l.strategy}\t${l.audience}\t${l.addedSec}\t${l.retiredSec.fold("")(_.toString)}\t${l
              .lifetimeSec}\t${l.builtEpochs}\t${l.rebuilds}\t${l.costMs}%.1f"
        )
    ).mkString("", "\n", "\n")
  )

  private val cellColumns = Seq(
    "fixture_id",
    "interval_sec",
    "audiences",
    "complexity",
    "churn",
    "probes",
    "strategy",
    "epochs",
    "stream_audiences",
    "rules_ms",
    "backfill_ms",
    "prep_ms",
    "probes_ms",
    "approx_cost_per_audience_ms",
    "break_even_sec"
  )

  /** Write `churn_cells.tsv` to `dir`; returns its path */
  def write(dir: Path, rows: Seq[CdpChurnCell]): Path =
    Files.createDirectories(dir)
    val p = dir.resolve("churn_cells.tsv")
    Files.writeString(
      p,
      (
        cellColumns.mkString("\t") +:
          rows.map(r =>
            Seq(
              r.fixtureId,
              r.intervalSec,
              r.audiences,
              r.complexity,
              r.churn,
              r.probes,
              r.strategy,
              r.epochs,
              r.streamAudiences,
              f"${r.rulesMs}%.1f",
              f"${r.backfillMs}%.1f",
              f"${r.prepMs}%.1f",
              f"${r.probesMs}%.1f",
              f"${r.costPerAudienceMs}%.1f",
              r.breakEvenSec.fold("")(_.toString)
            ).mkString("\t")
          )
      ).mkString("", "\n", "\n")
    )
    Files.writeString(dir.resolve("churn.md"), markdown(rows))
    p

  end write

  /** `churn.md`: the cells as a table, and what each strategy's break-even lifetime says */
  private def markdown(rows: Seq[CdpChurnCell]): String =
    val md = StringBuilder()
    md ++= "# cdp-bench churn\n\n"
    md ++= "Per sweep cell and strategy: the stream audiences added during the run, and the ms " +
      "spent on rule changes, backfills, the whole prep, and probes. Cost per audience is " +
      "approximate (see Reading the churn report in spec/cdp-bench/REFERENCE.md). " +
      "Break-even: the shortest lifetime from which every stream audience costs less than " +
      "under B.\n\n"
    md ++=
      "| fixture | interval | audiences | complexity | churn | probes | strategy | epochs | stream " +
        "audiences | rules ms | backfill ms | prep ms | probes ms | cost per audience ms | " +
        "break-even |\n|---|---|---:|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|\n"
    rows.foreach { r =>
      md ++=
        f"| ${r.fixtureId} | ${CdpBenchSweep.label(r.intervalSec)} | ${r.audiences} | ${r
            .complexity} | ${r.churn} | ${r.probes} | ${r.strategy} | ${r.epochs} | ${r
            .streamAudiences} | ${r.rulesMs}%.0f | ${r.backfillMs}%.0f | ${r.prepMs}%.0f | ${r
            .probesMs}%.0f | ${r.costPerAudienceMs}%.0f | ${r
            .breakEvenSec
            .fold("")(CdpBenchSweep.label)} |\n"
    }
    val withB = rows
      .filter(r => r.streamAudiences > 0 && r.strategy != CdpStrategy.baseline.name)
      .filter(r =>
        rows.exists(b =>
          b.strategy == CdpStrategy.baseline.name && b.streamAudiences > 0 &&
            b.fixtureId == r.fixtureId && b.intervalSec == r.intervalSec &&
            b.audiences == r.audiences && b.complexity == r.complexity && b.churn == r.churn &&
            b.probes == r.probes
        )
      )
    if withB.nonEmpty then
      md ++= "\n## Break-even\n\n"
      withB.foreach { r =>
        val cell =
          s"${r.strategy} at ${CdpBenchSweep.label(r.intervalSec)}, ${r.churn} churn, probes ${r
              .probes}"
        val verdict =
          r.breakEvenSec
            .fold("no lifetime pays off; B costs less for the longest-lived audiences")(sec =>
              s"audiences that live ${CdpBenchSweep.label(sec)} or longer cost less than under B"
            )
        md ++= s"- ${cell}: ${verdict}.\n"
      }
    md.result()

  end markdown

  /** The rows of a `churn_cells.tsv`; none when it doesn't exist */
  def read(path: Path): Seq[CdpChurnCell] =
    if !Files.exists(path) then
      return Nil
    val lines = Files.readAllLines(path).asScala.toSeq.filter(_.nonEmpty)
    require(
      lines.headOption.contains(cellColumns.mkString("\t")),
      s"${path} isn't a churn_cells.tsv of this version"
    )
    lines
      .tail
      .map { l =>
        val c = l.split("\t", -1)
        CdpChurnCell(
          c(0),
          c(1).toLong,
          c(2).toInt,
          c(3),
          c(4),
          c(5),
          c(6),
          c(7).toInt,
          c(8).toInt,
          c(9).toDouble,
          c(10).toDouble,
          c(11).toDouble,
          c(12).toDouble,
          c(13).toDouble,
          Option(c(14)).filter(_.nonEmpty).map(_.toLong)
        )
      }

  end read

end CdpChurnReport
