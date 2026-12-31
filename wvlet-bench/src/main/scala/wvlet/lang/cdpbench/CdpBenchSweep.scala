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
import java.nio.file.Paths
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

/**
  * The measurements of one cell of a sweep: an interval, number of audiences, complexity, rule
  * churn, and probes
  */
case class CdpSweepCell(
    run: CdpRun,
    wallSec: Double,
    steps: Seq[CdpStepMetric],
    flows: Seq[CdpFlowMetric],
    states: Seq[CdpStateMetric],
    segmentCosts: Seq[CdpSegmentCost] = Nil,
    ruleStream: Seq[CdpRuleChange] = Nil,
    initialRules: Seq[CdpAudienceRule] = Nil,
    probes: Seq[CdpProbeRow] = Nil,
    progress: CdpCellProgress = CdpCellProgress()
):
  /** The epochs a restarted process began with (see [[CdpStepMetric.afterRestart]]) */
  def restartEpochs: Seq[Int] = CdpBenchSweep.restartEpochs(steps)

  /** The epochs of the steady medians: see [[CdpBenchSweep.steadyEpochs]] */
  def steadyEpochs: Seq[Int] = CdpBenchSweep.steadyEpochs(2 to run.epochs, restartEpochs)

  /** The [[steadyEpochs]], or epoch 1 when it is the only one */
  def timedEpochs: Seq[Int] =
    if run.epochs > 1 then
      steadyEpochs
    else
      Seq(1)

/**
  * What [[CdpBenchSweep.run]] left: the path of its report, and whether every cell is finished or
  * the budget ended first
  */
case class CdpSweepResult(path: Path, finished: Boolean)

/**
  * Options of an interval sweep: the intervals (seconds), horizons per interval over
  * [[CdpBenchSweep.defaultHorizonSec]], the strategies (the reference `L0` always runs; `B` only
  * when named), the numbers of audiences and the complexities of curated ones (crossed with the
  * intervals), whether `B` probes each segment's count query, a retention of that many versions and
  * no days (so automatic expiry runs during the sweep), whether to keep each cell's databases, the
  * rule churn presets (crossed with the other axes), or a rule-change stream to replay in every
  * cell, whether probes run (both values crossed when given), and where. A sweep with a `name`
  * stores its progress, so a later run with the same name continues it, and stops when `budgetSec`
  * seconds are over
  */
case class CdpSweepOptions(
    intervals: Seq[Long] = CdpBenchSweep.defaultIntervals,
    horizons: Map[Long, Long] = Map.empty,
    strategies: Seq[CdpStrategy] = CdpStrategy.all,
    audiences: Seq[Int] = Seq(CdpAudienceRules.baseCount),
    segmentComplexities: Seq[CdpSegmentComplexity] = Seq(CdpSegmentComplexity.simple),
    segmentProbe: Boolean = false,
    retentionVersions: Option[Int] = None,
    keep: Boolean = false,
    ruleChurns: Seq[CdpRuleChurn] = Seq(CdpRuleChurn.none),
    ruleStream: Option[Seq[CdpRuleChange]] = None,
    probes: Seq[Boolean] = Seq(false),
    probeTarget: String = "main",
    name: Option[String] = None,
    budgetSec: Option[Double] = None
)

/**
  * Runs every strategy over one generated dataset at several batch intervals. Every strategy is
  * checked against the reference after every epoch, and a disagreement fails the run.
  *
  * Each interval writes the run's TSV files to `target/cdp-bench/<sweep>/<interval>/`, and the
  * sweep writes `summary.md` and `sweep.tsv` to `target/cdp-bench/<sweep>/` after every interval.
  * With several numbers of audiences or complexities, each cell writes to
  * `<interval>/a<audiences>-<complexity>/`, and the sweep writes the segment scaling report
  * ([[CdpSegmentScaling]]) instead of the interval summary. [[CdpBenchSweep.report]] merges the
  * `sweep.tsv` of finished sweeps (other scales or arrival rates) into
  * `target/cdp-bench/report-<time>/`.
  */
object CdpBenchSweep:
  /** Sweep the intervals of `opts` over the dataset in `dataDir`, generated from `params` */
  def run(
      params: CdpGenParams,
      dataDir: Path,
      opts: CdpSweepOptions,
      log: String => Unit
  ): CdpSweepResult =
    require(
      opts.name.isDefined || opts.budgetSec.isEmpty,
      "a sweep with a time budget needs a --name to continue it by"
    )
    require(
      opts.name.forall(_.matches("[A-Za-z0-9][A-Za-z0-9._-]*")),
      s"--name takes letters, digits, '.', '_', and '-', not ${opts.name.getOrElse("")}"
    )
    val budget   = CdpSweepBudget.startingNow(opts.budgetSec)
    val horizons = defaultHorizonSec ++ opts.horizons
    val sweepId  = opts
      .name
      .getOrElse(
        s"sweep-${params.fixtureId.replaceAll("[^A-Za-z0-9.-]", "_")}-${LocalDateTime
            .now()
            .format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"))}"
      )
    val cells = Seq.newBuilder[CdpSweepCell]
    var path  = Paths.get("target", "cdp-bench", sweepId)
    val grid  =
      for
        interval <- opts.intervals.sortBy(-_)
        n        <- opts.audiences
        c        <- opts.segmentComplexities
        r        <- opts.ruleChurns
        p        <- opts.probes
      yield (interval, n, c, r, p)
    val several = grid.map(_.tail).distinct.size > 1
    val segment = opts.audiences.size > 1 || opts.segmentComplexities.size > 1
    // With churn or probe axes, only churn cells are reported: the other reports key cells by
    // interval, audiences, and complexity
    val churnAxes = opts.ruleChurns.size > 1 || opts.probes.size > 1
    // A churn report when any cell has a rule stream or probes
    val churn =
      opts.ruleStream.nonEmpty || opts.ruleChurns.exists(!_.isNone) || opts.probes.contains(true)
    var prior    = CdpCellProgress()
    val finished = grid.forall { (interval, n, c, r, p) =>
      val horizon = horizons.getOrElse(interval, 7 * 86400L)
      val axes    = Seq(
        Some(s"a${n}-${c.name}"),
        Option.when(opts.ruleChurns.size > 1)(r.name),
        Option.when(opts.probes.size > 1)(
          if p then
            "probes"
          else
            "noprobes"
        )
      ).flatten.mkString("-")
      val name =
        if several then
          s"${label(interval)}/${axes}"
        else
          label(interval)
      val ran = runCell(
        sweepId,
        name,
        dataDir,
        interval,
        horizon,
        n,
        c,
        r,
        p,
        opts,
        budget,
        prior,
        log
      )
      ran.foreach { cell =>
        cells += cell
        prior = cell.progress
        CdpJobCells.write(
          Paths.get("target", "cdp-bench", sweepId),
          cells.result().flatMap(CdpJobCells.rows(params, _))
        )
        val churnPath =
          Option.when(churn)(
            CdpChurnReport.write(
              Paths.get("target", "cdp-bench", sweepId),
              cells.result().flatMap(CdpChurnReport.cells(params.fixtureId, _))
            )
          )
        path =
          if churnAxes then
            churnPath.get
          else if segment then
            CdpSegmentScaling.write(
              Paths.get("target", "cdp-bench", sweepId),
              cells.result().flatMap(CdpSegmentScaling.rows(params.fixtureId, _))
            )
          else
            writeSummary(sweepId, params, opts.strategies, cells.result())
        val report =
          if churnAxes then
            path.resolveSibling("churn.md")
          else if segment then
            path.resolveSibling("segment_scaling.md")
          else
            path
        log(f"${name}: ${cell.run.epochs} epochs in ${cell.wallSec}%.0f s; ${report}")
      }
      ran.isDefined
    }
    CdpSweepResult(path, finished)

  end run

  /**
    * Merge the `sweep.tsv` and `job_cells.tsv` of sweeps into one report, their `segment_cells.tsv`
    * into `segment_scaling.tsv` next to it, and their `churn_cells.tsv` into one; returns the
    * report's path
    */
  def report(dirs: Seq[String], log: String => Unit): Path =
    // A sweep writes only some of these files
    val files = Seq("sweep.tsv", "segment_cells.tsv", "churn_cells.tsv", CdpJobCells.fileName)
    dirs
      .filterNot(d => files.exists(f => Files.exists(Paths.get(d, f))))
      .foreach(d =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"${d} has no results of a finished sweep")
      )
    val rows = dirs
      .map(d => Paths.get(d, "sweep.tsv"))
      .filter(Files.exists(_))
      .map(CdpSweepRow.read)
    // Before the applications covered every flow, `recovery` was one of its own
    if rows.flatten.exists(_.application == "recovery") then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          "A sweep.tsv of an earlier version, whose applications leave out some flows: run the sweep again"
        )
    val segments = dirs.flatMap(d => CdpSegmentScaling.read(Paths.get(d, "segment_cells.tsv")))
    val churn    = dirs.flatMap(d => CdpChurnReport.read(Paths.get(d, "churn_cells.tsv")))
    val jobs     = dirs.map(d => CdpJobCells.read(Paths.get(d, CdpJobCells.fileName)))
    val path     = writeReport(rows, jobs)
    if segments.nonEmpty then
      log(s"cdp-bench segment scaling: ${CdpSegmentScaling.write(path.getParent, segments)}")
    if churn.nonEmpty then
      log(s"cdp-bench churn cells: ${CdpChurnReport.write(path.getParent, churn)}")
    log(
      s"cdp-bench report of ${(rows.flatten.map(_.fixtureId) ++ jobs.flatten.map(_.fixtureId))
          .distinct
          .mkString(", ")}: ${path}"
    )
    path

  end report

  /**
    * The strategies named in `names`, with the reference first; `L2-auto` and `B` run only when
    * named
    */
  def strategiesNamed(names: Seq[String]): Seq[CdpStrategy] =
    val known = CdpStrategy.selectable
    names
      .filterNot(n => known.exists(_.name == n))
      .foreach(n =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Unknown strategy ${n}: use ${known.map(_.name).mkString(", ")}")
      )
    known.filter(s => s == CdpStrategy.reference || names.contains(s.name))

  /**
    * One interval: every strategy over the horizon, checked against the reference every epoch. None
    * when the budget ended first
    */
  private def runCell(
      sweepId: String,
      name: String,
      dataDir: Path,
      interval: Long,
      horizon: Long,
      audiences: Int,
      complexity: CdpSegmentComplexity,
      churn: CdpRuleChurn,
      probes: Boolean,
      opts: CdpSweepOptions,
      budget: CdpSweepBudget,
      prior: CdpCellProgress,
      log: String => Unit
  ): Option[CdpSweepCell] =
    val strategies = opts.strategies
    val base       = CdpBenchArm.generatedRun(
      dataDir,
      intervalSec = interval,
      windowSec = WindowSec,
      waitSec = math.max(3600L, interval),
      capSec = Some(CapSec)
    )
    val sized = base
      .withEpochs(math.min(base.epochs.toLong, horizon / interval).toInt)
      .withAudiences(audiences)
      .withSegmentComplexity(complexity)
      .withSegmentProbe(opts.segmentProbe)
      .withRuleChurn(churn)
      .withProbes(probes)
      .withProbeTarget(opts.probeTarget)
    val streamed = opts.ruleStream.fold(sized)(sized.withRuleStream)
    val run      = opts.retentionVersions.fold(streamed)(n => streamed.withRetentionVersions(n))
    require(
      run.epochs > 0,
      s"horizon ${label(horizon)} is shorter than interval ${label(interval)}"
    )
    CdpSweepCellRun.run(
      s"${sweepId}/${name}",
      run,
      strategies,
      opts.keep,
      resumable = opts.name.isDefined,
      budget,
      prior,
      log
    )

  end runCell

  /** 7d and 2d batch most of the horizon at once, for large change-set fractions */
  val defaultIntervals: Seq[Long] = Seq(7 * 86400L, 2 * 86400L, 86400L, 3600L, 1800L, 300L, 60L)

  /** The horizon of each interval: the dataset's week down to 30 minutes, then shorter */
  val defaultHorizonSec: Map[Long, Long] = Map(
    7 * 86400L -> 7 * 86400L,
    2 * 86400L -> 6 * 86400L,
    86400L     -> 7 * 86400L,
    3600L      -> 7 * 86400L,
    1800L      -> 7 * 86400L,
    300L       -> 86400L,
    60L        -> 6 * 3600L
  )

  /** The cart window and frequency cap at every interval; the wait is max(1h, interval) */
  val WindowSec: Long = 86400L
  val CapSec: Long    = 86400L

  /** The CI dataset of [[CdpGenTest]] */
  // A denser stream than the history, and enough deletion requests that 100 people get a few
  val ciParams: CdpGenParams = CdpGenParams(scaleFactor = 0.0001)
    .withStreamEventsPerDay(300)
    .withDeletionRate(0.05)

  private val Duration = """(\d{1,9})([smhd]?)""".r

  /** Seconds of `30m`, `1h`, `1d`, `90s`, or a plain number of seconds, above zero */
  def durationSec(s: String): Long =
    val sec =
      s match
        case Duration(n, unit) =>
          n.toLong * Map("m" -> 60L, "h" -> 3600L, "d" -> 86400L).getOrElse(unit, 1L)
        case _ =>
          0L
    if sec == 0 then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Not a duration above zero, such as 30m, 1h, or 1d: '${s}'")
    sec

  def label(sec: Long): String =
    if sec % 86400 == 0 then
      s"${sec / 86400 * 24}h"
    else if sec % 3600 == 0 then
      s"${sec / 3600}h"
    else if sec % 60 == 0 then
      s"${sec / 60}m"
    else
      s"${sec}s"

  /** `1m=6h,5m=1d` as interval -> horizon seconds */
  def parseHorizons(s: String): Map[Long, Long] =
    s.split(",")
      .map(_.trim)
      .filter(_.nonEmpty)
      .map { kv =>
        kv.split("=", 2) match
          case Array(k, v) =>
            durationSec(k.trim) -> durationSec(v.trim)
          case _ =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"Not an interval and its horizon, such as 1m=6h: '${kv}'")
      }
      .toMap

  // The flows that keep the reference data the audience rules read
  private val catalogFlows = Seq("cdp_product_catalog", "cdp_campaign_catalog", "cdp_order_lines")

  /**
    * The application a flow belongs to: one of [[applications]] for every flow of the prep and the
    * journeys, except `progress`
    */
  def application(flow: String): String =
    flow match
      case f if f.startsWith("cdp_events") || f == CdpStrategy.erasure.name =>
        "events"
      case f if f.startsWith("cdp_identity") || f.startsWith("cdp_unify") =>
        "identity"
      case f if f.startsWith("cdp_profile") || f.startsWith("cdp_activities") =>
        "profiles"
      case f if f.startsWith("cdp_attribute") =>
        "attributes"
      case f if f.startsWith("cdp_window") =>
        "window"
      case f if f.startsWith("cdp_audience") || f == CdpStrategy.segments.name =>
        "audiences"
      case f if catalogFlows.exists(f.startsWith) =>
        "audiences"
      case f if f.startsWith("cdp_journey") || f == "cdp_recovery" =>
        "journey"
      case "cdp_auto_publish" =>
        "events"
      case f if f.startsWith("cdp_auto_") =>
        CdpAutoModels.applicationOf(f)
      case f =>
        f.stripPrefix("cdp_")

  /**
    * Whether a flow or model counts as segmentation: those of the audiences, without the flows that
    * keep the reference data. The models of `L2-auto` read that data in one graph, so all count
    */
  def isSegmentation(flow: String): Boolean =
    application(flow) == "audiences" && !catalogFlows.exists(flow.startsWith)

  /**
    * Applications in report order; `stats` includes the lazy strategy's reads. `journey` is every
    * journey, since one flow, the tick, runs them all in some strategies
    */
  val applications: Seq[String] = Seq(
    "events",
    "identity",
    "profiles",
    "attributes",
    "window",
    "audiences",
    "journey",
    "stats"
  )

  /** The Flows that compute an application in a strategy, joined by `+` */
  def flowOf(s: CdpStrategy, app: String): String =
    def names(calls: Seq[CdpFlowCall]): String =
      (
        if s.models then
          s"${app} models" +: calls
        else
          calls
      ).mkString("+")
    app match
      case "events" =>
        names(s.events)
      case "identity" =>
        names(s.identity)
      case "profiles" =>
        names(s.profiles)
      case "attributes" =>
        names(s.attributes)
      case "window" =>
        names(s.window)
      case "audiences" =>
        names(s.audiences)
      case "journey" if s.journeyTick || s.journeyScoped =>
        "cdp_journey_tick"
      case "stats" if s.lazyStats =>
        "lazy"
      case other =>
        other

  /** Step totals in report order: `epoch` is prep + journey + statistics + lazy stats reads */
  val stepTotals: Seq[String] = Seq("prep step", "journey step", "statistics step", "epoch")

  def median(xs: Seq[Double]): Option[Double] =
    if xs.isEmpty then
      None
    else
      val s = xs.sorted
      Some(
        if s.size % 2 == 1 then
          s(s.size / 2)
        else
          (s(s.size / 2 - 1) + s(s.size / 2)) / 2
      )

  /** The epochs of `steps` that a restarted process began with */
  def restartEpochs(steps: Seq[CdpStepMetric]): Seq[Int] =
    steps.filter(_.afterRestart).map(_.epoch).distinct

  /**
    * The epochs to take a steady time from: `epochs` without those a restarted process began with,
    * whose times include JIT compilation, or all of them when no other is left. The same for every
    * strategy, so their medians are over the same batches
    */
  def steadyEpochs(epochs: Seq[Int], restarted: Seq[Int]): Seq[Int] =
    val warm = epochs.diff(restarted)
    if warm.isEmpty then
      epochs
    else
      warm

  /**
    * Cost of one strategy and application (or step total) in one cell: the init cost, epoch 1, the
    * median of the steady epochs ([[steadyEpochs]]), the mean cost per hour of stream, and the
    * steady epochs' costs
    */
  case class Cost(
      initMs: Double,
      firstMs: Double,
      steadyMs: Option[Double],
      perHourMs: Double,
      steadyEpochMs: IndexedSeq[Double]
  )

  /** Milliseconds per epoch (index 0 = init) of each application and step total */
  def costs(cell: CdpSweepCell, strategy: String): Map[String, Cost] =
    val n                              = cell.run.epochs
    val steady                         = cell.steadyEpochs
    def series(f: Int => Double): Cost =
      val epochs = (1 to n).map(f)
      Cost(
        f(0),
        epochs.headOption.getOrElse(0),
        median(steady.map(f)),
        epochs.sum / (n * cell.run.intervalSec / 3600.0),
        steady.map(f).toIndexedSeq
      )
    val flowMs =
      cell
        .flows
        .filter(_.strategy == strategy)
        .groupBy(f => (application(f.flow), f.epoch))
        .view
        .mapValues(_.map(_.runMs.toDouble).sum)
        .toMap
    val stepMs =
      cell
        .steps
        .filter(_.strategy == strategy)
        .groupBy(s => (s.step, s.epoch))
        .view
        .mapValues(
          _.map(s =>
              // A lazy stats read is compared with eager cdp_stats flow times, which exclude compile
              if s.step == "stats" then
                s.executeMs
              else
                s.compileMs + s.executeMs
            )
            .sum
        )
        .toMap
    def step(name: String, e: Int): Double = stepMs.getOrElse((name, e), 0.0)
    val apps                               = applications.map { app =>
      app ->
        series(e =>
          flowMs.getOrElse((app, e), 0.0) + (
            if app == "stats" then
              step("stats", e)
            else
              0.0
          )
        )
    }
    val totals = Seq(
      "prep step" ->
        series(e =>
          if e == 0 then
            step("init", 0)
          else
            step("prep", e)
        ),
      "journey step"    -> series(e => step("journey", e)),
      "statistics step" -> series(e => step("statistics", e)),
      "epoch"           ->
        series(e =>
          if e == 0 then
            step("init", 0)
          else
            step("rules", e) + step("prep", e) + step("journey", e) + step("statistics", e) +
              step("stats", e)
        )
    )
    (apps ++ totals).toMap

  end costs

  private def fmt(v: Double): String =
    if v >= 100 then
      f"${v}%.0f"
    else
      f"${v}%.1f"

  private def fmtOpt(v: Option[Double]): String = v.map(fmt).getOrElse("n/a")

  /**
    * Write `summary.md` (tables per interval and strategy, ratios to the reference, and the
    * crossover interval per application) and `sweep.tsv` for the cells run so far
    */
  def writeSummary(
      sweepId: String,
      params: CdpGenParams,
      strategies: Seq[CdpStrategy],
      cells: Seq[CdpSweepCell]
  ): Path =
    val fixtureId = params.fixtureId
    val dir       = Paths.get("target", "cdp-bench", sweepId)
    Files.createDirectories(dir)
    val ref     = CdpStrategy.reference.name
    val ordered = cells.sortBy(_.run.intervalSec)
    val cost    = ordered.map(c => c -> strategies.map(s => s.name -> costs(c, s.name)).toMap).toMap
    val md      = StringBuilder()
    md ++= s"# cdp-bench sweep: ${fixtureId}\n\n"
    md ++= s"Window ${label(WindowSec)}, cap ${label(CapSec)}, wait max(1h, interval). " +
      "Times are compile + execute ms of a step, or a flow run's wall time; steady = median of " +
      "epochs 2..n, without those a restarted process began with; per hour = mean epoch cost x epochs per stream hour.\n\n"

    md ++= "## Runs\n\n"
    md ++=
      "| interval | horizon | epochs | wall s | accepted/epoch | events at end | strategy | init ms | epoch 1 ms | steady ms | per hour ms | db MB | versions |\n"
    md ++= "|---|---|---|---|---|---|---|---|---|---|---|---|---|\n"
    ordered.foreach { c =>
      val refStates = c.states.filter(_.strategy == ref)
      val accepted  =
        if refStates.isEmpty then
          0.0
        else
          refStates.map(_.accepted).sum.toDouble / refStates.size
      val events = refStates.lastOption.map(_.events).getOrElse(0L)
      strategies.foreach { s =>
        val e    = cost(c)(s.name)("epoch")
        val last = c.states.filter(_.strategy == s.name).lastOption
        md ++=
          s"| ${label(c.run.intervalSec)} | ${label(c.run.intervalSec * c.run.epochs)} | ${c
              .run
              .epochs} | ${f"${c.wallSec}%.0f"} | ${fmt(accepted)} | ${events} | ${s.name} | ${fmt(
              e.initMs
            )} | ${fmt(e.firstMs)} | ${fmtOpt(e.steadyMs)} | ${fmt(e.perHourMs)} | ${last
              .map(m => f"${(m.dbBytes + m.warehouseBytes) / 1e6}%.1f")
              .getOrElse("n/a")} | ${last.map(_.dbVersion.toString).getOrElse("n/a")} |\n"
      }
    }

    ordered
      .filter(_.restartEpochs.nonEmpty)
      .foreach { c =>
        md ++=
          s"\n${label(c.run.intervalSec)}: restarted processes began with epochs ${c
              .restartEpochs
              .sorted
              .mkString(", ")}; the steady medians ${
              if c.steadyEpochs.exists(c.restartEpochs.contains) then
                "include them, because no other epoch is left, so they contain JIT compilation"
              else
                s"are over epochs ${c.steadyEpochs.mkString(", ")}"
            }.\n"
      }

    val columns = applications ++ stepTotals
    md ++= "\n## Steady ms per epoch by application\n\n"
    md ++= s"| interval | strategy | ${columns.mkString(" | ")} |\n"
    md ++= s"|---|---|${columns.map(_ => "---").mkString("|")}|\n"
    ordered.foreach { c =>
      strategies.foreach { s =>
        md ++=
          s"| ${label(c.run.intervalSec)} | ${s.name} | ${columns
              .map(a => fmtOpt(cost(c)(s.name)(a).steadyMs))
              .mkString(" | ")} |\n"
      }
    }

    md ++= "\n## Ratio to L0 (steady), and the crossover interval\n\n"
    md ++=
      "Crossover: the shortest interval where the strategy's steady epoch is no faster than L0's; " +
        "`none` when it is faster at every interval run; `same flow` when the strategy runs the " +
        "reference's Flow for that application, so its ratio only shows the effect of its state's " +
        "layout.\n\n"
    val incremental = strategies.filterNot(_.name == ref)
    md ++= s"| strategy | interval | ${columns.mkString(" | ")} | geo mean |\n"
    md ++= s"|---|---|${columns.map(_ => "---").mkString("|")}|---|\n"
    def ratio(c: CdpSweepCell, s: String, a: String): Option[Double] =
      for
        x <- cost(c)(s)(a).steadyMs
        y <- cost(c)(ref)(a).steadyMs
        if y > 0
      yield x / y
    incremental.foreach { s =>
      ordered.foreach { c =>
        val own = applications.filter(a => flowOf(s, a) != flowOf(CdpStrategy.reference, a))
        md ++=
          s"| ${s.name} | ${label(c.run.intervalSec)} | ${columns
              .map(a => ratio(c, s.name, a).map(r => f"${r}%.2f").getOrElse("n/a"))
              .mkString(" | ")} | ${CdpCapacity
              .geometricMean(own.flatMap(a => ratio(c, s.name, a)))
              .map(r => f"${r}%.2f")
              .getOrElse("n/a")} |\n"
      }
      md ++=
        s"| ${s.name} | **crossover** | ${columns
            .map { a =>
              val rs = ordered.flatMap(c => ratio(c, s.name, a).map(c.run.intervalSec -> _))
              if !stepTotals.contains(a) && flowOf(s, a) == flowOf(CdpStrategy.reference, a) then
                "same flow"
              else if rs.isEmpty then
                "n/a"
              else
                rs.find(_._2 >= 1.0).map(r => label(r._1)).getOrElse("none")
            }
            .mkString(" | ")} |\n"
    }
    md ++=
      "\nGeo mean: the geometric mean of the steady ratios over the applications whose Flow differs " +
        "from L0's; read it with the columns, never alone.\n"
    val sweepRows = rows(params, strategies, ordered)
    md ++= capacityMarkdown(Seq(sweepRows), withRatios = false)
    md ++= CdpJobCells.markdown(Seq(ordered.flatMap(CdpJobCells.rows(params, _))))
    Files.writeString(dir.resolve("summary.md"), md.result())
    Files.writeString(
      dir.resolve("sweep.tsv"),
      (CdpSweepRow.header +: sweepRows.map(_.toTsv)).mkString("", "\n", "\n")
    )
    dir.resolve("summary.md")

  end writeSummary

  /**
    * The change-set fraction of a cell: the median over its steady epochs of the epoch's accepted
    * events over the events in state (of all epochs when there is no steady one)
    */
  def changeFraction(cell: CdpSweepCell): Double =
    val states = cell.states.filter(m => m.strategy == CdpStrategy.reference.name && m.events > 0)
    def fractions(ms: Seq[CdpStateMetric]) = ms.map(m => m.accepted.toDouble / m.events)
    median(fractions(states.filter(m => cell.steadyEpochs.contains(m.epoch))))
      .orElse(median(fractions(states)))
      .getOrElse(0.0)

  /**
    * The rows of `sweep.tsv` for the cells run so far: per strategy and application (and step
    * total), the costs, the cell's change-set fraction, and the sustainable speed-up of the steady
    * epochs (epoch 2 on; epoch 1 when it is the only one)
    */
  def rows(
      params: CdpGenParams,
      strategies: Seq[CdpStrategy],
      cells: Seq[CdpSweepCell]
  ): Seq[CdpSweepRow] = cells.flatMap { c =>
    val refStates = c.states.filter(m => m.strategy == CdpStrategy.reference.name && m.events > 0)
    val fraction  = changeFraction(c)
    val horizon   = c.run.intervalSec * c.run.epochs
    val arrivals  = refStates.map(_.arrivals).sum.toDouble / horizon
    strategies.flatMap { s =>
      val cost = costs(c, s.name)
      (applications ++ stepTotals).map { a =>
        val x      = cost(a)
        val steady =
          (
            if x.steadyEpochMs.nonEmpty then
              x.steadyEpochMs
            else
              IndexedSeq(x.firstMs)
          ).map(_ / 1000)
        CdpSweepRow(
          params.fixtureId,
          params.scaleFactor,
          params.eventsPerDay,
          c.run.intervalSec,
          horizon,
          c.run.epochs,
          s.name,
          a,
          x.initMs,
          x.firstMs,
          x.steadyMs,
          x.perHourMs,
          fraction,
          CdpCapacity.speedup(steady, c.run.intervalSec.toDouble),
          arrivals
        )
      }
    }
  }

  private def scaleLabel(r: CdpSweepRow): String =
    s"sf${java.math.BigDecimal.valueOf(r.scaleFactor).stripTrailingZeros.toPlainString}, ${r
        .eventsPerDay} events/day"

  private def fmtK(k: Option[Double]): String =
    k match
      case Some(v) if v >= 1e5 =>
        f"${v}%.2g"
      case Some(v) if v >= 100 =>
        f"${v}%.0f"
      case Some(v) if v >= 10 =>
        f"${v}%.1f"
      case Some(v) =>
        f"${v}%.2f"
      case None =>
        "n/a"

  /**
    * Markdown of the sustainable rate per scale, interval, and strategy, the crossover change-set
    * fraction per scale, application, and incremental strategy, and (with `withRatios`) the steady
    * ratios to the reference with their geometric mean
    */
  def capacityMarkdown(sweeps: Seq[Seq[CdpSweepRow]], withRatios: Boolean): String =
    val ref    = CdpStrategy.reference.name
    val rows   = sweeps.flatten
    val md     = StringBuilder()
    val scales = rows
      .map(r => (r.scaleFactor, r.eventsPerDay, r.fixtureId))
      .distinct
      .sorted
      .map(_._3)
    def key(r: CdpSweepRow) = (r.fixtureId, r.intervalSec, r.strategy, r.application)
    // The last sweep that measured a strategy in a cell counts, against the reference of its own run
    val byKey       = rows.map(r => key(r) -> r).toMap
    val referenceOf =
      sweeps
        .flatMap { sweep =>
          val own = sweep.map(r => key(r) -> r).toMap
          sweep.map(r => key(r) -> own.get(key(r).copy(_3 = ref)))
        }
        .toMap
    val names                         = rows.map(_.strategy).distinct
    def cellsOf(f: String): Seq[Long] =
      rows.filter(_.fixtureId == f).map(_.intervalSec).distinct.sorted
    def sample(f: String): CdpSweepRow          = rows.find(_.fixtureId == f).get
    def typical(r: CdpSweepRow): Option[Double] = r
      .steadyMs
      .orElse(Option.when(r.epochs == 1)(r.firstMs))
    def ratio(f: String, i: Long, s: String, a: String): Option[Double] =
      for
        x <- byKey.get((f, i, s, a)).flatMap(typical)
        y <- referenceOf((f, i, s, a)).flatMap(typical)
        if y > 0
      yield x / y
    def sameFlow(s: String, a: String): Boolean =
      !stepTotals.contains(a) &&
        CdpStrategy
          .selectable
          .find(_.name == s)
          .exists(st => flowOf(st, a) == flowOf(CdpStrategy.reference, a))

    md ++= "\n## Sustainable rate\n\n"
    md ++=
      "k*: the largest speed-up of the recorded stream at which the steady epochs take at most the " +
        "interval at p95 and the last epoch waits less than one, from the measured epoch costs " +
        "on the replay clock (the batches stay the same, only arrivals come faster). Min interval " +
        "(interval / k*), max epochs/h, and max arrivals/s are the rates at k*; sustained means " +
        "k* >= 1. Bottleneck: the application with the lowest k* of its own flows, with its min " +
        "interval.\n\n"
    md ++=
      "| scale | interval | strategy | epoch k* | min interval s | max epochs/h | max arrivals/s | sustained | bottleneck |\n"
    md ++= "|---|---|---|---|---|---|---|---|---|\n"
    scales.foreach { f =>
      cellsOf(f).foreach { i =>
        names.foreach { s =>
          byKey
            .get((f, i, s, "epoch"))
            .foreach { r =>
              val bottleneck = applications
                .flatMap(a => byKey.get((f, i, s, a)))
                .filter(x => typical(x).exists(_ > 0))
                .flatMap(x => x.kStar.map(x.application -> _))
                .minByOption(_._2)
                .map((a, k) => s"${a} (${fmtK(Some(i / k))} s)")
                .getOrElse("n/a")
              md ++=
                s"| ${scaleLabel(r)} | ${label(i)} | ${s} | ${fmtK(r.kStar)} | ${fmtK(
                    r.kStar.map(i / _)
                  )} | ${fmtK(r.maxEpochsPerHour)} | ${fmtK(r.maxArrivalsPerSec)} | ${
                    if r.kStar.exists(_ >= 1) then
                      "yes"
                    else
                      "no"
                  } | ${bottleneck} |\n"
            }
        }
      }
    }

    md ++= "\n## Crossover change-set fraction\n\n"
    md ++=
      "Change-set fraction of a cell: the median over steady epochs of the epoch's accepted events " +
        "over the events in state. Crossover: the fraction where the steady cost ratio to L0 " +
        "reaches 1 (epoch 1 for a single-epoch cell), interpolated on log fraction; `> f` when the " +
        "strategy wins at every fraction run, `<= f` when it wins at none. Applications that run " +
        "L0's Flow are left out.\n\n"
    md ++= "| scale | strategy | application | fractions run | steady ratios | crossover |\n"
    md ++= "|---|---|---|---|---|---|\n"
    scales.foreach { f =>
      names
        .filterNot(_ == ref)
        .foreach { s =>
          (applications ++ stepTotals)
            .filterNot(a => sameFlow(s, a))
            .foreach { a =>
              val points = cellsOf(f).flatMap(i =>
                for
                  r <- byKey.get((f, i, s, a))
                  x <- ratio(f, i, s, a)
                yield r.changeFraction -> x
              )
              if points.nonEmpty then
                val fs = points.map(_._1)
                val rs = points.map(_._2)
                md ++=
                  s"| ${scaleLabel(sample(f))} | ${s} | ${a} | ${CdpCapacity.percent(
                      fs.min
                    )}–${CdpCapacity.percent(fs.max)} | ${f"${rs.min}%.2f"}–${f"${rs
                        .max}%.2f"} | ${CdpCapacity.crossover(points).getOrElse("n/a")} |\n"
            }
        }
    }

    if withRatios then
      val columns = applications ++ stepTotals
      md ++= "\n## Steady ratio to L0\n\n"
      md ++=
        "Geo mean: over the applications whose Flow differs from L0's; read it with the columns, " +
          "never alone.\n\n"
      md ++= s"| scale | interval | strategy | ${columns.mkString(" | ")} | geo mean |\n"
      md ++= s"|---|---|---|${columns.map(_ => "---").mkString("|")}|---|\n"
      scales.foreach { f =>
        cellsOf(f).foreach { i =>
          names
            .filterNot(_ == ref)
            .foreach { s =>
              val own = applications.filterNot(a => sameFlow(s, a))
              md ++=
                s"| ${scaleLabel(sample(f))} | ${label(i)} | ${s} | ${columns
                    .map(a => ratio(f, i, s, a).map(r => f"${r}%.2f").getOrElse("n/a"))
                    .mkString(" | ")} | ${CdpCapacity
                    .geometricMean(own.flatMap(a => ratio(f, i, s, a)))
                    .map(r => f"${r}%.2f")
                    .getOrElse("n/a")} |\n"
            }
        }
      }
    end if
    md.result()

  end capacityMarkdown

  /**
    * Merge the rows of finished sweeps into `report.md` (application × strategy × interval × scale,
    * and the cost per job), and `report.tsv` under `target/cdp-bench/report-<time>/`
    */
  def writeReport(sweeps: Seq[Seq[CdpSweepRow]], jobs: Seq[Seq[CdpJobCell]] = Nil): Path =
    val rows = sweeps.flatten
    val dir  = Paths.get(
      "target",
      "cdp-bench",
      s"report-${LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"))}"
    )
    Files.createDirectories(dir)
    val md = StringBuilder()
    md ++= "# cdp-bench report\n\n"
    md ++= s"Window ${label(WindowSec)}, cap ${label(CapSec)}, wait max(1h, interval).\n\n"
    rows
      .groupBy(_.fixtureId)
      .toSeq
      .sortBy(_._2.head.scaleFactor)
      .foreach { (f, rs) =>
        md ++=
          s"- ${f}: intervals ${rs.map(_.intervalSec).distinct.sorted.map(label).mkString(", ")}\n"
      }
    if rows.nonEmpty then
      md ++= capacityMarkdown(sweeps, withRatios = true)
    if jobs.exists(_.nonEmpty) then
      md ++= CdpJobCells.markdown(jobs)
    Files.writeString(dir.resolve("report.md"), md.result())
    Files.writeString(
      dir.resolve("report.tsv"),
      (CdpSweepRow.header +: rows.map(_.toTsv)).mkString("", "\n", "\n")
    )
    dir.resolve("report.md")

  end writeReport

end CdpBenchSweep
