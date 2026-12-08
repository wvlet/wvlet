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
package wvlet.lang.runner.cdpbench

import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

/**
  * Runs every strategy over one generated dataset at several batch intervals when
  * `WVLET_CDP_BENCH_SWEEP` is set; does nothing otherwise. Every strategy is checked against the
  * reference after every epoch, and a disagreement fails the run.
  *
  * {{{
  * WVLET_CDP_BENCH_SWEEP=all ./sbt "runnerJVM/testOnly *CdpBenchSweep"
  * WVLET_CDP_BENCH_SWEEP=24h,1h WVLET_CDP_BENCH_SF=1 ./sbt "runnerJVM/testOnly *CdpBenchSweep"
  * }}}
  *
  *   - `WVLET_CDP_BENCH_SWEEP`: `all` (7d, 2d, 24h, 1h, 30m, 5m, 1m) or a comma list of intervals
  *   - `WVLET_CDP_BENCH_SF` and the other variables of [[CdpBenchGenerate]] name the dataset,
  *     generated when missing; without `WVLET_CDP_BENCH_SF`, the CI dataset (100 people)
  *   - `WVLET_CDP_BENCH_SWEEP_HORIZON`: horizons per interval, e.g. `1m=6h,5m=1d`, over the
  *     defaults of [[CdpBenchSweep.defaultHorizonSec]]
  *   - `WVLET_CDP_BENCH_STRATEGIES`: a comma list of strategy names (default: all but `B`). The
  *     baseline `B` runs only when named: it is timed and recorded but not checked, since its
  *     differences from the reference are its findings
  *   - `WVLET_CDP_BENCH_AUDIENCES`: the number of audiences (default 7, the base ones)
  *   - `WVLET_CDP_BENCH_RETENTION_VERSIONS`: keep that many versions and no days, so automatic
  *     expiry runs during the sweep (default: the database's 7 days)
  *   - `WVLET_CDP_BENCH_SWEEP_KEEP=1` keeps each interval's databases (deleted by default after
  *     their sizes are recorded)
  *
  * Each interval writes the run's TSV files to `target/cdp-bench/<sweep>/<interval>/`, and the
  * sweep writes `summary.md` and `sweep.tsv` to `target/cdp-bench/<sweep>/` after every interval.
  *
  * `WVLET_CDP_BENCH_SWEEP_REPORT=<sweep dir>,<sweep dir>` runs nothing: it merges the `sweep.tsv`
  * of finished sweeps (other scales or arrival rates) into `target/cdp-bench/report-<time>/`.
  */
class CdpBenchSweep extends UniTest:
  import CdpBenchSweep.*

  test("sweep batch intervals over every strategy, agreeing with the reference every epoch") {
    sys.env.get("WVLET_CDP_BENCH_SWEEP") match
      case None =>
        ignore("Set WVLET_CDP_BENCH_SWEEP=all (or e.g. 24h,1h) to run the cdp-bench interval sweep")
      case Some(spec) =>
        val intervals =
          if spec == "all" then
            defaultIntervals
          else
            spec.split(",").map(_.trim).filter(_.nonEmpty).map(durationSec).toSeq
        val horizons =
          defaultHorizonSec ++
            sys.env.get("WVLET_CDP_BENCH_SWEEP_HORIZON").map(parseHorizons).getOrElse(Map.empty)
        val strategies = sys
          .env
          .get("WVLET_CDP_BENCH_STRATEGIES")
          .map { names =>
            val wanted = names.split(",").map(_.trim).toSet
            (CdpStrategy.all :+ CdpStrategy.baseline).filter(s =>
              s == CdpStrategy.reference || wanted(s.name)
            )
          }
          .getOrElse(CdpStrategy.all)
        val params  = CdpBenchGenerate.paramsFromEnv(CdpBenchSweep.ciParams)
        val dataDir = CdpBenchGenerate.ensureDataset(params, info(_))
        val sweepId =
          s"sweep-${params.fixtureId.replaceAll("[^A-Za-z0-9.-]", "_")}-${LocalDateTime
              .now()
              .format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"))}"
        val cells = Seq.newBuilder[CdpSweepCell]
        intervals
          .sortBy(-_)
          .foreach { interval =>
            val horizon = horizons.getOrElse(interval, 7 * 86400L)
            val cell    = runCell(sweepId, dataDir, interval, horizon, strategies)
            cells += cell
            val path = writeSummary(sweepId, params, strategies, cells.result())
            info(f"${label(interval)}: ${cell.run.epochs} epochs in ${cell.wallSec}%.0f s; ${path}")
          }
  }

  test("merge finished sweeps into one report of application, strategy, interval, and scale") {
    sys.env.get("WVLET_CDP_BENCH_SWEEP_REPORT") match
      case None =>
        ignore("Set WVLET_CDP_BENCH_SWEEP_REPORT=<sweep dir>,... to merge finished sweeps")
      case Some(dirs) =>
        val rows = dirs
          .split(",")
          .map(_.trim)
          .filter(_.nonEmpty)
          .toSeq
          .flatMap(d => CdpSweepRow.read(Paths.get(d, "sweep.tsv")))
        val path = writeReport(rows)
        info(s"cdp-bench report of ${rows.map(_.fixtureId).distinct.mkString(", ")}: ${path}")
  }

  /** One interval: every strategy over the horizon, checked against the reference every epoch */
  private def runCell(
      sweepId: String,
      dataDir: Path,
      interval: Long,
      horizon: Long,
      strategies: Seq[CdpStrategy]
  ): CdpSweepCell =
    val base = CdpBenchArm.generatedRun(
      dataDir,
      intervalSec = interval,
      windowSec = WindowSec,
      waitSec = math.max(3600L, interval),
      capSec = Some(CapSec)
    )
    val sized = base
      .withEpochs(math.min(base.epochs.toLong, horizon / interval).toInt)
      .withAudiences(
        sys.env.get("WVLET_CDP_BENCH_AUDIENCES").map(_.toInt).getOrElse(CdpAudienceRules.baseCount)
      )
    val run =
      sys
        .env
        .get("WVLET_CDP_BENCH_RETENTION_VERSIONS")
        .fold(sized)(n => sized.withRetentionVersions(n.toInt))
    require(
      run.epochs > 0,
      s"horizon ${label(horizon)} is shorter than interval ${label(interval)}"
    )
    val runId = s"${sweepId}/${label(interval)}"
    val arms  = strategies.map(s => CdpBenchArm(s, CdpBenchArm.newDbPath(runId, s.name), run))
    val ref   = arms.head
    val t0    = System.nanoTime()
    var ok    = false
    try
      arms.foreach(_.init())
      run
        .clock
        .foreach { e =>
          arms.foreach { a =>
            a.offer(e)
            a.prep(e)
            a.journey(e)
          }
          CdpBenchTest.assertAgreeByFingerprint(
            ref,
            arms.tail.filterNot(_.strategy == CdpStrategy.baseline),
            e
          )
          arms.foreach(_.recordState(e))
          if e.epoch % 50 == 0 then
            info(s"${label(interval)}: epoch ${e.epoch} of ${run.epochs}")
        }
      val wallSec = (System.nanoTime() - t0) / 1e9
      CdpBenchArm.writeMetrics(
        runId,
        run,
        strategies,
        arms.flatMap(_.metrics),
        flows = arms.flatMap(_.flowMetrics),
        states = arms.flatMap(_.stateMetrics),
        freshness = arms.flatMap(_.freshness),
        maintenance = arms.flatMap(_.maintenance)
      )
      ok = true
      CdpSweepCell(
        run,
        wallSec,
        arms.flatMap(_.metrics).toSeq,
        arms.flatMap(_.flowMetrics).toSeq,
        arms.flatMap(_.stateMetrics).toSeq
      )
    finally
      arms.foreach(_.close())
      // A failed cell keeps its databases for debugging
      if ok && !sys.env.get("WVLET_CDP_BENCH_SWEEP_KEEP").contains("1") then
        arms.foreach(a => deleteArm(a.dbPath))
    end try

  end runCell

end CdpBenchSweep

/** The measurements of one interval of a sweep */
case class CdpSweepCell(
    run: CdpRun,
    wallSec: Double,
    steps: Seq[CdpStepMetric],
    flows: Seq[CdpFlowMetric],
    states: Seq[CdpStateMetric]
)

object CdpBenchSweep:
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

  /** Seconds of `30m`, `1h`, `1d`, `90s`, or a plain number of seconds */
  def durationSec(s: String): Long =
    val unit = s.last
    val n    = s.dropRight(1)
    unit match
      case 's' =>
        n.toLong
      case 'm' =>
        n.toLong * 60
      case 'h' =>
        n.toLong * 3600
      case 'd' =>
        n.toLong * 86400
      case _ =>
        s.toLong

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
        val Array(k, v) = kv.split("=", 2)
        durationSec(k.trim) -> durationSec(v.trim)
      }
      .toMap

  private def deleteArm(dbPath: String): Unit = Seq("", "-warehouse", "-work", "-clock.csv")
    .map(suffix => Paths.get(s"${dbPath}${suffix}"))
    .filter(Files.exists(_))
    .foreach { p =>
      val s = Files.walk(p)
      try s.sorted(java.util.Comparator.reverseOrder()).forEach(Files.delete(_))
      finally s.close()
    }

  /** The application a flow belongs to */
  def application(flow: String): String =
    flow match
      case f if f.startsWith("cdp_events") =>
        "events"
      case f if f.startsWith("cdp_identity") || f.startsWith("cdp_unify") =>
        "identity"
      case f if f.startsWith("cdp_profile") =>
        "profiles"
      case f if f.startsWith("cdp_attribute") =>
        "attributes"
      case f if f.startsWith("cdp_window") =>
        "window"
      case f =>
        f.stripPrefix("cdp_")

  /** Applications in report order; `stats` includes the lazy strategy's reads */
  val applications: Seq[String] = Seq(
    "events",
    "identity",
    "profiles",
    "attributes",
    "window",
    "audiences",
    "journey",
    "recovery",
    "stats"
  )

  /** The Flows that compute an application in a strategy, joined by `+` */
  def flowOf(s: CdpStrategy, app: String): String =
    def names(calls: Seq[CdpFlowCall]): String = calls.mkString("+")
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
      case "stats" if s.lazyStats =>
        "lazy"
      case other =>
        other

  /** Step totals in report order: `epoch` is prep + journey + lazy stats reads */
  val stepTotals: Seq[String] = Seq("prep step", "journey step", "epoch")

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

  /**
    * Cost of one strategy and application (or step total) in one cell: the init cost, epoch 1, the
    * median of the later epochs, the mean cost per hour of stream, and each epoch's cost from epoch
    * 1
    */
  case class Cost(
      initMs: Double,
      firstMs: Double,
      steadyMs: Option[Double],
      perHourMs: Double,
      epochMs: IndexedSeq[Double]
  )

  /** Milliseconds per epoch (index 0 = init) of each application and step total */
  def costs(cell: CdpSweepCell, strategy: String): Map[String, Cost] =
    val n                              = cell.run.epochs
    def series(f: Int => Double): Cost =
      val epochs = (1 to n).map(f)
      Cost(
        f(0),
        epochs.headOption.getOrElse(0),
        median(epochs.drop(1)),
        epochs.sum / (n * cell.run.intervalSec / 3600.0),
        epochs.toIndexedSeq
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
      "journey step" -> series(e => step("journey", e)),
      "epoch"        ->
        series(e =>
          if e == 0 then
            step("init", 0)
          else
            step("prep", e) + step("journey", e) + step("stats", e)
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
      "epochs 2..n; per hour = mean epoch cost x epochs per stream hour.\n\n"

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
    md ++= capacityMarkdown(sweepRows, withRatios = false)
    Files.writeString(dir.resolve("summary.md"), md.result())
    Files.writeString(
      dir.resolve("sweep.tsv"),
      (CdpSweepRow.header +: sweepRows.map(_.toTsv)).mkString("", "\n", "\n")
    )
    dir.resolve("summary.md")

  end writeSummary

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
    def fractions(ms: Seq[CdpStateMetric]) = ms.map(m => m.accepted.toDouble / m.events)
    val fraction                           = median(fractions(refStates.filter(_.epoch > 1)))
      .orElse(median(fractions(refStates)))
      .getOrElse(0.0)
    val horizon  = c.run.intervalSec * c.run.epochs
    val arrivals = refStates.map(_.arrivals).sum.toDouble / horizon
    strategies.flatMap { s =>
      val cost = costs(c, s.name)
      (applications ++ stepTotals).map { a =>
        val x      = cost(a)
        val steady =
          (
            if x.epochMs.size > 1 then
              x.epochMs.drop(1)
            else
              x.epochMs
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
  def capacityMarkdown(rows: Seq[CdpSweepRow], withRatios: Boolean): String =
    val ref    = CdpStrategy.reference.name
    val md     = StringBuilder()
    val scales = rows
      .map(r => (r.scaleFactor, r.eventsPerDay, r.fixtureId))
      .distinct
      .sorted
      .map(_._3)
    val byKey = rows.map(r => (r.fixtureId, r.intervalSec, r.strategy, r.application) -> r).toMap
    val names = rows.map(_.strategy).distinct
    def cellsOf(f: String): Seq[Long] =
      rows.filter(_.fixtureId == f).map(_.intervalSec).distinct.sorted
    def sample(f: String): CdpSweepRow          = rows.find(_.fixtureId == f).get
    def typical(r: CdpSweepRow): Option[Double] = r
      .steadyMs
      .orElse(Option.when(r.epochs == 1)(r.firstMs))
    def ratio(f: String, i: Long, s: String, a: String): Option[Double] =
      for
        x <- byKey.get((f, i, s, a)).flatMap(typical)
        y <- byKey.get((f, i, ref, a)).flatMap(typical)
        if y > 0
      yield x / y
    def sameFlow(s: String, a: String): Boolean =
      !stepTotals.contains(a) &&
        CdpStrategy
          .all
          .find(_.name == s)
          .exists(st => flowOf(st, a) == flowOf(CdpStrategy.reference, a))

    md ++= "\n## Sustainable rate\n\n"
    md ++=
      "k*: the largest speed-up of the recorded stream at which the steady epochs take at most the " +
        "interval at p95 and the backlog stays under one interval, from the measured epoch costs " +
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
    * Merge the rows of finished sweeps into `report.md` (application × strategy × interval × scale)
    * and `report.tsv` under `target/cdp-bench/report-<time>/`
    */
  def writeReport(rows: Seq[CdpSweepRow]): Path =
    val dir = Paths.get(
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
    md ++= capacityMarkdown(rows, withRatios = true)
    Files.writeString(dir.resolve("report.md"), md.result())
    Files.writeString(
      dir.resolve("report.tsv"),
      (CdpSweepRow.header +: rows.map(_.toTsv)).mkString("", "\n", "\n")
    )
    dir.resolve("report.md")

  end writeReport

end CdpBenchSweep
