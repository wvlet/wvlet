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
  *   - `WVLET_CDP_BENCH_SWEEP`: `all` (24h, 1h, 30m, 5m, 1m) or a comma list of intervals
  *   - `WVLET_CDP_BENCH_SF` and the other variables of [[CdpBenchGenerate]] name the dataset,
  *     generated when missing; without `WVLET_CDP_BENCH_SF`, the CI dataset (100 people)
  *   - `WVLET_CDP_BENCH_SWEEP_HORIZON`: horizons per interval, e.g. `1m=6h,5m=1d`, over the
  *     defaults of [[CdpBenchSweep.defaultHorizonSec]]
  *   - `WVLET_CDP_BENCH_STRATEGIES`: a comma list of strategy names (default: all)
  *   - `WVLET_CDP_BENCH_SWEEP_KEEP=1` keeps each interval's databases (deleted by default after
  *     their sizes are recorded)
  *
  * Each interval writes the run's TSV files to `target/cdp-bench/<sweep>/<interval>/`, and the
  * sweep writes `summary.md` and `sweep.tsv` to `target/cdp-bench/<sweep>/` after every interval.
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
            CdpStrategy.all.filter(s => s == CdpStrategy.reference || wanted(s.name))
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
            val path = writeSummary(sweepId, params.fixtureId, strategies, cells.result())
            info(f"${label(interval)}: ${cell.run.epochs} epochs in ${cell.wallSec}%.0f s; ${path}")
          }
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
    val run = base.withEpochs(math.min(base.epochs.toLong, horizon / interval).toInt)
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
          CdpBenchTest.assertAgreeByFingerprint(ref, arms.tail, e)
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
        states = arms.flatMap(_.stateMetrics)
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
  val defaultIntervals: Seq[Long] = Seq(86400L, 3600L, 1800L, 300L, 60L)

  /** The horizon of each interval: the dataset's week down to 30 minutes, then shorter */
  val defaultHorizonSec: Map[Long, Long] = Map(
    86400L -> 7 * 86400L,
    3600L  -> 7 * 86400L,
    1800L  -> 7 * 86400L,
    300L   -> 86400L,
    60L    -> 6 * 3600L
  )

  /** The cart window and frequency cap at every interval; the wait is max(1h, interval) */
  val WindowSec: Long = 86400L
  val CapSec: Long    = 86400L

  /** The CI dataset of [[CdpGenTest]] */
  val ciParams: CdpGenParams = CdpGenParams(scaleFactor = 0.0001).withStreamEventsPerDay(300)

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
      case f if f.startsWith("cdp_identity") =>
        "identity"
      case f if f.startsWith("cdp_profile") =>
        "profiles"
      case f if f.startsWith("cdp_activity") =>
        "activity"
      case f if f.startsWith("cdp_window") =>
        "window"
      case f =>
        f.stripPrefix("cdp_")

  /** Applications in report order; `stats` includes the lazy strategy's reads */
  val applications: Seq[String] = Seq(
    "events",
    "identity",
    "profiles",
    "activity",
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
      case "activity" =>
        names(s.activity)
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

  private def median(xs: Seq[Double]): Option[Double] =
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
    * median of the later epochs, and the mean cost per hour of stream
    */
  case class Cost(initMs: Double, firstMs: Double, steadyMs: Option[Double], perHourMs: Double)

  /** Milliseconds per epoch (index 0 = init) of each application and step total */
  def costs(cell: CdpSweepCell, strategy: String): Map[String, Cost] =
    val n                              = cell.run.epochs
    def series(f: Int => Double): Cost =
      val epochs = (1 to n).map(f)
      Cost(
        f(0),
        epochs.headOption.getOrElse(0),
        median(epochs.drop(1)), {
          epochs.sum / (n * cell.run.intervalSec / 3600.0)
        }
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
      fixtureId: String,
      strategies: Seq[CdpStrategy],
      cells: Seq[CdpSweepCell]
  ): Path =
    val dir = Paths.get("target", "cdp-bench", sweepId)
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
    md ++= s"| strategy | interval | ${columns.mkString(" | ")} |\n"
    md ++= s"|---|---|${columns.map(_ => "---").mkString("|")}|\n"
    def ratio(c: CdpSweepCell, s: String, a: String): Option[Double] =
      for
        x <- cost(c)(s)(a).steadyMs
        y <- cost(c)(ref)(a).steadyMs
        if y > 0
      yield x / y
    incremental.foreach { s =>
      ordered.foreach { c =>
        md ++=
          s"| ${s.name} | ${label(c.run.intervalSec)} | ${columns
              .map(a => ratio(c, s.name, a).map(r => f"${r}%.2f").getOrElse("n/a"))
              .mkString(" | ")} |\n"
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
    Files.writeString(dir.resolve("summary.md"), md.result())

    val tsv = Seq.newBuilder[String]
    tsv +=
      "interval_sec\thorizon_sec\tepochs\tstrategy\tapplication\tinit_ms\tfirst_ms\tsteady_ms\tper_hour_ms"
    ordered.foreach { c =>
      strategies.foreach { s =>
        columns.foreach { a =>
          val x = cost(c)(s.name)(a)
          tsv +=
            f"${c.run.intervalSec}\t${c.run.intervalSec * c.run.epochs}\t${c.run.epochs}\t${s
                .name}\t${a}\t${x.initMs}%.1f\t${x.firstMs}%.1f\t${x
                .steadyMs
                .map(v => f"${v}%.1f")
                .getOrElse("")}\t${x.perHourMs}%.1f"
        }
      }
    }
    Files.writeString(dir.resolve("sweep.tsv"), tsv.result().mkString("", "\n", "\n"))
    dir.resolve("summary.md")

  end writeSummary

end CdpBenchSweep
