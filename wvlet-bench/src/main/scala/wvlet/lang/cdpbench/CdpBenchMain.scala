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
import wvlet.lang.api.WvletLangException
import wvlet.uni.cli.launcher.Launcher
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command
import wvlet.uni.cli.launcher.option

import java.nio.file.Files
import java.nio.file.Paths

/**
  * The `cdp-bench` command: generate datasets, sweep batch intervals over every strategy, merge
  * sweep reports, and run the unification benchmarks. Run it from the root of the wvlet repository,
  * where `spec/cdp-bench` holds the Flows:
  *
  * {{{
  * ./sbt bench/pack
  * wvlet-bench/target/pack/bin/cdp-bench generate --sf 0.01
  * wvlet-bench/target/pack/bin/cdp-bench sweep --sf 0.01 --intervals 24h,1h
  * }}}
  *
  * Or without packing: `./sbt "bench/runMain wvlet.lang.cdpbench.CdpBenchMain sweep --sf 0.01"`.
  */
object CdpBenchMain:
  /** The exit status of a sweep that its budget stopped (`EX_TEMPFAIL`: run it again) */
  val unfinishedStatus: Int = 75

  private def launcher: Launcher = Launcher.of[CdpBenchMain]

  def main(args: Array[String]): Unit =
    // The launcher wraps what a command throws; report the cause, such as a bad option value
    def report(e: Throwable): Unit =
      e match
        case w: IllegalArgumentException if w.getCause != null =>
          report(w.getCause)
        case e: WvletLangException =>
          fail(e.getMessage)
        case e: IllegalArgumentException =>
          fail(e.getMessage)
        case other =>
          throw other
    try
      launcher.execute(args)
    catch
      case e: Throwable =>
        report(e)

  private def fail(msg: String): Unit =
    System.err.println(s"cdp-bench: ${msg}")
    sys.exit(1)

  def main(argLine: String): Unit = launcher.execute(argLine)

  /** Comma-separated values, trimmed, without empty ones */
  private[cdpbench] def list(s: String): Seq[String] =
    s.split(",").map(_.trim).filter(_.nonEmpty).toSeq

end CdpBenchMain

/** Options naming a generated dataset; without `--sf`, the 100-person CI dataset */
case class CdpDatasetOption(
    @option(prefix = "--sf", description = "Scale factor (1 = 1M people, about 10M events)")
    scaleFactor: Option[Double] = None,
    @option(prefix = "--seed", description = "Random seed (default 1)")
    seed: Option[Long] = None,
    @option(
      prefix = "--rate",
      description = "Behavioural events arriving per day (default: the history's daily rate)"
    )
    rate: Option[Long] = None,
    @option(prefix = "--horizon-days", description = "Days of arrivals after the origin (7)")
    horizonDays: Option[Int] = None,
    @option(prefix = "--ooo-group", description = "Out-of-order group size (default 1)")
    outOfOrderGroup: Option[Int] = None,
    @option(prefix = "--delayed-share", description = "Share of events held back (0.005)")
    delayedShare: Option[Double] = None,
    @option(prefix = "--delay-sec", description = "Extra delay of held-back events (21600)")
    delaySec: Option[Long] = None,
    @option(prefix = "--tail-share", description = "Share arriving 1-3 days late (0.001)")
    tailShare: Option[Double] = None,
    @option(
      prefix = "--deletion-rate",
      description = "Deletion requests per known customer and week (0.001)"
    )
    deletionRate: Option[Double] = None,
    @option(prefix = "--root", description = "Folder that holds datasets (default target)")
    root: String = "target"
):
  /** The generator parameters: the CI dataset's unless `--sf` is given, then each option */
  def params: CdpGenParams =
    var p = scaleFactor.map(sf => CdpGenParams(sf)).getOrElse(CdpBenchSweep.ciParams)
    seed.foreach(s => p = p.withSeed(s))
    rate.foreach(r => p = p.withStreamEventsPerDay(r))
    horizonDays.foreach(d => p = p.withHorizonDays(d))
    outOfOrderGroup.foreach(g => p = p.withOutOfOrderGroup(g))
    delayedShare.foreach(d => p = p.withDelayedShare(d))
    delaySec.foreach(d => p = p.withDelaySec(d))
    tailShare.foreach(t => p = p.withTailShare(t))
    deletionRate.foreach(r => p = p.withDeletionRate(r))
    p

end CdpDatasetOption

/** The `cdp-bench` commands */
class CdpBenchMain:

  private def log(msg: String): Unit = println(msg)

  // The Flows are read from spec/cdp-bench relative to the working folder
  private def requireSpecDir(): Unit =
    if !Files.isDirectory(Paths.get(CdpBenchArm.specDir)) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"${CdpBenchArm.specDir} not found: run cdp-bench from the root of the wvlet repository"
        )

  @command(description = "Show the commands", isDefault = true)
  def help: Unit = println(
    "Usage: cdp-bench <run|generate|sweep|report|unify-report|graph> [options] (--help for options)"
  )

  @command(description = "Generate a dataset under --root (reused when it exists)")
  def generate(dataset: CdpDatasetOption): Unit = CdpBenchGenerate.ensureDataset(
    dataset.params,
    dataset.root,
    log
  )

  @command(description =
    "Run the strategies over the tiny fixture or a generated dataset once, checked against " +
      "L0, and keep the databases"
  )
  def run(
      dataset: CdpDatasetOption,
      @option(
        prefix = "--fixture",
        description =
          "tiny (default): six 30-minute epochs of the hand-written fixture; generated: " +
            "the dataset of the dataset options"
      )
      fixture: String = "tiny",
      @option(
        prefix = "--strategies",
        description = "Comma list of strategies besides L0 (default L1,B)"
      )
      strategies: String = "L1,B",
      @option(prefix = "--interval", description = "Epoch interval of a generated dataset (1h)")
      interval: String = "1h",
      @option(prefix = "--epochs", description = "Most epochs (generated dataset: 24)")
      epochs: Option[Int] = None
  ): Unit =
    requireSpecDir()
    val run =
      fixture match
        case "tiny" =>
          CdpBenchArm.tinyRun
        case "generated" =>
          val sec  = CdpBenchSweep.durationSec(interval)
          val dir  = CdpBenchGenerate.ensureDataset(dataset.params, dataset.root, log)
          val base = CdpBenchArm.generatedRun(
            dir,
            intervalSec = sec,
            windowSec = CdpBenchSweep.WindowSec,
            waitSec = math.max(3600L, sec),
            capSec = Some(CdpBenchSweep.CapSec)
          )
          base.withEpochs(math.min(base.epochs, 24))
        case other =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"--fixture takes tiny or generated, not ${other}")
    val limited = epochs.fold(run)(n => run.withEpochs(math.min(run.epochs, n)))
    if limited.epochs < 1 then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"no epochs to run: --epochs ${epochs.getOrElse("")}, interval ${CdpBenchSweep.label(
              limited.intervalSec
            )}"
        )
    val path = CdpBenchRun.run(
      limited,
      CdpBenchSweep.strategiesNamed(CdpBenchMain.list(strategies)),
      log
    )
    log(s"Summary: ${path}")

  end run

  @command(description =
    "Run every strategy over a dataset at each interval, checked against L0 every epoch"
  )
  def sweep(
      dataset: CdpDatasetOption,
      @option(
        prefix = "--intervals",
        description = "Comma list of epoch intervals such as 24h,1h,5m, or all (7d to 1m)"
      )
      intervals: String = "all",
      @option(prefix = "--horizon", description = "Horizons per interval, e.g. 1m=6h,5m=1d")
      horizon: Option[String] = None,
      @option(
        prefix = "--strategies",
        description =
          "Comma list of strategies besides L0 (default: all but L2-auto and B, which run if named)"
      )
      strategies: Option[String] = None,
      @option(
        prefix = "--audiences",
        description = "Comma list of audience counts (default: the base audiences)"
      )
      audiences: String = CdpAudienceRules.baseCount.toString,
      @option(
        prefix = "--segment-complexity",
        description = "Comma list of curated audience presets: simple (default), medium, complex"
      )
      segmentComplexity: String = CdpSegmentComplexity.simple.name,
      @option(prefix = "--segment-conditions", description = "Most conditions in one And group")
      segmentConditions: Option[Int] = None,
      @option(prefix = "--segment-groups", description = "Most Or groups in one audience")
      segmentGroups: Option[Int] = None,
      @option(
        prefix = "--segment-any-source",
        description = "Share of events conditions with no event source, 0 to 1"
      )
      segmentAnySource: Option[Double] = None,
      @option(prefix = "--segment-ref-depth", description = "Longest chain of references")
      segmentRefDepth: Option[Int] = None,
      @option(
        prefix = "--segment-probe",
        description = "Run each of B's segment count queries alone after every epoch"
      )
      segmentProbe: Boolean = false,
      @option(
        prefix = "--retention-versions",
        description = "Keep this many versions and no days, so expiry runs during the sweep"
      )
      retentionVersions: Option[Int] = None,
      @option(prefix = "--keep", description = "Keep each interval's databases")
      keep: Boolean = false,
      @option(
        prefix = "--rule-churn",
        description = "Segment rule churn presets: none (default), steady, agent, or a list"
      )
      ruleChurn: String = CdpRuleChurn.none.name,
      @option(prefix = "--rule-adds-per-day", description = "Audiences the stream adds per day")
      ruleAddsPerDay: Option[Double] = None,
      @option(
        prefix = "--rule-edits-per-day",
        description = "Edits per live stream audience per day"
      )
      ruleEditsPerDay: Option[Double] = None,
      @option(
        prefix = "--rule-short-share",
        description = "Share of short-lived stream audiences, 0 to 1"
      )
      ruleShortShare: Option[Double] = None,
      @option(prefix = "--rule-max-live", description = "Most live stream audiences")
      ruleMaxLive: Option[Int] = None,
      @option(
        prefix = "--rule-stream",
        description = "Replay a rule_stream.tsv instead of generating one"
      )
      ruleStream: Option[String] = None,
      @option(
        prefix = "--probes",
        description =
          "Run agents' exploratory probe queries after each epoch: off (default), on, or off,on"
      )
      probes: String = "off",
      @option(
        prefix = "--probe-target",
        description = "Where probes run: main (default), branch, concurrent"
      )
      probeTarget: String = "main",
      @option(
        prefix = "--name",
        description =
          "Store the sweep's progress under target/cdp-bench/<name>, so the same command continues it"
      )
      name: Option[String] = None,
      @option(
        prefix = "--budget",
        description =
          "Stop a named sweep after this time, such as 25m, with exit status 75 when cells are left"
      )
      budget: Option[String] = None
  ): Unit =
    CdpProbeStream.validateTarget(probeTarget)
    requireSpecDir()
    val opts = CdpSweepOptions(
      intervals =
        if intervals == "all" then
          CdpBenchSweep.defaultIntervals
        else
          CdpBenchMain.list(intervals).map(CdpBenchSweep.durationSec)
      ,
      horizons = horizon.map(CdpBenchSweep.parseHorizons).getOrElse(Map.empty),
      strategies = strategies
        .map(s => CdpBenchSweep.strategiesNamed(CdpBenchMain.list(s)))
        .getOrElse(CdpStrategy.all),
      audiences = CdpBenchMain.list(audiences).map(_.toInt),
      segmentComplexities = CdpBenchMain
        .list(segmentComplexity)
        .map(
          CdpSegmentComplexity.of(
            _,
            segmentConditions,
            segmentGroups,
            segmentAnySource,
            segmentRefDepth
          )
        ),
      segmentProbe = segmentProbe,
      retentionVersions = retentionVersions,
      keep = keep,
      ruleChurns = CdpBenchMain
        .list(ruleChurn)
        .map(CdpRuleChurn.of(_, ruleAddsPerDay, ruleEditsPerDay, ruleShortShare, ruleMaxLive)),
      ruleStream = ruleStream.map(f => CdpRuleStream.read(Paths.get(f))),
      probes = CdpBenchMain
        .list(probes)
        .map {
          case "on" =>
            true
          case "off" =>
            false
          case other =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"--probes takes on, off, or off,on, not ${other}")
        },
      probeTarget = probeTarget,
      name = name,
      budgetSec = budget.map(CdpBenchSweep.durationSec(_).toDouble)
    )
    val params  = dataset.params
    val dataDir = CdpBenchGenerate.ensureDataset(params, dataset.root, log)
    if !CdpBenchSweep.run(params, dataDir, opts, log).finished then
      sys.exit(CdpBenchMain.unfinishedStatus)

  end sweep

  @command(description = "Merge the sweep.tsv of finished sweeps into one report")
  def report(
      @argument(description = "Sweep folders (target/cdp-bench/sweep-...)")
      dirs: Seq[String] = Nil
  ): Unit =
    if dirs.isEmpty then
      throw StatusCode.INVALID_ARGUMENT.newException("Give one or more sweep folders")
    CdpBenchSweep.report(dirs, log)

  @command(description = "Report what a unification pass cap loses on generated graphs")
  def `unify-report`(
      @option(prefix = "--sf", description = "Comma list of scale factors")
      sf: String = "0.01",
      @option(prefix = "--hubs", description = "Comma list of dirty-data hub sizes (default 0)")
      hubs: String = "0",
      @option(prefix = "--max-cap", description = "Largest pass cap to report (default 12)")
      maxCap: Int = 12
  ): Unit = CdpUnifyReport.run(
    CdpBenchMain.list(sf).map(_.toDouble),
    CdpBenchMain.list(hubs).map(_.toInt),
    maxCap,
    log
  )

  @command(description = "Time ID unification with and without connected_components")
  def graph(
      @option(prefix = "--people", description = "Comma list of people counts, e.g. 10000")
      people: String = "10000",
      @option(prefix = "--dirty", description = "clean, dirty (hubs injected), or both (default)")
      dirty: String = "both",
      @option(
        prefix = "--variants",
        description = "Comma list of A, A_lstore, B, C, D_passes, D_recursive (default all)"
      )
      variants: Option[String] = None,
      @option(prefix = "--runs", description = "Timed runs after a checked warm-up (default 3)")
      runs: Int = 3,
      @option(prefix = "--root", description = "Folder for graphs, databases, and the report")
      root: String = "target",
      @option(prefix = "--duckdb-memory", description = "DuckDB memory_limit, e.g. 2GB")
      duckdbMemory: Option[String] = None
  ): Unit = CdpGraphBench.run(
    CdpBenchMain.list(people).map(_.toLong),
    log,
    dirty = dirty,
    variants = variants.map(CdpBenchMain.list).getOrElse(CdpGraphBench.Variants),
    runs = runs,
    root = Paths.get(root),
    duckdbMemory = duckdbMemory
  )

end CdpBenchMain
