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
package wvlet.lang.engine
package bench

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.runtime.PlanAccelerator
import wvlet.lang.engine.runtime.PlanAcceleratorProvider
import wvlet.uni.cli.launcher.Launcher
import wvlet.uni.cli.launcher.MethodOptionSchema
import wvlet.uni.cli.launcher.command
import wvlet.uni.cli.launcher.option
import wvlet.uni.surface.Surface

import java.nio.file.Files
import java.nio.file.Paths
import scala.jdk.CollectionConverters.*

/**
  * The `engine-bench` command: the engine against DuckDB on TPC-H and TPC-DS, and the engine's
  * probes. Run it from the root of the wvlet repository, where spec/tpch and spec/tpcds hold the
  * queries:
  *
  * {{{
  * ./sbt bench/pack
  * wvlet-bench/target/pack/bin/engine-bench tpch --sf 10 --preset fair --jvms 5
  * }}}
  *
  * Each run starts fresh JVMs ([[BenchJvms]]); `--in-process` runs in the command's own JVM.
  */
object EngineBenchMain:
  private def launcher: Launcher = Launcher.of[EngineBenchMain]

  /** The options of `--preset fair`, applied unless given on the command line */
  val fairPreset: Seq[(String, String)] = Seq(
    "--keys"            -> "none",
    "--stats"           -> "footer_only",
    "--passes"          -> "10",
    "--time-compile"    -> "true",
    "--contents"        -> "true",
    "--duckdb-defaults" -> "false"
  )

  val presets: Map[String, Seq[(String, String)]] = Map("fair" -> fairPreset)

  // The command line as typed and with its preset expanded, for the env file
  @volatile
  private[bench] var commandLine: Seq[String] = Nil

  @volatile
  private[bench] var expandedLine: Seq[String] = Nil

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
        case e: BenchFailed =>
          fail(e.getMessage)
        case e: AssertionError =>
          fail(e.getMessage)
        case other =>
          throw other
    try
      run(args.toSeq)
      // A query that outlived --timeout may still hold a non-daemon worker thread
      sys.exit(0)
    catch
      case e: Throwable =>
        report(e)

  /** Check and expand the command line, then run its command */
  def run(args: Seq[String]): Unit =
    validate(args)
    commandLine = sys
      .props
      .get(BenchJvms.CommandProperty)
      .map(BenchJvms.decodeCommand)
      .getOrElse(args)
    val expanded = expandPreset(args)
    expandedLine = expanded
    launcher.execute(expanded)

  private def fail(msg: String): Unit =
    System.err.println(s"engine-bench: ${msg}")
    sys.exit(1)

  /** The name of an option token: `--sf` for `--sf` and `--sf=10` */
  private def optionName(token: String): String = token.takeWhile(c => c != '=' && c != ':')

  private def isOption(token: String): Boolean =
    token.startsWith("-") && token.length > 1 && !token(1).isDigit && token(1) != '.'

  /**
    * Fail on an option the command doesn't have, or an extra argument: the launcher ignores them,
    * and a misspelled `--pases 10` would silently run the defaults
    */
  def validate(args: Seq[String]): Unit =
    val help = Set("-h", "--help")
    args.dropWhile(help) match
      case Seq() =>
        ()
      case cmd +: rest if !isOption(cmd) =>
        Surface.methodsOf[EngineBenchMain].find(_.name == cmd) match
          case None =>
            throw IllegalArgumentException(s"Unknown command: ${cmd} (engine-bench --help)")
          case Some(method) =>
            val schema = MethodOptionSchema(method)
            var i      = 0
            while i < rest.size do
              val t = rest(i)
              if help(t) then
                i += 1
              else if isOption(t) then
                val name = optionName(t)
                schema.options.find(_.prefixes.contains(name)) match
                  case None =>
                    throw IllegalArgumentException(
                      s"Unknown option ${name} for ${cmd} (engine-bench ${cmd} --help)"
                    )
                  case Some(o) if o.takesArgument && name == t =>
                    if i + 1 >= rest.size then
                      throw IllegalArgumentException(s"Option ${name} requires a value")
                    i += 2
                  case Some(_) =>
                    i += 1
              else
                throw IllegalArgumentException(s"Unexpected argument for ${cmd}: ${t}")
      case other =>
        throw IllegalArgumentException(s"Unknown option ${other.head} (engine-bench --help)")
    end match

  end validate

  /**
    * The command line with the options of its `--preset` appended, except those it gives itself
    */
  def expandPreset(args: Seq[String]): Seq[String] =
    val typed = args.filter(isOption).map(optionName).toSet
    val idx   = args.indexWhere(t => optionName(t) == "--preset")
    if idx < 0 then
      args
    else
      val name =
        if args(idx).contains('=') then
          args(idx).dropWhile(_ != '=').drop(1)
        else
          args.lift(idx + 1).getOrElse("")
      presets.get(name) match
        case None =>
          throw IllegalArgumentException(
            s"Unknown preset ${name}: ${presets.keys.toSeq.sorted.mkString(", ")}"
          )
        case Some(opts) =>
          args ++
            opts.collect {
              case (k, v) if !typed(k) =>
                s"${k}=${v}"
            }

  /** A suite: its query folder, how to generate its data, and the tables of a data folder */
  private[bench] case class Suite(
      name: String,
      specPath: String,
      generate: Double => String,
      tablesIn: String => Seq[String]
  )

  private def tpchSuite(name: String, specPath: String): Suite = Suite(
    name,
    specPath,
    EngineBench.prepareData,
    _ => EngineBench.tables
  )

  private[bench] val suites: Map[String, Suite] = Map(
    "tpch"        -> tpchSuite("tpch", "spec/tpch"),
    "tpch-window" ->
      tpchSuite("tpch-window", "wvlet-engine/.jvm/src/test/resources/engine-bench/window"),
    "tpcds" ->
      Suite(
        "tpcds",
        "spec/tpcds",
        sf => EngineBench.prepareTpcdsData(sf)._1,
        dir =>
          Option(java.io.File(dir).list())
            .toSeq
            .flatten
            .filter(n => n.endsWith(".parquet") || java.io.File(dir, n).isDirectory)
            .map(_.stripSuffix(".parquet"))
            // A table may have both, and then its folder is read
            .distinct
            .sorted
      )
  )

  /** Comma-separated values, trimmed, without empty ones */
  private[bench] def list(s: String): Seq[String] =
    s.split(",").map(_.trim).filter(_.nonEmpty).toSeq

end EngineBenchMain

/** A benchmark that finished with failures, after writing its reports */
class BenchFailed(msg: String) extends Exception(msg)

/** Where and how often each measured run starts a JVM */
case class JvmOption(
    @option(
      prefix = "--jvms",
      description =
        "Fresh JVMs to run one after another (default 1); with more than one, the " +
          "top-level TSV holds the median across them and .spread.tsv the min, quartiles, and max"
    )
    jvms: Int = 1,
    @option(prefix = "--heap", description = "The JVMs' -Xmx, e.g. 32g (default: the JVM's)")
    heap: String = "",
    @option(
      prefix = "--jvm-opt",
      description = "An extra JVM option for the JVMs, e.g. --jvm-opt=-XX:+UseZGC (repeatable)"
    )
    jvmOpts: Seq[String] = Nil,
    @option(
      prefix = "--in-process",
      description = "Run in this JVM instead of starting one (for debugging; --jvms 1 only)"
    )
    inProcess: Boolean = false
)

/** The options of the engine-versus-DuckDB suites (`tpch`, `tpcds`, `window`) */
case class EngineBenchOption(
    @option(
      prefix = "--preset",
      description =
        "fair: --keys none --stats footer_only --passes 10 --time-compile " +
          "--contents --duckdb-defaults=false (options given explicitly win)"
    )
    preset: String = "",
    @option(
      prefix = "--sf",
      description =
        "Scale factor; the data is generated once into target/<suite>-sf<sf> " + "(default 1)"
    )
    sf: Double = 1.0,
    @option(prefix = "--queries", description = "Comma-separated queries, e.g. q1,q6 (default all)")
    queries: String = "",
    @option(prefix = "--runs", description = "Timed runs per query after one warm-up (default 3)")
    runs: Int = 3,
    @option(
      prefix = "--passes",
      description =
        "Untimed passes over the whole suite before the first timed query, the " +
          "same for both engines, written to .passes.tsv (default 0)"
    )
    passes: Int = 0,
    @option(
      prefix = "--keys",
      description =
        "Unique keys the engine is told: declared (the specifications' primary " +
          "keys and business keys), pk, or none (default declared)"
    )
    keys: String = "declared",
    @option(
      prefix = "--stats",
      description =
        "With --keys none, what the engine may know besides the cached footers: " +
          "cached (statistics read from data kept across runs), per_run, or footer_only " +
          "(default cached)"
    )
    stats: String = "cached",
    @option(
      prefix = "--time-compile",
      description =
        "Time each engine run from the .wv text, as DuckDB's runs start from SQL " +
          "text: parse, typing, and rewriting are in the run's time"
    )
    timeCompile: Boolean = false,
    @option(
      prefix = "--contents",
      description =
        "Compare the rows of every engine run with DuckDB's, outside the timed " +
          "regions; a mismatch fails the run (default: row counts only)"
    )
    contents: Boolean = false,
    @option(
      prefix = "--duckdb-threads",
      description = "DuckDB worker threads (default: DuckDB's, all cores, as the engine's)"
    )
    duckdbThreads: Option[Int] = None,
    @option(
      prefix = "--duckdb-defaults",
      description =
        "Run DuckDB with all its default settings, instead of caching Parquet " +
          "footers and not preserving insertion order, as the engine does"
    )
    duckdbDefaults: Boolean = false,
    @option(
      prefix = "--cold",
      description =
        "Drop footers and file statistics before every engine run, and turn off " +
          "DuckDB's footer cache (the OS page cache stays warm)"
    )
    cold: Boolean = false,
    @option(prefix = "--last", description = "A query to run after all the others, e.g. q1")
    last: String = "",
    @option(
      prefix = "--ab",
      description =
        "Comma-separated optimizations: compare the engine with all of them on and " +
          "with these off, instead of DuckDB (file_list_sources is the bench's own)"
    )
    ab: String = "",
    @option(
      prefix = "--lstore",
      description =
        "Compare the tables in an L-Store database (on) with Parquet files (off), instead of " +
          "DuckDB: files (the tables' own data files as a folder) or source (the files they were " +
          "loaded from). Neither is told unique keys"
    )
    lstore: String = "",
    @option(
      prefix = "--lstore-dir",
      description = "The database of --lstore, loaded once (default target/lstore-<suite>-sf<sf>)"
    )
    lstoreDir: String = "",
    @option(
      prefix = "--row-group-rows",
      description =
        "Rows per row group when --lstore loads tables (default 0: the engine's own size)"
    )
    rowGroupRows: Int = 0,
    @option(
      prefix = "--lstore-files",
      description =
        "Files per table when --lstore loads tables, of at least 10,000 rows (default 0: files " +
          "of 3 million rows)"
    )
    lstoreFiles: Int = 0,
    @option(
      prefix = "--s3-endpoint",
      description = "The endpoint of the S3 server of an s3:// --lstore-dir"
    )
    s3Endpoint: Option[String] = None,
    @option(
      prefix = "--timeout",
      description = "Seconds for all engine runs of one query, warm-up included (default 300)"
    )
    timeout: Int = 300,
    @option(prefix = "--explain", description = "Write each engine plan to <out>/<suite>-<q>.plan")
    explain: Boolean = false,
    @option(
      prefix = "--engine-only",
      description = "Skip the DuckDB runs, e.g. to measure the engine's peak RSS alone"
    )
    engineOnly: Boolean = false,
    @option(
      prefix = "--duckdb-profile",
      description = "Write DuckDB's JSON profile of one extra run of each query"
    )
    duckdbProfile: Boolean = false,
    @option(
      prefix = "--cluster",
      description =
        "Comma-separated worker counts, e.g. 1,2,4,8: run each query on the plain " +
          "engine and an in-JVM cluster per count, instead of DuckDB"
    )
    cluster: String = "",
    @option(prefix = "--cluster-slots", description = "Task slots per cluster worker")
    clusterSlots: Option[Int] = None,
    @option(prefix = "--cluster-tasks", description = "Tasks per cluster stage")
    clusterTasks: Option[Int] = None,
    @option(prefix = "--cluster-buckets", description = "Hash buckets of cluster exchanges")
    clusterBuckets: Option[Int] = None,
    @option(
      prefix = "--cluster-broadcast-rows",
      description = "Largest estimated join input broadcast, in rows"
    )
    clusterBroadcastRows: Option[Double] = None,
    @option(
      prefix = "--cluster-broadcast-bytes",
      description = "Largest estimated join input broadcast, in bytes over its readers"
    )
    clusterBroadcastBytes: Option[Long] = None,
    @option(prefix = "--cluster-only", description = "Leave the plain engine out of --cluster")
    clusterOnly: Boolean = false,
    @option(
      prefix = "--cluster-ab",
      description = "Optimizations a cN-off variant per worker count turns off"
    )
    clusterAb: String = "",
    @option(
      prefix = "--cluster-durable",
      description =
        "Add a cN-durable variant with durable exchanges: exchanges, or stages to " +
          "run it stage by stage"
    )
    clusterDurable: String = "",
    @option(
      prefix = "--gpu",
      description = "Run the engine with the GPU accelerator (engine-bench of engineGpu/pack)"
    )
    gpu: Boolean = false,
    @option(
      prefix = "--gpu-ab",
      description =
        "Comma-separated GPU features: compare the GPU executor with and without " +
          "them (implies --gpu)"
    )
    gpuAb: String = "",
    @option(
      prefix = "--data-dir",
      description =
        "A folder of <table>.parquet files or <table>/ folders to read instead of " +
          "generating the data; --sf must still match it (TPC-H q11 depends on it)"
    )
    dataDir: String = "",
    @option(
      prefix = "--out-dir",
      description = "Folder of the reports (default target/engine-bench)"
    )
    outDir: String = "target/engine-bench"
):
  import EngineBench.*
  import EngineBenchMain.list

  private def clusterSettings: Option[ClusterBench.Settings] = Option(list(cluster).map(_.toInt))
    .filter(_.nonEmpty)
    .map { ws =>
      ClusterBench.Settings(
        ws,
        clusterSlots,
        clusterTasks,
        clusterBuckets,
        clusterBroadcastRows,
        clusterBroadcastBytes,
        withLocal = !clusterOnly,
        abOff = Option(clusterAb)
          .filter(_.nonEmpty)
          .map(OptimizerOptions.parse(_).disabled.toSeq)
          .getOrElse(Nil),
        durable = Option(clusterDurable).filter(_.nonEmpty)
      )
    }

  /** The harness's settings */
  def benchOptions(environment: Seq[String]): BenchOptions =
    val abNames  = list(ab)
    val compared =
      OptimizerOptions.parse(abNames.filterNot(_ == BenchOptions.FileListAB).mkString(",")).disabled
    require(
      compared.forall(OptimizerOptions.fromSystem().isEnabled),
      "an --ab optimization is disabled for the whole JVM: on would equal off"
    )
    BenchOptions(
      sf = sf,
      runs = runs,
      queries = Option(list(queries).map(_.stripSuffix(".wv")).toSet).filter(_.nonEmpty),
      duckdbThreads = duckdbThreads,
      timeoutSeconds = timeout,
      explain = explain,
      duckdbProfile = duckdbProfile,
      abOff =
        Option.when(abNames.nonEmpty || gpuAb.nonEmpty)(
          OptimizerOptions.fromSystem().withDisabled(compared.toSeq*)
        ),
      duckdbDefaults = duckdbDefaults,
      keys = BenchKeys.parse(keys),
      cold = cold,
      engineOnly = engineOnly,
      contents = contents,
      passes = passes,
      timeCompile = timeCompile,
      stats = BenchStats.parse(stats),
      lastQuery = Option(last.trim).filter(_.nonEmpty),
      fileListAB = abNames.contains(BenchOptions.FileListAB),
      cluster = clusterSettings,
      abNames = abNames ++ list(gpuAb).map(f => s"gpu:${f}"),
      lstore = LStoreBaseline.parse(lstore),
      lstoreDir = lstoreDir,
      rowGroupRows = rowGroupRows,
      lstoreFiles = lstoreFiles,
      s3Endpoint = s3Endpoint,
      outDir = outDir,
      environment = environment
    )

  end benchOptions

  /** The label of the reports: the suite, with `-gpu` on the GPU */
  def label(suite: String): String =
    if gpu || gpuAb.nonEmpty then
      s"${suite}-gpu"
    else
      suite

  /** The GPU accelerators: the one timed, and the one with the --gpu-ab features off */
  def accelerators: (Option[PlanAccelerator], Option[PlanAccelerator]) =
    if !gpu && gpuAb.isEmpty then
      (None, None)
    else
      val provider = java
        .util
        .ServiceLoader
        .load(classOf[PlanAcceleratorProvider])
        .asScala
        .find(_.name == "gpu")
        .getOrElse(
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              "No GPU accelerator on the class path: use the engine-bench of ./sbt engineGpu/pack"
            )
        )
      def create(off: Set[String]): PlanAccelerator = provider
        .create(off)
        .fold(
          why => throw StatusCode.NOT_IMPLEMENTED.newException(s"GPU unavailable: ${why}"),
          a => a
        )
      (Some(create(Set.empty)), Option(list(gpuAb).toSet).filter(_.nonEmpty).map(create))

end EngineBenchOption

/** The `engine-bench` commands */
class EngineBenchMain:
  import EngineBenchMain.*

  private def requireRepoRoot(path: String): Unit =
    if !Files.isDirectory(Paths.get(path)) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"${path} not found: run engine-bench from the root of the wvlet repository")

  @command(description = "Show the commands", isDefault = true)
  def help: Unit = println(
    "Usage: engine-bench <tpch|tpcds|window|scan|mixed|runner|upserts|formats|dist|duckdb-rows|parse|parse-dump> [options] (--help for options)"
  )

  @command(description = "Time spec/tpch on the engine and DuckDB over the same Parquet files")
  def tpch(opts: EngineBenchOption, jvm: JvmOption): Unit = runSuite("tpch", opts, jvm)

  @command(description = "Time spec/tpcds on the engine and DuckDB over the same Parquet files")
  def tpcds(opts: EngineBenchOption, jvm: JvmOption): Unit = runSuite("tpcds", opts, jvm)

  @command(description = "Time the window-function queries on TPC-H data, engine and DuckDB")
  def window(opts: EngineBenchOption, jvm: JvmOption): Unit = runSuite("tpch-window", opts, jvm)

  @command(description =
    "Time full scans of the TPC-DS fact tables through the engine's Parquet reader (allocated " +
      "bytes and thread CPU per table)"
  )
  def scan(
      @option(prefix = "--sf", description = "TPC-DS scale factor (default 1)")
      sf: Double = 1.0,
      @option(prefix = "--runs", description = "Timed scans per table after one warm-up (5)")
      runs: Int = 5,
      jvm: JvmOption
  ): Unit =
    BenchJvms.runOrLaunch(jvm, None) {
      requireRepoRoot("spec/tpcds")
      ParquetScanBench.run(EngineBench.prepareTpcdsData(sf)._1, runs)
    }

  @command(description =
    "Time short queries next to a long one, with the toggles on and off (fair task scheduling)"
  )
  def mixed(
      @option(prefix = "--sf", description = "TPC-H scale factor (default 1)")
      sf: Double = 1.0,
      @option(
        prefix = "--long",
        description =
          "The long query: a spec/tpch query name or SQL text (default a group-by " +
            "of lineitem on l_partkey, l_suppkey)"
      )
      long: String = "",
      @option(prefix = "--short", description = "The short query (default q6)")
      short: String = "q6",
      @option(prefix = "--runs", description = "Short queries timed per case (default 20)")
      runs: Int = 20,
      @option(prefix = "--rounds", description = "On/off rounds (default 2)")
      rounds: Int = 2,
      @option(
        prefix = "--toggles",
        description = "Optimizations the off rounds turn off (default fair_task_scheduling)"
      )
      toggles: String = "fair_task_scheduling",
      jvm: JvmOption
  ): Unit =
    BenchJvms.runOrLaunch(jvm, None) {
      requireRepoRoot("spec/tpch")
      MixedWorkloadBench.run(
        sf,
        EngineBench.prepareData(sf),
        Option(long).filter(_.nonEmpty).getOrElse(MixedWorkloadBench.defaultLong),
        short,
        runs,
        rounds,
        list(toggles)
      )
    }

  @command(description =
    "Time spec/tpch through the runner's query executor on DuckDB, with DuckDB's generated data"
  )
  def runner(
      @option(prefix = "--sf", description = "TPC-H scale factor (default 1)")
      sf: Double = 1.0,
      @option(prefix = "--runs", description = "Timed runs per query after one warm-up (3)")
      runs: Int = 3,
      jvm: JvmOption
  ): Unit =
    BenchJvms.runOrLaunch(jvm, None) {
      requireRepoRoot("spec/tpch")
      require(runs >= 1, s"--runs must be at least 1, but got ${runs}")
      RunnerTPCHBench.run(sf, runs)
    }

  @command(description =
    "Time queries on an L-Store table with rows upserted by key, against the same table compacted"
  )
  def upserts(opts: UpsertBenchOption, jvm: JvmOption): Unit =
    require(jvm.jvms == 1, s"upserts runs in one JVM: leave out --jvms (got ${jvm.jvms})")
    opts.validate()
    BenchJvms.runOrLaunch(jvm, None) {
      UpsertBench.run(opts, commandLines)
    }

  @command(description =
    "Compare the size, write time, and read time of Parquet and MPC1 files of the same rows"
  )
  def formats(opts: FormatBenchOption, jvm: JvmOption): Unit =
    require(jvm.jvms == 1, s"formats runs in one JVM: leave out --jvms (got ${jvm.jvms})")
    opts.validate()
    BenchJvms.runOrLaunch(jvm, None) {
      FormatBench.run(opts, commandLines)
    }

  @command(description =
    "Time spec/tpch or spec/tpcds on worker processes on several hosts against the local engine, " +
      "checking that the rows match (reports in target/distributed-bench)"
  )
  def dist(opts: DistBenchOption, jvm: JvmOption): Unit =
    requireRepoRoot(DistributedBench.suiteOf(opts.suite).specPath)
    require(jvm.jvms == 1, s"dist runs in one JVM: leave out --jvms (got ${jvm.jvms})")
    opts.validate()
    BenchJvms.runOrLaunch(jvm, None) {
      DistributedBench.run(opts, commandLines)
    }

  @command(description =
    "Run spec/tpch or spec/tpcds on DuckDB and keep each query's rows, for dist --expected-rows. " +
      "Queries whose rows are already there are skipped, so a stopped run can continue"
  )
  def `duckdb-rows`(opts: DuckDBRowsOption, jvm: JvmOption): Unit =
    requireRepoRoot(DistributedBench.suiteOf(opts.suite).specPath)
    require(jvm.jvms == 1, s"duckdb-rows runs in one JVM: leave out --jvms (got ${jvm.jvms})")
    opts.validate()
    BenchJvms.runOrLaunch(jvm, None) {
      DuckDBRows.run(opts)
    }

  @command(description =
    "Time the parsers over the .wv and SQL texts of spec and the standard library: the first pass " +
      "in a new JVM, the warm time, and the allocation"
  )
  def parse(opts: ParseBenchOption, jvm: JvmOption): Unit =
    require(jvm.jvms == 1, s"parse runs in one JVM: leave out --jvms (got ${jvm.jvms})")
    BenchJvms.runOrLaunch(jvm, None) {
      ParseBench.run(opts)
    }

  @command(description =
    "Write the tokens, plans, spans, and comments of every text of spec and the standard library " +
      "to parse-dump.txt, to compare two builds with diff"
  )
  def `parse-dump`(opts: ParseBenchOption, jvm: JvmOption): Unit =
    require(jvm.jvms == 1, s"parse-dump runs in one JVM: leave out --jvms (got ${jvm.jvms})")
    BenchJvms.runOrLaunch(jvm, None) {
      ParseBench.dump(opts)
    }

  private def commandLines: Seq[String] =
    Seq(
      s"command: engine-bench ${commandLine.mkString(" ")}",
      s"expanded: engine-bench ${expandedLine.mkString(" ")}"
    ) ++ BenchJvms.jvmLabel.map(l => s"jvm: ${l}")

  private def runSuite(name: String, typed: EngineBenchOption, jvm: JvmOption): Unit =
    val suite = suites(name)
    val opts  = BenchJvms.childOutDir.fold(typed)(d => typed.copy(outDir = d))
    requireRepoRoot(suite.specPath)
    val label = opts.label(suite.name)
    // Check the options before starting JVMs
    EngineBench.requireQueries(suite.specPath, opts.benchOptions(Nil))
    BenchJvms.runOrLaunch(jvm, Some(BenchJvms.Reports(typed.outDir, label, opts.sf))) {
      val bench                   = opts.benchOptions(commandLines)
      val (accelerator, offAccel) = opts.accelerators
      val dataDir = Option(opts.dataDir).filter(_.nonEmpty).getOrElse(suite.generate(opts.sf))
      val tables  = suite.tablesIn(dataDir)
      EngineBench.runBench(label, suite.specPath, dataDir, tables, bench, accelerator, offAccel)
      ()
    }

end EngineBenchMain
