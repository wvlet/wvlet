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

import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.catalog.BenchmarkKeys
import wvlet.lang.engine.exec.MemoryContext
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.Batch
import wvlet.lang.model.plan.*
import wvlet.uni.log.LogSupport
import wvlet.uni.test.UniTest

import java.io.File
import java.nio.file.Files
import java.nio.file.Paths
import java.nio.file.StandardCopyOption
import java.sql.Connection
import java.sql.DriverManager
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import scala.jdk.CollectionConverters.*

/**
  * Opt-in benchmark of the columnar engine against DuckDB on the TPC-H queries in spec/tpch, both
  * reading the same Parquet files. No assertion on timings; the numbers are logged and written to
  * `target/engine-bench/tpch-sf<sf>.tsv` for before/after comparison on one machine. Engine runs
  * also report the JVM's GC time, the bytes all threads allocated during the run, and the peak
  * memory the query reserved in its `MemoryContext` (`engine_peak_mb`) and the bytes it wrote to
  * spill files (`engine_spilled_mb`; medians).
  *
  * {{{
  *   WVLET_ENGINE_BENCH_SF=1 ./sbt "engineJVM/testOnly *EngineTPCHBench"
  * }}}
  *
  * Every timed run (run 0 is the warm-up), in execution order, also goes to
  * `target/engine-bench/<suite>-sf<sf>.runs.tsv`, with the time the JIT compilers spent meanwhile.
  *
  * Environment variables (sbt forks the test JVM, so -D properties would not reach it):
  *   - `WVLET_ENGINE_BENCH_SF`: scale factor (required; the probe is ignored without it, so it
  *     never runs in CI). The data is generated once with DuckDB's tpch extension into
  *     `target/tpch-sf<sf>/<table>.parquet` and reused afterwards
  *   - `WVLET_ENGINE_BENCH_RUNS`: timed executions per query after one warm-up (default 3)
  *   - `WVLET_ENGINE_BENCH_PASSES`: untimed passes over the whole suite before the first timed
  *     query (default 0), the same for both engines, so that the suite's first queries don't run on
  *     a cold JVM. The time of every query in every pass goes to
  *     `target/engine-bench/<suite>-sf<sf>.passes.tsv`, to see when the times level off
  *   - `WVLET_ENGINE_BENCH_TIME_COMPILE`: set 1 to time each engine run from the `.wv` text, as
  *     DuckDB's runs start from SQL text: every run (warm-ups and passes too) compiles a fresh
  *     compilation unit of the query's text (parse, typing, rewriting) with the bench's compiler,
  *     then plans and runs it, and the unit is released afterwards. The compiler keeps its standard
  *     library and catalog, as DuckDB's connection keeps its catalog; no compiled plan is reused.
  *     The compile time is also written to `*.runs.tsv` (`compile_ms`)
  *   - `WVLET_ENGINE_BENCH_STATS`: with `WVLET_ENGINE_BENCH_KEYS=none`, what the engine may know
  *     about the files besides their footers, which stay cached as DuckDB's
  *     `parquet_metadata_cache` keeps them: `cached` (default; statistics computed by reading data,
  *     i.e. string distinct counts, value samples and key run lengths, are kept across runs),
  *     `per_run` (they are dropped before every engine run, so each run computes them again) or
  *     `footer_only` (never computed: the engine plans from footer statistics alone)
  *   - `WVLET_ENGINE_BENCH_LAST`: one query to run after all the others, e.g. `q1`
  *   - `WVLET_ENGINE_BENCH_QUERIES`: comma-separated query names to run, e.g. `q1,q6` (default all)
  *   - `WVLET_ENGINE_BENCH_DUCKDB_THREADS`: DuckDB worker threads (default: DuckDB's own default,
  *     all cores, the engine's default too). Set 1 for a single-threaded comparison
  *   - `WVLET_ENGINE_BENCH_DUCKDB_DEFAULTS`: set 1 to run DuckDB with all its default settings.
  *     Otherwise DuckDB caches Parquet footers across queries (`parquet_metadata_cache`), as the
  *     engine does, and doesn't keep the insertion order of unordered results
  *     (`preserve_insertion_order = false`), which the engine doesn't either
  *   - `WVLET_ENGINE_BENCH_KEYS`: the unique keys the engine is told about: `declared` (default:
  *     the specifications' primary keys, plus TPC-DS `c_customer_id`, see [[BenchmarkKeys]]), `pk`
  *     (primary keys only), or `none`. DuckDB reads Parquet views and knows no keys
  *   - `WVLET_ENGINE_BENCH_COLD`: set 1 to time each run without what earlier runs cached about the
  *     files: before every engine run, the Parquet footers and file statistics (distinct counts,
  *     value samples) are dropped and the tables registered again, and DuckDB's footer cache is
  *     off. The OS page cache stays warm for both
  *   - `WVLET_ENGINE_TEST_HEAP`: the test JVM's `-Xmx`, e.g. `32g` (default: the JVM's, a quarter
  *     of RAM). The TSV's `engine_live_heap_mb` is the largest heap used after a GC during the
  *     timed engine runs, an approximate live set (see [[LiveHeapProbe]])
  *   - `WVLET_ENGINE_BENCH_TIMEOUT`: seconds to wait for all engine runs of one query, warm-up
  *     included (default 300); the remaining queries are skipped after a timeout
  *   - `WVLET_ENGINE_BENCH_ENGINE_ONLY`: set 1 to skip the DuckDB runs (DuckDB columns are 0), so
  *     that the process's memory is the engine's alone, e.g. to measure its peak RSS at a spill
  *     threshold (`JAVA_TOOL_OPTIONS=-Dwvlet.engine.spillThreshold=<bytes>`)
  *   - `WVLET_ENGINE_BENCH_DUCKDB_PROFILE`: set 1 to write DuckDB's JSON profile (per-operator
  *     timings) of one extra run of each query to `target/engine-bench/<label>-<query>.duckdb.json`
  *   - `WVLET_ENGINE_BENCH_EXPLAIN`: set 1 to write each engine plan to
  *     `target/engine-bench/<suite>-<query>.plan`; with `WVLET_ENGINE_BENCH_AB`, also the plan with
  *     the A/B optimizations disabled to `<suite>-<query>.off.plan`, to diff a suite's plans
  *   - `WVLET_ENGINE_BENCH_AB`: comma-separated optimization names (see `Optimization`). Instead of
  *     comparing with DuckDB, each query runs on the engine with every optimization ("on") and with
  *     these disabled ("off"), alternating on/off and off/on run by run in the same JVM, so that
  *     load drift on a noisy machine hits both alike. Logs the on / off ratio of the fastest run of
  *     each per query and for the suite, and writes `target/engine-bench/<suite>-sf<sf>-ab.tsv`.
  *     Both suites at SF1 take about a minute; trust the suite totals first, since single short
  *     queries still move by 10-20% between runs. For example
  *     `WVLET_ENGINE_BENCH_SF=1 WVLET_ENGINE_BENCH_RUNS=5 WVLET_ENGINE_BENCH_AB=join_direct_index`.
  *     The name `file_list_sources` is the bench's own: "on" reads each `<table>/` folder as the
  *     explicit list of its files ([[catalog.ParquetSource.ofFiles]]), "off" as the folder
  *   - `WVLET_ENGINE_BENCH_CONTENTS`: set 1 to compare the rows of every engine run (warm-up
  *     included, both sides of an A/B) with DuckDB's, see [[BenchContents]]. Without it, only row
  *     counts are compared, which says nothing about the values. Rows go to
  *     `target/engine-bench/contents/` between the timed regions, and DuckDB's rows are read and
  *     compared after the last query, so no measurement covers them. A mismatch, a failed
  *     comparison, or a query that did not complete fails the benchmark, after the reports are
  *     written
  *   - `WVLET_ENGINE_BENCH_CLUSTER`: comma-separated worker counts, e.g. `1,2,4,8`. Instead of
  *     comparing with DuckDB, each query runs on the plain engine and on an in-JVM cluster per
  *     count, each worker with its share of the engine's threads, and the exchange counters are
  *     written to `target/engine-bench/<suite>-sf<sf>-cluster.tsv` (see [[ClusterBench]])
  *
  * TPC-H q11's HAVING fraction is scaled to 0.0001 / SF ([[benchUnit]]): the spec's constant is
  * SF1's, which leaves no rows from SF10 on.
  *
  * [[EngineTPCDSBench]] runs spec/tpcds the same way.
  */
class EngineTPCHBench extends UniTest:
  import EngineTPCHBench.*

  test("time spec/tpch queries on the engine and DuckDB") {
    BenchOptions.fromEnv() match
      case None =>
        ignore("Set WVLET_ENGINE_BENCH_SF=<scale factor> (e.g. 1) to run the engine benchmark")
      case Some(opts) =>
        val dataDir = prepareData(opts.sf)
        runBench("tpch", "spec/tpch", dataDir, tables, opts)
  }

end EngineTPCHBench

object EngineTPCHBench extends LogSupport:
  val tables: Seq[String] = Seq(
    "customer",
    "lineitem",
    "nation",
    "orders",
    "part",
    "partsupp",
    "region",
    "supplier"
  )

  /**
    * Benchmark settings read from environment variables (sbt forks the test JVM, so -D properties
    * would not reach it). None when `WVLET_ENGINE_BENCH_SF` is unset, so that benchmarks never run
    * in CI
    */
  case class BenchOptions(
      sf: Double,
      runs: Int,
      queries: Option[Set[String]],
      duckdbThreads: Option[Int],
      timeoutSeconds: Int,
      explain: Boolean,
      duckdbProfile: Boolean = false,
      abOff: Option[OptimizerOptions] = None,
      duckdbDefaults: Boolean = false,
      keys: BenchKeys = BenchKeys.Declared,
      cold: Boolean = false,
      engineOnly: Boolean = false,
      contents: Boolean = false,
      passes: Int = 0,
      timeCompile: Boolean = false,
      stats: BenchStats = BenchStats.Cached,
      lastQuery: Option[String] = None,
      fileListAB: Boolean = false,
      cluster: Option[ClusterBench.Settings] = None
  ):
    require(
      !(abOff.isDefined && cluster.isDefined),
      "WVLET_ENGINE_BENCH_AB and WVLET_ENGINE_BENCH_CLUSTER can't be used together"
    )

    require(
      stats == BenchStats.Cached || (keys == BenchKeys.NoKeys && !cold),
      "WVLET_ENGINE_BENCH_STATS needs WVLET_ENGINE_BENCH_KEYS=none and no WVLET_ENGINE_BENCH_COLD"
    )

    require(passes >= 0, s"WVLET_ENGINE_BENCH_PASSES must not be negative, but got ${passes}")

    require(
      !(engineOnly && contents),
      "WVLET_ENGINE_BENCH_CONTENTS needs DuckDB, which WVLET_ENGINE_BENCH_ENGINE_ONLY skips"
    )

  end BenchOptions

  /**
    * What the engine may learn about the files by reading their data (`WVLET_ENGINE_BENCH_STATS`)
    */
  enum BenchStats:
    case Cached,
      PerRun,
      FooterOnly

  /** Which unique keys the engine is told about (`WVLET_ENGINE_BENCH_KEYS`) */
  enum BenchKeys:
    case Declared,
      PrimaryOnly,
      NoKeys

  object BenchKeys:
    def parse(s: String): BenchKeys =
      s.trim.toLowerCase match
        case "" | "declared" =>
          Declared
        case "pk" =>
          PrimaryOnly
        case "none" =>
          NoKeys
        case other =>
          throw IllegalArgumentException(
            s"WVLET_ENGINE_BENCH_KEYS must be declared, pk, or none, but got ${other}"
          )

  private def flag(name: String): Boolean = sys.env.get(name).exists(v => v == "1" || v == "true")

  object BenchOptions:
    /** The bench's own A/B name: folder tables read as their file lists (on) or as folders (off) */
    val FileListAB = "file_list_sources"

    private def abNames: Option[Seq[String]] = sys
      .env
      .get("WVLET_ENGINE_BENCH_AB")
      .map(_.split(",").map(_.trim).filter(_.nonEmpty).toSeq)

    def fromEnv(): Option[BenchOptions] = sys
      .env
      .get("WVLET_ENGINE_BENCH_SF")
      .map { sf =>
        val runs = sys.env.get("WVLET_ENGINE_BENCH_RUNS").map(_.toInt).getOrElse(3)
        require(runs >= 1, s"WVLET_ENGINE_BENCH_RUNS must be at least 1, but got ${runs}")
        BenchOptions(
          sf = sf.toDouble,
          runs = runs,
          queries = sys
            .env
            .get("WVLET_ENGINE_BENCH_QUERIES")
            .map(_.split(",").map(_.trim.stripSuffix(".wv")).filter(_.nonEmpty).toSet),
          duckdbThreads = sys.env.get("WVLET_ENGINE_BENCH_DUCKDB_THREADS").map(_.toInt),
          timeoutSeconds = sys.env.get("WVLET_ENGINE_BENCH_TIMEOUT").map(_.toInt).getOrElse(300),
          explain = flag("WVLET_ENGINE_BENCH_EXPLAIN"),
          duckdbProfile = flag("WVLET_ENGINE_BENCH_DUCKDB_PROFILE"),
          duckdbDefaults = flag("WVLET_ENGINE_BENCH_DUCKDB_DEFAULTS"),
          keys = sys
            .env
            .get("WVLET_ENGINE_BENCH_KEYS")
            .map(BenchKeys.parse)
            .getOrElse(BenchKeys.Declared),
          cold = flag("WVLET_ENGINE_BENCH_COLD"),
          engineOnly = flag("WVLET_ENGINE_BENCH_ENGINE_ONLY"),
          contents = flag("WVLET_ENGINE_BENCH_CONTENTS"),
          passes = sys.env.get("WVLET_ENGINE_BENCH_PASSES").map(_.toInt).getOrElse(0),
          timeCompile = flag("WVLET_ENGINE_BENCH_TIME_COMPILE"),
          stats =
            sys.env.get("WVLET_ENGINE_BENCH_STATS").map(_.trim.toLowerCase) match
              case None | Some("") | Some("cached") =>
                BenchStats.Cached
              case Some("per_run") =>
                BenchStats.PerRun
              case Some("footer_only") =>
                BenchStats.FooterOnly
              case Some(other) =>
                throw IllegalArgumentException(
                  s"WVLET_ENGINE_BENCH_STATS must be cached, per_run, or footer_only, but got ${other}"
                )
          ,
          lastQuery = sys.env.get("WVLET_ENGINE_BENCH_LAST").map(_.trim).filter(_.nonEmpty),
          abOff = abNames
            .filter(_.nonEmpty)
            .map(names =>
              OptimizerOptions
                .fromSystem()
                .withDisabled(
                  OptimizerOptions
                    .parse(names.filterNot(_ == FileListAB).mkString(","))
                    .disabled
                    .toSeq*
                )
            ),
          fileListAB = abNames.exists(_.contains(FileListAB)),
          cluster = ClusterBench.Settings.fromEnv()
        )
      }

  end BenchOptions

  private val q11Fraction = "0.0001000000"

  /**
    * The unit to benchmark at this scale factor. TPC-H q11 keeps the groups above 0.0001 / SF of
    * the total, so its constant is scaled here; spec/tpch, which other tests read, keeps SF1's.
    * Every other unit is returned as it is
    */
  def benchUnit(unit: CompilationUnit, specPath: String, sf: Double): CompilationUnit =
    if specPath != "spec/tpch" || unit.sourceFile.fileName != "q11.wv" || sf == 1.0 then
      unit
    else
      val text     = unit.sourceFile.getContentAsString
      val fraction = BigDecimal("0.0001") / BigDecimal(sf)
      val scaled   = fraction.setScale(
        math.max(10, math.min(fraction.scale, 18)),
        BigDecimal.RoundingMode.HALF_UP
      )
      require(
        text.split(q11Fraction, -1).length == 2,
        s"q11 must have the fraction ${q11Fraction} exactly once"
      )
      CompilationUnit.fromWvletString(text.replace(q11Fraction, scaled.bigDecimal.toPlainString))

  /** The number of a query file name, e.g. 24 for q24.wv */
  def queryNumber(fileName: String): Int = fileName.filter(_.isDigit).toInt

  /**
    * Time the q<N>.wv queries in specPath on DuckDB and the engine, both reading
    * `<dataDir>/<table>.parquet` (or the files of a `<dataDir>/<table>/` folder), and write
    * `target/engine-bench/<label>-sf<sf>.tsv`
    */
  def runBench(
      label: String,
      specPath: String,
      dataDir: String,
      tables: Seq[String],
      opts: BenchOptions,
      accelerator: Option[runtime.PlanAccelerator] = None,
      offAccelerator: Option[runtime.PlanAccelerator] = None
  ): Seq[QueryTiming] =
    Class.forName("org.duckdb.DuckDBDriver")
    val conn: Connection = DriverManager.getConnection("jdbc:duckdb:")
    // Engine runs go through a worker thread so that a slow query can time out
    val worker = Executors.newSingleThreadExecutor()
    try
      opts.duckdbThreads.foreach(t => execute(conn, s"set threads = ${t}"))
      if !opts.duckdbDefaults then
        // The engine caches footers across queries (parquet_footer_cache) and keeps no
        // insertion order, so DuckDB is set up the same way
        execute(conn, s"set parquet_metadata_cache = ${!opts.cold}")
        execute(conn, "set preserve_insertion_order = false")
      // A `<table>/` folder of Parquet files, when there is one, is read instead of the single
      // file, to time multi-file scans
      def folder(t: String): Option[String] = Option(s"${dataDir}/${t}").filter(d =>
        Files.isDirectory(Paths.get(d))
      )
      tables.foreach { t =>
        // Nested files too, with `key=value` folders as columns, as the engine reads a folder
        val from = folder(t)
          .map(d => s"read_parquet('${d}/**/*.parquet', hive_partitioning = true)")
          .getOrElse(s"'${dataDir}/${t}.parquet'")
        execute(conn, s"create view ${t} as select * from ${from}")
      }
      // A folder's Parquet files, nested ones too, as a file-list source is given them
      def filesOf(dir: String): IndexedSeq[String] =
        val s = Files.walk(Paths.get(dir))
        try
          s.iterator()
            .asScala
            .filter(p => Files.isRegularFile(p) && p.toString.endsWith(".parquet"))
            .map(_.toString)
            .toIndexedSeq
            .sorted
        finally s.close()
      // The tables, a folder read as its file list with fileLists (file_list_sources)
      def registerTables(c: catalog.EngineCatalog, fileLists: Boolean): Unit = tables.foreach { t =>
        val path                                   = folder(t).getOrElse(s"${dataDir}/${t}.parquet")
        val keys                                   = BenchmarkKeys.of(label, t)
        def register(keys: Seq[Seq[String]]): Unit =
          if fileLists && folder(t).isDefined then
            c.register(catalog.ParquetSource.ofFiles(t, path, filesOf(path), declaredKeys = keys))
          else
            c.registerParquet(t, path, keys)
        opts.keys match
          case BenchKeys.Declared =>
            register(keys)
          case BenchKeys.PrimaryOnly =>
            register(keys.take(1))
          case BenchKeys.NoKeys if folder(t).isEmpty =>
            // Not even the keys of a sidecar file next to the data
            c.register(
              if opts.stats == BenchStats.Cached then
                UnkeyedParquetSource(t, path)
              else
                StatsParquetSource(t, path, footerOnly = opts.stats == BenchStats.FooterOnly)
            )
          case BenchKeys.NoKeys =>
            throw IllegalArgumentException(
              s"WVLET_ENGINE_BENCH_KEYS=none reads single files only, but ${t} is a folder"
            )
      }
      def newEngine(): WvletEngine =
        val e = WvletEngine(baseDir = specPath, accelerator = accelerator)
        registerTables(e.catalog, opts.fileListAB)
        e
      val engine = newEngine()
      // In cold mode, each run plans over freshly registered tables, with no cached footers or
      // file statistics left from earlier runs
      def engineForRun(): WvletEngine =
        if opts.cold then
          catalog.ParquetFooterCache.clear()
          catalog.ParquetSource.clearCachedStatistics()
          newEngine()
        else if opts.stats == BenchStats.PerRun then
          catalog.ParquetSource.clearCachedStatistics()
          engine
        else
          engine
      logEnvironment(conn, label, opts)
      // The engine with the A/B optimizations disabled, over the same tables
      // offAccelerator, when given, replaces the accelerator there (to A/B accelerator settings)
      val offEngine = opts
        .abOff
        .map { off =>
          // file_list_sources: the off engine reads the folders as folders
          val offCatalog =
            if opts.fileListAB then
              val c = catalog.EngineCatalog()
              registerTables(c, fileLists = false)
              c
            else
              engine.catalog
          WvletEngine(offCatalog, specPath, off, offAccelerator.orElse(accelerator))
        }
      val abResults = Seq.newBuilder[ABTiming]
      val abFailed  = Seq.newBuilder[String]
      // Cluster mode: the plain engine and an in-JVM cluster per worker count
      val clusterVariants = opts.cluster.map(ClusterBench.variants(engine, _)).getOrElse(Nil)
      val clusterResults  = Seq.newBuilder[Seq[ClusterBench.Timing]]

      val compiler = Compiler(
        CompilerOptions(sourceFolders = List(specPath), workEnv = WorkEnv(specPath))
      )
      val units = compiler
        .localCompilationUnits
        .filter(_.sourceFile.fileName.matches("q\\d+\\.wv"))
        .filter(u =>
          opts.queries.forall(qs => qs.contains(u.sourceFile.fileName.stripSuffix(".wv")))
        )
        .sortBy(u =>
          val name = u.sourceFile.fileName
          (opts.lastQuery.contains(name.stripSuffix(".wv")), queryNumber(name))
        )
        .map(u => (u.sourceFile.fileName.stripSuffix(".wv"), benchUnit(u, specPath, opts.sf)))

      val outDir = File("target/engine-bench")
      outDir.mkdirs()
      val contents =
        Option.when(opts.contents)(
          BenchContents(File(outDir, s"contents/${label}-sf${sfLabel(opts.sf)}"))
        )
      val compiled = scala.collection.mutable.Map.empty[String, CompileResult]
      def compileOnce(name: String, unit: CompilationUnit): CompileResult = compiled
        .getOrElseUpdate(name, compiler.compileSingleUnit(unit))
      val runLines = Seq.newBuilder[String]

      // One engine run of a query: with timeCompile, from a fresh unit of its text, the compile
      // counted in the run's time
      def engineRun(e: WvletEngine, unit: CompilationUnit, q: Relation, keepResult: Boolean)(using
          Context
      ): PlannedRun =
        if !opts.timeCompile then
          plannedRun(e, q, keepResult)
        else
          val start = System.nanoTime()
          val fresh = CompilationUnit.fromWvletString(unit.sourceFile.getContentAsString)
          val r     = compiler.compileSingleUnit(fresh)
          if r.hasFailures then
            throw r.failureException
          val freshQuery = queryOf(fresh).getOrElse(throw IllegalStateException("no query"))
          val compileMs  = (System.nanoTime() - start) / 1000000.0
          try
            val run = plannedRun(e, freshQuery, keepResult)(using r.context)
            run.copy(ms = run.ms + compileMs, compileMs = compileMs)
          finally
            compiler.releaseUnit(fresh)

      // One untimed run of every query on both engines per pass, alternating which goes first
      def warmupPasses(): Unit =
        val lines = Seq.newBuilder[String]
        (1 to opts.passes).foreach { pass =>
          var duckTotal   = 0.0
          var engineTotal = 0.0
          units.foreach { (name, unit) =>
            val compileResult = compileOnce(name, unit)
            given Context     = compileResult.context
            queryOf(unit).foreach { q =>
              val sql                 = GenSQL.generateSQLFromRelation(q, addHeader = false).sql
              def runDuckdb(): Double = timed(countRows(conn, sql))._1
              def runEngine(): Double = worker
                .submit(() => engineRun(engineForRun(), unit, q, keepResult = false).ms)
                .get(opts.timeoutSeconds.toLong, TimeUnit.SECONDS)
              val jit0               = jitMillis()
              val (duckMs, engineMs) =
                if pass % 2 == 1 then
                  val d = runDuckdb()
                  (d, runEngine())
                else
                  val e = runEngine()
                  (runDuckdb(), e)
              duckTotal += duckMs
              engineTotal += engineMs
              lines += f"${pass}\t${name}\t${duckMs}%.1f\t${engineMs}%.1f\t${jitMillis() - jit0}"
            }
          }
          info(
            f"${label} untimed pass ${pass}: DuckDB ${duckTotal}%.1f ms  engine ${engineTotal}%.1f ms"
          )
        }
        Files.writeString(
          File(outDir, s"${label}-sf${sfLabel(opts.sf)}.passes.tsv").toPath,
          ("pass\tquery\tduckdb_ms\tengine_ms\tjit_ms" +: lines.result()).mkString("", "\n", "\n")
        )
      end warmupPasses

      if opts.passes > 0 then
        warmupPasses()

      // Comparing contents waits until every query is timed
      val checks   = Seq.newBuilder[(String, () => ContentsCheck)]
      var timedOut = false
      val results  = units.map { (name, unit) =>
        contents.foreach(_.start(name))
        val compileResult = compileOnce(name, unit)
        given Context     = compileResult.context
        queryOf(unit) match
          case None =>
            QueryTiming(name, Nil, Nil, -1, -1, Some("no query"))
          case Some(_) if timedOut =>
            // A timed-out engine run may still occupy the worker thread
            QueryTiming(name, Nil, Nil, -1, -1, Some("skipped after a timeout"))
          case Some(q) if clusterVariants.nonEmpty =>
            contents.foreach(c => checks += name -> (() => checkContents(c, name, q, conn)))
            if opts.explain then
              clusterVariants.foreach(v =>
                Files.writeString(
                  File(outDir, s"${label}-${name}.${v.label}.plan").toPath,
                  v.engine.explain(q)
                )
              )
            val task = worker.submit(() =>
              ClusterBench.timing(name, q, clusterVariants, opts.runs, contents)
            )
            try
              val r = task.get(opts.timeoutSeconds.toLong, TimeUnit.SECONDS)
              r.foreach(t =>
                info(
                  f"${name}%-4s ${t.variant}%-6s ${t.minMs}%8.1f ms  CPU ${t
                      .minCpuMs}%8.1f ms  heap ${t.liveHeapMb}%6.0f MB  exchange ${t.stat(
                      "page_bytes"
                    ) / 1048576.0}%7.1f MB${
                      if t.rowCountEqual then
                        ""
                      else
                        s"  ROWS ${t.rows} vs ${r.head.rows}"
                    }"
                )
              )
              clusterResults += r
            catch
              case e: ExecutionException =>
                warn(s"${name}: ${e.getCause}", e.getCause)
                abFailed += name
              case e: TimeoutException =>
                task.cancel(true)
                timedOut = true
                warn(s"${name}: timed out after ${opts.timeoutSeconds}s")
                abFailed += name
            QueryTiming(name, Nil, Nil, -1, -1, Some("cluster run"))
          case Some(q) if offEngine.isDefined =>
            contents.foreach(c => checks += name -> (() => checkContents(c, name, q, conn)))
            if opts.explain then
              Files.writeString(File(outDir, s"${label}-${name}.plan").toPath, engine.explain(q))
              Files.writeString(
                File(outDir, s"${label}-${name}.off.plan").toPath,
                offEngine.get.explain(q)
              )
            val task = worker.submit(() =>
              abTiming(name, q, engine, offEngine.get, opts.runs, contents)
            )
            try
              val r = task.get(opts.timeoutSeconds.toLong, TimeUnit.SECONDS)
              info(r.logLine)
              abResults += r
            catch
              case e: ExecutionException =>
                warn(s"${name}: ${e.getCause}", e.getCause)
                abFailed += name
              case e: TimeoutException =>
                task.cancel(true)
                timedOut = true
                warn(s"${name}: timed out after ${opts.timeoutSeconds}s")
                abFailed += name
            QueryTiming(name, Nil, Nil, -1, -1, Some("A/B run"))
          case Some(q) =>
            contents.foreach(c => checks += name -> (() => checkContents(c, name, q, conn)))
            val sql = GenSQL.generateSQLFromRelation(q, addHeader = false).sql
            // Without DuckDB runs, 0 ms and -1 rows (not compared)
            def duckdbOnce(): (Double, Long) =
              if opts.engineOnly then
                (0.0, -1L)
              else
                timed(countRows(conn, sql))
            // Wall time and busy cores of one DuckDB run (DuckDB runs in this process)
            // (0 ms and 0 cores without DuckDB runs)
            def duckdbTimed(): (Double, Double) =
              if opts.engineOnly then
                (0.0, 0.0)
              else
                val cpu0    = processCpuNanos()
                val (ms, _) = duckdbOnce()
                val cpuMs   = (processCpuNanos() - cpu0) / 1000000.0
                (ms, cpuMs / math.max(ms, 0.001))
            def engineOnce(e: WvletEngine): PlannedRun = engineRun(
              e,
              unit,
              q,
              keepResult = contents.isDefined
            )
            // After the run's measurements, on this thread: not part of the engine's time budget
            def record(result: Option[EngineResult]): Unit =
              for
                c <- contents
                r <- result
              do
                c.record(name, "engine", r.schema, r.batches)
            // Wall time, busy cores (process CPU time / wall time), GC time, allocated MB,
            // planning time, live heap, and peak tracked memory of one engine run
            def engineTimed(): (EngineRun, Option[EngineResult]) =
              // A cold run's fresh engine is set up before the measurements start
              val e      = engineForRun()
              val cpu0   = processCpuNanos()
              val gc0    = gcMillis()
              val alloc0 = allocatedBytes()
              val heap   = LiveHeapProbe.start()
              val run    =
                try engineOnce(e)
                finally heap.stop()
              val cpuMs  = (processCpuNanos() - cpu0) / 1000000.0
              val timing = EngineRun(
                run.ms,
                cpuMs / math.max(run.ms, 0.001),
                (gcMillis() - gc0).toDouble,
                (allocatedBytes() - alloc0) / 1048576.0,
                run.planMs,
                heap.maxMb,
                run.peakMb,
                run.spilledMb,
                run.compileMs
              )
              (timing, run.result)
            end engineTimed
            try
              if opts.explain then
                Files.writeString(File(outDir, s"${label}-${name}.plan").toPath, engine.explain(q))
              // Engine runs share one time budget, warm-up included; DuckDB's runs don't count
              var budgetNanos                = opts.timeoutSeconds * 1000000000L
              def onWorker[A](body: => A): A =
                val start = System.nanoTime()
                val task  = worker.submit(() => body)
                try
                  task.get(math.max(0L, budgetNanos), TimeUnit.NANOSECONDS)
                catch
                  case e: ExecutionException =>
                    throw e.getCause
                  case e: TimeoutException =>
                    task.cancel(true)
                    timedOut = true
                    throw e
                finally
                  budgetNanos -= System.nanoTime() - start
              // Warm-ups: the engine's first run also computes the file statistics that later
              // runs (and queries) reuse, so its time is reported as engine_first_ms
              val (duckFirst, duckRows)     = duckdbOnce()
              val first                     = onWorker(engineOnce(engineForRun()))
              val (engineFirst, engineRows) = (first.ms, first.rows)
              record(first.result)
              runLines +=
                f"${name}\t0\t${duckFirst}%.1f\t${engineFirst}%.1f\t${first.planMs}%.1f\t\t\t${first
                    .compileMs}%.1f"
              // DuckDB and engine runs alternate, each going first every other run, so that a
              // load change on a shared machine hits both alike
              val duckRuns          = Seq.newBuilder[(Double, Double)]
              val engRuns           = Seq.newBuilder[EngineRun]
              def runEngine(): Unit =
                val (timing, result) = onWorker(engineTimed())
                engRuns += timing
                record(result)
              val jitMs = Seq.newBuilder[Long]
              (1 to opts.runs).foreach { r =>
                val jit0 = jitMillis()
                if r % 2 == 1 then
                  duckRuns += duckdbTimed()
                  runEngine()
                else
                  runEngine()
                  duckRuns += duckdbTimed()
                jitMs += jitMillis() - jit0
              }
              val duck = duckRuns.result()
              val eng  = engRuns.result()
              duck
                .zip(eng)
                .zip(jitMs.result())
                .zipWithIndex
                .foreach { case (((d, e), jit), i) =>
                  runLines +=
                    f"${name}\t${i + 1}\t${d._1}%.1f\t${e.ms}%.1f\t${e.planMs}%.1f\t${e
                        .gcMs}%.0f\t${jit}\t${e.compileMs}%.1f"
                }
              if opts.duckdbProfile && !opts.engineOnly then
                val out = File(outDir, s"${label}-${name}.duckdb.json").getAbsolutePath
                execute(conn, "set enable_profiling = 'json'")
                execute(conn, s"set profiling_output = '${out}'")
                try countRows(conn, sql)
                finally execute(conn, "pragma disable_profiling")
              val r = QueryTiming(
                name,
                duck.map(_._1).sorted,
                eng.map(_.ms).sorted,
                duckRows,
                engineRows,
                None,
                eng.map(_.cores).sorted,
                duck.map(_._2).sorted,
                eng.map(_.gcMs).sorted,
                eng.map(_.allocMb).sorted,
                eng.map(_.planMs).sorted,
                duckFirst,
                engineFirst,
                eng.map(_.liveHeapMb),
                eng.map(_.peakMb).sorted,
                eng.map(_.spilledMb).sorted
              )
              info(r.logLine)
              r
            catch
              case e: TimeoutException =>
                warn(s"${name}: timed out after ${opts.timeoutSeconds}s")
                QueryTiming(name, Nil, Nil, -1, -1, Some(s"timeout ${opts.timeoutSeconds}s"))
              case e: Throwable =>
                warn(s"${name}: ${e}", e)
                QueryTiming(name, Nil, Nil, -1, -1, Some(e.toString))
            end try
        end match
      }
      val abTimings      = abResults.result()
      val clusterTimings = clusterResults.result()
      val completed      =
        if clusterVariants.nonEmpty then
          clusterTimings.map(_.head.name).toSet
        else if offEngine.isDefined then
          abTimings.map(_.name).toSet
        else
          results.filter(_.error.isEmpty).map(_.name).toSet
      val checked =
        checks
          .result()
          .filter((name, _) => completed(name))
          .map((name, check) => name -> check())
          .toMap
      def contentsOf(name: String): ContentsCheck = checked.getOrElse(
        name,
        ContentsCheck(ContentsStatus.NotCompared)
      )
      val withContents = results.map(r => r.copy(contents = contentsOf(r.name)))
      if clusterVariants.nonEmpty then
        ClusterBench.report(label, sfLabel(opts.sf), clusterTimings, abFailed.result(), contentsOf)
      else if offEngine.isDefined then
        reportAB(
          label,
          opts,
          abTimings.map(r => r.copy(contents = contentsOf(r.name))),
          abFailed.result()
        )
      else
        report(label, opts, withContents)
        Files.writeString(
          File(outDir, s"${label}-sf${sfLabel(opts.sf)}.runs.tsv").toPath,
          (
            "query\trun\tduckdb_ms\tengine_ms\tengine_plan_ms\tengine_gc_ms\tjit_ms\tcompile_ms" +:
              runLines.result()
          ).mkString("", "\n", "\n")
        )
      clusterVariants.flatMap(_.cluster).foreach(_.close())
      if opts.contents then
        failOnContents(results.map(r => r.name -> checked.getOrElse(r.name, notCompleted)))
      withContents
    finally
      worker.shutdownNow()
      conn.close()
    end try

  end runBench

  private val notCompleted = ContentsCheck(ContentsStatus.Error, "the query did not complete")

  /** Compare the rows recorded for a query with DuckDB's */
  private def checkContents(contents: BenchContents, name: String, q: Relation, conn: Connection)(
      using Context
  ): ContentsCheck = contents.check(
    name,
    q,
    conn,
    GenSQL.generateSQLFromRelation(q, addHeader = false).sql
  )

  /** Log how many queries have each contents status, and fail if any does not match */
  private[engine] def failOnContents(checks: Seq[(String, ContentsCheck)]): Unit =
    val lines = ContentsStatus
      .values
      .toSeq
      .flatMap { s =>
        checks.filter(_._2.status == s) match
          case Nil =>
            None
          case xs =>
            Some(
              s"  ${s.label}: ${xs.size} of ${checks.size}${
                  if s == ContentsStatus.Match then
                    ""
                  else
                    xs.map((n, c) => s"\n    ${n}: ${c.detail}").mkString
                }"
            )
      }
    val maxDiff = checks.map(_._2.maxRelDiff).maxOption.getOrElse(0.0)
    val summary =
      s"Result contents vs DuckDB (empty and order_unverified are not evidence of a match; largest accepted float difference ${maxDiff}):\n${lines
          .mkString("\n")}"
    info(summary)
    if checks.isEmpty || checks.exists(_._2.status.failed) then
      throw AssertionError(summary)

  /**
    * Times one query on `on` and `off` after a warm-up of each, alternating which runs first, and
    * compares their row counts. Writing rows for `contents` counts against the query's timeout, but
    * is not timed
    */
  private def abTiming(
      name: String,
      q: Relation,
      on: WvletEngine,
      off: WvletEngine,
      runs: Int,
      contents: Option[BenchContents]
  )(using Context): ABTiming =
    // Wall and process CPU milliseconds, and rows, of one run
    def once(e: WvletEngine): (Double, Double, Long) =
      val cpu0       = processCpuNanos()
      var result     = Option.empty[EngineResult]
      val (ms, rows) = timed {
        val r = e.execute(q)
        if contents.isDefined then
          result = Some(r)
        r.numRows.toLong
      }
      val cpuMs = (processCpuNanos() - cpu0) / 1000000.0
      val tag   =
        if e eq on then
          "on"
        else
          "off"
      for
        c <- contents
        r <- result
      do
        c.record(name, tag, r.schema, r.batches)
      (ms, cpuMs, rows)
    val onRows  = once(on)._3
    val offRows = once(off)._3
    val onRuns  = Seq.newBuilder[(Double, Double)]
    val offRuns = Seq.newBuilder[(Double, Double)]
    (1 to runs).foreach { r =>
      def runOn(): Unit =
        val (ms, cpu, _) = once(on)
        onRuns += ((ms, cpu))
      def runOff(): Unit =
        val (ms, cpu, _) = once(off)
        offRuns += ((ms, cpu))
      if r % 2 == 1 then
        runOn()
        runOff()
      else
        runOff()
        runOn()
    }
    val onR  = onRuns.result()
    val offR = offRuns.result()
    ABTiming(name, onR.map(_._1), offR.map(_._1), onR.map(_._2), offR.map(_._2), onRows == offRows)

  end abTiming

  /** Logs the A/B timings and writes `target/engine-bench/<label>-sf<sf>-ab.tsv` */
  private def reportAB(
      label: String,
      opts: BenchOptions,
      results: Seq[ABTiming],
      failed: Seq[String]
  ): Unit =
    // Only the A/B optimizations: ones disabled system-wide are off in both engines
    val off                              = sys.env.getOrElse("WVLET_ENGINE_BENCH_AB", "")
    val onMs                             = results.map(_.onMs).sum
    val offMs                            = results.map(_.offMs).sum
    val onCpu                            = results.map(_.onCpuMs).sum
    val offCpu                           = results.map(_.offCpuMs).sum
    def geomean(xs: Seq[Double]): Double =
      if xs.isEmpty then
        1.0
      else
        math.exp(xs.map(math.log).sum / xs.size)
    val moved = results.sortBy(_.ratio)
    val lines = Seq.newBuilder[String]
    lines +=
      f"${label} sf=${opts.sf}, ${opts.runs} runs, off=${off}: on / off wall ${onMs /
          offMs}%.3f (${onMs}%.0f / ${offMs}%.0f ms), CPU ${onCpu /
          offCpu}%.3f, wall geomean ${geomean(results.map(_.ratio))}%.3f over ${results
          .size} queries"
    lines +=
      s"  most improved: ${moved.take(5).map(r => f"${r.name} ${r.ratio}%.2f").mkString(", ")}"
    lines +=
      s"  most regressed: ${moved
          .reverse
          .take(5)
          .map(r => f"${r.name} ${r.ratio}%.2f")
          .mkString(", ")}"
    if failed.nonEmpty then
      lines += s"  FAILED or timed out (not in the totals): ${failed.mkString(", ")}"
    val mismatched = results.filterNot(_.rowCountEqual).map(_.name)
    if mismatched.nonEmpty then
      lines += s"  ROW COUNT MISMATCH: ${mismatched.mkString(", ")}"
    info(lines.result().mkString("\n"))
    val tsv  = File("target/engine-bench", s"${label}-sf${sfLabel(opts.sf)}-ab.tsv")
    val rows =
      "query\ton_min_ms\toff_min_ms\tratio\ton_cpu_ms\toff_cpu_ms\tcpu_ratio\trow_count_equal\tcontents" +:
        results.map { r =>
          f"${r.name}\t${r.onMs}%.1f\t${r.offMs}%.1f\t${r.ratio}%.3f\t${r.onCpuMs}%.1f\t${r
              .offCpuMs}%.1f\t${r.cpuRatio}%.3f\t${r.rowCountEqual}\t${r.contents.status.label}"
        }
    Files.writeString(tsv.toPath, rows.mkString("", "\n", "\n"))
    info(s"Wrote ${tsv.getPath}")

  end reportAB

  /**
    * One query's engine runs with every optimization (on) and with the A/B optimizations disabled
    * (off), as wall and process CPU milliseconds per run
    */
  case class ABTiming(
      name: String,
      onMsPerRun: Seq[Double],
      offMsPerRun: Seq[Double],
      onCpuMsPerRun: Seq[Double],
      offCpuMsPerRun: Seq[Double],
      // Row counts of the warm-up runs only: not a contents match
      rowCountEqual: Boolean,
      contents: ContentsCheck = ContentsCheck(ContentsStatus.NotCompared)
  ):
    // The fastest run of each: load spikes on a shared machine only ever slow a run down
    def onMs: Double     = onMsPerRun.min
    def offMs: Double    = offMsPerRun.min
    def onCpuMs: Double  = onCpuMsPerRun.min
    def offCpuMs: Double = offCpuMsPerRun.min
    def ratio: Double    = onMs / math.max(offMs, 0.001)
    def cpuRatio: Double = onCpuMs / math.max(offCpuMs, 0.001)
    def logLine: String  =
      f"${name}%-4s on ${onMs}%7.1f ms  off ${offMs}%7.1f ms  (${ratio}%.2f)  CPU on ${onCpuMs}%7.1f ms  off ${offCpuMs}%7.1f ms  (${cpuRatio}%.2f)${
          if rowCountEqual then
            ""
          else
            "  ROW COUNT MISMATCH"
        }"

  private def report(label: String, opts: BenchOptions, results: Seq[QueryTiming]): Unit =
    val ok        = results.filter(_.error.isEmpty)
    val duckTotal = ok.map(_.duckdbMedian).sum
    val engTotal  = ok.map(_.engineMedian).sum
    val header    =
      s"${label} sf=${opts.sf}, ${opts.runs} runs, DuckDB threads=${opts
          .duckdbThreads
          .map(_.toString)
          .getOrElse("default")}"
    val table = Seq.newBuilder[String]
    table +=
      "| query | DuckDB median (ms) | engine median (ms) | engine / DuckDB | DuckDB busy cores | engine busy cores | engine / DuckDB CPU | engine GC (ms) | engine alloc (MB) | engine plan (ms) | engine peak (MB) | engine spilled (MB) | engine rows (count only) | contents |"
    table += "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|"
    results.foreach { r =>
      r.error match
        case Some(e) =>
          table += s"| ${r.name} | | | | | | | | | | | | error: ${e.take(80)} | |"
        case None =>
          val rows =
            if r.rowCountEqual then
              s"${r.engineRows}"
            else
              s"COUNT MISMATCH duckdb=${r.duckdbRows} engine=${r.engineRows}"
          table +=
            f"| ${r.name} | ${r.duckdbMedian}%.1f | ${r.engineMedian}%.1f | ${r.ratio}%.1fx | ${r
                .duckdbCores}%.1f | ${r.engineCores}%.1f | ${r.cpuRatio}%.1fx | ${r
                .engineGcMs}%.0f | ${r.engineAllocMb}%.0f | ${r.enginePlanMs}%.1f | ${r
                .enginePeakMb}%.0f | ${r.engineSpilledMb}%.0f | ${rows} | ${r
                .contents
                .status
                .label} |"
    }
    val duckCpu = ok.map(r => r.duckdbMedian * r.duckdbCores).sum
    val engCpu  = ok.map(r => r.engineMedian * r.engineCores).sum
    table +=
      f"| total | ${duckTotal}%.1f | ${engTotal}%.1f | ${engTotal / duckTotal}%.1fx | ${duckCpu /
          duckTotal}%.1f | ${engCpu / engTotal}%.1f | ${engCpu / duckCpu}%.1fx | ${ok
          .map(_.engineGcMs)
          .sum}%.0f | ${ok.map(_.engineAllocMb).sum}%.0f | ${ok.map(_.enginePlanMs).sum}%.1f | ${ok
          .map(_.enginePeakMb)
          .maxOption
          .getOrElse(0.0)}%.0f | ${ok.map(_.engineSpilledMb).sum}%.0f | | |"
    info(s"${header}\n${table.result().mkString("\n")}")

    val tsv   = File("target/engine-bench", s"${label}-sf${sfLabel(opts.sf)}.tsv")
    val lines =
      "query\tduckdb_median_ms\tengine_median_ms\tratio\tduckdb_rows\tengine_rows\terror\tengine_cores\tduckdb_cores\tcpu_ratio\tengine_gc_ms\tengine_alloc_mb\tengine_plan_ms\tduckdb_first_ms\tengine_first_ms\tengine_live_heap_mb\tengine_peak_mb\tengine_spilled_mb\tcontents" +:
        results.map { r =>
          f"${r.name}\t${r.duckdbMedian}%.1f\t${r.engineMedian}%.1f\t${r.ratio}%.2f\t${r
              .duckdbRows}\t${r.engineRows}\t${r.error.getOrElse("")}\t${r.engineCores}%.2f\t${r
              .duckdbCores}%.2f\t${r.cpuRatio}%.2f\t${r.engineGcMs}%.1f\t${r.engineAllocMb}%.1f\t${r
              .enginePlanMs}%.1f\t${r.duckdbFirstMs}%.1f\t${r.engineFirstMs}%.1f\t${r
              .engineLiveHeapMb}%.1f\t${r.enginePeakMb}%.1f\t${r.engineSpilledMb}%.1f\t${r
              .contents
              .status
              .label}"
        }
    Files.writeString(tsv.toPath, lines.mkString("", "\n", "\n"))
    info(s"Wrote ${tsv.getPath}")

  end report

  case class QueryTiming(
      name: String,
      duckdbMs: Seq[Double],
      engineMs: Seq[Double],
      duckdbRows: Long,
      engineRows: Long,
      error: Option[String],
      engineCoresPerRun: Seq[Double] = Nil,
      duckdbCoresPerRun: Seq[Double] = Nil,
      engineGcMsPerRun: Seq[Double] = Nil,
      engineAllocMbPerRun: Seq[Double] = Nil,
      enginePlanMsPerRun: Seq[Double] = Nil,
      duckdbFirstMs: Double = -1,
      engineFirstMs: Double = -1,
      engineLiveHeapMbPerRun: Seq[Double] = Nil,
      enginePeakMbPerRun: Seq[Double] = Nil,
      engineSpilledMbPerRun: Seq[Double] = Nil,
      contents: ContentsCheck = ContentsCheck(ContentsStatus.NotCompared)
  ):
    /** The median peak memory the engine runs reserved (MemoryContext.peakBytes) */
    def enginePeakMb: Double = median(enginePeakMbPerRun)

    /** The median MB the engine runs wrote to spill files (MemoryContext.spilledBytes) */
    def engineSpilledMb: Double = median(engineSpilledMbPerRun)

    /**
      * The largest live heap (heap used after a GC, see [[LiveHeapProbe]]) of the engine runs in
      * MB, or -1 when no GC ended during them
      */
    def engineLiveHeapMb: Double = engineLiveHeapMbPerRun.maxOption.getOrElse(-1.0)

    /**
      * The median planning time of the engine runs: model expansion and building the physical
      * operators, including plan-time subqueries and statistics reads, before any operator runs
      */
    def enginePlanMs: Double = median(enginePlanMsPerRun)

    /** The median GC time (collector time summed over the JVM's collectors) of the engine runs */
    def engineGcMs: Double = median(engineGcMsPerRun)

    /** The median MB allocated by all threads during an engine run */
    def engineAllocMb: Double = median(engineAllocMbPerRun)

    /** The median busy cores of the engine runs: process CPU time / wall time */
    def engineCores: Double = median(engineCoresPerRun)

    /** The median busy cores of the DuckDB runs */
    def duckdbCores: Double = median(duckdbCoresPerRun)

    /**
      * Engine CPU time / DuckDB CPU time (median wall time × median busy cores). With the wall-time
      * ratio, this splits the gap into work done per row and parallelism.
      */
    def cpuRatio: Double =
      (engineMedian * engineCores) / math.max(duckdbMedian * duckdbCores, 0.001)

    def duckdbMedian: Double = median(duckdbMs)
    def engineMedian: Double = median(engineMs)
    def ratio: Double        = engineMedian / math.max(duckdbMedian, 0.001)

    /** Whether the row counts are equal or DuckDB did not run (-1): not a contents match */
    def rowCountEqual: Boolean = duckdbRows < 0 || duckdbRows == engineRows
    def logLine: String        =
      f"${name}%-4s DuckDB median ${duckdbMedian}%9.1f ms  engine median ${engineMedian}%9.1f ms  (${ratio}%6.1fx)  engine min ${engineMs
          .headOption
          .getOrElse(0.0)}%9.1f ms  plan ${enginePlanMs}%7.1f ms${
          if rowCountEqual then
            ""
          else
            s"  ROW COUNT MISMATCH duckdb=${duckdbRows} engine=${engineRows}"
        }"

  end QueryTiming

  /** The scale factor as written in paths: 1 rather than 1.0, 0.1 as is */
  def sfLabel(sf: Double): String =
    if sf == sf.floor then
      sf.toLong.toString
    else
      sf.toString

  def median(xs: Seq[Double]): Double =
    if xs.isEmpty then
      0.0
    else if xs.size % 2 == 1 then
      xs(xs.size / 2)
    else
      (xs(xs.size / 2 - 1) + xs(xs.size / 2)) / 2

  /**
    * Wall time, busy cores, GC time, allocated MB, planning time, live heap MB (-1 without a GC),
    * peak tracked memory MB, and MB written to spill files of one engine run
    */
  case class EngineRun(
      ms: Double,
      cores: Double,
      gcMs: Double,
      allocMb: Double,
      planMs: Double,
      liveHeapMb: Double,
      peakMb: Double,
      spilledMb: Double,
      compileMs: Double = 0
  )

  /**
    * Plans and runs a query on an engine through [[WvletEngine.runQuery]], as
    * [[WvletEngine.execute]] does (so an OutOfMemoryError fails it with RESOURCE_EXHAUSTED and
    * stops its tasks), returning the wall time, the result rows, and the milliseconds spent
    * planning (before any operator ran). `keepResult` also returns the result itself
    */
  def plannedRun(engine: WvletEngine, q: Relation, keepResult: Boolean = false)(using
      ctx: Context
  ): PlannedRun =
    val start = System.nanoTime()
    engine.runQuery(q) { (op, memory) =>
      val planned = System.nanoTime()
      val batches = memory.drain(op)
      val rows    = readAll(batches)
      PlannedRun(
        (System.nanoTime() - start) / 1000000.0,
        rows,
        (planned - start) / 1000000.0,
        memory.peakBytes / 1048576.0,
        memory.spilledBytes / 1048576.0,
        Option.when(keepResult)(EngineResult(op.schema, batches))
      )
    }

  /**
    * Wall time, result rows, planning time, peak tracked memory, and MB written to spill files of
    * one engine run
    */
  case class PlannedRun(
      ms: Double,
      rows: Long,
      planMs: Double,
      peakMb: Double,
      spilledMb: Double,
      result: Option[EngineResult] = None,
      compileMs: Double = 0
  )

  /**
    * Read every value of every row as a boxed value, as [[countRows]] makes DuckDB's JDBC driver
    * do, so that both engines pay for handing out the whole result. Returns the row count
    */
  def readAll(batches: Seq[Batch]): Long =
    var rows = 0L
    var sink = 0L
    batches.foreach { b =>
      var c = 0
      while c < b.numColumns do
        val v = b.column(c)
        var i = 0
        while i < b.size do
          val x = v.get(i)
          if x != null then
            sink += 1
          i += 1
        c += 1
      rows += b.size
    }
    // Keep the reads from being optimized away
    if sink < 0 then
      rows - 1
    else
      rows

  /**
    * Logs and writes `target/engine-bench/<label>-sf<sf>.env.txt`: the machine, the JVM, the
    * engine's parallelism, and DuckDB's version and settings for this run
    */
  private def logEnvironment(conn: Connection, label: String, opts: BenchOptions): Unit =
    val duck = Seq.newBuilder[String]
    val st   = conn.createStatement()
    try
      val rs = st.executeQuery(
        "select 'version', version() union all select name, value from duckdb_settings() " +
          "where name in ('threads', 'memory_limit', 'preserve_insertion_order', " +
          "'parquet_metadata_cache', 'enable_external_file_cache', 'temp_directory')"
      )
      while rs.next() do
        duck += s"${rs.getString(1)}=${rs.getString(2)}"
    finally
      st.close()
    val rt    = Runtime.getRuntime
    val lines = Seq(
      s"machine: ${sys.props.getOrElse("os.name", "")} ${sys.props.getOrElse("os.arch", "")}, ${rt
          .availableProcessors()} processors",
      s"jvm: ${sys.props.getOrElse("java.vm.name", "")} ${sys
          .props
          .getOrElse("java.version", "")}, max heap ${rt.maxMemory() / 1048576} MB",
      s"engine: parallelism ${exec
          .TaskRunner
          .configuredParallelism(rt.availableProcessors())}, keys ${opts.keys}, cold ${opts
          .cold}, stats ${opts.stats}",
      s"duckdb: ${duck.result().mkString(", ")}${
          if opts.duckdbDefaults then
            " (defaults)"
          else
            ""
        }"
    )
    info(lines.mkString("Benchmark environment\n  ", "\n  ", ""))
    val out = File("target/engine-bench", s"${label}-sf${sfLabel(opts.sf)}.env.txt")
    out.getParentFile.mkdirs()
    Files.writeString(out.toPath, lines.mkString("", "\n", "\n"))

  end logEnvironment

  /**
    * A Parquet table with no unique keys, not even a sidecar file's. Only for single files: the
    * copies a folder's source makes for other scan paths read its sidecar keys again
    */
  private class UnkeyedParquetSource(name: String, path: String)
      extends catalog.ParquetSource(name, path):
    override def uniqueKeys: Seq[Seq[String]] = Nil

  /**
    * A Parquet table with no unique keys that caches its footers, for `WVLET_ENGINE_BENCH_STATS`.
    * With `footerOnly`, the statistics that only reading the data gives (string distinct counts,
    * value samples, key run lengths) are unknown; integer and date distinct counts still come from
    * the footers' min/max
    */
  private class StatsParquetSource(name: String, path: String, footerOnly: Boolean)
      extends catalog.ParquetSource(name, path, footerCache = true):
    override def uniqueKeys: Seq[Seq[String]]                      = Nil
    override def estimatedDistinct(column: String): Option[Double] =
      if footerOnly && schema.fields.exists(f => f.name == column && f.ptype == vector.PType.Str)
      then
        None
      else
        super.estimatedDistinct(column)

    override def valueCounts(column: String): Option[catalog.ValueCounts] =
      if footerOnly then
        None
      else
        super.valueCounts(column)

    override def keyRunLength(column: String): Option[Double] =
      if footerOnly then
        None
      else
        super.keyRunLength(column)

  /** Accumulated collection time of the JVM's garbage collectors */
  def gcMillis(): Long =
    var total = 0L
    java
      .lang
      .management
      .ManagementFactory
      .getGarbageCollectorMXBeans
      .forEach { b =>
        total += math.max(0L, b.getCollectionTime)
      }
    total

  /** Accumulated time of the JVM's JIT compiler threads, or 0 when the JVM can't tell */
  def jitMillis(): Long =
    val b = java.lang.management.ManagementFactory.getCompilationMXBean
    if b != null && b.isCompilationTimeMonitoringSupported then
      b.getTotalCompilationTime
    else
      0L

  /** Bytes allocated so far by all live threads, or 0 when the JVM can't tell */
  def allocatedBytes(): Long =
    java.lang.management.ManagementFactory.getThreadMXBean match
      case t: com.sun.management.ThreadMXBean if t.isThreadAllocatedMemoryEnabled =>
        t.getTotalThreadAllocatedBytes
      case _ =>
        0L

  /** CPU time of this process (every thread, GC and JIT included) */
  def processCpuNanos(): Long =
    java.lang.management.ManagementFactory.getOperatingSystemMXBean match
      case os: com.sun.management.OperatingSystemMXBean =>
        os.getProcessCpuTime
      case _ =>
        0L

  def timed(body: => Long): (Double, Long) =
    val start = System.nanoTime()
    val rows  = body
    ((System.nanoTime() - start) / 1000000.0, rows)

  def execute(conn: Connection, sql: String): Unit =
    val st = conn.createStatement()
    try st.execute(sql)
    finally st.close()

  /** Run a query and consume every row, so that DuckDB pays for producing the full result */
  def countRows(conn: Connection, sql: String): Long =
    val st = conn.createStatement()
    try
      val rs   = st.executeQuery(sql)
      val cols = rs.getMetaData.getColumnCount
      var n    = 0L
      while rs.next() do
        var i = 1
        while i <= cols do
          rs.getObject(i)
          i += 1
        n += 1
      n
    finally
      st.close()

  /** The first query of a compiled unit */
  def queryOf(unit: CompilationUnit): Option[Relation] =
    def find(e: ExecutionPlan): Option[Relation] =
      e match
        case ExecuteQuery(q: Relation) =>
          Some(q)
        case ExecuteTasks(ts) =>
          ts.iterator.flatMap(find).nextOption()
        case ExecuteSave(_, q) =>
          find(q)
        case _ =>
          None
    find(unit.executionPlan)

  /** Generate TPC-H Parquet files with DuckDB's tpch extension, once per scale factor */
  def prepareData(sf: Double): String =
    val dir = Paths.get(s"target/tpch-sf${sfLabel(sf)}").toAbsolutePath
    if tables.forall(t => Files.exists(dir.resolve(s"${t}.parquet"))) then
      dir.toString
    else
      Files.createDirectories(dir)
      Class.forName("org.duckdb.DuckDBDriver")
      val conn = DriverManager.getConnection("jdbc:duckdb:")
      try
        execute(conn, "install tpch")
        execute(conn, "load tpch")
        execute(conn, s"call dbgen(sf = ${sf})")
        tables.foreach { t =>
          val tmp = dir.resolve(s"${t}.parquet.tmp")
          execute(conn, s"copy ${t} to '${tmp}' (format parquet)")
          Files.move(tmp, dir.resolve(s"${t}.parquet"), StandardCopyOption.REPLACE_EXISTING)
        }
      finally
        conn.close()
      dir.toString

end EngineTPCHBench
