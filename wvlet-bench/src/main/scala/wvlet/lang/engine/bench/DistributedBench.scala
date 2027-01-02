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
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.RemoteS3
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.distributed.*
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.Relation
import wvlet.uni.cli.launcher.option
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.log.LogSupport

import java.io.File
import java.nio.file.Files
import java.nio.file.StandardOpenOption
import scala.util.control.NonFatal

/** The options of `engine-bench dist` */
case class DistBenchOption(
    @option(prefix = "--suite", description = "The queries to run: tpch or tpcds (default tpch)")
    suite: String = "tpch",
    @option(
      prefix = "--data",
      description =
        "A folder of the suite's <table>.parquet files, or <table>/ folders of Parquet files, at " +
          "the same path on every host, or s3://<bucket>/<prefix>, which this process and the " +
          "workers sign in to on their own (required)"
    )
    data: String = "",
    @option(
      prefix = "--workers",
      description =
        "Comma-separated worker processes, local or ssh:<host>, each with @<address> that " +
          "other hosts reach it by, e.g. local@10.100.64.1,ssh:spark-71f5@10.100.64.2 " +
          "(default local@127.0.0.1)"
    )
    workers: String = "local@127.0.0.1",
    @option(
      prefix = "--coordinator",
      description = "The coordinator's address for workers (default this host's name)"
    )
    coordinator: String = "",
    @option(
      prefix = "--remote-command",
      description =
        "The command that starts `wvlet cluster worker` on ssh hosts (space-separated); by " +
          "default this JVM's class path is copied to them at the same paths and workers run on it"
    )
    remoteCommand: String = "",
    @option(
      prefix = "--worker-jvm-opt",
      description =
        "A JVM option for every worker process, e.g. --worker-jvm-opt=-Dwvlet.engine" +
          ".parallelism=1 (repeatable)"
    )
    workerJvmOpts: Seq[String] = Nil,
    @option(prefix = "--sf", description = "The data's scale factor, which q11 depends on (1)")
    sf: Double = 1.0,
    @option(prefix = "--queries", description = "Comma-separated queries, e.g. q1,q6 (default all)")
    queries: String = "",
    @option(
      prefix = "--runs",
      description = "Timed runs per query after one warm-up (default 2; 0 times one cold run)"
    )
    runs: Int = 2,
    @option(
      prefix = "--disable",
      description = "Comma-separated optimizations to turn off on the coordinator"
    )
    disable: String = "",
    @option(
      prefix = "--slots",
      description =
        "Task slots per worker (default a slot per 2 of this host's engine threads, as a " +
          "worker process takes)"
    )
    slots: Option[Int] = None,
    @option(prefix = "--tasks", description = "Tasks per stage (default workers x slots)")
    tasks: Option[Int] = None,
    @option(prefix = "--buckets", description = "Hash buckets of exchanges (default 64)")
    buckets: Int = 64,
    @option(prefix = "--heartbeat-millis", description = "The cluster's heartbeat (default 100)")
    heartbeatMillis: Long = 100L,
    @option(
      prefix = "--merge-joins",
      description = "Merge joins of sorted sources over sorted exchanges"
    )
    mergeJoins: Boolean = false,
    @option(
      prefix = "--sort-merge-rows",
      description =
        "The build rows from which distributed_sort_merge_join sorts a join's exchanges " +
          "(default never)"
    )
    sortMergeRows: Option[Double] = None,
    @option(
      prefix = "--wait-for-join-inputs",
      description =
        "A partitioned join waits for its streaming inputs, so a hot probe bucket can split"
    )
    waitForJoinInputs: Boolean = false,
    @option(
      prefix = "--stages",
      description =
        "Also write stages.tsv (each stage's slowest and median task, bytes read per task, " +
          "and slots idle while its last task ran) and tasks.tsv, from each query's last run"
    )
    stages: Boolean = false,
    @option(prefix = "--explain", description = "Write each query's stages to <out>/<query>.plan")
    explain: Boolean = false,
    @option(
      prefix = "--before-query",
      description =
        "A shell command run before each query's distributed runs, outside their timing " +
          "(e.g. dropping every host's page caches); the bench fails if it exits non-zero"
    )
    beforeQuery: String = "",
    @option(
      prefix = "--skip-local",
      description =
        "Skip the local engine runs; compare results with another configuration's TSV by " +
          "its digest column"
    )
    skipLocal: Boolean = false,
    @option(
      prefix = "--expected-rows",
      description =
        "A folder that `engine-bench duckdb-rows` wrote: compare each query's distributed rows " +
          "with DuckDB's there (the contents column); a mismatch fails the bench"
    )
    expectedRows: String = "",
    @option(
      prefix = "--write-to",
      description =
        "Instead of the suite's queries, time writing --write-query to new tables of the " +
          "L-Store database here: a folder that every host shares, or s3://<bucket>/<prefix>, " +
          "which this process and the workers sign in to on their own"
    )
    writeTo: String = "",
    @option(
      prefix = "--write-query",
      description = "The Wvlet query whose rows --write-to writes (default 'from lineitem')"
    )
    writeQuery: String = DistBenchOption.DefaultWriteQuery,
    @option(
      prefix = "--s3-endpoint",
      description =
        "The endpoint of the S3 server of --data or --write-to, such as http://10.0.0.1:7070"
    )
    s3Endpoint: Option[String] = None,
    @option(
      prefix = "--out-dir",
      description = "Folder of the reports (default target/distributed-bench)"
    )
    outDir: String = "target/distributed-bench"
) extends LogSupport:
  /** Check the options before starting a JVM */
  def validate(): Unit =
    if data.isEmpty then
      throw StatusCode.INVALID_ARGUMENT.newException("--data is required")
    if !isRemoteData && !File(data).isDirectory then
      throw StatusCode.INVALID_ARGUMENT.newException(s"--data ${data} is not a folder")
    DistributedBench.suiteOf(suite)
    if expectedRows.nonEmpty && !File(expectedRows).isDirectory then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"--expected-rows ${expectedRows} is not a folder")
    if expectedRows.nonEmpty &&
      File(expectedRows).getCanonicalFile == File(outDir, "rows").getCanonicalFile
    then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"--expected-rows ${expectedRows} is where the distributed rows are written")
    if expectedRows.nonEmpty then
      DuckDBRows.checkRowsOf(File(expectedRows), suite, sf)
    if workerJvmOpts.nonEmpty && remoteCommand.nonEmpty && workerList.exists(_.startsWith("ssh:"))
    then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          "--worker-jvm-opt doesn't reach the ssh workers that --remote-command starts: give the " +
            "options in that command"
        )
    if s3Endpoint.isDefined && !isRemoteData && writeTo.isEmpty then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException("--s3-endpoint needs --write-to, or --data on s3://")
    if writeTo.isEmpty then
      if writeQuery != DistBenchOption.DefaultWriteQuery then
        throw StatusCode.INVALID_ARGUMENT.newException("--write-query needs --write-to")
    else if expectedRows.nonEmpty || queries.nonEmpty || stages || explain then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          "--write-to runs none of the suite's queries, so it can't take --queries, " +
            "--expected-rows, --stages, or --explain"
        )
    if runs < 0 then
      throw StatusCode.INVALID_ARGUMENT.newException(s"--runs must be at least 0, but got ${runs}")
    workerList.foreach { w =>
      val (kind, at) = w.span(_ != '@')
      if !(kind == "local" || kind.startsWith("ssh:") && kind.length > 4) || at.count(_ == '@') > 1
      then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"--workers: ${w} is not local or ssh:<host>, with an optional @<address>")
    }
    disabled

  end validate

  /** Run --before-query's command, if there is one, before `what` */
  private[bench] def runBeforeQuery(what: String): Unit =
    if beforeQuery.nonEmpty then
      val start = System.nanoTime()
      val rc    = ProcessBuilder("bash", "-c", beforeQuery).inheritIO().start().waitFor()
      if rc != 0 then
        throw BenchFailed(s"${what}: --before-query exited with ${rc}")
      info(f"${what}: before-query command took ${(System.nanoTime() - start) / 1e9}%.1f s")

  def workerList: Seq[String] = EngineBenchMain.list(workers)

  /** Whether --data is on S3, not in a folder */
  private[bench] def isRemoteData: Boolean = data.startsWith("s3://")

  /** The settings of the S3 server of --data and --write-to */
  private[bench] def s3Settings: S3Settings =
    s3Endpoint.fold(S3Settings.default)(S3Settings.default.withPathStyle(true).withEndpoint(_))

  def disabled: Set[Optimization] = OptimizerOptions.parse(disable).disabled

end DistBenchOption

object DistBenchOption:
  private[bench] val DefaultWriteQuery = "from lineitem"

/**
  * `engine-bench dist`: TPC-H or TPC-DS on worker processes on several hosts against the local
  * engine. Each query's rows must match, and `<out>/<suite>.tsv` gets each one's local and
  * distributed times (best of the timed runs after a warm-up) and bucket joins per run. A query
  * that fails on either engine gets its error in the `matched` column, and the next query runs.
  * Each query's line is also appended to `<out>/progress.tsv` as soon as it finishes, and
  * `<out>/env.txt` records the command line, the machine, and the cluster's settings. `<out>/rows`
  * keeps each query's distributed rows.
  */
object DistributedBench extends LogSupport:
  /** The suites that run on a cluster */
  private[bench] def suiteOf(name: String): EngineBenchMain.Suite = EngineBenchMain
    .suites
    .get(name)
    .filter(s => s.name == "tpch" || s.name == "tpcds")
    .getOrElse(
      throw StatusCode.INVALID_ARGUMENT.newException(s"--suite ${name} is not tpch or tpcds")
    )

  /** A suite's query, expanded for the engines, with the context it compiled in */
  private[bench] case class SuiteQuery(name: String, query: Relation, context: Context)

  /** Compile a suite's queries at a scale factor, all of them without `names` */
  private[bench] def queriesOf(
      suite: EngineBenchMain.Suite,
      names: Seq[String],
      sf: Double
  ): Seq[SuiteQuery] =
    val specPath = suite.specPath
    val compiler = Compiler(
      CompilerOptions(sourceFolders = List(specPath), workEnv = WorkEnv(specPath))
    )
    val units = compiler
      .localCompilationUnits
      .filter(_.sourceFile.fileName.matches("q[0-9]+\\.wv"))
      .map(u => u.sourceFile.fileName.stripSuffix(".wv") -> u)
    val wanted  = names.map(_.stripSuffix(".wv"))
    val unknown = wanted.filterNot(units.map(_._1).toSet)
    if unknown.nonEmpty then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"--queries: no ${unknown.mkString(", ")} in ${specPath}")
    units
      .filter((name, _) => wanted.isEmpty || wanted.contains(name))
      .sortBy((name, _) => BenchmarkQueries.queryNumber(name))
      .map { (name, u) =>
        val unit     = BenchmarkQueries.benchUnit(u, specPath, sf)
        val compiled = compiler.compileSingleUnit(unit)
        if compiled.hasFailures then
          throw BenchFailed(s"${name}: ${compiled.failureReport}")
        val query = BenchmarkQueries
          .queryOf(unit)
          .getOrElse(
            throw BenchFailed(
              s"No query in ${name}: ${compiled.context.compilationUnit.executionPlan}"
            )
          )
        SuiteQuery(name, GenSQL.expand(query, compiled.context), compiled.context)
      }

  end queriesOf

  private def engine(opts: DistBenchOption): WvletEngine =
    val suite = suiteOf(opts.suite)
    val e     = WvletEngine(
      baseDir = suite.specPath,
      optimizer = OptimizerOptions.fromSystem().withDisabled(opts.disabled.toSeq*)
    )
    if opts.isRemoteData then
      remoteTables(opts).foreach((t, path) =>
        e.catalog.register(ParquetSource(t, path, s3 = opts.s3Settings))
      )
    else
      suite
        .tablesIn(opts.data)
        .foreach { t =>
          val folder = File(opts.data, t)
          val path   =
            if folder.isDirectory then
              folder
            else
              File(opts.data, s"${t}.parquet")
          e.catalog.registerParquet(t, path.getAbsolutePath)
        }
    e

  end engine

  /** The tables of --data on S3, each with its file or the glob of its folder's files */
  private def remoteTables(opts: DistBenchOption): Seq[(String, String)] =
    val root  = opts.data.stripSuffix("/")
    val store = ObjectStore.s3(RemoteS3.config(opts.s3Settings))
    val keys  =
      try store.list(ObjectUri.parse(s"${root}/"), recursive = true).map(_.uri.toString)
      finally store.close()
    val tables = tablesOf(root, keys)
    if tables.isEmpty then
      throw StatusCode.INVALID_ARGUMENT.newException(s"--data ${opts.data} has no Parquet files")
    tables

  /** The tables of the objects at `uris` under `root`, as [[remoteTables]] */
  private[bench] def tablesOf(root: String, uris: Seq[String]): Seq[(String, String)] =
    uris
      .filter(u => u.startsWith(s"${root}/") && u.endsWith(".parquet"))
      .map(_.stripPrefix(s"${root}/").split('/'))
      .collect {
        case Array(file) =>
          file.stripSuffix(".parquet") -> s"${root}/${file}"
        case Array(table, _) =>
          table -> s"${root}/${table}/*.parquet"
      }
      .distinct
      .sorted

  // The heap of every worker that this command starts, on this host or another
  private val workerHeap = "-Xmx32g"

  /**
    * Copy this JVM's class path to every ssh host at the same paths (`rsync -R`), and start remote
    * workers with this JVM's java on it
    */
  private def shipClasspath(workers: Seq[String], workerJvmOpts: Seq[String]): Seq[String] =
    val cp    = WorkerLauncher.LocalProcess.currentClasspath
    val files = cp.split(File.pathSeparator).toSeq.filter(f => File(f).exists())
    workers
      .map(_.split('@').head)
      .filter(_.startsWith("ssh:"))
      .distinct
      .foreach { w =>
        val host = w.stripPrefix("ssh:")
        val p    = ProcessBuilder((Seq("rsync", "-aROL") ++ files :+ s"${host}:/")*)
          .inheritIO()
          .start()
        if p.waitFor() != 0 then
          throw BenchFailed(s"rsync to ${host} failed")
      }
    val java = ProcessHandle.current().info().command().get()
    (Seq(java, workerHeap) ++ workerJvmOpts) ++
      Seq("-cp", cp, ClusterWorkerMain.getClass.getName.stripSuffix("$"))

  /**
    * The start of a command that gives a remote worker the TLS files this process uses, by absolute
    * path since it starts in another folder
    */
  private[bench] def tlsEnv(tls: Option[ClusterTlsConfig]): Seq[String] = tls
    .toSeq
    .flatMap { t =>
      def file(name: String, path: String) = s"${name}=${File(path).getAbsolutePath}"
      Seq("env", file(ClusterTlsConfig.CertEnv, t.cert), file(ClusterTlsConfig.KeyEnv, t.key)) ++
        t.ca.map(file(ClusterTlsConfig.CaEnv, _))
    }

  private def disabledNames(opts: DistBenchOption): String = opts
    .disabled
    .toSeq
    .map(_.name)
    .sorted
    .mkString(",")

  private def writeEnvironment(
      outDir: File,
      command: Seq[String],
      options: ClusterOptions,
      opts: DistBenchOption,
      tls: Boolean
  ): Unit =
    val rt    = Runtime.getRuntime
    val lines =
      command ++ EngineBench.machineLines ++
        Seq(
          s"engine: parallelism ${TaskRunner.configuredParallelism(rt.availableProcessors())}",
          s"cluster: workers ${opts.workerList.mkString(",")}, " +
            Seq(options.slots, options.tasks, options.buckets)
              .zip(Seq("slots", "tasks", "buckets"))
              .map((v, k) => s"${k} ${v.getOrElse("default")}")
              .mkString(", ") + s", TLS ${tls}, disabled ${disabledNames(opts)}",
          s"worker jvm: ${
              if opts.remoteCommand.isEmpty then
                (workerHeap +: opts.workerJvmOpts).mkString(" ")
              else
                s"${(workerHeap +: opts.workerJvmOpts).mkString(" ")} on this host, ${opts
                    .remoteCommand} on the others"
            }"
        )
    info(lines.mkString("Benchmark environment\n  ", "\n  ", ""))
    Files.writeString(File(outDir, "env.txt").toPath, lines.mkString("", "\n", "\n"))

  end writeEnvironment

  /** Run the benchmark; `command` holds the command lines for env.txt */
  def run(opts: DistBenchOption, command: Seq[String]): Unit =
    val slots   = opts.slots.getOrElse(ClusterOptions.sizedSlots(TaskRunner.default.parallelism))
    val workers = opts.workerList
    val base    = ClusterOptions()
      .withWorkers(workers.size)
      .withSlots(slots)
      .withTasks(opts.tasks.getOrElse(workers.size * slots))
      .withBuckets(opts.buckets)
      .withLeaseMillis(60_000)
      .withHeartbeatMillis(opts.heartbeatMillis)
      .withTaskTimings(opts.stages)
    val options = opts
      .sortMergeRows
      .map(base.withSortMergeRows)
      .getOrElse(base)
      .withMergeJoins(opts.mergeJoins)
      .withWaitForJoinInputs(opts.waitForJoinInputs)
    val coordinator = Option(opts.coordinator)
      .filter(_.nonEmpty)
      .getOrElse(ClusterWorkerConfig.localHostName)
    val tls    = ClusterTlsConfig.fromEnv()
    val remote =
      tlsEnv(tls) ++
        Option(opts.remoteCommand)
          .filter(_.nonEmpty)
          .map(_.split(' ').toSeq.filter(_.nonEmpty))
          .getOrElse(shipClasspath(workers, opts.workerJvmOpts))
    val token  = java.util.UUID.randomUUID().toString
    val outDir = File(opts.outDir)
    outDir.mkdirs()
    writeEnvironment(outDir, command, options, opts, tls.isDefined)
    val cluster = HttpCluster(
      engine(opts),
      options,
      "0.0.0.0",
      0,
      ClusterToken(token),
      tls.map(ClusterTls(_))
    )
    val scheme =
      if tls.isDefined then
        "https"
      else
        "http"
    try
      val launched = WorkerLauncher.startAll(
        cluster,
        workers
          .zipWithIndex
          .map { (w, i) =>
            val (kind, address) =
              w.split('@') match
                case Array(k, a) =>
                  (k, a)
                case _ =>
                  (w, "127.0.0.1")
            val launcher =
              if kind == "local" then
                WorkerLauncher.LocalProcess(jvmOptions = workerHeap +: opts.workerJvmOpts)
              else
                WorkerLauncher.Ssh(kind.stripPrefix("ssh:"), remote)
            launcher ->
              ClusterWorkerConfig(s"${scheme}://${coordinator}:${cluster.boundPort}")
                .withId(s"w${i}-${address}")
                .withAdvertisedHost(address)
                .withSlots(slots)
                .withHeartbeatMillis(options.heartbeatMillis)
          },
        token,
        outDir,
        timeoutMillis = 120_000
      )
      try
        if opts.writeTo.isEmpty then
          runQueries(opts, cluster, outDir)
        else
          val local = engine(opts)
          DistributedWriteBench.run(
            opts,
            cluster,
            local,
            local.withAccelerator(ClusterAccelerator(cluster)),
            outDir
          )
      finally launched.foreach(_.stop())
    finally
      cluster.close()
    end try

  end run

  /** Keep a query's distributed rows, and compare them with DuckDB's if there are expected ones */
  private def checkRows(
      opts: DistBenchOption,
      rowsDir: File,
      name: String,
      q: Relation,
      result: Either[String, EngineResult]
  )(using Context): ContentsCheck =
    val file = File(rowsDir, s"${name}.rows")
    Files.deleteIfExists(file.toPath)
    result match
      case Left(_) if opts.expectedRows.isEmpty =>
        ContentsCheck(ContentsStatus.NotCompared)
      case Left(_) =>
        ContentsCheck(ContentsStatus.Error, "the query did not complete")
      case Right(r) =>
        comparison {
          BenchContents.writeEngine(file, r.schema, r.batches)
          if opts.expectedRows.isEmpty then
            ContentsCheck(ContentsStatus.NotCompared)
          else
            DuckDBRows.compareWith(File(opts.expectedRows), name, q, file)
        }

  end checkRows

  // An OutOfMemoryError too: a comparison that didn't finish must not lose the timings
  private def comparison(body: => ContentsCheck): ContentsCheck =
    try
      body
    catch
      case e: Throwable =>
        ContentsCheck(ContentsStatus.Error, e.toString)

  private def runQueries(opts: DistBenchOption, cluster: HttpCluster, outDir: File): Unit =
    val runs    = opts.runs
    val local   = engine(opts)
    val dist    = engine(opts).withAccelerator(ClusterAccelerator(cluster))
    val suite   = suiteOf(opts.suite)
    val rowsDir = File(outDir, "rows")
    rowsDir.mkdirs()
    val localDir = File(outDir, "local-rows")
    localDir.mkdirs()
    val lines    = Seq.newBuilder[String]
    val progress = File(outDir, "progress.tsv").toPath
    Files.deleteIfExists(progress)
    lines +=
      "query\tlocal_ms\tdistributed_ms\tratio\trows\tmatched\tbucket_joins\tdigest\tcontents\trun_ms"
    val stageLines = Seq.newBuilder[String]
    val taskLines  = Seq.newBuilder[String]
    taskLines += "query\tstage\ttask\tleased_ms\tms\tin_mb\tout_mb"
    stageLines +=
      "query\tstage\ttasks\tmax_ms\tmedian_ms\tratio\tmax_in_mb\tmedian_in_mb\tidle_slots\tlabel"
    val checks = Seq.newBuilder[(String, ContentsCheck)]
    val unlike = Seq.newBuilder[String]
    for SuiteQuery(name, sql, context) <- queriesOf(
        suite,
        EngineBenchMain.list(opts.queries),
        opts.sf
      )
    do
      given Context = context
      // The times include reading every value, as in the other benchmarks, but not turning the rows
      // into sorted text
      def time(e: WvletEngine): Either[String, (Seq[Double], Seq[String], EngineResult)] =
        try
          var result: EngineResult = null
          val ms                   = (0 to runs).map { _ =>
            val start = System.nanoTime()
            result = e.execute(sql)
            EngineBench.readAll(result.batches)
            (System.nanoTime() - start) / 1e6
          }
          Right((ms, result.toExternalRows().map(_.mkString("|")).sorted, result))
        catch
          case NonFatal(err) =>
            Left(
              s"${err.getClass.getSimpleName}: ${err.getMessage}".replaceAll("\\s+", " ").take(200)
            )
      if opts.explain then
        Files.writeString(
          File(outDir, s"${name}.plan").toPath,
          cluster.prepare(dist.runtimePlan(sql)).explain
        )
      val l =
        if opts.skipLocal then
          None
        else
          Some(time(local))
      opts.runBeforeQuery(name)
      val before = cluster.stats.bucketJoins.get()
      val d      = time(dist)
      // Per run: every run plans the query again
      val bucketJoins                   = (cluster.stats.bucketJoins.get() - before) / (runs + 1)
      def best(ms: Seq[Double]): Double = ms.drop(1).minOption.getOrElse(ms.head)
      def print(ms: Double): String     = f"${ms}%.1f"
      def digest(rows: Seq[String]): String =
        val md = java.security.MessageDigest.getInstance("SHA-256")
        rows.foreach(r => md.update((r + "\n").getBytes("UTF-8")))
        md.digest().take(8).map(b => f"${b & 0xff}%02x").mkString
      val lt      = l.flatMap(_.toOption).map(x => best(x._1))
      val dt      = d.toOption.map(x => best(x._1))
      val ratio   = lt.zip(dt).map((a, b) => f"${b / a}%.2f").getOrElse("")
      val rows    = d.toOption.map(_._2)
      val check   = checkRows(opts, rowsDir, name, sql, d.map(_._3))
      val matched =
        (l, d) match
          case (Some(Right((_, lr, local))), Right((_, dr, _))) =>
            if lr == dr then
              "true"
            else
              // Sums of doubles depend on the order of the rows
              val c = comparison {
                BenchContents.writeEngine(
                  File(localDir, s"${name}.rows"),
                  local.schema,
                  local.batches
                )
                DuckDBRows.compareWith(localDir, name, sql, File(rowsDir, s"${name}.rows"))
              }
              if c.status.failed then
                info(s"${name}, local and distributed: ${c.detail}")
              if c.status == ContentsStatus.Error then
                s"not compared: ${c.detail}".replaceAll("\\s+", " ")
              else
                (!c.status.failed).toString
          case (Some(Left(local)), Left(err)) =>
            s"error: ${err}; local error: ${local}"
          case (Some(Left(local)), _) =>
            s"local error: ${local}"
          case (_, Left(err)) =>
            s"error: ${err}"
          case _ =>
            ""
      if matched.nonEmpty && matched != "true" then
        unlike += name
      checks += name -> check
      if check.detail.nonEmpty then
        info(s"${name}: ${check.detail}")
      val line =
        s"${name}\t${lt.fold("-1")(print)}\t${dt.fold("-1")(print)}\t${ratio}\t${rows
            .map(_.size)
            .getOrElse(-1)}\t${matched}\t${bucketJoins}\t${rows.map(digest).getOrElse("")}\t${check
            .status
            .label}\t${d.toOption.map(_._1.map(print).mkString(",")).getOrElse("")}"
      info(line)
      lines += line
      Files.writeString(progress, line + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND)
      // A failed run may leave the previous query's timings
      cluster
        .coordinator
        .lastQueryTimings
        .filter(_ => d.isRight)
        .foreach { t =>
          t.skew
            .foreach { s =>
              stageLines +=
                f"${name}\t${s.stage}\t${s.tasks}\t${s.maxMillis}%.0f\t${s.medianMillis}%.0f\t" +
                  f"${s.ratio}%.1f\t${s.maxInputBytes / 1e6}%.1f\t${s.medianInputBytes /
                      1e6}%.1f\t" + f"${s.idleSlots}%.1f\t${s.label}"
            }
          val start = t.tasks.map(_.leasedNanos).minOption.getOrElse(0L)
          t.tasks
            .sortBy(x => (x.stage, x.task))
            .foreach { x =>
              taskLines +=
                f"${name}\t${x.stage}\t${x.task}\t${(x.leasedNanos - start) / 1e6}%.0f\t" +
                  f"${x.nanos / 1e6}%.0f\t${x.inputBytes / 1e6}%.1f\t${x.outputBytes / 1e6}%.1f"
            }
        }
    end for
    if opts.stages then
      Files.writeString(
        File(outDir, "stages.tsv").toPath,
        stageLines.result().mkString("", "\n", "\n")
      )
      Files.writeString(
        File(outDir, "tasks.tsv").toPath,
        taskLines.result().mkString("", "\n", "\n")
      )
    val out = File(outDir, s"${suite.name}.tsv")
    Files.writeString(out.toPath, lines.result().mkString("", "\n", "\n"))
    info(
      s"Wrote ${out}; ${cluster.stats.lostWorkers.get()} lost workers, " +
        s"${cluster.stats.mergedInputs.get()} merged exchange inputs"
    )
    if cluster.stats.lostWorkers.get() != 0L then
      throw BenchFailed(s"${cluster.stats.lostWorkers.get()} workers were lost")
    def failures(names: Seq[String], other: String): Option[String] =
      Option.when(names.nonEmpty)(
        s"Queries that failed or differ from ${other}: ${names.mkString(", ")}"
      )
    val messages =
      Option.when(
        opts.expectedRows.nonEmpty &&
          checks.result().forall(_._2.status == ContentsStatus.NotCompared)
      )(s"${opts.expectedRows} holds rows for none of the queries") ++
        failures(checks.result().filter(_._2.status.failed).map(_._1), "DuckDB's rows") ++
        failures(unlike.result(), "the local engine's rows")
    if messages.nonEmpty then
      throw BenchFailed(messages.mkString("; "))

  end runQueries

end DistributedBench
