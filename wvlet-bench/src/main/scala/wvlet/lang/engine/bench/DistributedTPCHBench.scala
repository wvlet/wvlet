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
import wvlet.lang.engine.distributed.*
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.cli.launcher.option
import wvlet.uni.log.LogSupport

import java.io.File
import java.nio.file.Files
import java.nio.file.StandardOpenOption
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/** The options of `engine-bench dist` */
case class DistBenchOption(
    @option(
      prefix = "--data",
      description =
        "A folder of TPC-H <table>.parquet files, or <table>/ folders of Parquet files, at " +
          "the same path on every host (required)"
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
      prefix = "--out-dir",
      description = "Folder of the reports (default target/distributed-bench)"
    )
    outDir: String = "target/distributed-bench"
):
  /** Check the options before starting a JVM */
  def validate(): Unit =
    if data.isEmpty then
      throw StatusCode.INVALID_ARGUMENT.newException("--data is required")
    if !File(data).isDirectory then
      throw StatusCode.INVALID_ARGUMENT.newException(s"--data ${data} is not a folder")
    require(runs >= 0, s"--runs must be at least 0, but got ${runs}")
    workerList
    OptimizerOptions.parse(disable)

  def workerList: Seq[String] = EngineBenchMain.list(workers)

  def disabled: Set[Optimization] = Option(disable)
    .filter(_.nonEmpty)
    .map(OptimizerOptions.parse(_).disabled)
    .getOrElse(Set.empty)

end DistBenchOption

/**
  * `engine-bench dist`: TPC-H on worker processes on several hosts against the local engine. Each
  * query's rows must match, and `<out>/tpch.tsv` gets each one's local and distributed times (best
  * of the timed runs after a warm-up) and bucket joins per run. A query that fails on either engine
  * gets its error in the `matched` column, and the next query runs. Each query's line is also
  * appended to `<out>/progress.tsv` as soon as it finishes, and `<out>/env.txt` records the command
  * line, the machine, and the cluster's settings.
  */
object DistributedTPCHBench extends LogSupport:
  private val specPath = "spec/tpch"

  private def engine(opts: DistBenchOption): WvletEngine =
    val e = WvletEngine(
      baseDir = specPath,
      optimizer = OptimizerOptions.fromSystem().withDisabled(opts.disabled.toSeq*)
    )
    EngineBench
      .tables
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
    (Seq(java, "-Xmx40g") ++ workerJvmOpts) ++
      Seq("-cp", cp, ClusterWorkerMain.getClass.getName.stripSuffix("$"))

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
      opts: DistBenchOption
  ): Unit =
    val rt    = Runtime.getRuntime
    val lines =
      command ++
        Seq(
          s"machine: ${sys.props.getOrElse("os.name", "")} ${sys
              .props
              .getOrElse("os.arch", "")}, ${rt.availableProcessors()} processors",
          s"jvm: ${sys.props.getOrElse("java.vm.name", "")} ${sys
              .props
              .getOrElse("java.version", "")}, max heap ${rt.maxMemory() / 1048576} MB",
          s"jvm flags: ${java
              .lang
              .management
              .ManagementFactory
              .getRuntimeMXBean
              .getInputArguments
              .asScala
              .filterNot(_.startsWith("-Dwvlet.engine.bench."))
              .mkString(" ")}",
          s"engine: parallelism ${TaskRunner.configuredParallelism(rt.availableProcessors())}",
          s"cluster: workers ${opts.workerList.mkString(",")}, " +
            Seq(options.slots, options.tasks, options.buckets)
              .zip(Seq("slots", "tasks", "buckets"))
              .map((v, k) => s"${k} ${v.getOrElse("default")}")
              .mkString(", ") + s", disabled ${disabledNames(opts)}"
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
    val runs        = opts.runs
    val coordinator = Option(opts.coordinator)
      .filter(_.nonEmpty)
      .getOrElse(ClusterWorkerConfig.localHostName)
    val remote = Option(opts.remoteCommand)
      .filter(_.nonEmpty)
      .map(_.split(' ').toSeq.filter(_.nonEmpty))
      .getOrElse(shipClasspath(workers, opts.workerJvmOpts))
    val token  = java.util.UUID.randomUUID().toString
    val outDir = File(opts.outDir)
    outDir.mkdirs()
    writeEnvironment(outDir, command, options, opts)
    val cluster = HttpCluster(engine(opts), options, "0.0.0.0", 0, token)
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
                WorkerLauncher.LocalProcess(jvmOptions = Seq("-Xmx32g") ++ opts.workerJvmOpts)
              else
                WorkerLauncher.Ssh(kind.stripPrefix("ssh:"), remote)
            launcher ->
              ClusterWorkerConfig(s"http://${coordinator}:${cluster.boundPort}")
                .withId(s"w${i}-${address}")
                .withAdvertisedHost(address)
                .withSlots(slots)
                .withHeartbeatMillis(options.heartbeatMillis)
          },
        token,
        outDir,
        timeoutMillis = 120_000
      )
      try runQueries(opts, cluster, outDir)
      finally launched.foreach(_.stop())
    finally
      cluster.close()
    end try

  end run

  private def runQueries(opts: DistBenchOption, cluster: HttpCluster, outDir: File): Unit =
    val runs     = opts.runs
    val local    = engine(opts)
    val dist     = engine(opts).withAccelerator(ClusterAccelerator(cluster))
    val compiler = Compiler(
      CompilerOptions(sourceFolders = List(specPath), workEnv = WorkEnv(specPath))
    )
    val names = Option(EngineBenchMain.list(opts.queries).map(_.stripSuffix(".wv")).toSet).filter(
      _.nonEmpty
    )
    val units = compiler
      .localCompilationUnits
      .filter(u => u.sourceFile.fileName.matches("q[0-9]+\\.wv"))
      .filter(u => names.forall(_.contains(u.sourceFile.fileName.stripSuffix(".wv"))))
      .sortBy(_.sourceFile.fileName.stripPrefix("q").stripSuffix(".wv").toInt)
      .map(u =>
        u.sourceFile.fileName.stripSuffix(".wv") -> BenchmarkQueries.benchUnit(u, specPath, opts.sf)
      )
    val lines    = Seq.newBuilder[String]
    val progress = File(outDir, "progress.tsv").toPath
    Files.deleteIfExists(progress)
    lines += "query\tlocal_ms\tdistributed_ms\tratio\trows\tmatched\tbucket_joins\tdigest"
    val stageLines = Seq.newBuilder[String]
    val taskLines  = Seq.newBuilder[String]
    taskLines += "query\tstage\ttask\tleased_ms\tms\tin_mb\tout_mb"
    stageLines +=
      "query\tstage\ttasks\tmax_ms\tmedian_ms\tratio\tmax_in_mb\tmedian_in_mb\tidle_slots\tlabel"
    for (name, unit) <- units do
      val compiled = compiler.compileSingleUnit(unit)
      if compiled.hasFailures then
        throw BenchFailed(s"${name}: ${compiled.failureReport}")
      given Context = compiled.context
      val query     = BenchmarkQueries
        .queryOf(unit)
        .getOrElse(
          throw BenchFailed(
            s"No query in ${name}: ${summon[Context].compilationUnit.executionPlan}"
          )
        )
      val sql = GenSQL.expand(query, summon[Context])
      def time(e: WvletEngine): Either[String, (Long, Seq[String])] =
        try
          var rows = Seq.empty[String]
          val ms   = (0 to runs).map { _ =>
            val start = System.nanoTime()
            rows = e.execute(sql).toExternalRows().map(_.mkString("|")).sorted
            (System.nanoTime() - start) / 1_000_000
          }
          Right((ms.drop(1).minOption.getOrElse(ms.head), rows))
        catch
          case NonFatal(err) =>
            Left(
              s"${err.getClass.getSimpleName}: ${err.getMessage}".replaceAll("\\s+", " ").take(200)
            )
      if opts.explain then
        Files.writeString(
          File(outDir, s"${name}.plan").toPath,
          cluster.prepare(dist.runtimePlan(query)).explain
        )
      val l =
        if opts.skipLocal then
          None
        else
          Some(time(local))
      Option(opts.beforeQuery)
        .filter(_.nonEmpty)
        .foreach { cmd =>
          val start = System.nanoTime()
          val rc    = ProcessBuilder("bash", "-c", cmd).inheritIO().start().waitFor()
          if rc != 0 then
            throw BenchFailed(s"${name}: --before-query exited with ${rc}")
          info(f"${name}: before-query command took ${(System.nanoTime() - start) / 1e9}%.1f s")
        }
      val before = cluster.stats.bucketJoins.get()
      val d      = time(dist)
      // Per run: every run plans the query again
      val bucketJoins = (cluster.stats.bucketJoins.get() - before) / (runs + 1)
      def digest(rows: Seq[String]): String =
        val md = java.security.MessageDigest.getInstance("SHA-256")
        rows.foreach(r => md.update((r + "\n").getBytes("UTF-8")))
        md.digest().take(8).map(b => f"${b & 0xff}%02x").mkString
      val lt      = l.flatMap(_.toOption).map(_._1)
      val dt      = d.toOption.map(_._1)
      val ratio   = lt.zip(dt).map((a, b) => f"${b.toDouble / a}%.2f").getOrElse("")
      val rows    = d.toOption.orElse(l.flatMap(_.toOption)).map(_._2)
      val matched =
        (l, d) match
          case (Some(Left(err)), _) =>
            s"local error: ${err}"
          case (_, Left(err)) =>
            s"error: ${err}"
          case (Some(Right((_, lr))), Right((_, dr))) =>
            (lr == dr).toString
          case _ =>
            ""
      val line =
        s"${name}\t${lt.getOrElse(-1L)}\t${dt.getOrElse(-1L)}\t${ratio}\t${rows
            .map(_.size)
            .getOrElse(-1)}\t${matched}\t${bucketJoins}\t${rows.map(digest).getOrElse("")}"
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
    val out = File(outDir, "tpch.tsv")
    Files.writeString(out.toPath, lines.result().mkString("", "\n", "\n"))
    info(
      s"Wrote ${out}; ${cluster.stats.lostWorkers.get()} lost workers, " +
        s"${cluster.stats.mergedInputs.get()} merged exchange inputs"
    )
    if cluster.stats.lostWorkers.get() != 0L then
      throw BenchFailed(s"${cluster.stats.lostWorkers.get()} workers were lost")

  end runQueries

end DistributedTPCHBench
