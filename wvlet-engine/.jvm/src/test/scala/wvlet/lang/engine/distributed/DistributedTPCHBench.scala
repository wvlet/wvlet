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
package wvlet.lang.engine.distributed

import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

import java.io.File
import java.nio.file.Files
import scala.util.control.NonFatal

/**
  * TPC-H on worker processes on several hosts against the local engine: each query's rows must
  * match, and the TSV `target/distributed-bench/tpch.tsv` gets each one's local and distributed
  * times (best of the timed runs after a warm-up) and bucket joins per run. Skipped unless
  * `WVLET_DIST_BENCH_DATA` is set:
  *
  *   - `WVLET_DIST_BENCH_DATA`: a folder of TPC-H `<table>.parquet` files, or `<table>/` folders of
  *     Parquet files read in their place, at the same path on every host
  *   - `WVLET_DIST_BENCH_WORKERS`: `local` or `ssh:<host>` per worker process, comma-separated,
  *     each with `@<address>` that other hosts reach it by (e.g.
  *     `local@10.100.64.1,ssh:spark-71f5@10.100.64.2`)
  *   - `WVLET_DIST_BENCH_COORDINATOR`: the coordinator's address for workers (default the local
  *     host name)
  *   - `WVLET_DIST_BENCH_REMOTE_COMMAND`: the command that starts `wvlet cluster worker` on ssh
  *     hosts (space-separated); by default this JVM's classpath is copied to them at the same paths
  *     and workers run on it
  *   - `WVLET_DIST_BENCH_WORKER_JVM_OPTIONS`: JVM options for every worker process
  *     (space-separated), e.g. `-Dwvlet.engine.parallelism=1`
  *   - `WVLET_DIST_BENCH_SF`: the data's scale factor (default 1), which q11 depends on
  *   - `WVLET_DIST_BENCH_DISABLE`: optimizations to turn off on the coordinator (comma-separated)
  *   - `WVLET_DIST_BENCH_MERGE_JOINS`: `true` to merge joins of sorted sources over sorted
  *     exchanges (`ClusterOptions.mergeJoins`)
  *   - `WVLET_DIST_BENCH_SORT_MERGE_ROWS`: the build rows from which `distributed_sort_merge_join`
  *     sorts a join's exchanges (default never)
  *   - `WVLET_DIST_BENCH_WAIT_FOR_JOIN_INPUTS`: `true` for `ClusterOptions.waitForJoinInputs` (a
  *     partitioned join waits for its streaming inputs, so a hot probe bucket can split)
  *   - `WVLET_DIST_BENCH_HEARTBEAT_MILLIS`: the cluster's heartbeat (default 100 ms)
  *   - `WVLET_DIST_BENCH_STAGES`: `true` to also write `target/distributed-bench/stages.tsv`, each
  *     stage's slowest and median task time, largest and median bytes read per task, and slots idle
  *     while its last task ran, from each query's last run ([[QueryTimings]]), and `tasks.tsv`,
  *     each committed task's lease time (from the query's first lease), lease-to-commit time, and
  *     bytes read and written
  *   - `WVLET_DIST_BENCH_EXPLAIN`: `true` to also write each query's stages to
  *     `target/distributed-bench/<query>.plan`
  *   - `WVLET_DIST_BENCH_SLOTS`, `_TASKS`, `_BUCKETS`, `_RUNS`, `_QUERIES`: task slots per worker
  *     (default a slot per 2 of this host's engine threads, as a worker process takes), tasks per
  *     stage, buckets, timed runs (default 2; 0 times one cold run), and query names (default all)
  *   - `WVLET_DIST_BENCH_BEFORE_QUERY`: a shell command run before each query's distributed runs,
  *     outside their timing (e.g. dropping the page caches of every host); the bench fails if it
  *     exits non-zero
  *   - `WVLET_DIST_BENCH_LOCAL`: `false` to skip the local engine runs; the `digest` column (of the
  *     sorted result rows) then compares results with another configuration's TSV
  *
  * A query that fails on either engine gets its error in the `matched` column, and the next query
  * runs. Each query's line is also appended to `target/distributed-bench/progress.tsv` as soon as
  * it finishes.
  */
class DistributedTPCHBench extends UniTest:
  private def env(name: String): Option[String] = sys.env.get(s"WVLET_DIST_BENCH_${name}")

  env("DATA") match
    case None =>
      test("distributed TPC-H benchmark") {
        ignore("Set WVLET_DIST_BENCH_DATA to run the distributed benchmark")
      }
    case Some(data) =>
      test("distributed TPC-H benchmark")(run(data))

  private def workerJvmOptions: Seq[String] = env("WORKER_JVM_OPTIONS")
    .toSeq
    .flatMap(_.split(' '))
    .filter(_.nonEmpty)

  private def engine(data: String): WvletEngine =
    val off = env("DISABLE").map(OptimizerOptions.parse(_).disabled).getOrElse(Set.empty)
    val e   = WvletEngine(
      baseDir = "spec/tpch",
      optimizer = OptimizerOptions.fromSystem().withDisabled(off.toSeq*)
    )
    EngineTPCHBench
      .tables
      .foreach { t =>
        val folder = File(data, t)
        val path   =
          if folder.isDirectory then
            folder
          else
            File(data, s"${t}.parquet")
        e.catalog.registerParquet(t, path.getAbsolutePath)
      }
    e

  /**
    * Copy this JVM's classpath to every ssh host at the same paths (`rsync -R`), and start remote
    * workers with this JVM's java on it
    */
  private def shipClasspath(workers: Seq[String]): Seq[String] =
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
          fail(s"rsync to ${host} failed")
      }
    val java = ProcessHandle.current().info().command().get()
    (Seq(java, "-Xmx40g") ++ workerJvmOptions) ++
      Seq("-cp", cp, ClusterWorkerMain.getClass.getName.stripSuffix("$"))

  private def run(data: String): Unit =
    val slots = env("SLOTS")
      .map(_.toInt)
      .getOrElse(ClusterOptions.sizedSlots(TaskRunner.default.parallelism))
    val workers = env("WORKERS").getOrElse("local@127.0.0.1").split(',').toSeq.map(_.trim)
    val base    = ClusterOptions()
      .withWorkers(workers.size)
      .withSlots(slots)
      .withTasks(env("TASKS").map(_.toInt).getOrElse(workers.size * slots))
      .withBuckets(env("BUCKETS").map(_.toInt).getOrElse(64))
      .withLeaseMillis(60_000)
      .withHeartbeatMillis(env("HEARTBEAT_MILLIS").map(_.toLong).getOrElse(100L))
      .withTaskTimings(env("STAGES").contains("true"))
    val options = env("SORT_MERGE_ROWS")
      .map(r => base.withSortMergeRows(r.toDouble))
      .getOrElse(base)
      .withMergeJoins(env("MERGE_JOINS").contains("true"))
      .withWaitForJoinInputs(env("WAIT_FOR_JOIN_INPUTS").contains("true"))
    val runs        = env("RUNS").map(_.toInt).getOrElse(2)
    val coordinator = env("COORDINATOR").getOrElse(ClusterWorkerConfig.localHostName)
    val remote  = env("REMOTE_COMMAND").map(_.split(' ').toSeq).getOrElse(shipClasspath(workers))
    val token   = java.util.UUID.randomUUID().toString
    val outDir  = File("target/distributed-bench")
    val cluster = HttpCluster(engine(data), options, "0.0.0.0", 0, token)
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
                WorkerLauncher.LocalProcess(jvmOptions = Seq("-Xmx32g") ++ workerJvmOptions)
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
      try
        val local    = engine(data)
        val dist     = engine(data).withAccelerator(ClusterAccelerator(cluster))
        val compiler = Compiler(
          CompilerOptions(sourceFolders = List("spec/tpch"), workEnv = WorkEnv("spec/tpch"))
        )
        val names = env("QUERIES").map(_.split(',').toSet)
        val units = compiler
          .localCompilationUnits
          .filter(u => u.sourceFile.fileName.matches("q[0-9]+\\.wv"))
          .filter(u => names.forall(_.contains(u.sourceFile.fileName.stripSuffix(".wv"))))
          .sortBy(_.sourceFile.fileName.stripPrefix("q").stripSuffix(".wv").toInt)
          .map(u =>
            u.sourceFile.fileName.stripSuffix(".wv") ->
              EngineTPCHBench.benchUnit(u, "spec/tpch", env("SF").map(_.toDouble).getOrElse(1.0))
          )
        val lines = Seq.newBuilder[String]
        outDir.mkdirs()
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
            fail(s"${name}: ${compiled.failureReport}")
          given Context = compiled.context
          val query     = EngineTPCHBench
            .queryOf(unit)
            .getOrElse(
              fail(s"No query in ${name}: ${summon[Context].compilationUnit.executionPlan}")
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
                  s"${err.getClass.getSimpleName}: ${err.getMessage}"
                    .replaceAll("\\s+", " ")
                    .take(200)
                )
          if env("EXPLAIN").contains("true") then
            outDir.mkdirs()
            Files.writeString(
              File(outDir, s"${name}.plan").toPath,
              cluster.prepare(dist.runtimePlan(query)).explain
            )
          val l =
            if env("LOCAL").contains("false") then
              None
            else
              Some(time(local))
          env("BEFORE_QUERY").foreach { cmd =>
            val start = System.nanoTime()
            val rc    = ProcessBuilder("bash", "-c", cmd).inheritIO().start().waitFor()
            if rc != 0 then
              fail(s"${name}: WVLET_DIST_BENCH_BEFORE_QUERY exited with ${rc}")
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
          Files.writeString(
            progress,
            line + "\n",
            java.nio.file.StandardOpenOption.CREATE,
            java.nio.file.StandardOpenOption.APPEND
          )
          // A failed run may leave the previous query's timings
          cluster
            .coordinator
            .lastQueryTimings
            .filter(_ => d.isRight)
            .foreach { t =>
              t.skew
                .foreach { s =>
                  stageLines +=
                    f"${name}\t${s.stage}\t${s.tasks}\t${s.maxMillis}%.0f\t${s
                        .medianMillis}%.0f\t" +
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
        if env("STAGES").contains("true") then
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
        cluster.stats.lostWorkers.get() shouldBe 0L
      finally
        launched.foreach(_.stop())
      end try
    finally
      cluster.close()
    end try

  end run

end DistributedTPCHBench
