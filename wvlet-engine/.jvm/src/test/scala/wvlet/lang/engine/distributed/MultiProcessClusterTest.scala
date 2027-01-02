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

import wvlet.lang.compiler.Context
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.model.plan.Relation
import wvlet.lang.api.v1.frontend.ClusterWorkerStatus
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.engine.EngineConformance
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.catalog.IcebergWarehouse
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.io.File
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable.ListBuffer

/**
  * TPC-H and TPC-DS on 3 worker processes (child JVMs started by [[WorkerLauncher.LocalProcess]])
  * must return DuckDB's rows, and a worker process that dies in the middle of a query must not
  * change them.
  */
class MultiProcessClusterTest extends UniTest:
  private val token  = "multi-process-token"
  private val logDir = File("target/multi-process-cluster")

  private def withCluster[A](
      options: ClusterOptions,
      haltOnTask: Option[String] = None,
      optimizer: OptimizerOptions = OptimizerOptions()
  )(f: (HttpCluster, Seq[LaunchedWorker]) => A): A =
    val coordinator = WvletEngine(optimizer = optimizer)
    val cluster     = HttpCluster(coordinator, options, "127.0.0.1", 0, ClusterToken(token))
    try
      val launcher = WorkerLauncher.LocalProcess(jvmOptions = Seq("-Xmx1g"))
      val configs  = (0 until options.workers).map { i =>
        val c = ClusterWorkerConfig(s"http://127.0.0.1:${cluster.boundPort}")
          .withId(s"p${cluster.boundPort}-${i}")
          .withHost("127.0.0.1")
          .withAdvertisedHost("127.0.0.1")
          .withSlots(options.taskSlots)
          .withHeartbeatMillis(options.heartbeatMillis)
          .withSpoolDir(File(logDir, s"spool-${cluster.boundPort}-${i}").getAbsolutePath)
        // Whichever worker takes the task's first attempt halts; the next attempt runs elsewhere
        launcher -> haltOnTask.fold(c)(c.withHaltOnTask)
      }
      val workers = WorkerLauncher.startAll(cluster, configs, token, logDir)
      try f(cluster, workers)
      finally workers.foreach(_.stop())
    finally
      cluster.close()

  test("should run TPC-H, also from L-Store tables, and TPC-DS on worker processes") {
    withCluster(
      ClusterOptions()
        .withWorkers(3)
        .withSlots(2)
        .withTasks(3)
        .withBuckets(8)
        .withPageRows(512)
        .withBufferBytes(64 << 10)
        .withSpillAfterMillis(10)
    ) { (cluster, workers) =>
      val suites = Seq(
        EngineConformance.tpch(
          OptimizerOptions(),
          declaredKeys = true,
          accelerator = Some(ClusterAccelerator(cluster))
        ),
        EngineConformance.tpcds("spec/tpcds", accelerator = Some(ClusterAccelerator(cluster))),
        // From L-Store tables with several files, a delete file, and a renamed column
        LogTpchTables.conformance(LogTpchTables.create(), ClusterAccelerator(cluster))
      )
      try
        val mismatches =
          for
            c    <- suites
            unit <- c.units
            r    <- c.run(unit)
            if !r.matched
          yield s"${r.name}: ${r.message}"
        if mismatches.nonEmpty then
          fail(mismatches.mkString("\n"))
      finally
        suites.foreach(_.close())
      workers.forall(_.isAlive) shouldBe true
      cluster.stats.lostWorkers.get() shouldBe 0L
      cluster.stats.processBound.get() shouldBe 0L
      cluster.stats.tasks.get() > cluster.stats.queries.get() shouldBe true
    }
  }

  test("should finish a query when a worker process dies running a leaf task") {
    withCluster(
      ClusterOptions()
        .withWorkers(3)
        .withSlots(1)
        .withTasks(3)
        .withBuckets(4)
        .withBroadcastRows(0)
        .withBroadcastBytes(0)
        .withPageRows(100)
        .withChunkRows(500)
        .withHeartbeatMillis(50),
      haltOnTask = Some("0.1"),
      // Stage 0 of q3, whose task halts, is a probe side that distributed_adaptive_broadcast
      // would merge into its join
      optimizer = OptimizerOptions().withDisabled(Optimization.DistributedAdaptiveBroadcast)
    ) { (cluster, workers) =>
      val tpch = EngineConformance.tpch(
        OptimizerOptions(),
        declaredKeys = true,
        accelerator = Some(ClusterAccelerator(cluster))
      )
      try
        val unit = tpch.units.find(_.sourceFile.fileName == "q3.wv").get
        tpch
          .run(unit)
          .foreach { r =>
            if !r.matched then
              fail(s"${r.name}: ${r.message}")
          }
      finally
        tpch.close()
      workers.count(!_.isAlive) shouldBe 1
      cluster.stats.lostWorkers.get() shouldBe 1L
      cluster.stats.taskRetries.get() + cluster.stats.queryRetries.get() >= 1L shouldBe true
    }
  }

  test("should write a folder from worker processes while one of them dies") {
    writeWhileOneDies { (dir, e, query, ctx) =>
      TableWriter(e, _ => None).saveToFile(s"${dir}/out/", query, Map("format" -> "parquet"), e)(
        using ctx
      )
      java.nio.file.Files.list(dir.resolve("out")).count() > 1L shouldBe true
      ParquetSource("t", s"${dir}/out")
    }
  }

  test("should write an L-Store table from worker processes while one of them dies") {
    writeWhileOneDies { (dir, e, query, ctx) =>
      val root = s"${dir}/db"
      val w    = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
      TableWriter(WvletEngine(), _ => Some(w)).saveTo("t", query, writeEngine = e)(using ctx)
      // Every file there is the table's
      val files = w.catalog.database.list("data/")
      files.size > 1 shouldBe true
      w.catalog.head shouldBe 1L
      val view = w.catalog.latest
      view.files(view.tableNamed("t", None).get._1).map(_._2.file.path).toSet shouldBe files.toSet
      w.table("t")
    }
  }

  test("should write an Iceberg table from worker processes while one of them dies") {
    writeWhileOneDies { (dir, e, query, ctx) =>
      val w = IcebergWarehouse(s"${dir}/warehouse")
      TableWriter(WvletEngine(), _ => Some(w)).saveTo("t", query, writeEngine = e)(using ctx)
      w.table("t")
    }
  }

  // Runs `write` for a query that reads 12000 rows, on three worker processes of which one halts as
  // it starts a write task, and checks the rows of the table that it returns
  private def writeWhileOneDies(
      write: (java.nio.file.Path, WvletEngine, Relation, Context) => TableSource
  ): Unit =
    val dir  = java.nio.file.Files.createTempDirectory("wvlet-multi-process-write").toRealPath()
    val rows = 12_000
    try
      val c = java.sql.DriverManager.getConnection("jdbc:duckdb:")
      try c
          .createStatement()
          .execute(s"""copy (select i::bigint as id, 'n' || i as name from range(${rows}) t(i))
               |to '${dir}/source.parquet' (format parquet, row_group_size 2048)""".stripMargin)
      finally c.close()
      withCluster(
        ClusterOptions()
          .withWorkers(3)
          .withSlots(1)
          .withTasks(3)
          .withChunkRows(500)
          .withHeartbeatMillis(50)
          .withLeaseMillis(1_000),
        haltOnTask = Some("0.1")
      ) { (cluster, workers) =>
        val unit = CompilationUnit.fromWvletString(s"from '${dir}/source.parquet' select id, name")
        val ctx  =
          Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
            .compileSingleUnit(unit)
            .context
        val e       = WvletEngine(accelerator = Some(ClusterAccelerator(cluster)))
        val written = write(dir, e, EngineTPCHBench.queryOf(unit).get, ctx)
        workers.count(!_.isAlive) shouldBe 1
        cluster.stats.resultRows.get() shouldBe 0L
        written
          .scan(ScanSpec())
          .flatMap(b => Iterator.range(0, b.size).map(i => (b.row(i)(0), b.row(i)(1).toString)))
          .toSeq
          .sortBy(_._1.asInstanceOf[Long]) shouldBe (0 until rows).map(i => (i.toLong, s"n${i}"))
      }
    finally
      FileSystem.deleteRecursively(IOPath.parse(dir.toString))
    end try
  end writeWhileOneDies

  test("should retry no query while every worker process restarts under load") {
    val options = ClusterOptions()
      .withWorkers(2)
      .withSlots(2)
      .withTasks(3)
      .withBuckets(4)
      .withPageRows(512)
      .withHeartbeatMillis(50)
    withCluster(options) { (cluster, workers) =>
      val clients      = Executors.newFixedThreadPool(3)
      val stop         = AtomicBoolean()
      val runs         = AtomicInteger()
      val replacements = ListBuffer[LaunchedWorker]()
      try
        val load = Seq("q1.wv", "q3.wv", "q9.wv").map { name =>
          clients.submit { () =>
            val tpch = EngineConformance.tpch(
              OptimizerOptions(),
              declaredKeys = true,
              accelerator = Some(ClusterAccelerator(cluster))
            )
            try
              val unit = tpch.units.find(_.sourceFile.fileName == name).get
              Iterator
                .continually(tpch.run(unit).filterNot(_.matched).map(_.message))
                .tapEach(_ => runs.incrementAndGet())
                .takeWhile(_ => !stop.get())
                .flatten
                .toSeq
            finally
              tpch.close()
          }
        }
        def ranMore(n: Int): Unit =
          val until = runs.get() + n
          while runs.get() < until && !load.exists(_.isDone) do
            Thread.sleep(20)
        ranMore(3)
        workers.foreach { w =>
          val config = w.config.withId(s"${w.config.id.get}-new")
          // It doesn't wait for this worker, as the cluster has others
          replacements ++=
            WorkerLauncher.startAll(
              cluster,
              Seq(WorkerLauncher.LocalProcess(jvmOptions = Seq("-Xmx1g")) -> config),
              token,
              logDir
            )
          def status   = cluster.coordinator.members.get(config.id.get).map(_._1)
          val deadline = System.currentTimeMillis() + 60_000
          while !status.contains(ClusterWorkerStatus.ACTIVE) &&
            System.currentTimeMillis() < deadline
          do
            Thread.sleep(10)
          status shouldBe Some(ClusterWorkerStatus.ACTIVE)
          // SIGTERM alone: Process.destroy closes stdin too, which stops the worker at once
          w.process.toHandle.destroy()
          w.process.waitFor(60, TimeUnit.SECONDS) shouldBe true
          w.process.exitValue() shouldBe 0
          ranMore(3)
        }
        stop.set(true)
        load.flatMap(_.get(60, TimeUnit.SECONDS)) shouldBe Nil
        cluster.stats.lostWorkers.get() shouldBe 0L
        cluster.stats.taskRetries.get() shouldBe 0L
        cluster.stats.queryRetries.get() shouldBe 0L
      finally
        stop.set(true)
        clients.shutdownNow()
        replacements.foreach(_.stop())
      end try
    }
  }

end MultiProcessClusterTest
