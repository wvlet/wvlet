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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.exec.EndedUsage
import wvlet.lang.engine.SpooledResult
import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.api.v1.query.ResourceUsage
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.query.QueryMetric
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.compiler.query.InputMeter
import wvlet.lang.compiler.query.QueryResources
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.ScanSplits
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.exec.MorselOp
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.exec.ScanOp
import wvlet.lang.engine.exec.ThreadPoolRunner
import wvlet.lang.engine.vector.*
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.sql.DriverManager
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import scala.jdk.CollectionConverters.*

/** What the engine counts of a query's resources, on this process and on a cluster */
class QueryResourcesTest extends UniTest:
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = List("spec/tpch"), workEnv = WorkEnv("spec/tpch"))
  )

  private def engine(): WvletEngine =
    val e = WvletEngine(baseDir = "spec/tpch")
    EngineTPCHBench
      .tables
      .foreach(t => e.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet"))
    e

  private class Counting(meter: InputMeter = InputMeter.none) extends QueryProgressMonitor:
    val counted                                            = QueryResources(meter)
    override def resources: Option[QueryResources]         = Some(counted)
    override def reportProgress(metric: QueryMetric): Unit = ()

  private val runner = ThreadPoolRunner(4)

  override def afterAll: Unit = runner.shutdown()

  private class Limit(max: Long) extends InputMeter:
    val sum                              = java.util.concurrent.atomic.AtomicLong()
    override def read(bytes: Long): Unit = sum.addAndGet(bytes)
    override def check(): Unit           =
      if sum.get() > max then
        throw StatusCode.RESOURCE_EXHAUSTED.newException("over the limit")

  // 4 batches of 100 rows of 8 bytes, whose number it doesn't tell before
  private class Untold(isSplit: Boolean) extends TableSource:
    val read                         = java.util.concurrent.atomic.AtomicInteger()
    val name: String                 = "untold"
    val schema: Schema               = Schema(IndexedSeq(Field("k", PType.Int64)))
    private def batch(k: Int): Batch =
      read.incrementAndGet()
      Batch(Array(LongVec(PType.Int64, Array.tabulate(100)(i => i.toLong), null)), 100)

    def scan(spec: ScanSpec): Iterator[Batch]                   = (0 until 4).iterator.map(batch)
    override def canSplit: Boolean                              = isSplit
    override def scanSplits(spec: ScanSpec): Option[ScanSplits] =
      Option.when(isSplit)(
        ScanSplits((0 until 4).map(k => () => Iterator.single(batch(k))), () => ())
      )

  test("should count a scan of unknown size for the limits as its rows come") {
    for isSplit <- Seq(false, true) do
      def run(limit: Limit, source: Untold = Untold(isSplit)): ResourceUsage =
        val counted = QueryResources(limit)
        QueryToken.asCountedQuery(counted)(_ =>
          val scan = ScanOp(source, source.schema, None, None)
          val op   =
            if isSplit then
              MorselOp(scan, x => x, source.schema, runner)
            else
              scan
          try op.drain()
          finally op.close()
        )
        counted.usage
      val all   = Limit(Long.MaxValue)
      val usage = run(all)
      all.sum.get() shouldBe 3200L
      // It isn't what the scan read, so the usage doesn't tell it
      usage.inputBytes shouldBe None
      val stopped = Untold(isSplit)
      intercept[WvletLangException](run(Limit(800), stopped)).statusCode shouldBe
        StatusCode.RESOURCE_EXHAUSTED
      // The second batch is over the limit, and no other is read. Threads may read all splits first.
      if !isSplit then
        stopped.read.get() shouldBe 2
      run(Limit(3200))
  }

  test("should count rows of unknown size that are read ahead of their tasks once") {
    val source =
      new Untold(isSplit = false):
        override def estimatedRows: Option[Long]                           = Some(400L)
        override def scanned(spec: ScanSpec): (Option[Long], Option[Long]) = (None, None)
    val limit = Limit(Long.MaxValue)
    QueryToken.asCountedQuery(QueryResources(limit)) { _ =>
      val op = MorselOp(
        Seq(
          MorselOp.Segment(
            ScanOp(source, source.schema, None, None),
            x => x,
            rangeRows = Some(() => MorselOp.MinProbePairs)
          )
        ),
        source.schema,
        runner,
        Nil,
        Nil,
        Nil,
        None,
        Nil,
        Nil,
        Nil
      )
      try op.drain().map(_.size).sum shouldBe 400
      finally op.close()
      op.slicedParts > 0 shouldBe true
    }
    limit.sum.get() shouldBe 3200L
  }

  // Run a query of spec/tpch, and return what was counted
  private def counted(query: String)(run: Context ?=> Relation => Unit): ResourceUsage =
    countedUnit(compiler.localCompilationUnits.find(_.sourceFile.fileName == s"${query}.wv").get)(
      run
    )

  private def countedUnit(unit: CompilationUnit)(run: Context ?=> Relation => Unit): ResourceUsage =
    val compiled = compiler.compileSingleUnit(unit).context
    val monitor  = Counting()
    val ctx      = compiled.withQueryProgressMonitor(monitor)
    run(using ctx)(GenSQL.expand(EngineTPCHBench.queryOf(unit).get, ctx))
    EndedUsage.of(monitor.counted)

  private def usageOf(e: WvletEngine, query: String): ResourceUsage =
    counted(query)(q => e.execute(q))

  private def rowsOf(tables: String*): Long =
    val e = engine()
    tables.map(t => e.catalog.find(t).get.estimatedRows.get).sum

  test("should count the rows of the tables that a query reads, once each") {
    usageOf(engine(), "q3").inputRows shouldBe Some(rowsOf("customer", "orders", "lineitem"))
  }

  test("should count a query whose rows are pulled one batch at a time") {
    val e        = engine()
    val streamed =
      counted("q3") { q =>
        val stream = e.openStream(q)
        Iterator.continually(stream.next()).takeWhile(_ != null).foreach(_ => ())
        stream.close()
      }
    streamed.inputRows shouldBe usageOf(engine(), "q3").inputRows
    streamed.cpuNanos.exists(_ > 0) shouldBe true
    streamed.peakMemoryBytes.exists(_ > 0) shouldBe true
  }

  test("should read the same input on a cluster as on this process") {
    val local   = Seq("q1", "q3", "q15").map(q => q -> usageOf(engine(), q))
    val e       = engine()
    val cluster = LocalCluster(e, ClusterOptions().withWorkers(2).withWorkerThreads(2))
    try
      val distributed = e.withAccelerator(ClusterAccelerator(cluster, ModeOptions.distributed))
      local.foreach { (q, l) =>
        val c = usageOf(distributed, q)
        (q, c.inputRows) shouldBe (q, l.inputRows)
        Seq(l, c).foreach { u =>
          u.cpuNanos.exists(_ > 0) shouldBe true
          u.inputBytes.exists(_ > 0) shouldBe true
          u.peakMemoryBytes.exists(_ > 0) shouldBe true
          u.spilledBytes.isDefined shouldBe true
        }
      }
    finally
      cluster.close()
  }

  // 20480 rows in 10 row groups of 2048, with ascending ids
  private lazy val rowGroups: String =
    val dir  = Files.createDirectories(Paths.get("target/engine-test").toAbsolutePath)
    val path = dir.resolve("query_resources.parquet")
    Files.deleteIfExists(path)
    Class.forName("org.duckdb.DuckDBDriver")
    val conn = DriverManager.getConnection("jdbc:duckdb:")
    try conn
        .createStatement()
        .execute(
          s"copy (select range as id, range % 7 as k from range(20480)) to '${path}' (format parquet, row_group_size 2048)"
        )
    finally conn.close()
    path.toString

  test("should count only the row groups that a query reads") {
    def rowsRead(q: String): Option[Long] =
      val u =
        countedUnit(CompilationUnit.fromWvletString(s"from '${rowGroups}' ${q}"))(q =>
          WvletEngine().execute(q)
        )
      u.inputBytes.exists(_ > 0) shouldBe !u.inputRows.contains(0L)
      u.inputRows
    rowsRead("select id, k") shouldBe Some(20480L)
    rowsRead("where id < 4096 select id, k") shouldBe Some(4096L)
    // Fewer than two row groups are read as one part
    rowsRead("where id < 100 select id, k") shouldBe Some(2048L)
    rowsRead("where id < 0 select id, k") shouldBe Some(0L)
    rowsRead("select id, k limit 10").exists(_ < 20480L) shouldBe true
  }

  test("should not tell what a query used when a task was lost with its worker") {
    val e       = engine()
    val cluster = LocalCluster(e, ClusterOptions().withWorkers(2).withWorkerThreads(2))
    val lost    = AtomicBoolean()
    cluster.setOnAttemptStart((_, i) =>
      if lost.compareAndSet(false, true) then
        cluster.killWorker(i)
    )
    try
      usageOf(
        e.withAccelerator(ClusterAccelerator(cluster, ModeOptions.distributed)),
        "q3"
      ) shouldBe ResourceUsage.unknown
      lost.get() shouldBe true
    finally
      cluster.close()
  }

  // The usage of a query on a cluster of one worker, which reports its finished tasks through
  // `report`: it takes the attempt and what sends the report. With `folder` the workers write the
  // rows there
  private def usageWithReports(query: String, threads: Int, folder: Option[Path] = None)(
      report: (AttemptId, () => Unit) => Unit
  ): ResourceUsage =
    val e                             = engine()
    val o                             = ClusterOptions().withWorkers(1).withWorkerThreads(threads)
    var worker: Option[ClusterWorker] = None
    val transport                     =
      new PageTransport:
        def fetcher(w: WorkerInfo, task: ProducerTask, attempt: Int, consumer: String) =
          PageTransport.direct(
            worker.get.output,
            AttemptId(task.query, task.stage, task.task, attempt),
            consumer,
            o.heartbeatMillis,
            1
          )
    val c         = ClusterCoordinator(e, o, transport)
    val reporting =
      new SwitchedCoordinator(c):
        override def complete(
            worker: String,
            attempt: AttemptId,
            stats: IndexedSeq[BucketStats],
            keys: Map[Int, KeyStats],
            files: Seq[WrittenFile],
            used: ResourceUsage
        ): Unit = report(attempt, () => super.complete(worker, attempt, stats, keys, files, used))
    val w = ClusterWorker(WorkerInfo("w0", "local/w0"), e, reporting, transport, o)
    worker = Some(w)
    w.start()
    val wrote = AtomicBoolean()
    try
      val cluster =
        new QueryCluster:
          def stats: ClusterStats                                          = c.stats
          def optimizer: OptimizerOptions                                  = e.optimizer
          def options: ClusterOptions                                      = c.options
          def prepare(plan: RuntimePlan): ClusterPlan                      = c.prepare(plan)
          def run(plan: ClusterPlan, cancel: ClusterCancel): SpooledResult = c.run(plan, cancel)
          def write(plan: ClusterPlan, write: ClusterWrite, cancel: ClusterCancel): Unit =
            wrote.set(true)
            c.write(plan, write, cancel)
      val distributed = e.withAccelerator(ClusterAccelerator(cluster, ModeOptions.distributed))
      folder match
        case None =>
          usageOf(distributed, query)
        case Some(to) =>
          val u =
            counted(query)(q =>
              TableWriter(distributed, _ => None).saveToFile(
                s"${to}/",
                q,
                Map("format" -> "parquet"),
                distributed
              )
            )
          wrote.get() shouldBe true
          u
    finally
      w.close()
      c.close()
    end try

  end usageWithReports

  test("should count a task once when a worker reports it twice") {
    val u =
      usageWithReports("q3", 1) { (_, report) =>
        report()
        report()
      }
    u.inputRows shouldBe Some(rowsOf("customer", "orders", "lineitem"))
  }

  private def shouldCountLateReports(query: String, folder: => Option[Path]): Unit =
    val local  = usageOf(engine(), query).inputRows
    val stages = ConcurrentHashMap.newKeySet[Int]()
    usageWithReports(query, 4, folder) { (a, report) =>
      stages.add(a.stage)
      report()
    }
    local.isDefined shouldBe true
    (stages.size > 1) shouldBe true
    val counted = stages
      .asScala
      .toSeq
      .sorted
      .map { late =>
        late ->
          usageWithReports(query, 4, folder) { (a, report) =>
            if a.stage == late then
              Thread.sleep(50)
            report()
          }.inputRows
      }
    counted shouldBe counted.map((s, _) => s -> local)

  test("should count the tasks of each stage when they are reported after their rows were read") {
    shouldCountLateReports("q15", None)
  }

  test("should count the tasks of each stage of a write when they are reported late") {
    val dir = Files.createTempDirectory(
      Files.createDirectories(Paths.get("target/engine-test").toAbsolutePath),
      "late-reports"
    )
    val n = java.util.concurrent.atomic.AtomicInteger()
    shouldCountLateReports("q15", Some(dir.resolve(s"w${n.incrementAndGet()}")))
  }

  test("should fail a query by itself once it may not read on") {
    def run(limit: Limit): Unit =
      val unit = compiler.localCompilationUnits.find(_.sourceFile.fileName == "q1.wv").get
      val ctx  = compiler.compileSingleUnit(unit).context.withQueryProgressMonitor(Counting(limit))
      engine().execute(GenSQL.expand(EngineTPCHBench.queryOf(unit).get, ctx))(using ctx)
    val all = Limit(Long.MaxValue)
    run(all)
    (all.sum.get() > 0) shouldBe true
    val e = intercept[WvletLangException](run(Limit(0)))
    e.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
    // The control: exactly what it reads
    run(Limit(all.sum.get()))
  }

  test("should charge a thread's time to one query at a time") {
    val bean = java.lang.management.ManagementFactory.getThreadMXBean
    // CPU time as it is compared below, whatever else the machine runs
    def spin(millis: Long): Unit =
      val until = bean.getCurrentThreadCpuTime + millis * 1000000
      while bean.getCurrentThreadCpuTime < until do
        (
      )
    val outer = QueryResources()
    val inner = QueryResources()
    val start = bean.getCurrentThreadCpuTime
    QueryToken.asCountedQuery(outer) { _ =>
      spin(30)
      // Of another query, as when a worker's task runs a task of another one while it waits
      QueryToken.asCountedQuery(inner)(_ => spin(30))
      // Inside the same query
      QueryToken.asQuery(_ => spin(30))
    }
    val all = bean.getCurrentThreadCpuTime - start
    val o   = outer.usage.cpuNanos.get
    val i   = inner.usage.cpuNanos.get
    (o + i <= all) shouldBe true
    // Without double counting, and with nothing lost
    (o + i >= all * 9 / 10) shouldBe true
    (o > i) shouldBe true
  }

end QueryResourcesTest
