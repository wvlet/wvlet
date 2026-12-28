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
import wvlet.lang.compiler.*
import wvlet.lang.compiler.query.QueryMetric
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.compiler.query.ResumedWrite
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableAlteration
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import scala.util.Try

/** Durable writes of a cluster, which another coordinator finishes after the first one stopped */
class ClusterDurableWriteTest extends UniTest:
  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
  private val dir      = Files.createTempDirectory("wvlet-durable-write").toRealPath()
  private val Rows     = 8_000
  private val root     = ObjectUri("bucket", "exchange")

  private val source =
    val d = Files.createDirectory(dir.resolve("source"))
    val c = DriverManager.getConnection("jdbc:duckdb:")
    try (0 until 4).foreach { i =>
        c.createStatement()
          .execute(s"""copy (select i::bigint as id, (i % 7)::bigint as k
               |from range(${i * Rows / 4}, ${(i + 1) * Rows / 4}) t(i))
               |to '${d}/part-${i}.parquet' (format parquet, row_group_size 2048)""".stripMargin)
      }
    finally c.close()
    d

  private val copy     = s"from '${source}' select id, k"
  private val grouped  = s"from '${source}' group by id select id, k.sum as k"
  private val expected = (0 until Rows).map(i => Seq(i.toLong, (i % 7).toLong))

  private def options(store: MemoryObjectStore): ClusterOptions = ClusterOptions()
    .withWorkers(2)
    .withSlots(1)
    .withTasks(4)
    .withBuckets(4)
    .withPageRows(100)
    .withChunkRows(500)
    .withHeartbeatMillis(20)
    .withDurability(ExchangeDurability.Durable)
    .withExchangeStore(ExchangeStore(store, root))

  // Re-planning would merge the few rows of these queries into one task
  private val optimizer = OptimizerOptions().withDisabled(Optimization.DistributedAdaptiveBuckets)

  private class Monitor(override val resumedWrite: Option[ResumedWrite] = None)
      extends QueryProgressMonitor:
    @volatile
    var started = Option.empty[ResumedWrite]

    override def reportProgress(metric: QueryMetric): Unit                 = ()
    override def durableWriteStarted(id: String, writeId: String): Boolean =
      started = Some(ResumedWrite(writeId, id))
      true

  /** A statement that writes, as a server process runs it, and the rows its target must get */
  private trait Statement:
    val before: Seq[Seq[Long]] = Nil
    def run(cluster: LocalCluster, m: Monitor): Unit
    def rows: Seq[Seq[Long]]
    // What the write leaves besides the target
    def leftovers: Seq[String]

  private def relation(query: String): (wvlet.lang.model.plan.Relation, Context) =
    val unit = CompilationUnit.fromWvletString(query)
    val r    = compiler.compileSingleUnit(unit)
    (EngineTPCHBench.queryOf(unit).get, r.context)

  // Row sums and small literals may have other integer types
  private def rowsOf(batches: Iterator[Batch]): Seq[Seq[Long]] = batches
    .flatMap(b => Iterator.range(0, b.size).map(b.row(_).toSeq.map(_.toString.toLong)))
    .toSeq
    .sortBy(r => (r.head, r.last))

  private var targets = 0

  private class ToFolder(query: String, append: Boolean) extends Statement:
    targets += 1
    private val parent  = Files.createDirectory(dir.resolve(s"folder-${targets}"))
    private val folder  = parent.resolve("out")
    private val parquet = Map[String, Any]("format" -> "parquet")
    override val before =
      if append then
        val (q, ctx) = relation(s"from '${source}' where id < 3 select id, 100 as k")
        TableWriter(WvletEngine(), _ => None).saveToFile(s"${folder}/", q, parquet, WvletEngine())(
          using ctx
        )
        rows
      else
        Nil

    def run(cluster: LocalCluster, m: Monitor): Unit =
      val e = WvletEngine(optimizer = optimizer, accelerator = Some(ClusterAccelerator(cluster)))
      val (q, c) = relation(query)
      val ctx    = c.withQueryProgressMonitor(m)
      val w      = TableWriter(e, _ => None)
      if append then
        w.appendToFile(s"${folder}/", q, e)(using ctx)
      else
        w.saveToFile(s"${folder}/", q, parquet, e)(using ctx)

    def rows: Seq[Seq[Long]] =
      if Files.exists(folder) then
        rowsOf(ParquetSource("t", folder.toString).scan(ScanSpec()))
      else
        Nil

    def leftovers: Seq[String] = parent.toFile.list.toSeq.filter(_ != "out")

  end ToFolder

  private class ToTable(query: String, append: Boolean, exists: Boolean) extends Statement:
    targets += 1
    // The table that the statement's name means
    var table      = "t"
    var onWorkers  = true
    private val db = dir.resolve(s"db-${targets}").toString

    // Each process has its own view of the database
    def warehouse: LogWarehouse =
      val w = new LogWarehouse(db, LogWarehouse.openOrCreate(db))
      w.refresh()
      w

    if exists then
      val (q, ctx) = relation(s"from '${source}' where id < 3 select id, 100 as k")
      TableWriter(WvletEngine(), Some(warehouse)).saveTo("t", q)(using ctx)

    override val before =
      if append && exists then
        rows
      else
        Nil

    def run(cluster: LocalCluster, m: Monitor): Unit =
      val w      = warehouse
      val base   = WvletEngine(optimizer = optimizer)
      val remote = WvletEngine(
        optimizer = optimizer,
        accelerator = Some(ClusterAccelerator(cluster)),
        catalog = base.catalog
      )
      w.tables.foreach(base.catalog.register)
      val on =
        if onWorkers then
          remote
        else
          base
      val (q, c) = relation(query)
      val ctx    = c.withQueryProgressMonitor(m)
      val writer = TableWriter(base, Some(w))
      if append then
        writer.appendTo(table, q, writeEngine = on)(using ctx)
      else
        writer.saveTo(table, q, writeEngine = on)(using ctx)

    def rows: Seq[Seq[Long]] =
      val w = warehouse
      if w.tables.isEmpty then
        Nil
      else
        rowsOf(w.table("t").scan(ScanSpec()))

    def leftovers: Seq[String] = Nil

  end ToTable

  private def statements(query: String): Seq[(String, () => Statement)] = Seq(
    "save to a folder"      -> (() => ToFolder(query, append = false)),
    "append to a folder"    -> (() => ToFolder(query, append = true)),
    "save to a new table"   -> (() => ToTable(query, append = false, exists = false)),
    "replace a table"       -> (() => ToTable(query, append = false, exists = true)),
    "append to a table"     -> (() => ToTable(query, append = true, exists = true)),
    "append to a new table" -> (() => ToTable(query, append = true, exists = false))
  )

  private def isMarker(key: String): Boolean  = key.endsWith("/_commit")
  private def isPublish(key: String): Boolean = key.endsWith("/_journal/decision/publish")

  /**
    * Run `s` until `stop` says so for an object that was just written, where the process dies, or
    * goes on by itself if `isPaused`. Returns the write that it leaves
    */
  private def interrupted(s: Statement, store: MemoryObjectStore, isPaused: Boolean = false)(
      stop: String => Boolean
  ): ResumedWrite =
    val cluster = LocalCluster(WvletEngine(optimizer = optimizer), options(store))
    val m       = Monitor()
    store.afterWrite =
      (_, uri) =>
        if stop(uri.key) then
          cluster.crash()
          if !isPaused then
            throw java.io.IOException("The process is gone")
    try
      if isPaused then
        s.run(cluster, m)
      else
        intercept[Exception](s.run(cluster, m))
    finally
      store.afterWrite = (_, _) => ()
      cluster.close()
    m.started.get

  private def goOn(s: Statement, store: MemoryObjectStore, w: ResumedWrite): ClusterStats =
    val cluster = LocalCluster(WvletEngine(optimizer = optimizer), options(store))
    try
      s.run(cluster, Monitor(Some(w)))
      cluster.stats
    finally
      cluster.close()

  private def shouldHoldOnce(s: Statement): Unit =
    s.rows shouldBe (s.before ++ expected).sortBy(r => (r.head, r.last))
    s.leftovers shouldBe Nil

  private def objects(store: MemoryObjectStore): Seq[String] =
    store.keys.filter(_.contains("/exchange/")).toSeq

  Seq("a scan" -> copy, "an aggregation" -> grouped).foreach { (of, query) =>
    statements(query).foreach { (name, make) =>
      test(s"should ${name} the rows of ${of} once, whenever the coordinator stops") {
        val total = AtomicInteger()
        val whole = make()
        val store = MemoryObjectStore()
        interrupted(whole, store, isPaused = true) { key =>
          if isMarker(key) then
            total.incrementAndGet()
          false
        }
        shouldHoldOnce(whole)
        objects(store) shouldBe Nil
        (total.get() >= 4) shouldBe true

        // After each commit of a task, and once publishing is decided
        (1 to total.get()).foreach { n =>
          val s      = make()
          val old    = s.rows
          val store  = MemoryObjectStore()
          val number = AtomicInteger()
          val w      = interrupted(s, store)(k => isMarker(k) && number.incrementAndGet() == n)
          s.rows shouldBe old
          val stats = goOn(s, store, w)
          shouldHoldOnce(s)
          (stats.restoredTasks.get() >= n - 1) shouldBe true
          objects(store) shouldBe Nil
        }
        val s    = make()
        val old  = s.rows
        val left = MemoryObjectStore()
        val w    = interrupted(s, left)(isPublish)
        s.rows shouldBe old
        val stats = goOn(s, left, w)
        shouldHoldOnce(s)
        stats.tasks.get() shouldBe 0L

        // The commit landed, and the process died before it could say so
        val landed = make()
        val kept   = MemoryObjectStore()
        val l      = interrupted(landed, kept, isPaused = true)(isPublish)
        shouldHoldOnce(landed)
        goOn(landed, kept, l)
        shouldHoldOnce(landed)
      }
    }
  }

  Seq("save to a folder", "append to a folder", "replace a table", "append to a table").foreach {
    name =>
      def make(): Statement = statements(grouped).toMap.apply(name)()

      test(s"should ${name} without starting over when a worker dies") {
        val s       = make()
        val store   = MemoryObjectStore()
        val cluster = LocalCluster(
          WvletEngine(optimizer = optimizer),
          options(store).withLeaseMillis(300).withStageByStage(true)
        )
        // Stage 1 writes what stage 0 aggregated in part
        val killed = AtomicInteger(-1)
        cluster.setOnTaskStart((stage, _, _, worker) =>
          if stage == 1 && killed.compareAndSet(-1, worker) then
            cluster.killWorker(worker)
        )
        try
          s.run(cluster, Monitor())
          cluster.stats.lostWorkers.get() shouldBe 1L
          (cluster.stats.taskRetries.get() >= 1L) shouldBe true
          cluster.stats.queryRetries.get() shouldBe 0L
        finally
          cluster.close()
        shouldHoldOnce(s)
        objects(store) shouldBe Nil
      }

      // The first coordinator goes on when the second one is done
      Seq("a task committed" -> isMarker, "it decided to publish" -> isPublish).foreach {
        (when, stops) =>
          test(s"should ${name} once when a coordinator that paused after ${when} wakes up") {
            val s       = make()
            val old     = s.rows
            val store   = MemoryObjectStore()
            val first   = LocalCluster(WvletEngine(optimizer = optimizer), options(store))
            val m       = Monitor()
            val paused  = CountDownLatch(1)
            val wakesUp = CountDownLatch(1)
            store.afterWrite =
              (_, uri) =>
                if stops(uri.key) && paused.getCount > 0 then
                  paused.countDown()
                  wakesUp.await()
            @volatile
            var ended = Option.empty[Try[Unit]]
            val run   = Thread(() => ended = Some(Try(s.run(first, m))))
            run.start()
            try
              paused.await(30, TimeUnit.SECONDS) shouldBe true
              s.rows shouldBe old
              goOn(s, store, m.started.get)
              shouldHoldOnce(s)
              wakesUp.countDown()
              run.join(30_000)
              ended.isDefined shouldBe true
              s.rows shouldBe (s.before ++ expected).sortBy(r => (r.head, r.last))
            finally
              wakesUp.countDown()
              first.close()
          }
      }
  }

  Seq("save to a folder", "append to a folder", "replace a table", "append to a table").foreach {
    name =>
      Seq(
        // Before the write is known, and while what committed is read
        "takes the query up"   -> ((op: String, key: String) => key.contains("/_epochs/1")),
        "reads what committed" -> ((op: String, key: String) => key.endsWith("/files"))
      ).foreach { (when, stops) =>
        test(s"should ${name} once when a second coordinator stops as it ${when}") {
          val s     = statements(grouped).toMap.apply(name)()
          val store = MemoryObjectStore()
          val n     = AtomicInteger()
          // Two write tasks have committed
          val w =
            interrupted(s, store)(k => k.contains("/1/") && isMarker(k) && n.incrementAndGet() == 2)
          val second  = LocalCluster(WvletEngine(optimizer = optimizer), options(store))
          val stopped = AtomicInteger()
          store.beforeRequest =
            (op, uri) =>
              if stops(op, uri.key) then
                stopped.incrementAndGet()
                second.crash()
                throw java.io.IOException("The process is gone")
          try
            intercept[Exception](s.run(second, Monitor(Some(w))))
          finally
            store.beforeRequest = (_, _) => ()
            second.close()
          (stopped.get() > 0) shouldBe true
          goOn(s, store, w)
          shouldHoldOnce(s)
        }
      }
  }

  test("should not write again on the server what may have landed on the cluster") {
    Seq(true, false).foreach { append =>
      val s     = ToTable(copy, append = append, exists = true)
      val store = MemoryObjectStore()
      val w     = interrupted(s, store, isPaused = true)(isPublish)
      shouldHoldOnce(s)
      s.onWorkers = false
      intercept[WvletLangException](goOn(s, store, w)).getMessage shouldContain "look at the target"
      shouldHoldOnce(s)
    }
  }

  test("should not go on with a write whose table changed") {
    val s     = ToTable(copy, append = true, exists = true)
    val store = MemoryObjectStore()
    val w     = interrupted(s, store)(isMarker)
    s.warehouse.drop("t")
    val e = intercept[WvletLangException](goOn(s, store, w))
    e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
    s.warehouse.tables shouldBe Nil
    // It doesn't stay for others either
    intercept[WvletLangException](goOn(s, store, w))
    objects(store).filterNot(_.contains("/_epochs/")) shouldBe Nil
  }

  test("should not go on with a write whose name means another table now") {
    val s     = ToTable(copy, append = false, exists = false)
    val store = MemoryObjectStore()
    val w     = interrupted(s, store)(isMarker)
    s.table = "u"
    val e = intercept[WvletLangException](goOn(s, store, w))
    e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
    s.warehouse.tables shouldBe Nil
  }

  test("should not publish a write that its coordinator gave up") {
    val s       = ToFolder(copy, append = false)
    val store   = MemoryObjectStore()
    val cluster = LocalCluster(WvletEngine(optimizer = optimizer), options(store))
    val m       = Monitor()
    cluster.setOnTaskStart((_, task, _, _) =>
      if task == 2 then
        throw IllegalStateException("a bad row")
    )
    try intercept[Exception](s.run(cluster, m))
    finally cluster.close()
    intercept[WvletLangException](goOn(s, store, m.started.get))
    s.rows shouldBe Nil
  }

end ClusterDurableWriteTest
