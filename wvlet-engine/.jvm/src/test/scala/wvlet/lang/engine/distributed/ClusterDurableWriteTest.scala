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
import wvlet.lang.engine.catalog.IcebergWarehouse
import wvlet.lang.engine.catalog.ObjectDatabase
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.StoreAccess
import wvlet.lang.engine.catalog.TableAlteration
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.iceberg.Iceberg
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.http.HttpMethod
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributeView
import java.nio.file.attribute.FileTime
import java.sql.DriverManager
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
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

  /** The view of `store` that one process has, which runs `before` ahead of each request */
  private class ViewOf(store: ObjectStore)(before: () => Unit) extends ObjectStore:
    private def ask[A](request: ObjectStore => A): A =
      before()
      request(store)

    override def head(uri: ObjectUri)                                 = ask(_.head(uri))
    override def get(uri: ObjectUri)                                  = ask(_.get(uri))
    override def getRange(uri: ObjectUri, offset: Long, length: Long) = ask(
      _.getRange(uri, offset, length)
    )

    override def put(uri: ObjectUri, content: Array[Byte], contentType: String) = ask(
      _.put(uri, content, contentType)
    )

    override def putIfAbsent(uri: ObjectUri, content: Array[Byte], contentType: String) = ask(
      _.putIfAbsent(uri, content, contentType)
    )

    override def putIfMatch(
        uri: ObjectUri,
        content: Array[Byte],
        version: String,
        contentType: String
    ) = ask(_.putIfMatch(uri, content, version, contentType))

    override def list(uri: ObjectUri, recursive: Boolean)             = ask(_.list(uri, recursive))
    override def delete(uri: ObjectUri)                               = ask(_.delete(uri))
    override def newOutputStream(uri: ObjectUri, contentType: String) = ask(
      _.newOutputStream(uri, contentType)
    )

    override def presign(uri: ObjectUri, method: HttpMethod, expiresSeconds: Long) = ask(
      _.presign(uri, method, expiresSeconds)
    )

    // Clusters send none of these
    private def unused                     = throw UnsupportedOperationException()
    override def headAsync(uri: ObjectUri) = unused
    override def getAsync(uri: ObjectUri)  = unused
    override def getRangeAsync(uri: ObjectUri, offset: Long, length: Long)           = unused
    override def putAsync(uri: ObjectUri, content: Array[Byte], contentType: String) = unused
    override def putIfAbsentAsync(uri: ObjectUri, content: Array[Byte], contentType: String) =
      unused

    override def putIfMatchAsync(
        uri: ObjectUri,
        content: Array[Byte],
        version: String,
        contentType: String
    ) = unused

    override def listAsync(uri: ObjectUri, recursive: Boolean) = unused
    override def deleteAsync(uri: ObjectUri)                   = unused

  end ViewOf

  // The view of a process, all of whose threads wait from `paused` until `wakesUp`
  private def pausing(store: ObjectStore, paused: CountDownLatch, wakesUp: CountDownLatch) =
    ViewOf(store)(() =>
      if paused.getCount == 0 then
        wakesUp.await()
    )

  // Pauses the process that first writes an object that `stops` names
  private def pauseAt(
      stops: String => Boolean,
      paused: CountDownLatch,
      wakesUp: CountDownLatch
  ): (String, ObjectUri) => Unit =
    (_, uri) =>
      if stops(uri.key) && paused.getCount > 0 then
        paused.countDown()
        wakesUp.await()

  private def options(store: ObjectStore): ClusterOptions = ClusterOptions()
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

  private def setAge(folder: Path, age: FiniteDuration): Unit =
    val at = FileTime.fromMillis(System.currentTimeMillis() - age.toMillis)
    val s  = Files.walk(folder)
    try s.iterator().asScala.toSeq.foreach(Files.setLastModifiedTime(_, at))
    finally s.close()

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

    /** Make what was written so far look as old as `age` */
    def writtenBefore(age: FiniteDuration): Unit = setAge(parent, age)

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

    private def stored: Set[String] =
      warehouse.catalog.database.list("data/", limit = Int.MaxValue).toSet

    // Of the table's first rows, which a replace leaves to the versions before it
    private val initial = stored

    def leftovers: Seq[String] =
      val v    = warehouse.catalog.latest
      val live = v.tableNamed("t", None).toSeq.flatMap((id, _) => v.files(id).map(_._2.file.path))
      (stored -- initial -- live).toSeq.sorted

  end ToTable

  private class ToIceberg(query: String, append: Boolean, exists: Boolean) extends Statement:
    targets += 1
    private val home = dir.resolve(s"iceberg-${targets}")

    def warehouse: IcebergWarehouse =
      val w = IcebergWarehouse(home.toString)
      w.refresh()
      w

    if exists then
      val (q, ctx) = relation(s"from '${source}' where id < 3 select id, 100 as k")
      TableWriter(WvletEngine(), _ => Some(warehouse)).saveTo("t", q)(using ctx)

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
      val (q, c) = relation(query)
      val ctx    = c.withQueryProgressMonitor(m)
      val writer = TableWriter(base, _ => Some(w))
      if append then
        writer.appendTo("t", q, writeEngine = remote)(using ctx)
      else
        writer.saveTo("t", q, writeEngine = remote)(using ctx)

    def rows: Seq[Seq[Long]] =
      val w = warehouse
      if w.exists("t") then
        rowsOf(w.table("t").scan(ScanSpec()))
      else
        Nil

    // Files of the table that no snapshot names, markers, and folders without files
    def leftovers: Seq[String] =
      val path = Path.of(warehouse.pathOf("t"))
      val ds   = ParquetSource.openDataset(path.toString)
      val live =
        try ds.files.map(f => Path.of(f.path).toString).toSet
        finally ds.close()
      val s = Files.walk(path.resolve("data"))
      try
        s.iterator()
          .asScala
          .filter(p =>
            if Files.isDirectory(p) then
              p.toFile.list.isEmpty
            else
              !live.contains(p.toString)
          )
          .map(_.toString)
          // Of the table's first rows, which a replace leaves to the snapshots before it
          .filter(p => append || !exists || p.contains("/."))
          .toSeq
      finally s.close()

  end ToIceberg

  private def statements(query: String): Seq[(String, () => Statement)] = Seq(
    "save to a folder"            -> (() => ToFolder(query, append = false)),
    "append to a folder"          -> (() => ToFolder(query, append = true)),
    "save to a new table"         -> (() => ToTable(query, append = false, exists = false)),
    "replace a table"             -> (() => ToTable(query, append = false, exists = true)),
    "append to a table"           -> (() => ToTable(query, append = true, exists = true)),
    "append to a new table"       -> (() => ToTable(query, append = true, exists = false)),
    "save to a new Iceberg table" -> (() => ToIceberg(query, append = false, exists = false)),
    "replace an Iceberg table"    -> (() => ToIceberg(query, append = false, exists = true)),
    "append to an Iceberg table"  -> (() => ToIceberg(query, append = true, exists = true))
  )

  private val resumed = Seq(
    "save to a folder",
    "append to a folder",
    "replace a table",
    "append to a table",
    "save to a new Iceberg table",
    "replace an Iceberg table",
    "append to an Iceberg table"
  )

  private def isMarker(key: String): Boolean  = key.endsWith("/_commit")
  private def isPublish(key: String): Boolean = key.endsWith("/_journal/decision/publish")

  /**
    * Run `s` until `stop` says so for an object that was just written, where the process dies, or
    * goes on by itself if `isPaused`. Returns the write that it leaves
    */
  private def interrupted(s: Statement, store: MemoryObjectStore, isPaused: Boolean = false)(
      stop: String => Boolean
  ): ResumedWrite = interruptedOn(options(store), s, store, isPaused)(stop)

  private def interruptedOn(
      options: ClusterOptions,
      s: Statement,
      store: MemoryObjectStore,
      isPaused: Boolean = false
  )(stop: String => Boolean): ResumedWrite =
    val cluster = LocalCluster(WvletEngine(optimizer = optimizer), options)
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

  resumed.foreach { name =>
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
          val paused  = CountDownLatch(1)
          val wakesUp = CountDownLatch(1)
          // None of its threads goes on
          val first = LocalCluster(
            WvletEngine(optimizer = optimizer),
            options(pausing(store, paused, wakesUp))
          )
          val m = Monitor()
          store.afterWrite = pauseAt(stops, paused, wakesUp)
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

  resumed.foreach { name =>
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

  resumed.foreach { name =>
    test(s"should ${name} once when the first coordinator finishes while a second one takes over") {
      val s       = statements(grouped).toMap.apply(name)()
      val store   = MemoryObjectStore()
      val paused  = CountDownLatch(1)
      val wakesUp = CountDownLatch(1)
      val first   = LocalCluster(
        WvletEngine(optimizer = optimizer),
        options(pausing(store, paused, wakesUp))
      )
      val m = Monitor()
      store.afterWrite = pauseAt(isMarker, paused, wakesUp)
      @volatile
      var ended = Option.empty[Try[Unit]]
      val run   = Thread(() => ended = Some(Try(s.run(first, m))))
      run.start()
      try
        paused.await(30, TimeUnit.SECONDS) shouldBe true
        // The second one has looked at the target, and then the first one wakes up
        val view =
          ViewOf(store) { () =>
            wakesUp.countDown()
            run.join(30_000)
          }
        val second = LocalCluster(WvletEngine(optimizer = optimizer), options(view))
        try s.run(second, Monitor(Some(m.started.get)))
        finally second.close()
        ended.exists(_.isSuccess) shouldBe true
        shouldHoldOnce(s)
      finally
        wakesUp.countDown()
        first.close()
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

  test("should not offer a replace of a table that its query reads to another process") {
    // Another process would plan it anew, and not know which version the first one read
    for (query, isResumable) <- Seq("from t select id, k" -> false, copy -> true) do
      val s       = ToTable(query, append = false, exists = true)
      val old     = s.rows
      val cluster = LocalCluster(WvletEngine(optimizer = optimizer), options(MemoryObjectStore()))
      val m       = Monitor()
      try
        s.run(cluster, m)
        m.started.isDefined shouldBe isResumable
        // The tasks wrote the files
        cluster.stats.resultRows.get() shouldBe 0L
      finally
        cluster.close()
      if isResumable then
        shouldHoldOnce(s)
      else
        s.rows shouldBe old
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

  // Between the decision to publish and the restart, or once the commit landed
  Seq(false, true).foreach { landed =>
    test(s"should not append again to an Iceberg table that forgot the write (landed: ${landed})") {
      val s     = ToIceberg(copy, append = true, exists = true)
      val store = MemoryObjectStore()
      val w     = interrupted(s, store, isPaused = landed)(isPublish)
      val old   = s.rows
      val t     = s.warehouse.table("t")
      // The first of these snapshots expires too, and may have been the write's
      (1 to 2).foreach(_ => s.warehouse.append("t", t.schema, t.scan(ScanSpec()).take(1).toList))
      val path = s.warehouse.pathOf("t")
      Iceberg.expireSnapshots(path, retainLast = 1)
      val now = s.rows
      (now.size > old.size) shouldBe true
      intercept[WvletLangException](goOn(s, store, w)).getMessage shouldContain "look at the target"
      // Its files stay, as the table may name them
      s.rows shouldBe now
    }
  }

  test("should not bring back an Iceberg table that was dropped after a write created it") {
    val s     = ToIceberg(copy, append = false, exists = false)
    val store = MemoryObjectStore()
    val w     = interrupted(s, store, isPaused = true)(isPublish)
    s.rows shouldBe expected
    s.warehouse.drop("t")
    val e = intercept[WvletLangException](goOn(s, store, w))
    e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
    s.warehouse.exists("t") shouldBe false
  }

  test("should not go on with a write to an Iceberg table that was made again") {
    Seq[String => Boolean](isMarker, isPublish).foreach { stop =>
      val s     = ToIceberg(copy, append = true, exists = true)
      val store = MemoryObjectStore()
      val w     = interrupted(s, store)(stop)
      val t     = s.warehouse.table("t")
      val rows  = t.scan(ScanSpec()).toList
      s.warehouse.drop("t")
      s.warehouse.replace("t", t.schema, rows)
      val e = intercept[WvletLangException](goOn(s, store, w))
      e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
      s.rows shouldBe s.before
    }
  }

  // One that processes find by its location, with `store` as what is there
  private def exchange(
      store: MemoryObjectStore,
      bucket: String = "abandoned-writes",
      endpoint: String = "http://one:9000"
  ): ExchangeStore =
    LogDatabases.setStore(s"s3://${bucket}", store)
    ExchangeStore.open(
      ObjectDatabase(
        s"s3://${bucket}/exchange",
        StoreAccess(S3Settings.default.withEndpoint(endpoint).withResolved(true))
      )
    )

  // A write to a folder that dies as it commits, whose server kept a record of it
  private def abandoned(s: ToFolder, store: MemoryObjectStore): ServerRecord =
    val at = exchange(store)
    val w  = interruptedOn(options(store).withExchangeStore(at), s, store)(isPublish)
    s.leftovers.size shouldBe 1
    val r = ServerRecord("server-query", w.query)
    at.serverRecords.put(r, Array.emptyByteArray)
    r

  private def writeAgain(s: ToFolder, store: MemoryObjectStore): Unit = writeAgain(
    s,
    exchange(store)
  )

  private def writeAgain(
      s: ToFolder,
      at: ExchangeStore,
      resumed: Option[ResumedWrite] = None
  ): Unit =
    val cluster = LocalCluster(
      WvletEngine(optimizer = optimizer),
      options(MemoryObjectStore()).withExchangeStore(at)
    )
    try s.run(cluster, Monitor(resumed))
    finally cluster.close()

  test("should delete the hidden folder of a write that nobody can finish, after three days") {
    val s     = ToFolder(copy, append = true)
    val store = MemoryObjectStore()
    val r     = abandoned(s, store)
    val left  = s.leftovers
    exchange(store).serverRecords.delete(r)
    s.writtenBefore(71.hours)
    writeAgain(s, store)
    s.leftovers shouldBe left
    s.writtenBefore(73.hours)
    writeAgain(s, store)
    s.leftovers shouldBe Nil
    s.rows.size shouldBe s.before.size + 2 * expected.size
  }

  test("should keep the hidden folder of a write that a server can still finish") {
    val s     = ToFolder(copy, append = true)
    val store = MemoryObjectStore()
    val r     = abandoned(s, store)
    val left  = s.leftovers
    s.writtenBefore(1000.hours)
    writeAgain(s, store)
    s.leftovers shouldBe left
    // A cluster with another exchange location, or one that nobody knows, can't tell
    val empty     = MemoryObjectStore()
    val elsewhere = Seq(
      exchange(empty, bucket = "other-writes"),
      exchange(empty, endpoint = "http://two:9000"),
      ExchangeStore(empty, root)
    )
    elsewhere.foreach { e =>
      s.writtenBefore(1000.hours)
      writeAgain(s, e)
      s.leftovers shouldBe left
    }
    writeAgain(s, exchange(store), Some(ResumedWrite(left.head.split('.').last, r.query)))
    s.leftovers shouldBe Nil
    s.rows.size shouldBe s.before.size + 5 * expected.size
  }

  test("should not fail a write that landed when a cancel stops the cleanup after it") {
    val parent = Files.createTempDirectory(dir, "cancelled")
    val left   = Files.createDirectories(parent.resolve(s".out.${ULID.newULIDString}"))
    Files.writeString(left.resolve("resumable"), "somewhere\nq1-1")
    setAge(left, 100.hours)
    FolderTarget.deleteAbandoned(s"${parent}/out")((_, _) =>
      throw InterruptedException("cancelled")
    ) shouldBe Nil
    Thread.interrupted() shouldBe true
    Files.exists(left) shouldBe true
  }

  test("should keep the hidden folder of a running write, and folders with other names") {
    val parent                   = Files.createTempDirectory(dir, "signs")
    def make(name: String): Path =
      val p = Files.createDirectories(parent.resolve(name).resolve("attempts")).getParent
      Files.writeString(p.resolve("attempts/x.parquet"), "x")
      p
    def age(p: Path): Unit    = setAge(p, 100.hours)
    def delete(): Seq[String] = FolderTarget
      .deleteAbandoned(s"${parent}/out")((_, _) => false)
      .map(_.split('/').last)
    val id   = ULID.newULIDString
    val gone = s".out.${id}"
    val kept = Seq(
      s".out.${ULID.newULIDString.toUpperCase}",
      s".out.${id}x",
      s".other.${id}",
      s".out.b.${id}",
      s"out.${id}",
      ".out.backup"
    )
    (gone +: kept).foreach(n => age(make(n)))
    // Something else is in it
    val other = make(s".out.${ULID.newULIDString}")
    Files.writeString(other.resolve("notes.txt"), "mine")
    age(other)
    val link = parent.resolve(s".out.${ULID.newULIDString}")
    Files.createSymbolicLink(link, parent.resolve(".out.backup"))
    val old = FileTime.fromMillis(System.currentTimeMillis() - 100.hours.toMillis)
    Files
      .getFileAttributeView(link, classOf[BasicFileAttributeView], LinkOption.NOFOLLOW_LINKS)
      .setTimes(old, null, null)
    // This process runs it
    val here   = ULID.newULIDString
    val target = FolderTarget(s"${parent}/out", here, append = false, _ => ())
    val hidden = parent.resolve(s".out.${here}")
    target.whileAlive(everyMillis = 20) {
      target.prepare()
      age(hidden)
      delete() shouldBe Seq(gone)
      // What another process sees of it
      val alive = hidden.resolve("alive")
      val end   = System.nanoTime() + 30.seconds.toNanos
      while Files.getLastModifiedTime(alive).toMillis < System.currentTimeMillis() - 60_000 do
        if System.nanoTime() > end then
          fail("The write gave no sign of life")
        Thread.sleep(5)
    }
    delete() shouldBe Nil
    kept.foreach(n => Files.exists(parent.resolve(n)) shouldBe true)
    Files.exists(other.resolve("notes.txt")) shouldBe true
    Files.isSymbolicLink(link) shouldBe true
    age(hidden)
    delete() shouldBe Seq(s".out.${here}")
  }

end ClusterDurableWriteTest
