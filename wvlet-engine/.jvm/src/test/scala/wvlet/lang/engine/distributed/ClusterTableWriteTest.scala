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
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.SpooledResult
import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.TableWriter.ColumnSpec
import wvlet.lang.engine.TableWriter.TableSpec
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableAlteration
import wvlet.lang.engine.catalog.lstore.CatalogOrphans
import wvlet.lang.engine.catalog.lstore.DataFile
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.engine.catalog.lstore.LogTableTarget
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.exec.MemoryContext
import wvlet.lang.engine.exec.MemoryPool
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

import java.nio.file.Files
import java.sql.DriverManager
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

/** `save to` and `append to` an L-Store table, whose files the tasks of a cluster write */
class ClusterTableWriteTest extends UniTest:
  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
  private val dir      = Files.createTempDirectory("wvlet-cluster-table").toRealPath()
  private val Rows     = 12_000

  // Several files and row groups, so that every query has several leaf tasks
  private val source =
    val d = Files.createDirectory(dir.resolve("source"))
    val c = DriverManager.getConnection("jdbc:duckdb:")
    try (0 until 4).foreach { i =>
        c.createStatement()
          .execute(s"""copy (select i::bigint as id, (i % 7)::bigint as k, 'n' || i as name
               |from range(${i * Rows / 4}, ${(i + 1) * Rows / 4}) t(i))
               |to '${d}/part-${i}.parquet' (format parquet, row_group_size 2048)""".stripMargin)
      }
    finally c.close()
    d

  private val copy    = s"from '${source}' select id, k, name"
  private val grouped = s"from '${source}' group by id select id, k.sum as k"

  private val options = ClusterOptions()
    .withWorkers(3)
    .withSlots(1)
    .withTasks(3)
    .withBuckets(4)
    .withPageRows(100)
    .withChunkRows(500)
    .withHeartbeatMillis(20)
    .withLeaseMillis(300)

  // Re-planning would merge the few rows of these queries into one task
  private val keepBuckets = OptimizerOptions().withDisabled(Optimization.DistributedAdaptiveBuckets)

  private var databases = 0

  private def newWarehouse(): LogWarehouse =
    databases += 1
    val root = dir.resolve(s"db-${databases}").toString
    new LogWarehouse(root, LogWarehouse.openOrCreate(root))

  /** A session that writes to `w`: its own engine, and one whose queries run on `cluster` */
  private class Session(val w: LogWarehouse, val cluster: LocalCluster, on: QueryCluster):
    private val base   = WvletEngine(optimizer = cluster.optimizer)
    private val remote = WvletEngine(
      optimizer = cluster.optimizer,
      accelerator = Some(ClusterAccelerator(on)),
      catalog = base.catalog
    )

    val writer      = TableWriter(base, _ => Some(w))
    var placed      = Seq.empty[String]
    private val see =
      new QueryProgressMonitor:
        override def engineQueryPlaced(placement: String): Unit = placed :+= placement
        override def reportProgress(metric: QueryMetric): Unit  = ()

    w.refresh()
    w.tables.foreach(base.catalog.register)

    def save(query: String, to: String = "t"): Unit =
      val (q, ctx) = relation(query)
      writer.saveTo(to, q, writeEngine = remote)(using ctx.withQueryProgressMonitor(see))

    def append(query: String, to: String = "t", columns: Seq[String] = Nil): Unit =
      val (q, ctx) = relation(query)
      writer.appendTo(to, q, columns, writeEngine = remote)(using ctx.withQueryProgressMonitor(see))

  private def withSession[A](
      f: Session => A,
      w: LogWarehouse = newWarehouse(),
      optimizer: OptimizerOptions = OptimizerOptions(),
      on: LocalCluster => QueryCluster = identity
  ): A =
    val cluster = LocalCluster(WvletEngine(optimizer = optimizer), options)
    try f(Session(w, cluster, on(cluster)))
    finally cluster.close()

  private def relation(query: String): (wvlet.lang.model.plan.Relation, Context) =
    val unit = CompilationUnit.fromWvletString(query)
    val r    = compiler.compileSingleUnit(unit)
    if r.hasFailures then
      fail(r.failureReport.values.mkString("\n"))
    (EngineTPCHBench.queryOf(unit).get, r.context)

  private def rows(w: LogWarehouse, table: String = "t"): Seq[Seq[Any]] =
    w.refresh()
    w.table(table)
      .scan(ScanSpec())
      .flatMap(b => Iterator.range(0, b.size).map(b.row(_).toSeq))
      .toSeq
      .sortBy(_.head.asInstanceOf[Number].longValue)

  private def ids(w: LogWarehouse, table: String = "t"): Seq[Long] = rows(w, table).map(
    _.head.asInstanceOf[Number].longValue
  )

  private def files(w: LogWarehouse, table: String = "t"): Seq[DataFile] =
    val v = w.catalog.latest
    v.files(v.tableNamed(table, None).get._1).map(_._2.file)

  private def stored(w: LogWarehouse): Set[String] =
    w.catalog.database.list("data/", limit = Int.MaxValue).toSet

  private def failure(run: => Any): WvletLangException =
    try
      run
      fail("The write should fail")
    catch
      case e: WvletLangException =>
        e

  private val longSchema                   = Schema(IndexedSeq(Field("id", PType.Int64)))
  private def longs(xs: Long*): Seq[Batch] = Seq(
    Batch(Array(Vec.fromValues(PType.Int64, xs)), xs.size)
  )

  private lazy val local: (Schema, Seq[Seq[Any]]) =
    val w        = newWarehouse()
    val (q, ctx) = relation(copy)
    TableWriter(WvletEngine(), _ => Some(w)).saveTo("t", q)(using ctx)
    (w.table("t").schema, rows(w))

  test("should create a table with the rows and columns of the local engine's write") {
    withSession { s =>
      s.save(copy)
      s.cluster.stats.resultRows.get() shouldBe 0L
      rows(s.w) shouldBe local._2
      s.w.table("t").schema shouldBe local._1
      val fs = files(s.w)
      fs.size shouldBe 3
      fs.map(_.rows).sum shouldBe Rows.toLong
      fs.forall(_.checksum.isDefined) shouldBe true
      fs.forall(_.stats.size == 3) shouldBe true
      // One transaction, and no other files
      s.w.catalog.head shouldBe 1L
      stored(s.w) shouldBe fs.map(_.path).toSet
    }
  }

  test("should write lists, structs and maps, which exports to Iceberg keep") {
    val nested =
      s"from '${source}' select id, [k, null] as l, {name: name, ks: [k]} as s, map {name: k} as m"
    withSession { s =>
      s.save(s"${nested}\nwhere id < 100")
      s.append(s"${nested}\nwhere id >= 100")
      s.cluster.stats.resultRows.get() shouldBe 0L
      val expected = Seq(9L, Seq(2L, null), Map("name" -> "n9", "ks" -> Seq(2L)), Map("n9" -> 2L))
      val found    = rows(s.w)
      found.size shouldBe Rows
      found(9) shouldBe expected
      s.w.table("t").schema.types.tail shouldBe
        Seq(
          PType.ListT(PType.Int64),
          PType.StructT(List("name" -> PType.Str, "ks" -> PType.ListT(PType.Int64))),
          PType.MapT(PType.Str, PType.Int64)
        )
      // uni reads the exported table by the field ids of the files
      val exported = ParquetSource("t", s.w.exportIceberg("t").path)
      exported
        .scan(ScanSpec())
        .flatMap(b => Iterator.range(0, b.size).map(b.row(_).toSeq))
        .find(_.head == 9L) shouldBe Some(expected)
    }
  }

  test("should replace a table, also with other columns or without rows") {
    withSession(
      { s =>
        s.save(copy)
        s.save(grouped)
        files(s.w).size > 1 shouldBe true
        ids(s.w) shouldBe (0L until Rows.toLong)
        s.w.table("t").schema.names shouldBe Seq("id", "k")
        s.save(s"${copy}\nwhere id < 0")
        rows(s.w) shouldBe Nil
        s.w.table("t").schema.names shouldBe Seq("id", "k", "name")
        s.save(copy)
        rows(s.w) shouldBe local._2
        // Other positions, and another type, than the table's columns have
        s.save(s"from '${source}' select name, k.to_string as k, id")
        val cs = Seq("id", "k", "name")
        s.w.refresh()
        s.w
          .table("t")
          .scan(ScanSpec(columns = Some(cs)))
          .flatMap(b => Iterator.range(0, b.size).map(b.row(_).toSeq))
          .find(_.head == 9L) shouldBe Some(Seq(9L, "2", "n9"))
      },
      optimizer = keepBuckets
    )
  }

  test("should append to a table by column name, cast to its types, and create a missing one") {
    withSession { s =>
      s.append(s"${copy}\nwhere id < 100")
      s.append(s"from '${source}' where id >= 100 select name, id::int as id, k")
      rows(s.w) shouldBe local._2
      s.append(s"from '${source}' where id < 1 select id + 20000 as x", columns = Seq("id"))
      rows(s.w).last shouldBe Seq(20000L, null, null)
      s.cluster.stats.resultRows.get() shouldBe 0L
    }
  }

  test("should write files that later renames and pruning read") {
    withSession { s =>
      s.save(copy)
      s.w.alter("t", Seq(TableAlteration.RenameColumn("k", "z")), () => fail("Rewritten"), false)
      s.w.refresh()
      s.w.table("t").schema.names shouldBe Seq("id", "z", "name")
      rows(s.w) shouldBe local._2
      s.w.table("t").columnRange("id") shouldBe Some((0L, Rows - 1L))
    }
  }

  test("should write to a database on an object store") {
    LogDatabases.setStore("s3://cluster-table-write", MemoryObjectStore())
    val root = s"s3://cluster-table-write/${System.nanoTime()}"
    withSession(
      { s =>
        s.save(copy)
        rows(s.w) shouldBe local._2
        s.append(copy)
        rows(s.w).size shouldBe 2 * Rows
        s.cluster.stats.resultRows.get() shouldBe 0L
      },
      w = new LogWarehouse(root, LogWarehouse.create(root))
    )
  }

  test("should start another file once one is large") {
    val w      = newWarehouse()
    val target = LogTableTarget(w, "t", "01TESTPARTS", append = false)
    val sink   = target.sink(longSchema, IndexedSeq(0))
    val small  = sink.copy(database = sink.database.map(_.copy(fileBytes = 1L)))
    val fs     = small.write("01TESTPARTS-0-0-", longSchema, (longs(1, 2) ++ longs(3)).iterator)
    fs.map(_.rows).sum shouldBe 3L
    fs.map(_.path).distinct.size shouldBe fs.size
    target.publish(target.version(), fs) shouldBe PublishResult.Committed
    ids(w) shouldBe Seq(1L, 2L, 3L)
  }

  test("should end an object's file early when the task's memory runs short") {
    LogDatabases.setStore("s3://cluster-table-memory", MemoryObjectStore())
    val root   = s"s3://cluster-table-memory/${System.nanoTime()}"
    val w      = new LogWarehouse(root, LogWarehouse.create(root))
    val target = LogTableTarget(w, "t", "01TESTMEMORY", append = false)
    val sink   = target.sink(longSchema, IndexedSeq(0))
    // The first rows are read ahead to size the row groups, so a file has at least 16K of them
    val all    = 1L to 20000L
    val pool   = MemoryPool(1L << 30)
    val memory = pool.newQuery().withSpill(1L, dir.toString)
    val fs     =
      try
        MemoryContext.withCurrent(memory)(
          sink.write(
            "01TESTMEMORY-0-0-",
            longSchema,
            (longs(all.init*) ++ longs(all.last)).iterator
          )
        )
      finally memory.close()
    fs.map(_.rows) shouldBe Seq(19999L, 1L)
    pool.reservedBytes shouldBe 0L
    target.publish(target.version(), fs) shouldBe PublishResult.Committed
    ids(w) shouldBe all
  }

  test("should write each row once when a worker dies while its tasks write") {
    Seq(copy, grouped).foreach { query =>
      withSession(
        { s =>
          val killed = AtomicBoolean(false)
          s.cluster
            .setOnAttemptStart { (a, worker) =>
              if (query == copy || a.stage > 0) && killed.compareAndSet(false, true) then
                s.cluster.killWorker(worker)
            }
          s.save(query)
          killed.get() shouldBe true
          ids(s.w) shouldBe (0L until Rows.toLong)
          stored(s.w) shouldBe files(s.w).map(_.path).toSet
        },
        optimizer = keepBuckets
      )
    }
  }

  test("should leave the table and no files when the query fails or is cancelled") {
    withSession { s =>
      s.save(s"${copy}\nwhere id < 10")
      val before = stored(s.w)
      failure(s.save(s"from '${source}' select id, (name::bigint) as n"))
      stored(s.w) shouldBe before

      val caller    = Thread.currentThread()
      val once      = AtomicBoolean(false)
      val cancelled = CountDownLatch(1)
      s.cluster
        .setOnAttemptStart { (_, _) =>
          if once.compareAndSet(false, true) then
            caller.interrupt()
          cancelled.await(10, TimeUnit.SECONDS)
        }
      val stopped =
        try
          s.save(copy)
          false
        catch
          case _: Throwable =>
            true
        finally
          Thread.interrupted()
          cancelled.countDown()
      stopped shouldBe true
      ids(s.w) shouldBe (0L until 10L)
      s.w.catalog.head shouldBe 1L
    }
  }

  // Runs `change` once, while the query of a write runs
  private def during(s: Session)(change: => Unit): Unit =
    val once = AtomicBoolean(false)
    s.cluster
      .setOnAttemptStart((_, _) =>
        if once.compareAndSet(false, true) then
          change
      )

  test("should append after another writer's commit, and refuse a table that changed under it") {
    withSession { s =>
      val other = new LogWarehouse(s.w.root, LogWarehouse.openOrCreate(s.w.root))
      s.save(s"${copy}\nwhere id < 10")
      val schema = s.w.table("t").schema
      val row    = Seq(
        Batch(
          Array(
            Vec.fromValues(PType.Int64, Seq(-1L)),
            Vec.fromValues(PType.Int64, Seq(0L)),
            Vec.fromValues(PType.Str, Seq("x"))
          ),
          1
        )
      )
      during(s)(other.append("t", schema, row))
      s.append(s"${copy}\nwhere id >= 10")
      ids(s.w) shouldBe (-1L until Rows.toLong)

      // Replaced by another table of the same name, and dropped
      during(s) {
        other.drop("t")
        other.replace("t", schema, row)
      }
      val before = stored(other)
      failure(s.append(copy)).statusCode shouldBe StatusCode.COMMIT_CONFLICT
      ids(other) shouldBe Seq(-1L)
      (stored(other) -- before).size shouldBe 1
      during(s)(other.drop("t"))
      failure(s.append(copy)).statusCode shouldBe StatusCode.TABLE_NOT_FOUND
      (stored(other) -- before).size shouldBe 1
    }
  }

  test("should refuse to save a table read by the query after another writer changed it") {
    withSession { s =>
      val other = new LogWarehouse(s.w.root, LogWarehouse.openOrCreate(s.w.root))
      s.save(copy)
      val schema = s.w.table("t").schema
      val row    = Seq(
        Batch(
          Array(
            Vec.fromValues(PType.Int64, Seq(-1L)),
            Vec.fromValues(PType.Int64, Seq(0L)),
            Vec.fromValues(PType.Str, Seq("x"))
          ),
          1
        )
      )
      during(s)(other.append("t", schema, row))
      failure(s.save("from t where id < 100")).statusCode shouldBe StatusCode.COMMIT_CONFLICT
      s.cluster.stats.resultRows.get() shouldBe 0L
      ids(other) shouldBe (-1L until Rows.toLong)

      // A save that doesn't read the table replaces whatever is there
      during(s)(other.append("t", schema, row))
      s.save(s"${copy}\nwhere id < 10")
      ids(other) shouldBe (0L until 10L)
    }
  }

  test("should not replace a table made while an append to a new name ran") {
    withSession { s =>
      val other = new LogWarehouse(s.w.root, LogWarehouse.openOrCreate(s.w.root))
      during(s)(other.replace("t", longSchema, longs(7)))
      failure(s.append(copy)).statusCode shouldBe StatusCode.COMMIT_CONFLICT
      ids(other) shouldBe Seq(7L)
    }
  }

  test("should refuse to replace a table that another writer creates or changes at the commit") {
    val w = newWarehouse()
    // Created while the query ran
    val created = LogTableTarget(w, "t", "01TESTCREATE", append = false)
    val sink    = created.sink(longSchema, IndexedSeq(0))
    val fs      = sink.write("01TESTCREATE-0-0-", longSchema, longs(1).iterator)
    w.replace("t", longSchema, longs(7))
    created.publish(created.version(), fs) match
      case PublishResult.Refused(e) =>
        e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
      case other =>
        fail(s"Unexpected ${other}")

    // Changed after the commit read the version
    val changed = LogTableTarget(w, "t", "01TESTCHANGE", append = false)
    val gs      = changed
      .sink(longSchema, IndexedSeq(0))
      .write("01TESTCHANGE-0-0-", longSchema, longs(2).iterator)
    val base = changed.version()
    w.append("t", longSchema, longs(8))
    changed.publish(base, gs) match
      case PublishResult.Refused(e) =>
        e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
      case other =>
        fail(s"Unexpected ${other}")
    changed.landed() shouldBe false
    ids(w) shouldBe Seq(7L, 8L)
  }

  test("should find a commit that landed, and never send one twice") {
    val w      = newWarehouse()
    val target = LogTableTarget(w, "t", "01TESTTWICE", append = false)
    val fs     = target
      .sink(longSchema, IndexedSeq(0))
      .write("01TESTTWICE-0-0-", longSchema, longs(1).iterator)
    target.landed() shouldBe false
    target.publish(target.version(), fs) shouldBe PublishResult.Committed
    target.landed() shouldBe true
    target.publish(target.version(), fs).isInstanceOf[PublishResult.Unknown] shouldBe true
    ids(w) shouldBe Seq(1L)
  }

  test("should add the files of one of two attempts of a request") {
    val w                                                               = newWarehouse()
    val request                                                         = ULID.newULIDString
    def attempt(writeId: String): (LogTableTarget, () => PublishResult) =
      val target = LogTableTarget(w, "t", writeId, append = true, request = Some(request))
      val files  = target
        .sink(longSchema, IndexedSeq(0))
        .write(s"${writeId}-0-0-", longSchema, longs(1, 2).iterator)
      val base = target.version()
      (target, () => target.publish(base, files))
    w.replace("t", longSchema, longs(0))
    val (first, publishFirst)   = attempt("01TESTFIRST")
    val (second, publishSecond) = attempt("01TESTSECOND")
    first.landed() shouldBe false
    publishFirst() shouldBe PublishResult.Committed
    // Before it sends its commit, the other attempt can already see the first one's
    second.landed() shouldBe true
    publishSecond() shouldBe PublishResult.Committed
    ids(w) shouldBe Seq(0L, 1L, 2L)
    w.catalog.committedRequest(request) shouldBe Some(w.catalog.head)
    // Its files belong to no table and stay for garbage collection, not in the first one's way
    second.files().size shouldBe 1
    CatalogOrphans.remove(w.catalog, now = System.currentTimeMillis() + 1000, graceMillis = 0)
    second.files() shouldBe Nil
    first.files().size shouldBe 1
    ids(w) shouldBe Seq(0L, 1L, 2L)
  }

  test("should find a commit whose answer was lost, and remove its staging record") {
    val store = MemoryObjectStore()
    LogDatabases.setStore("s3://cluster-table-lost", store)
    val root   = s"s3://cluster-table-lost/${System.nanoTime()}"
    val w      = new LogWarehouse(root, LogWarehouse.create(root))
    val target = LogTableTarget(w, "t", "01TESTLOST", append = false)
    val fs     = target
      .sink(longSchema, IndexedSeq(0))
      .write("01TESTLOST-0-0-", longSchema, longs(1).iterator)
    val base = target.version()
    // The log can't be reached from the moment that it has the commit
    val down                  = AtomicBoolean(false)
    def isLog(uri: ObjectUri) = uri.key.contains("/log/")
    def unreachable()         = throw java.io.IOException("unreachable")
    store.afterWrite =
      (_, uri) =>
        if isLog(uri) then
          down.set(true)
          unreachable()
    store.beforeRequest =
      (_, uri) =>
        if down.get() && isLog(uri) then
          unreachable()
    target.publish(base, fs).isInstanceOf[PublishResult.Unknown] shouldBe true
    store.afterWrite = (_, _) => ()
    down.set(false)
    def staged = store.keys.filter(_.contains("/staging/"))
    staged.size shouldBe 1
    target.landed() shouldBe true
    target.close()
    staged shouldBe Nil
    ids(w) shouldBe Seq(1L)
  }

  test("should keep the files of a running write from garbage collection, and collect late ones") {
    val w      = newWarehouse()
    val target = LogTableTarget(w, "t", "01TESTGC", append = false)
    target.sink(longSchema, IndexedSeq(0)).write("01TESTGC-0-0-", longSchema, longs(1).iterator)
    CatalogOrphans.remove(w.catalog)
    target.files().size shouldBe 1
    CatalogOrphans.remove(w.catalog, now = System.currentTimeMillis() + 1000, graceMillis = 0)
    target.files() shouldBe Nil
  }

  private class OtherHosts(c: LocalCluster) extends QueryCluster:
    def prepare(plan: RuntimePlan): ClusterPlan                      = c.prepare(plan)
    def run(plan: ClusterPlan, cancel: ClusterCancel): SpooledResult = c.run(plan, cancel)
    def options: ClusterOptions                                      = c.options
    def optimizer: OptimizerOptions                                  = c.optimizer
    def write(plan: ClusterPlan, write: ClusterWrite, cancel: ClusterCancel): Unit =
      val sink = write.sink
      val away = sink.database.map(d => d.copy(root = s"${d.root}-elsewhere"))
      c.write(plan, ClusterWrite(sink.copy(database = away), write.commit), cancel)

  test("should have the coordinator write when a worker doesn't see the database") {
    withSession(
      { s =>
        s.save(copy)
        rows(s.w) shouldBe local._2
        files(s.w).size shouldBe 1
        s.placed.last shouldContain "doesn't see the target's folder"
      },
      on = OtherHosts(_)
    )
  }

  test("should tell which tables the workers can't write") {
    withSession { s =>
      s.writer.whyNotOnWorkers("t", append = false) shouldBe None
      s.writer.createTable("t", TableSpec(Seq(ColumnSpec("id", PType.Int64, notNull = true))))
      s.writer.whyNotOnWorkers("t", append = true).get shouldContain "constraints"
      failure(s.append(s"from '${source}' select null::bigint as id")).getMessage shouldContain
        "NULL"
      // A replaced table drops its declaration
      s.save(s"${copy}\nselect id")
      s.writer.whyNotOnWorkers("t", append = true) shouldBe None
      s.w.beginTransaction()
      s.writer.whyNotOnWorkers("t", append = false).get shouldContain "transaction block"
      s.w.endTransaction(publish = false)
      TableWriter(WvletEngine()).whyNotOnWorkers("t", append = false).get shouldContain "L-Store"
    }
  }

end ClusterTableWriteTest
