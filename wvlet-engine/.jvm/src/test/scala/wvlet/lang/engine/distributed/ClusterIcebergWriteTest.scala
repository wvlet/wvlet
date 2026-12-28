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
import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.TableWriter.ColumnSpec
import wvlet.lang.engine.TableWriter.TableSpec
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.SpooledResult
import wvlet.lang.engine.catalog.IcebergTableTarget
import wvlet.lang.engine.catalog.IcebergWarehouse
import wvlet.lang.engine.catalog.IcebergWriter
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableAlteration
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.vector.*
import wvlet.uni.cloud.parquet.ParquetWriteMode
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/** `save to` and `append to` an Iceberg table, whose files the tasks of a cluster write */
class ClusterIcebergWriteTest extends UniTest:
  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
  private val dir      = Files.createTempDirectory("wvlet-cluster-iceberg").toRealPath()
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

  private var warehouses = 0

  private def newWarehouse(): IcebergWarehouse =
    warehouses += 1
    IcebergWarehouse(dir.resolve(s"wh-${warehouses}").toString)

  /** A session that writes to `w`: its own engine, and one whose queries run on `cluster` */
  private class Session(val w: IcebergWarehouse, val cluster: LocalCluster, on: QueryCluster):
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
      w: IcebergWarehouse = newWarehouse(),
      optimizer: OptimizerOptions = OptimizerOptions(),
      on: LocalCluster => QueryCluster = identity,
      options: ClusterOptions = options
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

  private def unsorted(w: IcebergWarehouse): Seq[Seq[Any]] =
    w.table("t").scan(ScanSpec()).flatMap(b => Iterator.range(0, b.size).map(b.row(_).toSeq)).toSeq

  private def rows(w: IcebergWarehouse): Seq[Seq[Any]] = unsorted(w).sortBy(
    _.head.asInstanceOf[Number].longValue
  )

  private def ids(w: IcebergWarehouse): Seq[Long] = rows(w).map(
    _.head.asInstanceOf[Number].longValue
  )

  private def folder(w: IcebergWarehouse): Path = Path.of(w.pathOf("t"))

  // Every file of the table's folder outside metadata/, hidden ones too
  private def stored(w: IcebergWarehouse): Set[String] =
    val root = folder(w)
    if !Files.exists(root) then
      Set.empty
    else
      val s = Files.walk(root)
      try
        s.iterator()
          .asScala
          .filter(Files.isRegularFile(_))
          .map(root.relativize(_).toString)
          .filterNot(_.startsWith("metadata"))
          .toSet
      finally s.close()

  // The files that the table's current snapshot names
  private def files(w: IcebergWarehouse): Set[String] =
    val ds = ParquetSource.openDataset(w.pathOf("t"))
    try ds.files.map(f => folder(w).relativize(Path.of(f.path)).toString).toSet
    finally ds.close()

  // Each commit writes one version of the metadata
  private def commits(w: IcebergWarehouse): Int = folder(w)
    .resolve("metadata")
    .toFile
    .list()
    .count(_.endsWith(".metadata.json"))

  // The rows DuckDB reads, or None when its iceberg extension can't be loaded
  private def duckdb(sql: String): Option[Seq[Seq[String]]] =
    val c = DriverManager.getConnection("jdbc:duckdb:")
    try
      val s      = c.createStatement()
      val loaded =
        try
          s.execute("install iceberg")
          s.execute("load iceberg")
          true
        catch
          case NonFatal(e) =>
            warn(s"DuckDB's iceberg extension is not available: ${e.getMessage}")
            false
      Option.when(loaded) {
        s.execute("set unsafe_enable_version_guessing = true")
        val rs = s.executeQuery(sql)
        val n  = rs.getMetaData.getColumnCount
        Iterator
          .continually(rs.next())
          .takeWhile(identity)
          .map(_ => (1 to n).map(rs.getString(_)))
          .toList
      }
    finally
      c.close()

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
      stored(s.w).size shouldBe 3
      s.w.table("t").columnRange("id") shouldBe Some((0L, Rows - 1L))
    }
  }

  test("should replace a table as the local engine does, with fewer, other, or no rows") {
    val w      = newWarehouse()
    val writer = TableWriter(WvletEngine(), _ => Some(w))
    withSession(
      { s =>
        Seq(
          copy                                                 -> Seq("id", "k", "name"),
          grouped                                              -> Seq("id", "k"),
          s"from '${source}' select id::string as id, id as n" -> Seq("id", "n"),
          s"${copy}\nwhere id < 0"                             -> Seq("id", "k", "name"),
          s"from '${source}' select name, id"                  -> Seq("name", "id"),
          copy                                                 -> Seq("id", "k", "name")
        ).foreach { (query, columns) =>
          s.save(query)
          val (q, ctx) = relation(query)
          writer.saveTo("t", q)(using ctx)
          def sorted(w: IcebergWarehouse) = unsorted(w).sortBy(_.mkString(","))
          sorted(s.w) shouldBe sorted(w)
          s.w.table("t").schema shouldBe w.table("t").schema
          w.table("t").schema.names shouldBe columns
        }
        s.cluster.stats.resultRows.get() shouldBe 0L
      },
      optimizer = keepBuckets
    )
  }

  test("should keep a column that another writer added when removing every row") {
    val w        = newWarehouse()
    val writer   = TableWriter(WvletEngine(), _ => Some(w))
    val (q, ctx) = relation(copy)
    writer.saveTo("t", q)(using ctx)
    w.alter("t", Seq(TableAlteration.AddColumn(Field("added", PType.Int64))), () => Nil, false)
    writer.truncate("t")
    unsorted(w).size shouldBe 0
    w.table("t").schema.names shouldBe Seq("id", "k", "name", "added")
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

  test("should write a table that DuckDB reads, one snapshot for each write") {
    withSession { s =>
      s.save(copy)
      s.append(copy)
      commits(s.w) shouldBe 2
      val table = s"iceberg_scan('${folder(s.w)}')"
      duckdb(s"select count(*), count(distinct id), sum(id), min(name) from ${table}").foreach(
        _ shouldBe Seq(Seq(2 * Rows, Rows, Rows.toLong * (Rows - 1), "n0").map(_.toString))
      )
      duckdb(s"select count(*) from ${table} where id >= ${Rows - 10}").foreach(
        _ shouldBe Seq(Seq("20"))
      )
    }
  }

  test("should write lists, structs and maps that DuckDB reads with their types") {
    val nested =
      s"from '${source}' select id, [k, null] as l, {name: name, ks: [k]} as s, map {name: k} as m"
    withSession { s =>
      s.save(s"${nested}\nwhere id < 100")
      s.append(s"${nested}\nwhere id >= 100")
      s.cluster.stats.resultRows.get() shouldBe 0L
      s.w.table("t").schema.types.tail shouldBe
        Seq(
          PType.ListT(PType.Int64),
          PType.StructT(List("name" -> PType.Str, "ks" -> PType.ListT(PType.Int64))),
          PType.MapT(PType.Str, PType.Int64)
        )
      val found = rows(s.w)
      found.size shouldBe Rows
      found(9) shouldBe
        Seq(9L, Seq(2L, null), Map("name" -> "n9", "ks" -> Seq(2L)), Map("n9" -> 2L))
      val table = s"iceberg_scan('${folder(s.w)}')"
      duckdb(s"""select typeof(l), typeof(s), typeof(m), l::varchar, s::varchar, m::varchar
           |from ${table} where id = 9""".stripMargin).foreach(
        _ shouldBe
          Seq(
            Seq(
              "BIGINT[]",
              "STRUCT(\"name\" VARCHAR, ks BIGINT[])",
              "MAP(VARCHAR, BIGINT)",
              "[2, NULL]",
              "{'name': n9, 'ks': [2]}",
              "{n9=2}"
            )
          )
      )
    }
  }

  test("should start another file once one is large") {
    val w      = newWarehouse()
    val target = IcebergTableTarget(w, "t", "01TESTPARTS", append = false)
    target.prepare()
    val sink  = target.sink(longSchema, IndexedSeq(0))
    val small = sink.copy(iceberg = sink.iceberg.map(_.copy(fileBytes = 1L)))
    // The first rows are read ahead to size the row groups, so a file has at least 16K of them
    val all = 1L to 20000L
    val fs  = small.write(
      "01TESTPARTS-0-0-",
      longSchema,
      (longs(all.init*) ++ longs(all.last)).iterator
    )
    fs.map(_.rows) shouldBe Seq(19999L, 1L)
    target.publish(target.version(), fs) shouldBe PublishResult.Committed
    target.close()
    ids(w) shouldBe all
    stored(w) shouldBe fs.map(_.path).toSet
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
          // The files of attempts that lost are gone
          stored(s.w) shouldBe files(s.w)
        },
        optimizer = keepBuckets
      )
    }
  }

  test("should not start a durable write over when a worker dies") {
    val store = ExchangeStore(MemoryObjectStore(), ObjectUri("bucket", "exchange"))
    withSession(
      { s =>
        val killed = AtomicBoolean(false)
        s.cluster
          .setOnAttemptStart { (a, worker) =>
            if a.stage > 0 && killed.compareAndSet(false, true) then
              s.cluster.killWorker(worker)
          }
        s.save(grouped)
        killed.get() shouldBe true
        s.cluster.stats.lostWorkers.get() shouldBe 1L
        s.cluster.stats.queryRetries.get() shouldBe 0L
        ids(s.w) shouldBe (0L until Rows.toLong)
        stored(s.w) shouldBe files(s.w)
      },
      optimizer = keepBuckets,
      options = options
        .withDurability(ExchangeDurability.Durable)
        .withExchangeStore(store)
        .withStageByStage(true)
    )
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
      commits(s.w) shouldBe 1
      stored(s.w) shouldBe before
    }
  }

  test("should leave no folder when a table's first write fails, and create it later") {
    withSession { s =>
      failure(s.save(s"from '${source}' select id, (name::bigint) as n"))
      Files.exists(folder(s.w)) shouldBe false
      // What a coordinator that died left behind
      val dead = IcebergTableTarget(s.w, "t", "01TESTDEAD", append = false)
      dead.prepare()
      dead.sink(longSchema, IndexedSeq(0)).write("01TESTDEAD-0-0-", longSchema, longs(1).iterator)
      s.save(copy)
      rows(s.w) shouldBe local._2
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
      val other = IcebergWarehouse(s.w.root)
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

      during(s)(other.replace("t", Schema(IndexedSeq(Field("x", PType.Int64))), longs(7)))
      failure(s.append(copy)).statusCode shouldBe StatusCode.COMMIT_CONFLICT
      ids(other) shouldBe Seq(7L)
      other.drop("t")
      s.save(copy)
      // A drop also takes the folder that the workers write to
      during(s)(other.drop("t"))
      failure(s.append(copy))
      other.exists("t") shouldBe false
      stored(other) shouldBe Set.empty
    }
  }

  test("should refuse to create a table that another writer created meanwhile") {
    val w      = newWarehouse()
    val target = IcebergTableTarget(w, "t", "01TESTCREATE", append = false)
    target.prepare()
    val fs = target
      .sink(longSchema, IndexedSeq(0))
      .write("01TESTCREATE-0-0-", longSchema, longs(1).iterator)
    w.replace("t", longSchema, longs(7))
    target.publish(target.version(), fs).isInstanceOf[PublishResult.Refused] shouldBe true
    target.landed() shouldBe false
    ids(w) shouldBe Seq(7L)
  }

  test("should refuse to commit after another writer dropped the table, also if it is back") {
    // Whether the table exists when the write starts, and when it commits
    Seq((true, false), (true, true), (false, false), (false, true)).foreach { (before, after) =>
      val w = newWarehouse()
      if before then
        w.replace("t", longSchema, longs(7))
      val target = IcebergTableTarget(w, "t", "01TESTDROP", append = before)
      target.prepare()
      val fs = target
        .sink(longSchema, IndexedSeq(0))
        .write("01TESTDROP-0-0-", longSchema, longs(1).iterator)
      if !before then
        w.replace("t", longSchema, longs(7))
      w.drop("t")
      if after then
        w.replace("t", longSchema, longs(8))
      target.publish(target.version(), fs) match
        case PublishResult.Refused(e) =>
          e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
        case other =>
          fail(s"Unexpected ${other}")
      target.close()
      w.exists("t") shouldBe after
      if after then
        ids(w) shouldBe Seq(8L)
    }
  }

  test("should add the rows once when a commit is sent again") {
    val w = newWarehouse()
    w.replace("t", longSchema, longs(7))
    val target = IcebergTableTarget(w, "t", "01TESTTWICE", append = true)
    target.prepare()
    val fs = target
      .sink(longSchema, IndexedSeq(0))
      .write("01TESTTWICE-0-0-", longSchema, longs(1).iterator)
    target.landed() shouldBe false
    target.publish(target.version(), fs) shouldBe PublishResult.Committed
    target.landed() shouldBe true
    target.publish(target.version(), fs) shouldBe PublishResult.Committed
    ids(w) shouldBe Seq(1L, 7L)
  }

  private class OtherHosts(c: LocalCluster) extends QueryCluster:
    def prepare(plan: RuntimePlan): ClusterPlan                      = c.prepare(plan)
    def run(plan: ClusterPlan, cancel: ClusterCancel): SpooledResult = c.run(plan, cancel)
    def options: ClusterOptions                                      = c.options
    def optimizer: OptimizerOptions                                  = c.optimizer
    def write(plan: ClusterPlan, write: ClusterWrite, cancel: ClusterCancel): Unit =
      val sink = write.sink
      val away = sink.iceberg.map(d => d.copy(root = s"${d.root}-elsewhere"))
      c.write(plan, ClusterWrite(sink.copy(iceberg = away), write.commit), cancel)

  test("should have the coordinator write when a worker doesn't see the table's folder") {
    withSession(
      { s =>
        s.save(copy)
        rows(s.w) shouldBe local._2
        stored(s.w).size shouldBe 1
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

      IcebergWriter.write(
        s.w.pathOf("p"),
        longSchema,
        longs(1, 2),
        ParquetWriteMode.ErrorIfExists,
        partitionBy = Seq("id")
      )
      s.writer.whyNotOnWorkers("p", append = true).get shouldContain "partitioned"
    }
  }

end ClusterIcebergWriteTest
