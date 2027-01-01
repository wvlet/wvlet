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
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.*
import wvlet.lang.compiler.query.QueryMetric
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ObjectDatabase
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.RemoteFiles
import wvlet.lang.engine.catalog.RemoteS3TestConfig
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.StoreAccess
import wvlet.lang.engine.catalog.hosted.FakeIcebergRest
import wvlet.lang.engine.catalog.hosted.HostedCatalog
import wvlet.lang.engine.catalog.hosted.HostedTarget
import wvlet.lang.engine.catalog.hosted.HostedTable
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.uni.cloud.iceberg.IcebergRestCatalog
import wvlet.uni.cloud.iceberg.IcebergRestConfig
import wvlet.uni.cloud.iceberg.IcebergTableId
import wvlet.uni.cloud.parquet.ParquetDatasetWriteOptions
import wvlet.uni.cloud.parquet.ParquetSchema
import wvlet.uni.cloud.parquet.ParquetType
import wvlet.lang.compiler.query.ResumedWrite
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.sql.DriverManager
import java.util.concurrent.atomic.AtomicBoolean
import scala.jdk.CollectionConverters.*

/**
  * Writes to an Iceberg REST catalog with the user's own credentials (`storageCredentials: aws`),
  * whose files the tasks of a cluster put on S3
  */
class ClusterIcebergRestWriteTest extends UniTest:
  private val fake     = FakeIcebergRest()
  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
  private val Rows     = 6_000

  override def afterAll: Unit = fake.close()

  private val source =
    val d = Files.createTempDirectory("wvlet-cluster-rest").toRealPath()
    val c = DriverManager.getConnection("jdbc:duckdb:")
    try (0 until 3).foreach { i =>
        c.createStatement()
          .execute(s"""copy (select i::bigint as id, 'n' || i as name
               |from range(${i * Rows / 3}, ${(i + 1) * Rows / 3}) t(i))
               |to '${d}/part-${i}.parquet' (format parquet, row_group_size 2048)""".stripMargin)
      }
    finally c.close()
    d

  private val copy = s"from '${source}' select id, name"

  private val options = ClusterOptions()
    .withWorkers(3)
    .withSlots(1)
    .withTasks(3)
    .withBuckets(4)
    .withHeartbeatMillis(20)
    .withLeaseMillis(300)

  private val s3 = S3Settings
    .default
    .withRegion("us-east-1")
    .withEndpoint(fake.s3.url)
    .withPathStyle(true)

  private val own = Seq[(String, Any)](
    "storageCredentials" -> "aws",
    "s3Region"           -> "us-east-1",
    "s3Endpoint"         -> fake.s3.url,
    "s3PathStyle"        -> true
  )

  private def withCatalog[A](properties: (String, Any)*)(body: HostedCatalog => A): A =
    RemoteS3TestConfig.withFakeWrites(s3, s3.withRegion("us-west-2"), s3.withRegion("eu-west-1")) {
      val c = HostedCatalog.of(
        ConnectorConfig(
          name = "lake",
          `type` = "iceberg_rest",
          properties = (Map[String, Any]("uri" -> fake.uri) ++ own ++ properties).filter(
            _._2 != None
          )
        )
      )
      try body(c)
      finally c.close()
    }

  /** A session that writes to table `sales.t` of `c`, with queries on `cluster` */
  private class Session(
      val c: HostedCatalog,
      val cluster: LocalCluster,
      on: LocalCluster => QueryCluster = identity
  ):
    private val base   = WvletEngine(optimizer = cluster.optimizer)
    private val remote = WvletEngine(
      optimizer = cluster.optimizer,
      accelerator = Some(ClusterAccelerator(on(cluster))),
      catalog = base.catalog
    )

    var placed  = Seq.empty[String]
    var target  = Option.empty[HostedTarget]
    var monitor = Option.empty[QueryProgressMonitor]

    private val see =
      new QueryProgressMonitor:
        override def engineQueryPlaced(placement: String): Unit = placed :+= placement
        override def reportProgress(metric: QueryMetric): Unit  = ()

    def write(query: String, append: Boolean = false, ifNotExists: Boolean = false): Unit =
      val (q, ctx) = relation(query)
      val w        = c.writer
      w.whyNotInTasks("sales", "t") shouldBe None
      val table =
        if append then
          c.columns("sales", "t")
        else
          None
      TableWriter(base).writeToTarget("lake.sales.t", q, table, Nil, remote) { (id, reads) =>
        target = Some(w.fileTarget("sales", "t", id, append, ifNotExists, reads))
        target.get
      }(using ctx.withQueryProgressMonitor(monitor.getOrElse(see)))

    /** Lets queries read the table as `t` */
    def registerTable(): Unit = base.catalog.register(c.find("sales", "t", "t").get)

    /** Runs `change` once, while the query of a write runs */
    def during(change: => Unit): Unit =
      val once = AtomicBoolean(false)
      cluster.setOnAttemptStart((_, _) =>
        if once.compareAndSet(false, true) then
          change
      )

  end Session

  private def withSession[A](properties: (String, Any)*)(f: Session => A): A =
    withSessionOn(options)(properties*)(f)

  private def withSessionOn[A](
      options: ClusterOptions,
      on: LocalCluster => QueryCluster = identity
  )(properties: (String, Any)*)(f: Session => A): A =
    fake.reset()
    fake.vend = false
    RemoteFiles.clear()
    withCatalog(properties*) { c =>
      val cluster = LocalCluster(WvletEngine(), options)
      try f(Session(c, cluster, on))
      finally cluster.close()
    }

  private def relation(query: String): (wvlet.lang.model.plan.Relation, Context) =
    val unit = CompilationUnit.fromWvletString(query)
    val r    = compiler.compileSingleUnit(unit)
    if r.hasFailures then
      fail(r.failureReport.values.mkString("\n"))
    (EngineTPCHBench.queryOf(unit).get, r.context)

  private def ids(c: HostedCatalog): Seq[Long] =
    c.find("sales", "t", "t")
      .get
      .scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(b.column(0).get(_).toString.toLong))
      .toSeq
      .sorted

  // What is on S3 under the table's folder, besides metadata
  private def stored: Set[String] =
    fake
      .s3
      .objects
      .keySet
      .asScala
      .filter(_.contains("/wh/t/"))
      .filterNot(_.contains("/metadata/"))
      .toSet

  private def failure(run: => Any): WvletLangException = intercept[WvletLangException](run)

  private val longs                       = Schema(IndexedSeq(Field("id", PType.Int64)))
  private def rows(xs: Long*): Seq[Batch] = Seq(
    Batch(Array(Vec.fromValues(PType.Int64, xs)), xs.size)
  )

  // Writes as another program does, not through a cluster
  private def other(append: Boolean, schema: Schema, batches: Seq[Batch]): Unit =
    val c = HostedCatalog.of(
      ConnectorConfig(
        name = "other",
        `type` = "iceberg_rest",
        properties = Map[String, Any]("uri" -> fake.uri) ++ own
      )
    )
    try
      val t    = c.writer.fileTarget("sales", "t", "01OTHER", append, ifNotExists = false)
      val sink = t.sink(schema, schema.fields.indices)
      val fs   = sink.write(s"01OTHER-0-${System.nanoTime()}-", schema, batches.iterator)
      t.publish(0L, fs) shouldBe PublishResult.Committed
      t.close()
    finally
      c.close()

  test("should create, append to, and replace a table with files that workers write") {
    withSession() { s =>
      s.write(s"${copy}\nwhere id < 3000")
      ids(s.c) shouldBe (0L until 3000L)
      s.write(s"${copy}\nwhere id >= 3000", append = true)
      ids(s.c) shouldBe (0L until Rows.toLong)
      stored.size > 2 shouldBe true
      s.write(s"${copy}\nwhere id < 10")
      ids(s.c) shouldBe (0L until 10L)
      s.write(s"from '${source}' where id < 5 select id")
      ids(s.c) shouldBe (0L until 5L)
      s.c.columns("sales", "t").get.names shouldBe Seq("id")
      s.write(s"${copy}\nwhere id < 0")
      ids(s.c) shouldBe Nil
      s.cluster.stats.resultRows.get() shouldBe 0L
      s.placed.exists(_.contains("coordinator writes")) shouldBe false
      // Every request to S3 was signed with the user's own keys, and no marker is left
      fake.s3Keys shouldBe Set("FAKEKEY")
      stored.forall(_.endsWith(".parquet")) shouldBe true
    }
  }

  test("should write each row once when a worker dies while its tasks write") {
    withSession() { s =>
      val killed = AtomicBoolean(false)
      s.cluster
        .setOnAttemptStart { (_, worker) =>
          if killed.compareAndSet(false, true) then
            s.cluster.killWorker(worker)
        }
      s.write(copy)
      killed.get() shouldBe true
      ids(s.c) shouldBe (0L until Rows.toLong)
      // No file besides the table's: another one would repeat rows
      val copies = Files.createTempDirectory("wvlet-cluster-rest-stored")
      try
        stored
          .toSeq
          .zipWithIndex
          .foreach((k, i) =>
            Files.write(copies.resolve(s"${i}.parquet"), fake.s3.objects.get(k).bytes)
          )
        ParquetSource("t", copies.toString).scan(ScanSpec()).map(_.size).sum shouldBe Rows
      finally
        FileSystem.deleteRecursively(IOPath.parse(copies.toString))
    }
  }

  test("should leave the table and no files when the query fails") {
    withSession() { s =>
      s.write(s"${copy}\nwhere id < 10")
      val before = stored
      failure(s.write(s"from '${source}' select id, (name::bigint) as n"))
      stored shouldBe before
      ids(s.c) shouldBe (0L until 10L)
    }
  }

  test("should append after another writer's commit, and refuse a table that changed under it") {
    withSession() { s =>
      s.write(s"from '${source}' where id < 10 select id")
      s.during(other(append = true, longs, rows(-1)))
      s.write(s"from '${source}' where id >= 10 select id", append = true)
      ids(s.c) shouldBe (-1L until Rows.toLong)

      // Other columns
      s.during(other(append = false, Schema(IndexedSeq(Field("x", PType.Int64))), rows(7)))
      failure(s.write(s"from '${source}' select id", append = true)).statusCode shouldBe
        StatusCode.COMMIT_CONFLICT
      ids(s.c) shouldBe Seq(7L)

      // Another table of the same name and columns
      s.write(s"from '${source}' where id < 10 select id")
      s.during {
        s.c.writer.drop("sales", "t")
        other(append = false, longs, rows(8))
      }
      failure(s.write(s"from '${source}' select id", append = true)).statusCode shouldBe
        StatusCode.COMMIT_CONFLICT
      ids(s.c) shouldBe Seq(8L)
    }
  }

  test("should delete the files of a durable write that lost the table to its creator") {
    val store   = MemoryObjectStore()
    val durable = options
      .withDurability(ExchangeDurability.Durable)
      .withExchangeStore(ExchangeStore(store, ObjectUri("bucket", "exchange")))
    withSessionOn(durable)() { s =>
      s.monitor = Some(DurableRun())
      s.during(other(append = false, longs, rows(7)))
      failure(s.write(s"from '${source}' select id", ifNotExists = true))
      s.target.get.lostToCreator shouldBe true
      ids(s.c) shouldBe Seq(7L)
      // Only the other writer's file
      stored.size shouldBe 1
    }
  }

  test("should not offer a replace of a table that its query reads to another process") {
    for (query, isResumable) <- Seq("from t select id, name" -> false, copy -> true) do
      val durable = options
        .withDurability(ExchangeDurability.Durable)
        .withExchangeStore(ExchangeStore(MemoryObjectStore(), ObjectUri("bucket", "exchange")))
      withSessionOn(durable)() { s =>
        s.write(s"${copy}\nwhere id < 10")
        s.registerTable()
        val m = DurableRun()
        s.monitor = Some(m)
        s.write(query)
        m.started.isDefined shouldBe isResumable
        // A query that reads the table has no journaled plan, so the target must say it too
        s.target.get.isResumable shouldBe isResumable
        ids(s.c) shouldBe (
          if isResumable then
            0L until Rows.toLong
          else
            0L until 10L
        )
      }
  }

  test("should fail a save of a table to itself when the table is dropped after its read") {
    withSession() { s =>
      other(append = false, longs, rows(7))
      val reads =
        s.c
          .find("sales", "t", "lake.sales.t")
          .collect { case t: HostedTable =>
            t.read
          }
          .toSeq
      reads.size shouldBe 1
      s.c.writer.drop("sales", "t")
      val id     = "01TESTSELF"
      val target = s
        .c
        .writer
        .fileTarget("sales", "t", id, append = false, ifNotExists = false, () => reads)
      try
        val files = target.sink(longs, IndexedSeq(0)).write(s"${id}-0-0-", longs, rows(7).iterator)
        target.publish(target.version(), files) match
          case PublishResult.Refused(e: WvletLangException) =>
            e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
          case r =>
            fail(s"Published: ${r}")
      finally
        target.close()
      s.c.find("sales", "t", "t") shouldBe None
    }
  }

  test("should not replace a table that another writer creates first") {
    withSession() { s =>
      s.during(other(append = false, longs, rows(7)))
      failure(s.write(s"from '${source}' select id", ifNotExists = true))
      s.target.get.lostToCreator shouldBe true
      ids(s.c) shouldBe Seq(7L)
      s.c.writer.drop("sales", "t")
      s.during(other(append = false, longs, rows(7)))
      failure(s.write(s"from '${source}' select id"))
      s.target.get.lostToCreator shouldBe false
      ids(s.c) shouldBe Seq(7L)
    }
  }

  test("should add the rows once when the answer to a commit is lost") {
    withSession() { s =>
      s.write(s"${copy}\nwhere id < 10")
      fake.commitStatus = Some(504)
      s.write(s"${copy}\nwhere id >= 10", append = true)
      ids(s.c) shouldBe (0L until Rows.toLong)

      // The catalog doesn't answer for a while either
      fake.commitStatus = Some(504)
      fake.afterCommit =
        () =>
          fake.errors = Map("/tables/t" -> (503, "down"))
          val t = Thread(() =>
            Thread.sleep(300)
            fake.errors = Map.empty
          )
          t.setDaemon(true)
          t.start()
      s.write(s"from '${source}' where id < 5 select id - 5 as id, name", append = true)
      ids(s.c) shouldBe (-5L until Rows.toLong)
    }
  }

  private class DurableRun(override val resumedWrite: Option[ResumedWrite] = None)
      extends QueryProgressMonitor:
    @volatile
    var started = Option.empty[ResumedWrite]

    override def reportProgress(metric: QueryMetric): Unit                 = ()
    override def durableWriteStarted(id: String, writeId: String): Boolean =
      started = Some(ResumedWrite(writeId, id))
      true

  // Whether a table is there first, and whether the write adds to it
  Seq(
    "create a table"    -> (false, false),
    "replace a table"   -> (true, false),
    "append to a table" -> (true, true)
  ).foreach { case (name, (exists, append)) =>
    // Runs the write until `stop` says so for an object that was just written, where the process
    // dies, or goes on by itself if `isPaused`. Then `between` runs, and another process goes on
    def restarted(isPaused: Boolean, stop: String => Boolean)(
        between: HostedCatalog => Unit = _ => ()
    )(check: (HostedCatalog, MemoryObjectStore, => Unit) => Unit): Unit =
      fake.reset()
      fake.vend = false
      RemoteFiles.clear()
      withCatalog() { c =>
        if exists then
          c.writer.create("sales", "t", longsAndNames, replace = false)
          c.writer.append("sales", "t", longsAndNames, firstRow)
        val store                                                  = MemoryObjectStore()
        def run(m: DurableRun)(before: LocalCluster => Unit): Unit =
          val durable = options
            .withDurability(ExchangeDurability.Durable)
            .withExchangeStore(ExchangeStore(store, ObjectUri("bucket", "exchange")))
          val cluster = LocalCluster(WvletEngine(), durable)
          val s       = Session(c, cluster)
          s.monitor = Some(m)
          before(cluster)
          try
            s.write(copy, append = append)
          finally
            store.afterWrite = (_, _) => ()
            cluster.close()
        val first = DurableRun()
        try
          run(first)(cluster =>
            store.afterWrite =
              (_, uri) =>
                if stop(uri.key) then
                  cluster.crash()
                  if !isPaused then
                    throw java.io.IOException("The process is gone")
          )
          isPaused shouldBe true
        catch
          case e: Exception if !isPaused =>
            debug(e.getMessage)
        first.started.isDefined shouldBe true
        between(c)
        check(c, store, run(DurableRun(first.started))(_ => ()))
      }
    end restarted

    val want = (
      (0 until Rows).map(_.toLong) ++ (
        if append then
          Seq(-1L)
        else
          Nil
      )
    ).sorted

    test(s"should ${name} once, whenever the coordinator stops") {
      Seq[(Boolean, String => Boolean)](
        false -> (_.endsWith("/_commit")),
        false -> (_.endsWith("/_journal/decision/publish")),
        true  -> (_.endsWith("/_journal/decision/publish"))
      ).foreach { (isPaused, stop) =>
        restarted(isPaused, stop)() { (c, store, goOn) =>
          val old = c.find("sales", "t", "t").map(_ => ids(c)).getOrElse(Nil)
          (old == want) shouldBe isPaused
          goOn
          ids(c) shouldBe want
          // The server deletes the exchange of a write that had landed
          if !isPaused then
            store.keys.filter(_.contains("/exchange/")).toSeq shouldBe Nil
          stored.filter(_.contains(".writing")) shouldBe Set.empty
        }
      }
    }
  }

  private lazy val longsAndNames = Schema(
    IndexedSeq(Field("id", PType.Int64), Field("name", PType.Str))
  )

  private lazy val firstRow = Seq(
    Batch(Array(Vec.fromValues(PType.Int64, Seq(-1L)), Vec.fromValues(PType.Str, Seq("a"))), 1)
  )

  test("should count a folder whose marker a worker can't read as not visible") {
    withSession() { s =>
      val sink = IcebergSink(
        "s3://bucket/wh/t",
        "data/m",
        IndexedSeq(1),
        store = Some(ObjectDatabase("s3://bucket/wh/t", StoreAccess(s3 = s3.withResolved(true))))
      )
      sink.isVisible shouldBe false
      fake.s3.put("/bucket/wh/t/data/m", Array.emptyByteArray, None)
      sink.isVisible shouldBe true
      fake.s3.failureStatus = 403
      fake.s3.failureCode = "AccessDenied"
      fake.s3.failures.set(1)
      sink.isVisible shouldBe false
      fake.s3.failureStatus = 400
      fake.s3.failureCode = "ExpiredToken"
      fake.s3.failures.set(1)
      sink.isVisible shouldBe false
    }
  }

  test("should have the coordinator write when a worker doesn't see the table's folder") {
    withSessionOn(
      options,
      OtherHosts(_)(s =>
        s.copy(iceberg = s.iceberg.map(d => d.copy(marker = s"${d.marker}-elsewhere")))
      )
    )() { s =>
      s.write(copy)
      ids(s.c) shouldBe (0L until Rows.toLong)
      s.placed.last shouldContain "doesn't see the target's folder"
    }
  }

  test("should not write a partitioned table in tasks") {
    withSession() { s =>
      val client = IcebergRestCatalog(IcebergRestConfig().withUri(fake.uri))
      try client.createTable(
          IcebergTableId.of("sales", "t"),
          ParquetSchema
            .builder("t")
            .optional("id", ParquetType.INT64)
            .optional("place", ParquetType.STRING)
            .build(),
          ParquetDatasetWriteOptions.default.withPartitionBy("place")
        )
      finally client.close()
      s.c.writer.whyNotInTasks("sales", "t").get shouldContain "partitioned"
      val schema = Schema(IndexedSeq(Field("id", PType.Int64), Field("place", PType.Str)))
      val row    = Batch(
        Array(Vec.fromValues(PType.Int64, Seq(1L)), Vec.fromValues(PType.Str, Seq("x"))),
        1
      )
      s.c.writer.append("sales", "t", schema, Seq(row))
      ids(s.c) shouldBe Seq(1L)
    }
  }

  test("should refuse a table that the catalog gives storage keys for") {
    withSession() { s =>
      s.write(s"${copy}\nwhere id < 10")
      // With an endpoint for them, too
      fake.vend = true
      fake.endpoint = "http://localhost:1"
      failure(s.write(copy, append = true)).getMessage shouldContain "gives storage"
      fake.s3Keys shouldBe Set("FAKEKEY")
    }
  }

  test("should write from a server only where its operator allows it") {
    val before                                  = RemoteAccess.policy
    def serve[A](prefix: String)(body: => A): A =
      RemoteAccess.setProcessPolicy(RemoteAccessPolicy.allowPrefixes(Seq(prefix)))
      try body
      finally RemoteAccess.setProcessPolicy(before)

    withSession() { s =>
      serve("s3://bucket/wh/") {
        val e = failure(s.c.writer)
        e.statusCode shouldBe StatusCode.PERMISSION_DENIED
        e.getMessage shouldContain "serverWrites"
      }
    }
    withSession("serverWrites" -> true) { s =>
      serve("s3://bucket/wh/") {
        s.write(copy)
        ids(s.c) shouldBe (0L until Rows.toLong)
        s.c.writer.drop("sales", "t") shouldBe true
      }
      val puts = fake.s3.count("PUT")
      serve("s3://bucket/other/") {
        // A new table, and one that exists
        failure(s.write(copy)).statusCode shouldBe StatusCode.PERMISSION_DENIED
        failure(s.c.writer.create("sales", "t", longs, replace = false)).statusCode shouldBe
          StatusCode.PERMISSION_DENIED
        failure(s.c.writer.create("sales", "t", longs, replace = true)).statusCode shouldBe
          StatusCode.PERMISSION_DENIED
        failure(s.c.writer.createWith("sales", "t", longs, rows(1))).statusCode shouldBe
          StatusCode.PERMISSION_DENIED
      }
      s.c.find("sales", "t", "t") shouldBe None
      fake.s3.count("PUT") shouldBe puts
      other(append = false, longs, rows(7))
      serve("s3://bucket/other/") {
        failure(s.c.writer.whyNotInTasks("sales", "t")).statusCode shouldBe
          StatusCode.PERMISSION_DENIED
        failure(s.c.writer.drop("sales", "t")).statusCode shouldBe StatusCode.PERMISSION_DENIED
      }
      ids(s.c) shouldBe Seq(7L)
    }
  }

  test("should write data files in the region that uni commits in") {
    def regionOf(s: Session): Option[String] =
      val t = s.c.writer.fileTarget("sales", "t", "01REGION", append = true, ifNotExists = false)
      val region = t.sink(longs, IndexedSeq(0)).iceberg.get.store.get.access.s3.region
      t.close()
      region
    // Only the region that signs the catalog's requests is known
    withSession("s3Region" -> None, "auth" -> "sigv4", "region" -> "us-west-2") { s =>
      s.write(copy)
      ids(s.c) shouldBe (0L until Rows.toLong)
      regionOf(s) shouldBe Some("us-west-2")
      // The catalog knows better
      fake.tableConfig = Map("s3.region" -> "eu-west-1")
      regionOf(s) shouldBe Some("eu-west-1")
    }
    withSession("s3Region" -> None, "s3Endpoint" -> None) { s =>
      other(append = false, longs, rows(1))
      // uni wouldn't use it
      fake.tableConfig = Map("client.region" -> "eu-west-1")
      failure(s.c.writer.whyNotInTasks("sales", "t")).getMessage shouldContain "s3Region: eu-west-1"
    }
  }

  test("should create a table without a query") {
    withSession() { s =>
      val w = s.c.writer
      w.create("sales", "t", longs, replace = false)
      ids(s.c) shouldBe Nil
      failure(w.create("sales", "t", longs, replace = false)).statusCode shouldBe
        StatusCode.TABLE_ALREADY_EXISTS
      w.createWith("sales", "t", longs, rows(1)) shouldBe false
      w.append("sales", "t", longs, rows(2, 3))
      ids(s.c) shouldBe Seq(2L, 3L)
      w.create("sales", "t", longs, replace = true)
      ids(s.c) shouldBe Nil
    }
  }

  test("should say which settings can't write") {
    withSession("s3Anonymous" -> true)(s =>
      failure(s.c.writer).getMessage shouldContain "s3Anonymous"
    )
    Seq("awsProfile" -> "dev", "roleArn" -> "arn:aws:iam::123456789012:role/r").foreach { p =>
      withSession("auth" -> "sigv4", "region" -> "us-east-1", p)(s =>
        failure(s.c.writer).getMessage shouldContain p._1
      )
    }
    failure(withCatalog("storageCredentials" -> "vended", "serverWrites" -> true)(identity))
      .getMessage shouldContain "serverWrites needs"
  }

end ClusterIcebergRestWriteTest
