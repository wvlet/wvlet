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
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ObjectDatabase
import wvlet.lang.engine.catalog.RemoteS3
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.catalog.StoreAccess
import wvlet.lang.engine.catalog.TableAlteration
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.catalog.lstore.DatabaseStoreOptions
import wvlet.lang.engine.catalog.lstore.DeletedLogTable
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.engine.catalog.lstore.LogTable
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.Mpc1TestFiles
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.runtime.Column
import wvlet.lang.engine.runtime.ColumnId
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.test.UniTest

import java.io.File

/** L-Store tables read by cluster workers, from the files of the version a query planned with */
class ClusterLogTablesTest extends UniTest:
  private val schema = Schema(IndexedSeq(Field("id", PType.Int64), Field("v", PType.Str)))

  private def rows(ids: Long*): Seq[Batch] = Seq(
    Batch(
      Array(Vec.fromValues(PType.Int64, ids), Vec.fromValues(PType.Str, ids.map(i => s"v${i}"))),
      ids.size
    )
  )

  private def newWarehouse(): LogWarehouse =
    val root = s"target/cluster-lstore/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
    new LogWarehouse(root, LogWarehouse.openOrCreate(root))

  private def twoFiles(): LogWarehouse =
    val w = newWarehouse()
    w.replace("t", schema, rows(1, 2, 3))
    w.append("t", schema, rows(4, 5))
    w.refresh()
    w

  private def rowsOf(s: TableSource): Seq[Seq[Any]] = s
    .scan(ScanSpec())
    .flatMap(b => (0 until b.size).map(b.row(_).toSeq))
    .toSeq
    .sortBy(_.mkString("|"))

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  // The plan of a query that reads every row of t
  private def withPlan[A](e: WvletEngine)(f: RuntimePlan => A): A =
    val unit = CompilationUnit.fromWvletString("from t select id, v")
    val r    = compiler.compileSingleUnit(unit)
    if r.hasFailures then
      fail(r.failureReport.values.mkString("\n"))
    given Context = r.context
    f(e.runtimePlan(GenSQL.expand(EngineTPCHBench.queryOf(unit).get, summon[Context])))

  private def withCluster[A](w: LogWarehouse, o: OptimizerOptions = OptimizerOptions())(
      f: (WvletEngine, LocalCluster) => A
  ): A =
    val e = WvletEngine(optimizer = o)
    LogTpchTables.register(e, w)
    val cluster = LocalCluster(e, ClusterOptions().withWorkers(2).withTasks(2))
    try f(e, cluster)
    finally cluster.close()

  private def result(cluster: LocalCluster, plan: ClusterPlan): Seq[Seq[Any]] = cluster
    .execute(plan, ClusterCancel())
    .flatMap(b => (0 until b.size).map(b.row(_).toSeq))
    .sortBy(_.mkString("|"))

  // The source a worker opens from the bytes of a fragment that scans `s`
  private def shipped(s: TableSource): TableSource =
    val columns = s.schema.fields.zipWithIndex.map((f, i) => Column(ColumnId(i), f.name, f.ptype))
    val plan    = RuntimePlan.Scan(s, columns)
    val bytes   = FragmentCodec.encode(plan)
    val back    = FragmentCodec.decode(bytes)
    back.explain shouldBe plan.explain
    FragmentCodec.encode(back).toSeq shouldBe bytes.toSeq
    back match
      case r: RuntimePlan.Scan =>
        r.source.descriptor shouldBe s.descriptor
        r.source.schema shouldBe s.schema
        r.source.uniqueKeys shouldBe s.uniqueKeys
        r.source
      case other =>
        fail(s"Not a scan: ${other}")

  test("should ship a table's files and statistics in a fragment") {
    val w = LogTpchTables.create()
    w.tables
      .foreach { t =>
        val s = shipped(t)
        rowsOf(s) shouldBe rowsOf(t)
        s.estimatedRows shouldBe t.estimatedRows
        t.schema
          .names
          .foreach { c =>
            s.columnRange(c) shouldBe t.columnRange(c)
            s.noNulls(c) shouldBe t.noNulls(c)
          }
      }
    w.table("orders").isInstanceOf[DeletedLogTable] shouldBe true
    w.table("nation").asInstanceOf[LogTable].mapsColumns shouldBe true
  }

  test("should ship a table without rows, and one pruned by its catalog") {
    val w = twoFiles()
    w.create("empty", schema, Map.empty, replace = false)
    w.refresh()
    rowsOf(shipped(w.table("empty"))) shouldBe Nil
    val t      = w.table("t").asInstanceOf[LogTable]
    val pruned = shipped(t.pruned(ParquetFilter.col("id") >= 4L))
    rowsOf(pruned).map(_.head) shouldBe Seq(4L, 5L)
    pruned.explainDetail(0).get shouldContain "1 of 2"
    rowsOf(shipped(t.pruned(ParquetFilter.col("id") >= 100L))) shouldBe Nil
  }

  test("should read MPC1 files outside the database on workers, with delete files") {
    val w   = twoFiles()
    val dir = Mpc1TestFiles.folder()
    (6 to 9).foreach(i =>
      Mpc1TestFiles.write(s"${dir}/${i}.mpc1", Seq("id", "v"), Seq(Seq(i, s"v${i}")))
    )
    w.addFiles("t", dir)
    w.refresh()
    w.alter(
      "t",
      Seq(TableAlteration.RenameColumn("v", "w"), TableAlteration.AddColumn(Field("v", PType.Str))),
      () => Nil,
      rewriteFiles = false
    )
    w.refresh()
    def check(ids: Long*) =
      val t = w.table("t")
      rowsOf(shipped(t)) shouldBe ids.map(i => Seq(i, s"v${i}", null))
      withCluster(w) { (e, cluster) =>
        withPlan(e) { p =>
          val plan = cluster.prepare(p)
          plan.processBound shouldBe Map.empty
          result(cluster, plan) shouldBe ids.map(i => Seq(i, null))
        }
      }
    check(1, 2, 3, 4, 5, 6, 7, 8, 9)
    w.upsertByKey(
      "t",
      w.table("t").schema,
      Seq("id"),
      Seq(Batch(Array(Vec.fromValues(PType.Int64, Seq(2L, 7L))), 2)),
      Nil
    )
    w.refresh()
    w.table("t").isInstanceOf[DeletedLogTable] shouldBe true
    check(1, 3, 4, 5, 6, 8, 9)
  }

  test("should read a database on an object store, reached as the server reaches it") {
    LogDatabases.setStore("s3://cluster-lstore", MemoryObjectStore())
    val root    = s"s3://cluster-lstore/${System.nanoTime()}"
    val options = DatabaseStoreOptions
      .default
      .withProfile("analytics")
      .withRegion("eu-west-1")
      .withEndpoint("https://s3.example.com")
      .withPathStyle(true)
    val w = new LogWarehouse(root, LogWarehouse.create(root, options))
    w.replace("t", schema, rows(1, 2, 3))
    w.append("t", schema, rows(4, 5))
    val keys = Batch(Array(Vec.fromValues(PType.Int64, Seq(1L))), 1)
    w.create("empty", schema, Map.empty, replace = false)
    w.refresh()
    val plain = shipped(w.table("t"))
    rowsOf(plain).map(_.head) shouldBe Seq(1L, 2L, 3L, 4L, 5L)
    plain.descriptor match
      case Some(SourceDescriptor.LStore(files)) =>
        files.database shouldBe
          Some(
            ObjectDatabase(
              root,
              StoreAccess(
                S3Settings(
                  Some("eu-west-1"),
                  Some("https://s3.example.com"),
                  pathStyle = true,
                  resolved = true
                ),
                Some("analytics")
              )
            )
          )
      case other =>
        fail(s"Not an L-Store descriptor: ${other}")
    rowsOf(shipped(w.table("empty"))) shouldBe Nil
    w.upsertByKey("t", schema, Seq("id"), Seq(keys), Nil)
    w.refresh()
    withCluster(w) { (e, cluster) =>
      withPlan(e) { p =>
        val plan = cluster.prepare(p)
        plan.processBound shouldBe Map.empty
        result(cluster, plan).map(_.head) shouldBe Seq(2L, 3L, 4L, 5L)
      }
    }
  }

  test("should keep the service that the server reached, whatever a worker's environment says") {
    val aws = RemoteS3.resolved(S3Settings().withRegion("eu-west-1"))
    aws.resolved shouldBe true
    aws.region shouldBe Some("eu-west-1")
    RemoteS3.config(aws).endpoint shouldBe aws.endpoint
    val other = Some("http://other")
    RemoteS3.endpointOf(S3Settings(), other) shouldBe other
    RemoteS3.endpointOf(S3Settings().copy(resolved = true), other) shouldBe None
    LogDatabases.setStore("gs://cluster-lstore", MemoryObjectStore())
    val root = s"gs://cluster-lstore/${System.nanoTime()}"
    val w    = new LogWarehouse(root, LogWarehouse.create(root))
    w.replace("t", schema, rows(1, 2))
    w.refresh()
    val back = shipped(w.table("t"))
    rowsOf(back).map(_.head) shouldBe Seq(1L, 2L)
    back.descriptor match
      case Some(SourceDescriptor.LStore(files)) =>
        files.database.flatMap(_.access.endpoint).isDefined shouldBe true
      case other =>
        fail(s"Not an L-Store descriptor: ${other}")
  }

  test("should read the version a query planned with while the table changes") {
    val w = twoFiles()
    withCluster(w) { (e, cluster) =>
      withPlan(e) { p =>
        val plan = cluster.prepare(p)
        plan.processBound shouldBe Map.empty
        w.append("t", schema, rows(6))
        w.rewriteFiles("t")
        val keys = Batch(Array(Vec.fromValues(PType.Int64, Seq(1L))), 1)
        w.upsertByKey("t", schema, Seq("id"), Seq(keys), Nil)
        w.refresh()
        result(cluster, plan).map(_.head) shouldBe Seq(1L, 2L, 3L, 4L, 5L)
      }
      LogTpchTables.register(e, w)
      withPlan(e) { p =>
        val plan = cluster.prepare(p)
        plan.processBound shouldBe Map.empty
        result(cluster, plan).map(_.head) shouldBe Seq(2L, 3L, 4L, 5L, 6L)
      }
    }
  }

  test("should fail a query whose data or delete file was removed or replaced after planning") {
    def failure(w: LogWarehouse, change: File => Unit)(
        files: SourceDescriptor.LStore => Seq[String]
    ): WvletLangException =
      withCluster(w) { (e, cluster) =>
        withPlan(e) { p =>
          val plan = cluster.prepare(p)
          val d    = w.table("t").descriptor.get.asInstanceOf[SourceDescriptor.LStore]
          change(File(files(d).head))
          intercept[WvletLangException](result(cluster, plan))
        }
      }
    def replace(f: File): Unit = java.nio.file.Files.write(f.toPath, "replaced".getBytes)
    def dataFiles(d: SourceDescriptor.LStore): Seq[String]   = d.files.files.map(_.file.path)
    def deleteFiles(d: SourceDescriptor.LStore): Seq[String] = d
      .files
      .files
      .flatMap(_.deletes)
      .map(_.file.path)
    def deleted(): LogWarehouse =
      val w    = twoFiles()
      val keys = Batch(Array(Vec.fromValues(PType.Int64, Seq(1L))), 1)
      w.upsertByKey("t", schema, Seq("id"), Seq(keys), Nil)
      w.refresh()
      w
    val missing = failure(twoFiles(), _.delete())(dataFiles)
    missing.statusCode shouldBe StatusCode.CORRUPTED_DATA_FILE
    missing.getMessage shouldContain "is missing"
    failure(twoFiles(), replace)(dataFiles).getMessage shouldContain "truncated or replaced"
    failure(deleted(), replace)(dataFiles).getMessage shouldContain "truncated or replaced"
    failure(deleted(), _.delete())(deleteFiles).getMessage shouldContain "is missing"
  }

  test("should read the uncommitted changes of a transaction block") {
    val w = twoFiles()
    w.beginTransaction()
    w.append("t", schema, rows(6))
    val staged = w.table("t")
    withCluster(w) { (e, cluster) =>
      e.catalog.register(staged)
      withPlan(e) { p =>
        val plan = cluster.prepare(p)
        plan.processBound shouldBe Map.empty
        result(cluster, plan).map(_.head) shouldBe Seq(1L, 2L, 3L, 4L, 5L, 6L)
      }
    }
    w.endTransaction(publish = false)
  }

  test("should keep L-Store tables in the server's process without distributed_lstore_tables") {
    val o = OptimizerOptions().withDisabled(Optimization.DistributedLStoreTables)
    withCluster(twoFiles(), o) { (e, cluster) =>
      withPlan(e) { p =>
        cluster.prepare(p).processBound.values.mkString shouldContain "LogTable"
      }
    }
  }

  test("should return DuckDB's rows for TPC-H over L-Store tables") {
    val w       = LogTpchTables.create()
    val cluster = LocalCluster(
      WvletEngine(),
      ClusterOptions().withWorkers(3).withTasks(3).withBroadcastRows(0).withBroadcastBytes(0)
    )
    val tpch = LogTpchTables.conformance(w, ClusterAccelerator(cluster))
    try
      val mismatches =
        for
          unit <- tpch.units
          r    <- tpch.run(unit)
          if !r.matched
        yield s"${r.name}: ${r.message}"
      mismatches shouldBe Nil
      cluster.stats.processBound.get() shouldBe 0L
    finally
      tpch.close()
      cluster.close()
  }

end ClusterLogTablesTest
