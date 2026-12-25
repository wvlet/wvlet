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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.TableWriter.AlterOp
import wvlet.lang.engine.TableWriter.ColumnSpec
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LogFileInfo
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogValue.*
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import java.sql.DriverManager
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters.*
import scala.util.Using
import scala.util.control.NonFatal

/**
  * Iceberg exports of L-Store tables ([[IcebergExport]]): files of several schema versions read
  * through Iceberg by field id, refused types and widenings, and Iceberg's bound encoding
  */
class LogIcebergExportTest extends UniTest:
  private def newRoot(): String =
    Paths
      .get(
        s"target/engine-lstore-iceberg/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
      )
      .toAbsolutePath
      .toString

  private def schemaOf(columns: (String, PType)*): Schema = Schema(
    columns.map((n, t) => Field(n, t)).toIndexedSeq
  )

  private def batchOf(schema: Schema, rows: Seq[Any]*): Seq[Batch] = Seq(
    Batch(
      schema.fields.indices.map(i => Vec.fromValues(schema(i).ptype, rows.map(_(i)))).toArray,
      rows.size
    )
  )

  private def rowsOf(t: TableSource, columns: Seq[String]): Seq[Seq[Any]] =
    val idx = columns.map(c => t.schema.names.indexWhere(_.equalsIgnoreCase(c)))
    t.scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(i => idx.map(j => normalize(b.column(j).get(i)))))
      .toSeq
      .sortBy(_.map(String.valueOf).mkString("|"))

  private def normalize(v: Any): Any =
    v match
      case i: Int =>
        i.toLong
      case i: java.lang.Integer =>
        i.longValue
      case other =>
        other

  private val engine    = WvletEngine()
  private val (a, b, c) = (("a", PType.Int64), ("b", PType.Int32), ("c", PType.Str))

  // Table `t` with a rename, an added column, an int-to-long widening, a drop, and `c` added again,
  // all metadata-only, with an append after each change
  private def evolved(): LogWarehouse =
    val root                       = newRoot()
    val w                          = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
    val writer                     = TableWriter(engine, Some(w))
    def alter(ops: AlterOp*): Unit =
      engine.catalog.register(w.table("t"))
      writer.alterTable("t", ops)
      w.refresh()
    def append(s: Schema, rows: Seq[Any]*): Unit =
      w.append("t", s, batchOf(s, rows*))
      w.refresh()
    val s1 = schemaOf(a, b, c)
    w.replace("t", s1, batchOf(s1, Seq(1L, 10, "x"), Seq(2L, null, "y")))
    w.refresh()
    alter(AlterOp.RenameColumn("b", "bb"))
    append(schemaOf(a, ("bb", PType.Int32), c), Seq(3L, 30, "z"))
    alter(AlterOp.AddColumn(ColumnSpec("d", PType.Str)))
    append(schemaOf(a, ("bb", PType.Int32), c, ("d", PType.Str)), Seq(4L, 40, "w", "dd"))
    alter(AlterOp.SetType("bb", PType.Int64))
    append(schemaOf(a, ("bb", PType.Int64), c, ("d", PType.Str)), Seq(5L, 50L, "v", "ee"))
    alter(AlterOp.DropColumn("c"))
    append(schemaOf(a, ("bb", PType.Int64), ("d", PType.Str)), Seq(6L, 60L, "ff"))
    alter(AlterOp.AddColumn(ColumnSpec("c", PType.Str)))
    w

  // The rows DuckDB reads, or None when its iceberg extension can't be loaded
  private def duckdb(path: String, columns: String): Option[Seq[Seq[Any]]] =
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { conn =>
      Using.resource(conn.createStatement()) { stmt =>
        val loaded =
          try
            stmt.execute("install iceberg")
            stmt.execute("load iceberg")
            true
          catch
            case NonFatal(e) =>
              warn(s"DuckDB's iceberg extension is not available: ${e.getMessage}")
              false
        Option.when(loaded) {
          val rs   = stmt.executeQuery(s"select ${columns} from iceberg_scan('${path}')")
          val n    = rs.getMetaData.getColumnCount
          val rows = Seq.newBuilder[Seq[Any]]
          while rs.next() do
            rows += (1 to n).map(i => normalize(rs.getObject(i)))
          rows.result().sortBy(_.map(String.valueOf).mkString("|"))
        }
      }
    }

  private def text(w: LogWarehouse, path: String): String = String(
    w.catalog.database.read(path).getOrElse(fail(s"${path} is missing")),
    "UTF-8"
  )

  test("index every racing export of one table and refresh a shared one to the latest version") {
    val root = newRoot()
    val w    = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
    val s    = schemaOf(a)
    w.replace("t", s, batchOf(s, Seq(0L)))
    w.refresh()
    w.exportIceberg("t")
    val ws = (0 until 4).map(_ => new LogWarehouse(root, LogWarehouse.open(root)))
    val id = w.catalog.latest.tableId("t").get
    // Each export claims the next revision of exports/<table id>.json, so none is lost
    LogCatalog.parallelCalls(ws.size)(i =>
      IcebergExport.write(ws(i).catalog, root, id, into = Some(s"t${i}"))
    )
    val storage = w.catalog.database
    val table   = w.catalog.latest.tableId("t").get.toString
    IcebergExport.ofTable(storage, "", table).map(_.name).sorted shouldBe
      ("t" +: ws.indices.map(i => s"t${i}")).sorted

    // Writers racing on one table refresh each following export; the last to finish is the latest
    LogCatalog.parallelCalls(ws.size) { i =>
      ws(i).append("t", s, batchOf(s, Seq(i + 1L)))
      ws(i).refresh()
      ws(i).refreshIcebergExport("t")
    }
    val head = w.catalog.head
    IcebergExport
      .ofTable(storage, "", table)
      .foreach { e =>
        e.version shouldBe head
        val folder = s"iceberg/${e.name}/metadata/"
        text(w, s"${folder}version-hint.text").trim shouldBe e.metadataVersion.toString
        text(w, s"${folder}v${e.metadataVersion}.metadata.json") shouldContain
          s"\"wvlet.lstore.version\":\"${head}\""
        duckdb(s"${root}/iceberg/${e.name}", "a").foreach(_ shouldBe (0L to 4L).map(Seq(_)))
      }
  }

  test("export above a metadata version or index revision another writer took") {
    val root = newRoot()
    val w    = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
    val s    = schemaOf(a)
    w.replace("t", s, batchOf(s, Seq(1L)))
    w.refresh()
    val storage = w.catalog.database
    val table   = w.catalog.latest.tableId("t").get.toString
    // Another writer claimed metadata version 1 and index revision 1 (naming folder `other`)
    storage.put("iceberg/t/metadata/1-m0.avro", Array[Byte](1))
    storage.put(f"exports/${table}/${1}%020d.json", """{"iceberg":["other"]}""".getBytes)
    val r = w.exportIceberg("t")
    r.metadata shouldContain "/iceberg/t/metadata/v2.metadata.json"
    IcebergExport.read(storage, "", "t").map(_.metadataVersion) shouldBe Some(2)
    text(w, IcebergExport.Index.pathOf("", table, 2)) shouldBe """{"iceberg":["other","t"]}"""
    duckdb(r.path, "a").foreach(_ shouldBe Seq(Seq(1L)))
    // Dropping the export takes it out of the index in a new revision
    w.dropIcebergExport("t") shouldBe true
    text(w, IcebergExport.Index.pathOf("", table, 3)) shouldBe """{"iceberg":["other"]}"""
  }

  // The metadata files of export folder `t` on main, by name
  private def metadataOf(w: LogWarehouse): Seq[String] =
    w.catalog
      .database
      .list("iceberg/t/metadata/", limit = Int.MaxValue)
      .map(_.stripPrefix("iceberg/t/metadata/"))
      .sorted

  test("refresh above newer exports that finished between the hint check and its puts") {
    val root = newRoot()
    val w    = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
    val s    = schemaOf(a)
    w.replace("t", s, batchOf(s, Seq(0L)))
    w.refresh()
    w.exportIceberg("t")
    val hooked = HookedStorage(LogDatabases.storage(root))
    val slow   = new LogWarehouse(root, LogCatalog.open(hooked))
    val other  = new LogWarehouse(root, LogWarehouse.open(root))
    // After the slow refresh checks the hint, V and then X export newer versions, X replacing V
    hooked.beforePut = Some { path =>
      if path == "iceberg/t/metadata/version-hint.text" then
        hooked.beforePut = None
        Seq(11L, 12L).foreach { v =>
          other.append("t", s, batchOf(s, Seq(v)))
          other.refresh()
          other.refreshIcebergExport("t")
        }
    }
    slow.append("t", s, batchOf(s, Seq(1L)))
    slow.refresh()
    slow.refreshIcebergExport("t")
    hooked.beforePut shouldBe None

    val storage = w.catalog.database
    val head    = w.catalog.head
    val e       = IcebergExport.read(storage, "", "t").getOrElse(fail("export.json is missing"))
    e.version shouldBe head
    text(w, "iceberg/t/metadata/version-hint.text").trim shouldBe e.metadataVersion.toString
    text(w, s"iceberg/t/metadata/v${e.metadataVersion}.metadata.json") shouldContain
      s"\"wvlet.lstore.version\":\"${head}\""
    duckdb(s"${root}/iceberg/t", "a").foreach(_ shouldBe Seq(0L, 1L, 11L, 12L).map(Seq(_)))
  }

  for (of, pinned) <- Seq("the latest version" -> false, "a given version" -> true) do
    test(s"export ${of} again above newer exports of the same version") {
      val root = newRoot()
      val w    = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
      val s    = schemaOf(a)
      w.replace("t", s, batchOf(s, Seq(0L)))
      w.refresh()
      w.exportIceberg("t")
      w.append("t", s, batchOf(s, Seq(1L)))
      w.refresh()
      val hooked = HookedStorage(LogDatabases.storage(root))
      val slow   = new LogWarehouse(root, LogCatalog.open(hooked))
      val other  = new LogWarehouse(root, LogWarehouse.open(root))
      val at     = Option.when(pinned)(w.catalog.head)
      // The slow export claimed metadata version 2 with equal files: one export of the same version
      // shares the claim, and the next takes 3 and deletes the metadata of 2
      hooked.beforePut = Some { path =>
        if path == "iceberg/t/metadata/version-hint.text" then
          hooked.beforePut = None
          other.exportIceberg("t", at)
          other.exportIceberg("t", at)
      }
      slow.exportIceberg("t", at)
      hooked.beforePut shouldBe None

      val e    = IcebergExport.read(w.catalog.database, "", "t").get
      val hint = text(w, "iceberg/t/metadata/version-hint.text").trim
      hint shouldBe e.metadataVersion.toString
      text(w, s"iceberg/t/metadata/v${hint}.metadata.json") shouldContain
        s"\"wvlet.lstore.version\":\"${w.catalog.head}\""
      metadataOf(w).contains(s"snap-${w.catalog.head}-${hint}.avro") shouldBe true
      duckdb(s"${root}/iceberg/t", "a").foreach(_ shouldBe Seq(Seq(0L), Seq(1L)))
    }

  end for

  // Two racing first exports of a table: one of the first version claims metadata version 1, one of
  // the latest claims 2. The latter starts once the other
  // made its claim, and waits for it to finish before its put of `pauseAt`
  private def firstExports(pauseAt: String): Unit =
    val root = newRoot()
    val w    = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
    val s    = schemaOf(a)
    w.replace("t", s, batchOf(s, Seq(0L)))
    w.refresh()
    val first = w.catalog.head
    w.append("t", s, batchOf(s, Seq(1L)))
    w.refresh()
    val oldStorage = HookedStorage(LogDatabases.storage(root))
    val newStorage = HookedStorage(LogDatabases.storage(root))
    val older      = new LogWarehouse(root, LogCatalog.open(oldStorage))
    val newer      = new LogWarehouse(root, LogCatalog.open(newStorage))
    val paused     = CountDownLatch(1)
    val resume     = CountDownLatch(1)
    newStorage.beforePut = Some { path =>
      if path.endsWith(pauseAt) then
        newStorage.beforePut = None
        paused.countDown()
        resume.await(30, TimeUnit.SECONDS)
    }
    val pool   = Executors.newSingleThreadExecutor()
    var latest = Option.empty[Future[IcebergExportResult]]
    try
      oldStorage.afterClaim = Some { path =>
        if path.endsWith("/1-m0.avro") then
          oldStorage.afterClaim = None
          latest = Some(pool.submit[IcebergExportResult](() => newer.exportIceberg("t")))
          paused.await(30, TimeUnit.SECONDS) shouldBe true
      }
      older.exportIceberg("t", Some(first))
      resume.countDown()
      latest.get.get(30, TimeUnit.SECONDS)
    finally
      resume.countDown()
      pool.shutdownNow()

    val e    = IcebergExport.read(w.catalog.database, "", "t").get
    val hint = text(w, "iceberg/t/metadata/version-hint.text").trim
    hint shouldBe e.metadataVersion.toString
    text(w, s"iceberg/t/metadata/v${hint}.metadata.json") shouldContain
      s"\"wvlet.lstore.version\":\"${e.version}\""

  end firstExports

  test("keep the metadata of a newer first export that hasn't written its hint") {
    firstExports("version-hint.text")
  }

  test("record a first export in export.json after an older one replaced it") {
    firstExports("v2.metadata.json")
  }

  test("sweep export metadata no export names once past the grace period") {
    val root = newRoot()
    val w    = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
    val s    = schemaOf(a)
    w.replace("t", s, batchOf(s, Seq(0L)))
    w.refresh()
    w.exportIceberg("t")
    val v1 = w.catalog.head
    // A refresh that crashes after writing its manifest list and metadata, before the hint
    val hooked  = HookedStorage(LogDatabases.storage(root))
    val crashed = new LogWarehouse(root, LogCatalog.open(hooked))
    hooked.beforePut = Some { path =>
      if path == "iceberg/t/metadata/version-hint.text" then
        throw IllegalStateException("crash")
    }
    crashed.append("t", s, batchOf(s, Seq(1L)))
    crashed.refresh()
    intercept[IllegalStateException](crashed.refreshIcebergExport("t"))
    val v2 = crashed.catalog.head
    metadataOf(w) shouldBe
      Seq(
        "1-m0.avro",
        "2-m0.avro",
        s"snap-${v1}-1.avro",
        s"snap-${v2}-2.avro",
        "v1.metadata.json",
        "v2.metadata.json",
        "version-hint.text"
      ).sorted

    // Within the grace period, nothing goes: the try could still be running
    w.catalog.removeOrphans()
    metadataOf(w).size shouldBe 7
    val later = System.currentTimeMillis() + CatalogOrphans.DefaultGraceMillis + 60000L
    w.catalog.removeOrphans(now = later)
    metadataOf(w) shouldBe
      Seq("1-m0.avro", s"snap-${v1}-1.avro", "v1.metadata.json", "version-hint.text").sorted
    duckdb(s"${root}/iceberg/t", "a").foreach(_ shouldBe Seq(Seq(0L)))

    // A refresh replaces export 1 and keeps its claim until garbage collection removes it
    w.refresh()
    w.refreshIcebergExport("t")
    metadataOf(w) shouldBe
      Seq("1-m0.avro", "2-m0.avro", s"snap-${v2}-2.avro", "v2.metadata.json", "version-hint.text")
        .sorted
    w.catalog.removeOrphans(now = later)
    metadataOf(w) shouldBe
      Seq("2-m0.avro", s"snap-${v2}-2.avro", "v2.metadata.json", "version-hint.text").sorted
    duckdb(s"${root}/iceberg/t", "a").foreach(_ shouldBe Seq(Seq(0L), Seq(1L)))
  }

  test("drop an export, then export again past the claims it left") {
    val root = newRoot()
    val w    = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
    val s    = schemaOf(a)
    w.replace("t", s, batchOf(s, Seq(0L)))
    w.refresh()
    w.exportIceberg("t")
    w.append("t", s, batchOf(s, Seq(1L)))
    w.refresh()
    w.refreshIcebergExport("t")
    metadataOf(w).count(_.endsWith("-m0.avro")) shouldBe 2
    w.dropIcebergExport("t") shouldBe true
    // Only the replaced export's claim is left, which garbage collection removes later
    metadataOf(w) shouldBe Seq("1-m0.avro")
    w.exportIceberg("t").metadata shouldContain "/iceberg/t/metadata/v2.metadata.json"
    duckdb(s"${root}/iceberg/t", "a").foreach(_ shouldBe Seq(Seq(0L), Seq(1L)))
  }

  test("read files of every schema version through Iceberg by field id") {
    val w        = evolved()
    val columns  = Seq("a", "bb", "d", "c")
    val expected = rowsOf(w.table("t"), columns)
    expected.size shouldBe 6
    val r = w.exportIceberg("t")
    r.files shouldBe 5
    r.rows shouldBe 6L
    rowsOf(ParquetSource("t", r.path), columns) shouldBe expected
    duckdb(r.path, columns.mkString(", ")).foreach(_ shouldBe expected)
  }

  test("write column id + 1 as each Parquet field_id") {
    val w     = evolved()
    val walk  = Files.walk(Paths.get(w.root, "data"))
    val files =
      try walk.iterator().asScala.filter(_.toString.endsWith(".parquet")).toSeq
      finally walk.close()
    files.size shouldBe 5
    files.foreach { file =>
      val p = Parquet.open(file.toString)
      try p.schema.fields.flatMap(_.fieldId).head shouldBe 1
      finally p.close()
    }
  }

  test("refuse a widening Iceberg can't read, naming the column") {
    val w    = evolved()
    val view = w.catalog.latest
    val id   = view.tableId("t").get
    val row  = view.table(id).get
    // The catalog widens long to double without a rewrite; Iceberg v2 can't promote it
    val columns = view
      .schema(id)
      .map { (cid, col) =>
        SchemaColumn(
          Some(cid),
          col.name,
          if col.name == "bb" then
            "double"
          else
            col.dataType
        )
      }
    w.catalog.commit(Seq(CatalogOp.SetSchema(id, row.schemaVersion, columns)))
    w.refresh()
    val ex = intercept[WvletLangException] {
      w.exportIceberg("t")
    }
    ex.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    ex.getMessage shouldContain "Column bb"
  }

  test("refuse types without an exact Iceberg type") {
    IcebergExport.icebergType(0, "null") shouldBe None
    IcebergExport.icebergType(0, "any") shouldBe None
    IcebergExport.icebergType(0, "decimal(10,2)") shouldBe Some("decimal(10, 2)")
    IcebergExport.icebergType(0, "bigint") shouldBe Some("long")
    IcebergExport.icebergType(0, "null[]") shouldBe None
    IcebergExport.icebergType(1, "map(string, long[])") shouldBe
      Some(
        """{"type":"map","key-id":131073,"key":"string","value-id":131074,"value":""" +
          """{"type":"list","element-id":131075,"element":"long","element-required":false},""" +
          """"value-required":false}"""
      )
  }

  test("encode bounds as Iceberg's single values, leaving out inexact ones") {
    def hex(b: Option[Array[Byte]]): Option[String] = b.map(_.map(x => f"${x & 0xff}%02x").mkString)
    hex(IcebergExport.bound(LongValue(1), "int", upper = false)) shouldBe Some("01000000")
    hex(IcebergExport.bound(LongValue(-1), "long", upper = true)) shouldBe Some("ffffffffffffffff")
    hex(IcebergExport.bound(LongValue(19000), "date", upper = false)) shouldBe Some("384a0000")
    // Zero widens to -0.0 below and +0.0 above, since L-Store doesn't tell them apart
    hex(IcebergExport.bound(DoubleValue(0.0), "double", upper = false)) shouldBe
      Some("0000000000000080")
    hex(IcebergExport.bound(DoubleValue(-0.0), "double", upper = true)) shouldBe
      Some("0000000000000000")
    IcebergExport.bound(DoubleValue(Double.NaN), "double", upper = true) shouldBe None
    hex(IcebergExport.bound(StringValue("ab"), "string", upper = false)) shouldBe Some("6162")
    // UTF-16 and UTF-8 orders differ from U+D800 up
    IcebergExport.bound(StringValue("a￿"), "string", upper = true) shouldBe None
    IcebergExport.bound(StringValue("a😀"), "string", upper = false) shouldBe None
    hex(IcebergExport.bound(BoolValue(true), "boolean", upper = false)) shouldBe Some("01")
    // Decimals: big-endian two's complement of the unscaled value
    hex(IcebergExport.bound(LongValue(-129), "decimal(10, 2)", upper = false)) shouldBe Some("ff7f")
    IcebergExport.bound(LongValue(1L << 40), "int", upper = false) shouldBe None
  }

end LogIcebergExportTest

/** Runs `beforePut` before each plain put, as a competing process or a crash would */
private class HookedStorage(underlying: LogStorage) extends LogStorage:
  @volatile
  var beforePut: Option[String => Unit] = None

  override def read(path: String): Option[Array[Byte]] = underlying.read(path)
  override def list(prefix: String, after: Option[String], limit: Int): Seq[String] = underlying
    .list(prefix, after, limit)

  @volatile
  var afterClaim: Option[String => Unit] = None

  override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
    val created = underlying.putIfAbsent(path, bytes)
    afterClaim.foreach(_(path))
    created

  override def put(path: String, bytes: Array[Byte]): Unit =
    beforePut.foreach(_(path))
    underlying.put(path, bytes)

  override def delete(path: String): Unit              = underlying.delete(path)
  override def info(path: String): Option[LogFileInfo] = underlying.info(path)
