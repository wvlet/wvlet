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
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.distributed.DatabaseSink
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.cloud.parquet.ParquetSchema
import wvlet.uni.cloud.parquet.ParquetType
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import scala.jdk.CollectionConverters.*

/**
  * Column ids in L-Store data files (`field_id`) and metadata-only `alter`
  * (`log_metadata_schema_changes`): files of several schema versions read as after a full rewrite
  */
class LogColumnIdsTest extends UniTest:
  private def newRoot(): String =
    s"target/engine-lstore-column-ids/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

  private def schemaOf(columns: (String, PType)*): Schema = Schema(
    columns.map((n, t) => Field(n, t)).toIndexedSeq
  )

  private def batchOf(schema: Schema, rows: Seq[Any]*): Seq[Batch] = Seq(
    Batch(
      schema.fields.indices.map(i => Vec.fromValues(schema(i).ptype, rows.map(_(i)))).toArray,
      rows.size
    )
  )

  private def rowsOf(t: TableSource, spec: ScanSpec = ScanSpec()): Seq[Seq[Any]] = t
    .scan(spec)
    .toSeq
    .flatMap(b => (0 until b.size).map(i => b.row(i).toSeq))
    .sortBy(r => String.valueOf(r.head))

  private def dataFiles(root: String): Int =
    val walk = Files.walk(Paths.get(root, "data"))
    try walk.iterator().asScala.count(_.toString.endsWith(".parquet"))
    finally walk.close()

  private val engineOn  = WvletEngine()
  private val engineOff = WvletEngine().withOptimizer(
    OptimizerOptions().withDisabled(Optimization.LogMetadataSchemaChanges)
  )

  private val (a, b, c) = (("a", PType.Int64), ("b", PType.Int32), ("c", PType.Str))

  /**
    * Table `t` written and altered through the engine: a rename, an added column, a widening, a
    * drop, and `c` added again (a new column id), with an append after each change
    */
  private def evolved(engine: WvletEngine): LogWarehouse =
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

  private val expected = Seq(
    Seq(1L, 10L, null, null),
    Seq(2L, null, null, null),
    Seq(3L, 30L, null, null),
    Seq(4L, 40L, "dd", null),
    Seq(5L, 50L, "ee", null),
    Seq(6L, 60L, "ff", null)
  )

  test("read files of several schema versions as a full rewrite does") {
    val on  = evolved(engineOn)
    val off = evolved(engineOff)
    on.table("t").schema.fields.map(f => (f.name, f.ptype)) shouldBe
      Seq(("a", PType.Int64), ("bb", PType.Int64), ("d", PType.Str), ("c", PType.Str))
    rowsOf(on.table("t")) shouldBe expected
    rowsOf(off.table("t")) shouldBe expected
    // Projections in another order, and a column some files lack
    rowsOf(on.table("t"), ScanSpec(columns = Some(Seq("d", "a")))) shouldBe
      rowsOf(off.table("t"), ScanSpec(columns = Some(Seq("d", "a"))))
  }

  test("commit only the schema") {
    val on = evolved(engineOn)
    // One file per write: no alter rewrote a file
    dataFiles(on.root) shouldBe 5
    on.table("t") match
      case l: LogTable =>
        l.mapsColumns shouldBe true
      case other =>
        fail(s"Expected a LogTable: ${other}")
    val off = evolved(engineOff)
    off.table("t") match
      case l: LogTable =>
        l.mapsColumns shouldBe false
      case other =>
        fail(s"Expected a LogTable: ${other}")
  }

  test("write each column id + 1 as the Parquet field_id") {
    val on   = evolved(engineOn)
    val walk = Files.walk(Paths.get(on.root, "data"))
    val ids  =
      try
        walk
          .iterator()
          .asScala
          .filter(_.toString.endsWith(".parquet"))
          .map { p =>
            val f = Parquet.open(p.toString)
            try f.schema.fields.map(x => x.name -> x.fieldId).toMap
            finally f.close()
          }
          .toSeq
      finally walk.close()
    // b (id 1) keeps its id under its new name; c added again gets a new id. Field ids start at
    // 1, as Iceberg readers require
    ids.foreach(_.get("a") shouldBe Some(Some(1)))
    ids.flatMap(_.get("b")).distinct shouldBe Seq(Some(2))
    ids.flatMap(_.get("bb")).distinct shouldBe Seq(Some(2))
    ids.flatMap(_.get("c")).distinct shouldBe Seq(Some(3))
    ids.flatMap(_.get("d")).distinct shouldBe Seq(Some(4))
  }

  test("prune by statistics of the column id across renames and widenings") {
    val t = evolved(engineOn).table("t").asInstanceOf[LogTable]
    // Only the files holding bb >= 45: the 5 and 6 appends
    val kept = t.pruned(ParquetFilter.Compare("bb", ParquetFilter.Op.Gt, 45L))
    kept.asInstanceOf[LogTable].logFiles.size shouldBe 2
    rowsOf(kept).map(_.head) shouldBe Seq(5L, 6L)
    // d was added in the third write: files before it have no statistics for d and are kept
    t.pruned(ParquetFilter.Compare("d", ParquetFilter.Op.Eq, "ee"))
      .asInstanceOf[LogTable]
      .logFiles
      .size shouldBe 3
  }

  test("read the parts of a delete or keyed append by column id") {
    val w        = evolved(engineOn)
    val (ps, cl) = w.parts("t", w.table("t").schema)
    try
      ps.exists(_.asInstanceOf[LogPart].isOlder) shouldBe true
      ps.flatMap(rowsOf(_)).sortBy(r => String.valueOf(r.head)) shouldBe expected
    finally
      cl()
  }

  test("rewrite a type change the catalog doesn't widen, so values are kept") {
    val root   = newRoot()
    val w      = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
    val writer = TableWriter(engineOn, Some(w))
    val s      = schemaOf(("p", PType.Decimal(10, 2)))
    w.replace("t", s, batchOf(s, Seq(java.math.BigDecimal("1.25"))))
    w.refresh()
    engineOn.catalog.register(w.table("t"))
    writer.alterTable("t", Seq(AlterOp.SetType("p", PType.Decimal(12, 2))))
    w.refresh()
    rowsOf(w.table("t"), ScanSpec()) shouldBe Seq(Seq(java.math.BigDecimal("1.25")))
  }

  test("read each value under its own column after a type change or a replace moves columns") {
    val root   = newRoot()
    val w      = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
    val writer = TableWriter(engineOn, Some(w))
    val price  = java.math.BigDecimal("1.25")
    val s      = schemaOf(a, ("p", PType.Decimal(10, 2)), c)
    w.replace("t", s, batchOf(s, Seq(1L, price, "x")))
    w.refresh()
    def rows = rowsOf(w.table("t"), ScanSpec(columns = Some(Seq("a", "p", "c"))))
    engineOn.catalog.register(w.table("t"))
    writer.alterTable("t", Seq(AlterOp.SetType("p", PType.Decimal(12, 2))))
    w.refresh()
    rows shouldBe Seq(Seq(1L, price, "x"))
    val moved = schemaOf(c, ("p", PType.Decimal(12, 2)), a)
    w.replace("t", moved, batchOf(moved, Seq("y", price, 2L)))
    w.refresh()
    rows shouldBe Seq(Seq(2L, price, "y"))
    // Whether the table's files are read without column maps
    w.table("t").asInstanceOf[LogTable].mapsColumns shouldBe false
  }

  // Table `t` of (a, b, c), whose second file has its fields in the order c, a, b, as builds before
  // 2026-12-25 wrote a table replaced with other columns
  private def withMovedFile(): LogWarehouse =
    val root = newRoot()
    val w    = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
    val s    = schemaOf(a, b, c)
    w.replace("t", s, batchOf(s, Seq(1L, 10, "x")))
    val moved = schemaOf(c, a, b)
    val tx    = w.catalog.begin()
    val id    = w.catalog.latest.tableId("t").get
    val file  =
      DatabaseSink.writeFile(
        w.catalog.database,
        s"data/${id}/moved.parquet",
        moved,
        IndexedSeq(2, 0, 1),
        batchOf(moved, Seq("y", 2L, 20), Seq("z", 3L, 30)).iterator
      )(_ => true)
    tx.append(
      CatalogOp.AddFiles(
        tx.ref(id),
        1,
        Seq(DataFile(file.path, file.rows, file.bytes, file.stats, file.checksum))
      )
    )
    tx.commit()
    w.refresh()
    w

  private val movedRows = Seq(Seq(1L, 10, "x"), Seq(2L, 20, "y"), Seq(3L, 30, "z"))

  test("read files whose fields are in another order than the table's columns") {
    val w = withMovedFile()
    rowsOf(w.table("t")) shouldBe movedRows
    rowsOf(w.table("t"), ScanSpec(columns = Some(Seq("c", "b")))) shouldBe
      Seq(Seq("x", 10), Seq("y", 20), Seq("z", 30))
  }

  test("read the parts of a table in its column order, whatever order their files have") {
    val w        = withMovedFile()
    val (ps, cl) = w.parts("t", w.table("t").schema)
    try
      ps.flatMap(rowsOf(_)).sortBy(r => String.valueOf(r.head)) shouldBe movedRows
      ps.foreach(_.schema.names shouldBe w.table("t").schema.names)
    finally
      cl()
  }

  test("merge files whose fields are in another order, with and without deleted rows") {
    val plain = withMovedFile()
    plain.rewriteFiles("t").filesMerged shouldBe 2
    plain.refresh()
    rowsOf(plain.table("t")) shouldBe movedRows
    val w   = withMovedFile()
    val key = schemaOf(a)
    w.upsertByKey("t", w.table("t").schema, Seq("a"), batchOf(key, Seq(3L)), Nil)
    w.refresh()
    rowsOf(w.table("t")) shouldBe movedRows.take(2)
    w.rewriteFiles("t")
    w.refresh()
    rowsOf(w.table("t")) shouldBe movedRows.take(2)
  }

  test("refuse a data file without field ids") {
    val file = ParquetSchema.builder().optional("a", ParquetType.INT64).build()
    intercept[WvletLangException] {
      ParquetLogFiles.columnMap(Seq(LogColumn(0, "a", "long")), "data/a.parquet", file)
    }.statusCode shouldBe StatusCode.CORRUPTED_DATA_FILE
  }

end LogColumnIdsTest
