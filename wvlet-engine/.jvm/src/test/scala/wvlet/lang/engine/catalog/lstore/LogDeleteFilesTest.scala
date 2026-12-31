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
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.DataFileWriter
import wvlet.lang.engine.catalog.MemTable
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.ScanSplits
import wvlet.lang.engine.catalog.TableAlteration
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogValue
import wvlet.lang.model.plan.PackageDef
import wvlet.lang.model.plan.Query
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.cloud.parquet.ParquetWriteOptions
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.test.UniTest

/**
  * Equality delete files of L-Store tables: a keyed upsert writes a delete file and a data file
  * without reading the table, scans and keyed writes see the rows the delete files leave, and a
  * compaction applies and retires them
  */
class LogDeleteFilesTest extends UniTest:
  private def newRoot(): String =
    s"target/engine-lstore-deletes/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

  private val schema    = Schema(IndexedSeq(Field("id", PType.Int64), Field("v", PType.Int64)))
  private val keySchema = Schema(IndexedSeq(Field("id", PType.Int64)))

  private def rows(rs: (Long, Long)*): Seq[Batch] = Seq(
    Batch(
      Array(Vec.fromValues(PType.Int64, rs.map(_._1)), Vec.fromValues(PType.Int64, rs.map(_._2))),
      rs.size
    )
  )

  private def keys(ks: Long*): Seq[Batch] = Seq(
    Batch(Array(Vec.fromValues(PType.Int64, ks)), ks.size)
  )

  private def pairs(bs: Iterator[Batch]): Seq[(Long, Long)] =
    bs.flatMap(b =>
        (0 until b.size).map(i =>
          (b.column(0).get(i).asInstanceOf[Long], b.column(1).get(i).asInstanceOf[Long])
        )
      )
      .toSeq
      .sorted

  private def scanned(t: TableSource): Seq[(Long, Long)] = pairs(t.scan(ScanSpec()))

  private def viaParts(w: LogWarehouse): Seq[(Long, Long)] =
    val (parts, close) = w.parts("t", schema)
    try pairs(parts.iterator.flatMap(_.scan(ScanSpec())))
    finally close()

  // (1, 10), (2, 20), (3, 30), then an upsert of 1 and a delete of 3
  private def upserted(root: String = newRoot()): LogWarehouse =
    val w = LogWarehouse(root)
    w.replace("t", schema, rows((1, 10), (2, 20), (3, 30)))
    w.upsertByKey("t", schema, Seq("id"), keys(1, 3), rows((1, 11)))
    w.refresh()
    w

  private def tableId(w: LogWarehouse): LogId = w.catalog.latest.tableId("t").get

  test("hide the older rows of upserted keys without reading the table") {
    val w = upserted()
    scanned(w.table("t")) shouldBe Seq((1L, 11L), (2L, 20L))
    viaParts(w) shouldBe Seq((1L, 11L), (2L, 20L))
    // The version before the upsert reads its own rows
    scanned(w.tableAtVersion("t", w.catalog.head - 1, "t")) shouldBe
      Seq((1L, 10L), (2L, 20L), (3L, 30L))
    w.catalog.latest.deleteFiles(tableId(w)).size shouldBe 1
    // A later upsert of a key hides the earlier upsert's row
    w.upsertByKey("t", schema, Seq("id"), keys(1), rows((1, 12), (4, 40)))
    w.refresh()
    scanned(w.table("t")) shouldBe Seq((1L, 12L), (2L, 20L), (4L, 40L))
  }

  test("give no row count while delete files may hide rows") {
    val w                             = upserted()
    def counts(t: MemTable, col: Int) =
      t.scan(ScanSpec()).flatMap(b => (0 until b.size).map(b.column(col).get(_))).toSeq
    def versions = counts(w.versionsTable("t", "v"), 3)
    def tables   = counts(w.systemTable("tables", w.catalog.head, "s").get, 7)
    versions shouldBe Seq(null, 3L)
    tables shouldBe Seq(null)
    w.rewriteFiles("t")
    w.refresh()
    versions shouldBe Seq(2L, null, 3L)
    tables shouldBe Seq(2L)
    // No row of a file has the key that this upsert writes
    w.upsertByKey("t", schema, Seq("id"), keys(9), rows((9, 90)))
    w.refresh()
    versions.head shouldBe 3L
  }

  test("give the same rows with lstore_delete_pruning off") {
    val w = upserted()
    sys.props(OptimizerOptions.PropertyName) = "lstore_delete_pruning"
    try
      scanned(w.table("t")) shouldBe Seq((1L, 11L), (2L, 20L))
      viaParts(w) shouldBe Seq((1L, 11L), (2L, 20L))
    finally
      sys.props.remove(OptimizerOptions.PropertyName)
  }

  test("compact files by delete coverage, applying and retiring the delete files") {
    val w      = upserted()
    val before = w.catalog.head
    val r      = w.rewriteFiles("t", RewriteOptions().withDeleteCoverage(0.1))
    r.filesMerged shouldBe 1
    w.refresh()
    scanned(w.table("t")) shouldBe Seq((1L, 11L), (2L, 20L))
    w.catalog.latest.deleteFiles(tableId(w)) shouldBe Nil
    // Every earlier version reads as before
    scanned(w.tableAtVersion("t", before, "t")) shouldBe Seq((1L, 11L), (2L, 20L))
    // A delete file after the compaction hides the compacted row
    w.upsertByKey("t", schema, Seq("id"), keys(2), Nil)
    w.refresh()
    scanned(w.table("t")) shouldBe Seq((1L, 11L))
  }

  test("merge small files applying the delete files with a plain rewrite") {
    val w = upserted()
    w.rewriteFiles("t").filesAfter shouldBe 1
    w.refresh()
    scanned(w.table("t")) shouldBe Seq((1L, 11L), (2L, 20L))
    w.catalog.latest.deleteFiles(tableId(w)) shouldBe Nil
  }

  test("retire a group whose rows the delete files all hide") {
    val w = LogWarehouse(newRoot())
    w.replace("t", schema, rows((1, 10)))
    w.upsertByKey("t", schema, Seq("id"), keys(1), Nil)
    w.refresh()
    scanned(w.table("t")) shouldBe Nil
    w.rewriteFiles("t", RewriteOptions().withDeleteCoverage(0.5))
    w.refresh()
    w.catalog.latest.files(tableId(w)) shouldBe Nil
    w.catalog.latest.deleteFiles(tableId(w)) shouldBe Nil
  }

  test("apply keyed changes through TableWriter to the rows the delete files leave") {
    val w      = upserted()
    val engine = WvletEngine()
    engine.catalog.register(w.table("t"))
    TableWriter(engine, Some(w)).applyChanges(
      "t",
      schema,
      rows((2, 21)),
      Seq((IndexedSeq[Any](2L, 20L), 1L)),
      keys = Seq("id")
    )
    w.refresh()
    scanned(w.table("t")) shouldBe Seq((1L, 11L), (2L, 21L))
  }

  test("apply the deletes and inserts of a change without keys in one commit") {
    val w = LogWarehouse(newRoot())
    w.replace("t", schema, rows((1, 10), (2, 20)))
    val engine = WvletEngine()
    engine.catalog.register(w.table("t"))
    val writer                                          = TableWriter(engine, Some(w))
    def change(added: (Long, Long), copies: Long): Long =
      val before = w.catalog.head
      writer.applyChanges("t", schema, rows(added), Seq((IndexedSeq[Any](1L, 10L), copies)))
      w.refresh()
      w.catalog.head - before
    change((3L, 30L), copies = 1L) shouldBe 1L
    scanned(w.table("t")) shouldBe Seq((2L, 20L), (3L, 30L))
    // No copies to delete
    change((4L, 40L), copies = 0L) shouldBe 1L
    scanned(w.table("t")) shouldBe Seq((2L, 20L), (3L, 30L), (4L, 40L))
  }

  test("keep delete files in a root and in a reopened warehouse") {
    val root = newRoot()
    val w    = upserted(root)
    val hash = CatalogStateHash.of(w.catalog.latest)
    w.catalog.compact(stateHash = true).isDefined shouldBe true
    val reopened = LogWarehouse(root)
    CatalogStateHash.of(reopened.catalog.latest) shouldBe hash
    scanned(reopened.table("t")) shouldBe Seq((1L, 11L), (2L, 20L))
    reopened.checkNow().issues shouldBe Nil
    reopened.catalog.removeOrphans(graceMillis = 0L).files shouldBe 0
    scanned(LogWarehouse(root).table("t")) shouldBe Seq((1L, 11L), (2L, 20L))
  }

  test("fail closed on an Iceberg export of a table with deletes") {
    val w = LogWarehouse(newRoot())
    w.replace("t", schema, rows((1, 10), (2, 20)))
    w.exportIceberg("t")
    val exported = w.catalog.head
    w.upsertByKey("t", schema, Seq("id"), keys(1), Nil)
    w.refresh()
    intercept[WvletLangException](w.exportIceberg("t")).statusCode shouldBe
      StatusCode.NOT_IMPLEMENTED
    // A refresh of the following export stays at its version
    w.refreshIcebergExport("t") shouldBe Nil
    val id = tableId(w)
    IcebergExport
      .ofTable(w.catalog.database, IcebergExport.scopeOf(w.catalog), id.toString)
      .map(_.version) shouldBe Seq(exported)
    // The version that an export reads is newer than the one its caller checked, when the deletes
    // commit in between
    intercept[WvletLangException](IcebergExport.write(w.catalog, w.root, id, into = Some("t")))
      .statusCode shouldBe StatusCode.NOT_IMPLEMENTED
  }

  // The rows of table `t` in versions after `from`, from the rows at `from` and the changes
  private def changed(w: LogWarehouse, from: Long, net: Boolean): Seq[(Long, Long)] =
    val counts = scala.collection.mutable.Map.empty[(Long, Long), Int].withDefaultValue(0)
    scanned(w.tableAtVersion("t", from, "o")).foreach(counts(_) += 1)
    w.changesTable("t", from, w.catalog.head, net, Nil, "c")
      .scan(ScanSpec(columns = Some(Seq("id", "v", "_change"))))
      .foreach(b =>
        (0 until b.size).foreach { i =>
          val row = (b.column(0).get(i).asInstanceOf[Long], b.column(1).get(i).asInstanceOf[Long])
          b.column(2).get(i).toString match
            case "insert" | "update_after" =>
              counts(row) += 1
            case _ =>
              counts(row) -= 1
        }
      )
    counts.toSeq.flatMap((r, n) => Seq.fill(n)(r)).sorted

  private def objectRoot(): String =
    val bucket = s"s3://lstore-deletes-${System.nanoTime()}"
    LogDatabases.setStore(bucket, MemoryObjectStore())
    s"${bucket}/db"

  for (storage, root) <- Seq("local" -> (() => newRoot()), "object" -> (() => objectRoot())) do
    test(s"restore a version with delete files on ${storage} storage") {
      val w = upserted(root())
      w.append("t", schema, rows((5, 50)))
      val version = w.catalog.head
      val want    = Seq((1L, 11L), (2L, 20L), (5L, 50L))
      // The restored table has deletes of its own, and the version's delete file is retired
      w.upsertByKey("t", schema, Seq("id"), keys(1, 2, 5), rows((2, 22)))
      w.rewriteFiles("t")
      val before = w.catalog.head
      w.refresh()
      scanned(w.restoreTable("t", Some(version), None)._1) shouldBe want
      scanned(w.tableAtVersion("t", before, "o")) shouldBe Seq((2L, 22L))
      scanned(w.tableAtVersion("t", version, "o")) shouldBe want
      changed(w, before, net = true) shouldBe want
      changed(w, before, net = false) shouldBe want
      changed(w, version, net = true) shouldBe want
      changed(w, version, net = false) shouldBe want
      // A delete after the restore hides the rows it wrote
      w.upsertByKey("t", schema, Seq("id"), keys(1), Nil)
      w.refresh()
      scanned(w.table("t")) shouldBe Seq((2L, 20L), (5L, 50L))
      w.checkNow().issues shouldBe Nil
    }

    test(s"restore a dropped table with delete files on ${storage} storage") {
      val w       = upserted(root())
      val version = w.catalog.head
      w.upsertByKey("t", schema, Seq("id"), keys(2), rows((2, 22)))
      w.drop("t")
      // As of its drop, without writing files
      val files = w.catalog.database.list("data/", limit = Int.MaxValue).size
      scanned(w.restoreTable("t", None, None)._1) shouldBe Seq((1L, 11L), (2L, 22L))
      w.catalog.database.list("data/", limit = Int.MaxValue).size shouldBe files
      w.drop("t")
      // As of an older version
      scanned(w.restoreTable("t", Some(version), None)._1) shouldBe Seq((1L, 11L), (2L, 20L))
      w.catalog.latest.deleteFiles(tableId(w)) shouldBe Nil
      scanned(LogWarehouse(w.root).table("t")) shouldBe Seq((1L, 11L), (2L, 20L))
    }

  end for

  test("restore rewrites only the files whose rows a delete file can hide") {
    val w = LogWarehouse(newRoot())
    w.replace("t", schema, rows((1, 10), (2, 20)))
    w.append("t", schema, rows((100, 1), (101, 2)))
    val kept = w.catalog.latest.files(tableId(w)).last._2.file.path
    w.upsertByKey("t", schema, Seq("id"), keys(1), Nil)
    val version = w.catalog.head
    w.refresh()
    w.replace("t", schema, rows((9, 9)))
    scanned(w.restoreTable("t", Some(version), None)._1) shouldBe
      Seq((2L, 20L), (100L, 1L), (101L, 2L))
    val files = w.catalog.latest.files(tableId(w)).map(_._2.file.path)
    files.size shouldBe 2
    files.contains(kept) shouldBe true
  }

  test("restore a version whose delete files hide every row, and one with older columns") {
    val w = LogWarehouse(newRoot())
    w.replace("t", schema, rows((1, 10)))
    w.upsertByKey("t", schema, Seq("id"), keys(1), Nil)
    val empty = w.catalog.head
    w.upsertByKey("t", schema, Seq("id"), keys(2), rows((2, 20), (3, 30)))
    w.upsertByKey("t", schema, Seq("id"), keys(3), Nil)
    val older = w.catalog.head
    w.refresh()
    w.alter("t", Seq(TableAlteration.RenameColumn("v", "x")), () => Nil, rewriteFiles = false)
    scanned(w.restoreTable("t", Some(empty), None)._1) shouldBe Nil
    val t = w.restoreTable("t", Some(older), None)._1
    t.schema.names shouldBe Seq("id", "v")
    scanned(t) shouldBe Seq((2L, 20L))
  }

  test("diff a table with delete files into the rows they hid and the rows added") {
    val w    = upserted()
    val from = w.catalog.head - 1
    w.fileChanges("t", from, "a", "r", "o") match
      case Right(fc) =>
        scanned(fc.added) shouldBe Seq((1L, 11L))
        scanned(fc.retired) shouldBe Seq((1L, 10L), (3L, 30L))
        scanned(fc.old) shouldBe Seq((1L, 10L), (2L, 20L), (3L, 30L))
        fc.retiredRows > 0 shouldBe true
      case Left(reason) =>
        fail(reason)
  }

  test("conflict with a copy-on-write delete that would write a deleted row back") {
    val w = LogWarehouse(newRoot())
    w.replace("t", schema, rows((1, 10), (5, 50)))
    val base = w.catalog.head
    val t    = tableId(w)
    val file = w.catalog.latest.files(t).head._1
    // A cut after the base deletes key 1, which the delete of key 5 would keep and write again
    w.upsertByKey("t", schema, Seq("id"), keys(1), Nil)
    val tx = w.catalog.begin()
    tx.stage(
      Seq(CatalogOp.RetireFiles(t, Seq(file))),
      Seq(
        CatalogCondition.NoMatchingFileSince(
          t,
          base,
          Seq(ColumnRange(0, LogValue.LongValue(5), LogValue.LongValue(5)))
        )
      )
    )
    tx.commit() match
      case CommitResult.Conflict(reason) =>
        reason shouldContain "delete file"
      case other =>
        fail(s"Expected a conflict: ${other}")
  }

  test("defer a delete file to the next batch after another transaction's adds") {
    val w = LogWarehouse(newRoot())
    w.replace("t", schema, rows((1, 10)))
    val c   = w.catalog
    val t   = tableId(w)
    val add = c.transaction(Seq(CatalogOp.AddFiles(t, 1, Seq(DataFile("data/x.parquet", 0, 1)))))
    val del = c.transaction(
      Seq(CatalogOp.AddDeletes(t, 1, Seq(0), DataFile("data/d.parquet", 0, 1)))
    )
    c.commitAll(Seq(add, del)) match
      case Seq(CommitResult.Committed(a), CommitResult.Committed(d)) =>
        d shouldBe a + 1
      case other =>
        fail(s"Expected two commits: ${other}")
  }

  test("reject a delete file after data files of the same transaction") {
    val w = LogWarehouse(newRoot())
    w.replace("t", schema, rows((1, 10)))
    val c = w.catalog
    val t = tableId(w)
    c.commit(
      Seq(
        CatalogOp.AddFiles(t, 1, Seq(DataFile("data/x.parquet", 0, 1))),
        CatalogOp.AddDeletes(t, 1, Seq(0), DataFile("data/d.parquet", 0, 1))
      )
    ) match
      case CommitResult.Conflict(reason) =>
        reason shouldContain "before its delete file"
      case other =>
        fail(s"Expected a conflict: ${other}")
  }

  test("reject retiring a delete file that still hides rows") {
    val w = upserted()
    val t = tableId(w)
    val d = w.catalog.latest.deleteFiles(t).head._1
    Seq(CatalogOp.RewriteFiles(t, Seq(d), -1), CatalogOp.RetireFiles(t, Seq(d))).foreach { op =>
      w.catalog.commit(Seq(op)) match
        case CommitResult.Conflict(reason) =>
          reason shouldContain "still applies"
        case other =>
          fail(s"Expected a conflict: ${other}")
    }
  }

  test("date a compacted file in a partition set from its rewrite, as an inline one") {
    val root = newRoot()
    val w    = LogWarehouse(root)
    w.replace("t", schema, rows((1, 10)))
    w.upsertByKey("t", schema, Seq("id"), keys(1), rows((1, 11)))
    w.append("t", schema, rows((2, 20)))
    w.refresh()
    val last = w.catalog.head
    // Every write of this one lists its files in a partition set
    val sets = new LogWarehouse(root, w.catalog, maxInlineFileBytes = 1)
    sets.rewriteFiles("t")
    sets.refresh()
    val files = sets.catalog.latest.files(tableId(sets))
    files.size shouldBe 1
    files.head._2.since shouldBe Some(last)
    scanned(sets.table("t")) shouldBe Seq((1L, 11L), (2L, 20L))
  }

  test("hide rows by a key the table widened after the delete file") {
    val narrow = Schema(IndexedSeq(Field("id", PType.Int32), Field("v", PType.Int64)))
    val w      = LogWarehouse(newRoot())
    def ints(rs: (Int, Long)*): Seq[Batch] = Seq(
      Batch(
        Array(Vec.fromValues(PType.Int32, rs.map(_._1)), Vec.fromValues(PType.Int64, rs.map(_._2))),
        rs.size
      )
    )
    w.replace("t", narrow, ints((1, 10), (2, 20)))
    w.upsertByKey(
      "t",
      narrow,
      Seq("id"),
      Seq(Batch(Array(Vec.fromValues(PType.Int32, Seq(1))), 1)),
      Nil
    )
    w.refresh()
    w.alter("t", Seq(TableAlteration.WidenColumn("id", PType.Int64)), () => Nil, false)
    w.refresh()
    scanned(w.table("t")) shouldBe Seq((2L, 20L))
  }

  test("hide rows by a key of several columns that holds NaN") {
    val s = Schema(IndexedSeq(Field("x", PType.Float64), Field("id", PType.Int64)))
    val w = LogWarehouse(newRoot())
    def points(rs: (Double, Long)*): Seq[Batch] = Seq(
      Batch(
        Array(
          Vec.fromValues(PType.Float64, rs.map(_._1)),
          Vec.fromValues(PType.Int64, rs.map(_._2))
        ),
        rs.size
      )
    )
    w.replace("t", s, points((Double.NaN, 1), (Double.NaN, 2), (1.5, 1)))
    w.upsertByKey("t", s, Seq("x", "id"), points((Double.NaN, 1)), Nil)
    w.refresh()
    w.table("t")
      .scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(b.row(_).mkString(",")))
      .toSet shouldBe Set("NaN,2", "1.5,1")
  }

  test("hide a row of -0.0 by the key 0.0") {
    val s                 = Schema(IndexedSeq(Field("x", PType.Float64)))
    val w                 = LogWarehouse(newRoot())
    def values(v: Double) = Seq(Batch(Array(Vec.fromValues(PType.Float64, Seq(v))), 1))
    w.replace("t", s, values(-0.0))
    w.upsertByKey("t", s, Seq("x"), values(0.0), Nil)
    w.refresh()
    w.table("t").scan(ScanSpec()).map(_.size).sum shouldBe 0
  }

  test("compact chosen files from an older version, which later delete files still hide") {
    val w = LogWarehouse(newRoot())
    w.replace("t", schema, rows((1, 10), (2, 20)))
    w.upsertByKey("t", schema, Seq("id"), keys(2), rows((2, 21)))
    w.refresh()
    val base  = w.catalog.head
    val t     = tableId(w)
    val first = w.catalog.latest.files(t).map(_._1).take(1)
    // A cut after the base deletes key 1 of the file the compaction reads
    w.upsertByKey("t", schema, Seq("id"), keys(1), Nil)
    w.rewriteFilesAt("t", base, first, Nil).isDefined shouldBe true
    w.refresh()
    scanned(w.table("t")) shouldBe Seq((2L, 21L))
    // The file is gone now, and the delete file of key 1 still hides a row
    intercept[WvletLangException](w.rewriteFilesAt("t", base, first, Nil)).statusCode shouldBe
      StatusCode.COMMIT_CONFLICT
    val d = w.catalog.latest.deleteFiles(t).map(_._1)
    intercept[WvletLangException](w.rewriteFilesAt("t", w.catalog.head, Nil, d)).statusCode shouldBe
      StatusCode.COMMIT_CONFLICT
  }

  test("refuse to compact files from a version whose columns changed since") {
    val w = LogWarehouse(newRoot())
    w.replace("t", schema, rows((1, 10), (2, 20)))
    w.refresh()
    val base  = w.catalog.head
    val t     = tableId(w)
    val files = w.catalog.latest.files(t).map(_._1)
    // The column v is dropped, and another one gets its name
    val id = w
      .catalog
      .latest
      .schema(t)
      .map((i, c) => SchemaColumn(Some(i), c.name, c.dataType))
      .take(1)
    Seq(id, id :+ SchemaColumn(None, "v", "long")).foreach { columns =>
      val version = w.catalog.latest.table(t).get.schemaVersion
      w.catalog.commit(Seq(CatalogOp.SetSchema(t, version, columns)))
    }
    intercept[WvletLangException](w.rewriteFilesAt("t", base, files, Nil)).statusCode shouldBe
      StatusCode.COMMIT_CONFLICT
  }

  test("retire every delete file with coverage 0, even one whose keys miss a file") {
    val w = LogWarehouse(newRoot())
    w.replace("t", schema, rows((1, 10)))
    w.append("t", schema, rows((100, 1000)))
    w.upsertByKey("t", schema, Seq("id"), keys(1), Nil)
    w.refresh()
    w.rewriteFiles("t", RewriteOptions().withDeleteCoverage(0.0))
    w.refresh()
    w.catalog.latest.deleteFiles(tableId(w)) shouldBe Nil
    scanned(w.table("t")) shouldBe Seq((100L, 1000L))
  }

  // Three files of 300,000, 10, and 10 rows, and the ids 7, 150000, and 400001 upserted
  private def largeAndSmall(): LogWarehouse =
    val w                              = LogWarehouse(newRoot())
    def range(from: Long, until: Long) = rows((from until until).map(i => (i, i * 10))*)
    w.replace("t", schema, range(0, 300000))
    w.append("t", schema, range(400000, 400010))
    w.append("t", schema, range(500000, 500010))
    w.upsertByKey("t", schema, Seq("id"), keys(7, 150000, 400001), rows((7, 1), (150000, 2)))
    w.refresh()
    w

  // Table `t` of `w` with its data files copied in row groups of a few thousand rows
  private def deleted(w: LogWarehouse): DeletedLogTable =
    val t     = w.table("t").asInstanceOf[DeletedLogTable]
    val cols  = w.catalog.latest.schema(tableId(w)).map((i, c) => LogColumn(i, c.name, c.dataType))
    val parts = t
      .parts
      .map { p =>
        val (file, older) = p.file
        val path          = s"${file.path.stripSuffix(".parquet")}-${System.nanoTime()}.parquet"
        val source        = ParquetSource("f", file.path)
        val f             = source.openForScan(ScanSpec())
        val out           = Parquet.newBatchWriter(
          path,
          f.schema,
          ParquetWriteOptions.default.withRowGroupSize(32 * 1024)
        )
        try
          source
            .scan(ScanSpec())
            .foreach { b =>
              (0 until b.size by 5000).foreach(i =>
                out.write(
                  DataFileWriter.columnBatchOf(f.schema, source.schema, b.slice(i, i + 5000))
                )
              )
            }
        finally
          f.close()
          out.close()
        val copy = file.copy(path = path, bytes = java.io.File(path).length(), checksum = None)
        DeletedLogPart(LogTableFiles.part("t", t.path, copy, older, cols), p.applied)
      }
    DeletedLogTable("t", t.path, t.schema, Nil, t.properties, parts, cols)

  end deleted

  // For the tests that only read it
  private lazy val readOnly: DeletedLogTable = deleted(largeAndSmall())

  private def viaSplits(t: TableSource, spec: ScanSpec): (Seq[(Long, Long)], ScanSplits) =
    val s = t.scanSplits(spec).get
    try (pairs(s.parts.iterator.flatMap(_())), s)
    finally s.close()

  test("split a table with delete files by row group, hiding the same rows") {
    val t          = readOnly
    val (found, s) = viaSplits(t, ScanSpec())
    found shouldBe scanned(t)
    found.size shouldBe 300019
    found.filter(_._2 < 10).toMap shouldBe Map(0L -> 0L, 7L -> 1L, 150000L -> 2L)
    found.exists(_._1 == 400001L) shouldBe false
    // The large file has several row groups, whose counts include the hidden rows
    (s.parts.size > 4) shouldBe true
    s.rows.sum shouldBe 300022L
    s.exactRows shouldBe false
    t.estimatedRows shouldBe Some(300022L)
    t.exactRange("id") shouldBe None
    // The values alone, without the key that hides rows, and the row counts alone
    val v = t.scanSplits(ScanSpec(columns = Some(Seq("v")))).get
    val b = v.parts.flatMap(_().toSeq)
    v.close()
    b.forall(_.numColumns == 1) shouldBe true
    b.map(_.size).sum shouldBe 300019
    val c = t.scanSplits(ScanSpec(columns = Some(Nil))).get
    c.parts.flatMap(_().toSeq).map(_.size).sum shouldBe 300019
    c.close()
  }

  test("skip files and row groups of a table with delete files by a filter") {
    val t      = readOnly
    val filter = ParquetFilter.col("id") >= 400000L
    val kept   = t.pruned(filter).asInstanceOf[DeletedLogTable]
    kept.parts.size shouldBe 2
    kept.explainDetail(0).get shouldContain "2 of 4"
    (t.pruned(filter) eq kept) shouldBe true
    (kept.pruned(filter) eq kept) shouldBe true
    (kept.key == t.key) shouldBe false
    t.pruned(ParquetFilter.col("id") >= 900000L).isInstanceOf[EmptyLogTable] shouldBe true
    // A row filter runs before rows are hidden: neither the old rows nor the deleted one show
    val exact = ParquetFilter.col("id").isIn(Set(7L, 150000L, 400001L, 400002L))
    val spec  = ScanSpec(filter = Some(exact), rowFilter = Some(exact))
    t.supportsRowFilter shouldBe true
    val (found, s) = viaSplits(t, spec)
    found shouldBe Seq((7L, 1L), (150000L, 2L), (400002L, 4000020L))
    (s.parts.size < viaSplits(t, ScanSpec())._2.parts.size) shouldBe true
    scannedWith(t, spec) shouldBe found
  }

  private def scannedWith(t: TableSource, spec: ScanSpec): Seq[(Long, Long)] = pairs(t.scan(spec))

  test("read whole files without statistics with lstore_delete_file_scans off") {
    val t = readOnly.planned(fileScans = false, catalogStats = true, mergedKeys = true)
    t.estimatedRows shouldBe None
    t.supportsFilter shouldBe false
    t.supportsRowFilter shouldBe false
    val (found, s) = viaSplits(t, ScanSpec())
    s.parts.size shouldBe 4
    found shouldBe scanned(readOnly)
  }

  test("merge the keys of delete files once enough rows were looked up") {
    val sets                         = Seq.tabulate(3)(i => DeleteKeySet.of(keys(i, i + 10)))
    val room                         = MergingKeySet.Room(max = 1)
    def look(s: MergingKeySet): Unit =
      val b   = keys((0L until 5L).toSeq*).head
      val out = Array.fill(b.size)(false)
      s.mark(b.columns, out)
      out.toSeq shouldBe Seq(true, true, true, false, false)
    val s = MergingKeySet(sets, room)
    // 6 keys take 12 rows of two more lookups each
    look(s)
    look(s)
    s.isMerged shouldBe false
    look(s)
    s.isMerged shouldBe true
    look(s)
    // Another set takes the room once it is used more
    val t = MergingKeySet(sets, room)
    (0 until 20).foreach(_ => look(t))
    (t.isMerged, s.isMerged) shouldBe (true, false)
    look(s)
  }

  test("give back the place of delete files whose keys don't merge") {
    val room                             = MergingKeySet.Room(max = 1)
    def look(s: MergingKeySet, b: Batch) =
      s.mark(b.columns, Array.fill(b.size)(false))
      s.isMerged
    val names = Batch(Array(Vec.fromValues(PType.Str, (0 until 1000).map(i => s"k${i}"))), 1000)
    val texts = MergingKeySet(Seq.fill(3)(DeleteKeySet.of(Seq(names))), room)
    (0 until 10).exists(_ => look(texts, names)) shouldBe false
    val ids = MergingKeySet(Seq.tabulate(3)(i => DeleteKeySet.of(keys(i, i + 10))), room)
    look(ids, keys((0L until 20L).toSeq*).head) shouldBe true
  }

  test("hide the same rows with the keys of several delete files merged") {
    val w = largeAndSmall()
    // Keys upserted again, deleted for good, and outside the range of the other files' keys
    w.upsertByKey("t", schema, Seq("id"), keys(7, 8, 500001), rows((7, 100)))
    w.upsertByKey("t", schema, Seq("id"), keys(8, 9, -5), rows((8, 200), (-5, 300)))
    w.refresh()
    val t      = deleted(w)
    val merged = viaSplits(t, ScanSpec())._1
    merged shouldBe scanned(t)
    merged shouldBe
      viaSplits(t.planned(fileScans = true, catalogStats = true, mergedKeys = false), ScanSpec())._1
    merged.size shouldBe 300018
    merged.filter((id, v) => id < 10 && v != id * 10) shouldBe
      Seq((-5L, 300L), (7L, 100L), (8L, 200L))
    merged.exists(_._1 == 9L) shouldBe false
  }

  test("read no key columns once the hidden rows of a file are known") {
    val w = largeAndSmall()
    // Upserted again, and a delete file that hides no row of the large file
    w.upsertByKey("t", schema, Seq("id"), keys(7, 8, 299999), rows((7, 100)))
    w.refresh()
    val t   = deleted(w)
    def off = t.planned(true, true, true, hiddenRows = false)
    def rowsOf(t: DeletedLogTable, spec: ScanSpec): (Seq[Any], Long) =
      val s = t.scanSplits(spec).get
      try (
        s.parts
          .flatMap(_())
          .flatMap(b => (0 until b.size).map(i => (0 until b.numColumns).map(b.column(_).get(i)))),
        s.bytes.sum
      )
      finally s.close()
    val specs = Seq(
      ScanSpec(columns = Some(Seq("v"))),
      ScanSpec(columns = Some(Nil)),
      ScanSpec(),
      ScanSpec(columns = Some(Seq("v")), filter = Some(ParquetFilter.col("id") >= 100000L))
    )
    val expected = specs.map(rowsOf(off, _))
    val cache    = t.parts.flatMap(_.hiddenRowCache).head
    cache.bytes shouldBe 0L
    // A filtered scan finds those of some row groups, so the next one reads the keys again
    rowsOf(t, specs.last) shouldBe expected.last
    (cache.bytes > 0L) shouldBe true
    rowsOf(t, specs.head)._1 shouldBe expected.head._1
    specs
      .zip(expected)
      .foreach { case (spec, (rows, bytes)) =>
        val (found, read) = rowsOf(t, spec)
        found shouldBe rows
        // Without the keys, unless the query reads them
        (read < bytes) shouldBe spec.columns.isDefined
      }
    // A row filter leaves rows out before their positions count
    val exact = ParquetFilter.col("id").isIn(Set(7L, 150000L, 299999L))
    val spec  = ScanSpec(filter = Some(exact), rowFilter = Some(exact))
    viaSplits(t, spec)._1 shouldBe Seq((7L, 100L), (150000L, 2L))
    // Another delete file hides more rows of the same data files
    def live = w.table("t").asInstanceOf[DeletedLogTable]
    val all  = (1 to 2).map(_ => rowsOf(live, ScanSpec())._1.size)
    all shouldBe Seq.fill(2)(expected(2)._1.size)
    w.upsertByKey("t", schema, Seq("id"), keys(150001), rows())
    w.refresh()
    (1 to 2).foreach(_ => rowsOf(live, ScanSpec())._1.size shouldBe all.head - 1)
  }

  test("remember the hidden rows of the files read last, up to a size") {
    def hidden(n: Int, at: Int*): HiddenRows = HiddenRows.of(Array.tabulate(n)(!at.contains(_)))
    def ids(n: Int)                          = keys((0L until n.toLong)*).head
    hidden(130, 0, 64, 129).visible(ids(130)).size shouldBe 127
    val all = ids(3)
    (hidden(3).visible(all) eq all) shouldBe true
    hidden(3, 0, 1, 2).visible(all).size shouldBe 0
    intercept[Exception](hidden(3).visible(ids(4)))
    // Each file takes 131 bytes for its key, and 144 for its row group
    val cache             = HiddenRowCache(maxBytes = 600)
    def key(i: Int)       = HiddenRowCache.Key(s"f${i}", "d")
    def put(i: Int): Unit = cache.put(key(i), 0, hidden(640, 1))
    put(1)
    put(2)
    cache.get(key(1), Seq(0)).isDefined shouldBe true
    cache.get(key(1), Seq(0, 1)) shouldBe None
    put(3)
    (1 to 3).map(i => cache.contains(key(i))) shouldBe Seq(true, false, true)
    cache.bytes shouldBe 550L
    put(3)
    cache.bytes shouldBe 550L
  }

  test("scan an altered table with delete files by row group") {
    val w = largeAndSmall()
    w.alter("t", Seq(TableAlteration.AddColumn(Field("w", PType.Str))), () => Nil, false)
    w.refresh()
    val t = deleted(w)
    t.supportsRowFilter shouldBe false
    val filter     = ParquetFilter.col("id") < 100L
    val (found, s) = viaSplits(t, ScanSpec())
    (s.parts.size > 4) shouldBe true
    found.size shouldBe 300019
    val (few, fewer) = viaSplits(t, ScanSpec(filter = Some(filter)))
    (fewer.parts.size < s.parts.size) shouldBe true
    few.filter(_._1 < 100L) shouldBe found.filter(_._1 < 100L)
  }

  test("answer queries of a table with delete files alike with each optimization off") {
    val t       = readOnly
    val queries = Seq(
      "select count(*) as c, min(id) as lo, max(id) as hi, sum(v) as s from t",
      "select count(*) as c from t",
      "select count(*) as c, max(id) as hi from t where id between 400000 and 400001",
      "select v from t where id = 150000",
      "select count(*) as c from t a join t b on a.id = b.id where b.v < 100",
      "select count(*) as c from t tablesample reservoir (100 rows)"
    )
    def answers(off: String): Seq[Any] =
      val e = WvletEngine(optimizer = OptimizerOptions.parse(off))
      e.catalog.register(t)
      queries.map { q =>
        val unit = CompilationUnit.fromSqlString(q)
        val r    = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
          .compileSingleUnit(unit)
        r.hasFailures shouldBe false
        val query = unit.resolvedPlan.asInstanceOf[PackageDef].statements.head.asInstanceOf[Query]
        e.execute(query)(using r.context).batches.flatMap(b => (0 until b.size).map(b.row(_).toSeq))
      }
    // Each id times 10, except the upserted ones
    val kept = ((0L until 300000L) ++ (400000L until 400010L) ++ (500000L until 500010L)).filterNot(
      Set(7L, 150000L, 400001L)
    )
    val sum      = kept.map(_ * 10).sum + 1 + 2
    val expected = Seq(
      Seq(Seq(300019L, 0L, 500009L, sum)),
      Seq(Seq(300019L)),
      Seq(Seq(1L, 400000L)),
      Seq(Seq(2L)),
      Seq(Seq(11L)),
      Seq(Seq(100L))
    )
    Seq(
      "",
      "lstore_delete_file_scans",
      "lstore_merged_delete_keys",
      "lstore_hidden_rows",
      "log_catalog_pruning",
      "scan_row_filters"
    ).foreach { off =>
      (off, answers(off)) shouldBe (off, expected)
    }
  }

  test("find packed keys as boxed ones") {
    val rnd                                          = scala.util.Random(7)
    def column(t: PType, n: Int, of: () => Any): Vec = Vec.fromValues(
      t,
      Seq.fill(n)(
        if rnd.nextInt(10) == 0 then
          null
        else
          of()
      )
    )
    val narrow = () => (rnd.nextInt(40) - 20).toLong
    val wide   = () => rnd.nextInt(200).toLong * 1000003L * 1000003L
    val any    =
      () =>
        rnd.nextInt(6) match
          case 0 =>
            Long.MaxValue
          case 1 =>
            Long.MinValue + 1
          case _ =>
            rnd.nextInt(20).toLong << 58
    val int                                                     = () => rnd.nextInt(30) - 15
    val shapes: Seq[(Seq[(PType, () => Any)], Option[Boolean])] = Seq(
      (Seq(PType.Int64 -> narrow), Some(true)),
      (Seq(PType.Int64 -> wide), Some(false)),
      (Seq(PType.Int64 -> any), Some(false)),
      (Seq(PType.Int64 -> narrow, PType.Int32 -> int), Some(true)),
      (Seq(PType.Int64 -> wide, PType.Int32 -> int), Some(false)),
      (Seq(PType.Int64 -> any, PType.Int32 -> int), None),
      (Seq(PType.Str -> (() => s"k${rnd.nextInt(50)}")), None)
    )
    shapes.foreach { (columns, bitmap) =>
      def batch(n: Int)   = Batch(columns.map((t, of) => column(t, n, of)).toArray, n)
      val stored          = Seq(batch(60), batch(40))
      val (packed, boxed) = (PackedKeys.of(stored), BoxedKeys.of(stored))
      packed.map(_.isBitmap) shouldBe bitmap
      val probe = batch(2000)
      val out   = Array.fill(probe.size)(false)
      boxed.mark(probe.columns, out)
      (out.contains(true) && out.contains(false)) shouldBe true
      packed.foreach { p =>
        p.size shouldBe boxed.size
        val found = Array.fill(probe.size)(false)
        p.mark(probe.columns, found)
        found.toSeq shouldBe out.toSeq
      }
      // Merged sets hold the keys of each
      val sets   = Seq.fill(3)(DeleteKeySet.of(Seq(batch(50))))
      val inEach = Array.fill(probe.size)(false)
      sets.foreach(_.mark(probe.columns, inEach))
      val all = DeleteKeySet.merged(sets)
      if bitmap.isDefined then
        all.isDefined shouldBe true
      all.foreach { m =>
        val found = Array.fill(probe.size)(false)
        m.mark(probe.columns, found)
        found.toSeq shouldBe inEach.toSeq
      }
    }
    // Decimals too wide for a Long in some batches stay boxed
    def decimals(p: Int, xs: BigDecimal*): Batch = Batch(
      Array(Vec.fromValues(PType.Decimal(p, 0), xs.map(_.bigDecimal))),
      xs.size
    )
    PackedKeys.of(Seq(decimals(18, 5))).isDefined shouldBe true
    PackedKeys.of(Seq(decimals(38, 5))) shouldBe None
    val out = Array.fill(3)(false)
    DeleteKeySet
      .of(Seq(decimals(38, 5)))
      .mark(decimals(38, 5, 6, BigDecimal(10).pow(25)).columns, out)
    out.toSeq shouldBe Seq(true, false, false)
    // Long.MinValue marks empty slots, and a set of nulls has no key
    PackedKeys.of(keys(Long.MinValue, Long.MaxValue)) shouldBe None
    PackedKeys.of(Seq(Batch(Array(Vec.fromValues(PType.Int64, Seq(null))), 1))) shouldBe None
  }

end LogDeleteFilesTest
