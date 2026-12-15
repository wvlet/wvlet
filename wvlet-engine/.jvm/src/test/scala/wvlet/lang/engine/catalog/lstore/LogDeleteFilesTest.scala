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
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableAlteration
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogValue
import wvlet.uni.test.UniTest

/**
  * Equality delete files of L-Store tables (reader feature `delete_files`): a keyed upsert writes a
  * delete file and a data file without reading the table, scans and keyed writes see the rows the
  * delete files leave, and a compaction applies and retires them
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
    w.catalog.protocol.readerFeatures shouldContain "delete_files"
    w.catalog.latest.deleteFiles(tableId(w)).size shouldBe 1
    // A later upsert of a key hides the earlier upsert's row
    w.upsertByKey("t", schema, Seq("id"), keys(1), rows((1, 12), (4, 40)))
    w.refresh()
    scanned(w.table("t")) shouldBe Seq((1L, 12L), (2L, 20L), (4L, 40L))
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

  test("keep delete files in a full root and in a reopened warehouse") {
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

  test("fail closed on an Iceberg export and a restore of a table with deletes") {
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
    val withDeletes = w.catalog.head
    w.rewriteFiles("t")
    w.refresh()
    intercept[WvletLangException](w.restoreTable("t", Some(withDeletes), Some("u")))
      .statusCode shouldBe StatusCode.NOT_IMPLEMENTED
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

end LogDeleteFilesTest
