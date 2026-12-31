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
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableAlteration
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogValue
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.test.UniTest

/**
  * Data compaction of L-Store tables (`LogWarehouse.rewriteFiles`): small files merge into sorted
  * ones by a commit that changes no read, conflicts with a delete only on shared files, and runs
  * after writes with `log_file_rewrite`
  */
class LogFileRewriteTest extends UniTest:
  private def newWarehouse(): LogWarehouse = LogWarehouse(
    s"target/engine-lstore-rewrite/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
  )

  private val schema = Schema(IndexedSeq(Field("id", PType.Int64)))

  private def rows(ids: Long*): Seq[Batch] = Seq(
    Batch(Array(Vec.fromValues(PType.Int64, ids)), ids.size)
  )

  // The ids in the order the scan returns them
  private def scanned(t: TableSource): Seq[Long] =
    t.scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(b.column(0).get(_).asInstanceOf[Long]))
      .toSeq

  private def ids(t: TableSource): Seq[Long] = scanned(t).sorted

  private def liveFiles(w: LogWarehouse, name: String = "t"): Int =
    val v = w.catalog.latest
    v.files(v.tableId(name).get).size

  // One file per append
  private def appended(w: LogWarehouse, values: Long*): LogWarehouse =
    w.replace("t", schema, rows(values.head))
    values.tail.foreach(v => w.append("t", schema, rows(v)))
    w.refresh()
    w

  test("merge small files into one sorted file with the same rows at every version") {
    val w      = appended(newWarehouse(), 5, 1, 3, 4, 2)
    val before = w.catalog.head
    val r      = w.rewriteFiles("t", RewriteOptions().withSortBy(Seq("id")))
    (r.filesBefore, r.filesAfter, r.filesMerged) shouldBe (5, 1, 5)
    r.version shouldBe Some(before + 1)
    r.bytesAfter > 0 shouldBe true
    w.refresh()
    scanned(w.table("t")) shouldBe Seq(1L, 2L, 3L, 4L, 5L)
    // Every version before the rewrite reads its own files
    (1L to before).foreach { v =>
      ids(w.tableAtVersion("t", v, "t")) shouldBe Seq(5L, 1L, 3L, 4L, 2L).take(v.toInt).sorted
    }
    val versions = w.versionsTable("t", "v")
    val changes  =
      versions
        .scan(ScanSpec())
        .flatMap { b =>
          val c = versions.schema.names.indexOf("change")
          (0 until b.size).map(b.column(c).get(_).toString)
        }
        .toSeq
    changes shouldContain "rewrite"
  }

  test("keep the sort key as a table property for later rewrites") {
    val w = appended(newWarehouse(), 9, 7)
    w.rewriteFiles("t", RewriteOptions().withSortBy(Seq("id")))
    w.append("t", schema, rows(8))
    w.append("t", schema, rows(1))
    w.refresh()
    w.table("t").properties.get(RewriteOptions.SortByProperty) shouldBe Some("id")
    w.rewriteFiles("t").filesAfter shouldBe 1
    w.refresh()
    scanned(w.table("t")) shouldBe Seq(1L, 7L, 8L, 9L)
  }

  test("skip a stored sort column renamed since, sorting by the others") {
    val w                      = newWarehouse()
    def columns(first: String) = Schema(
      IndexedSeq(Field(first, PType.Int64), Field("id", PType.Int64))
    )
    def pairs(rs: (Long, Long)*): Seq[Batch] = Seq(
      Batch(
        Array(Vec.fromValues(PType.Int64, rs.map(_._1)), Vec.fromValues(PType.Int64, rs.map(_._2))),
        rs.size
      )
    )
    w.replace("t", columns("a"), pairs(1L -> 30L))
    w.append("t", columns("a"), pairs(2L -> 10L))
    w.refresh()
    w.rewriteFiles("t", RewriteOptions().withSortBy(Seq("a", "id")))
    w.alter("t", Seq(TableAlteration.RenameColumn("a", "b")), () => Nil, rewriteFiles = false)
    w.append("t", columns("b"), pairs(3L -> 20L, 0L -> 5L))
    w.refresh()
    w.rewriteFiles("t").filesMerged shouldBe 2
    w.refresh()
    w.table("t")
      .scan(ScanSpec(columns = Some(Seq("id"))))
      .flatMap(b => (0 until b.size).map(b.column(0).get(_)))
      .toSeq shouldBe Seq(5L, 10L, 20L, 30L)
  }

  test("reject a RewriteFiles that retires no file") {
    val w  = appended(newWarehouse(), 1)
    val t  = w.catalog.latest.tableId("t").get
    val tx = w.catalog.begin()
    intercept[WvletLangException] {
      tx.stage(
        Seq(
          CatalogOp.AddFiles(t, 1, Seq(DataFile("data/x.parquet", 1, 1))),
          CatalogOp.RewriteFiles(t, Nil, 0)
        )
      )
    }.getMessage shouldContain "a rewrite retires at least one file"
  }

  test("merge nothing when there are fewer than two small files") {
    val w = appended(newWarehouse(), 1)
    val r = w.rewriteFiles("t")
    (r.version, r.filesMerged, r.filesAfter) shouldBe (None, 0, 1)
    intercept[WvletLangException](w.rewriteFiles("t", RewriteOptions().withSortBy(Seq("x"))))
      .statusCode shouldBe StatusCode.COLUMN_NOT_FOUND
  }

  test("let a delete of another file commit after a rewrite whose file's statistics overlap it") {
    // A large file holds 2; the small files 1 and 5 merge into one whose range [1, 5] holds 2
    val w = newWarehouse()
    w.replace("t", schema, rows((1L to 20000L)*))
    w.append("t", schema, rows(1))
    w.append("t", schema, rows(5))
    w.refresh()
    val second     = LogWarehouse(w.root)
    val filter     = Some(ParquetFilter.col("id") === 2L)
    val (parts, _) = second.parts("t", schema, filter)
    parts.size shouldBe 1
    val large = w.catalog.latest.files(w.catalog.latest.tableId("t").get).map(_._2.file.bytes).max
    w.rewriteFiles("t", RewriteOptions().withSmallBytes(large)).filesMerged shouldBe 2
    second.replaceFiles(
      "t",
      schema,
      parts.map(_.filePath),
      rows((1L to 20000L).filter(_ != 2)*),
      filter
    )
    w.refresh()
    ids(w.table("t")) shouldBe ((1L to 20000L).filter(_ != 2) ++ Seq(1L, 5L)).sorted
  }

  test("keep a rewrite's dates in a root, so a delete from before it commits the same") {
    val w = newWarehouse()
    w.replace("t", schema, rows((1L to 20000L)*))
    w.append("t", schema, rows(1))
    w.append("t", schema, rows(5))
    w.refresh()
    val base  = w.catalog.head
    val large = w.catalog.latest.files(w.catalog.latest.tableId("t").get).map(_._2.file.bytes).max
    w.rewriteFiles("t", RewriteOptions().withSmallBytes(large))
    w.compactNow()
    // Another process opens the database from the root instead of replaying the rewrite
    val other = LogWarehouse(w.root)
    other.catalog.root shouldBe w.catalog.root
    val view                    = other.catalog.latest
    val t                       = view.tableId("t").get
    def dates(v: CatalogReader) = v.files(v.tableId("t").get).map((f, p) => f -> p.since).toMap
    dates(view) shouldBe dates(w.catalog.latest)
    dates(view).values.flatten shouldBe Seq(base)
    val (bigFile, _) = view.files(t).maxBy(_._2.file.bytes)
    val tx           = other.catalog.begin()
    tx.stage(
      Seq(CatalogOp.RetireFiles(t, Seq(bigFile))),
      Seq(
        CatalogCondition.NoMatchingFileSince(
          t,
          base,
          Seq(ColumnRange(0, LogValue.LongValue(2), LogValue.LongValue(2)))
        )
      )
    )
    tx.commit() shouldMatch { case CommitResult.Committed(_) =>
    }
  }

  test("fail a delete whose file a rewrite merged") {
    val w          = appended(newWarehouse(), 2, 5)
    val second     = LogWarehouse(w.root)
    val filter     = Some(ParquetFilter.col("id") === 2L)
    val (parts, _) = second.parts("t", schema, filter)
    w.rewriteFiles("t").filesMerged shouldBe 2
    val e = intercept[WvletLangException] {
      second.replaceFiles("t", schema, parts.map(_.filePath), Nil, filter)
    }
    e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
    w.refresh()
    ids(w.table("t")) shouldBe Seq(2L, 5L)
  }

  test("let an append commit after a rewrite read the table") {
    val w      = appended(newWarehouse(), 1, 2, 3)
    val second = LogWarehouse(w.root)
    w.rewriteFiles("t")
    // The second warehouse still pins the version before the rewrite
    second.append("t", schema, rows(4))
    w.refresh()
    ids(w.table("t")) shouldBe Seq(1L, 2L, 3L, 4L)
    liveFiles(w) shouldBe 2
  }

  test("rewrite a clone's inherited and own files, leaving its parent as it was") {
    val w = appended(newWarehouse(), 1, 2)
    w.cloneTable("c", "t", None)
    w.append("c", schema, rows(3))
    w.refresh()
    w.rewriteFiles("c").filesMerged shouldBe 3
    w.refresh()
    ids(w.table("c")) shouldBe Seq(1L, 2L, 3L)
    liveFiles(w, "c") shouldBe 1
    ids(w.table("t")) shouldBe Seq(1L, 2L)
    liveFiles(w, "t") shouldBe 2
  }

  test("rewrite on a branch without changing main") {
    val w = appended(newWarehouse(), 1, 2)
    w.catalog.createBranch("b")
    w.useBranch("b")
    w.append("t", schema, rows(3))
    w.refresh()
    w.rewriteFiles("t").filesMerged shouldBe 3
    w.refresh()
    ids(w.table("t")) shouldBe Seq(1L, 2L, 3L)
    liveFiles(w) shouldBe 1
    w.useBranch("main")
    ids(w.table("t")) shouldBe Seq(1L, 2L)
    liveFiles(w) shouldBe 2
  }

  test("write merged files at the current schema, so the table reads without column maps") {
    val w = appended(newWarehouse(), 1, 2)
    w.alter(
      "t",
      Seq(TableAlteration.AddColumn(Field("x", PType.Int64))),
      () => Nil,
      rewriteFiles = false
    )
    w.refresh()
    w.table("t").asInstanceOf[LogTable].mapsColumns shouldBe true
    w.rewriteFiles("t")
    w.refresh()
    w.table("t").asInstanceOf[LogTable].mapsColumns shouldBe false
    ids(w.table("t")) shouldBe Seq(1L, 2L)
  }

  // A write through the engine, which changes only the table's properties
  private def write(engine: WvletEngine, w: LogWarehouse): Unit =
    engine.catalog.register(w.table("t"))
    TableWriter(engine, Some(w)).alterTable("t", Seq(AlterOp.SetDefault("id", 0L, PType.Int64)))
    w.refresh()

  private val many = (1L to (RewriteOptions.DefaultTriggerFiles + 1).toLong)

  test("rewrite a table after a write once it has more small files than the trigger") {
    val w = appended(newWarehouse(), many*)
    write(WvletEngine(), w)
    liveFiles(w) shouldBe 1
    ids(w.table("t")) shouldBe many
  }

  test("never rewrite after a write with log_file_rewrite off") {
    val w   = appended(newWarehouse(), many*)
    val off = WvletEngine().withOptimizer(
      OptimizerOptions().withDisabled(Optimization.LogFileRewrite)
    )
    write(off, w)
    liveFiles(w) shouldBe many.size
  }

end LogFileRewriteTest
