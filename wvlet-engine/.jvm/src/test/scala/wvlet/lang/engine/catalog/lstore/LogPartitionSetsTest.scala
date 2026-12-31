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
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LocalLogStorage
import wvlet.lang.lstore.LogValue.LongValue
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.*

/**
  * Writes whose inline rows would exceed `maxInlineFileBytes` list their data files in a partition
  * set with one `AttachPartitionSet` pointer; reads, pruning, rewrites, and clones see the same
  * files as inline rows
  */
class LogPartitionSetsTest extends UniTest:
  private def newRoot(): String =
    s"target/engine-lstore-partition-sets/${System.nanoTime()}-${scala
        .util
        .Random
        .nextInt(1000000)}"

  // Threshold 0: every write with a file uses a partition set
  private def warehouse(root: String = newRoot(), threshold: Int = 0): LogWarehouse =
    new LogWarehouse(root, LogWarehouse.openOrCreate(root), maxInlineFileBytes = threshold)

  private val schema = Schema(IndexedSeq(Field("id", PType.Int64), Field("name", PType.Str)))

  private def rows(ids: Long*): Seq[Batch] = Seq(
    Batch(
      Array(Vec.fromValues(PType.Int64, ids), Vec.fromValues(PType.Str, ids.map(i => s"n${i}"))),
      ids.size
    )
  )

  private def threeFiles(w: LogWarehouse): LogWarehouse =
    w.replace("t", schema, rows(1, 2))
    w.append("t", schema, rows(5, 6))
    w.append("t", schema, rows(10, 11))
    w.refresh()
    w

  private def ids(t: TableSource): Seq[Long] =
    t.scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(b.column(0).get(_).asInstanceOf[Long]))
      .toSeq
      .sorted

  private def relation(w: LogWarehouse, name: String): Seq[Seq[Any]] =
    w.systemTable(name, w.catalog.head, "s")
      .get
      .scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(b.row(_).toSeq))
      .toSeq

  // A file as the catalog lists it, without its path
  private def filesOf(w: LogWarehouse): Seq[(Long, Long, Seq[ColumnStats], Int)] =
    val v = w.catalog.latest
    v.files(v.tableId("t").get)
      .map((_, p) => (p.file.rows, p.file.bytes, p.file.stats, p.schemaVersion))

  test("should use a partition set by the log bytes the inline rows would take") {
    val w      = warehouse(threshold = 300)
    val narrow = Schema(IndexedSeq(Field("id", PType.Int64)))
    val wide   = Schema((0 until 100).map(i => Field(s"c${i}", PType.Int64)).toIndexedSeq)
    w.replace("n", narrow, Seq(Batch(Array(Vec.fromValues(PType.Int64, Seq(1L))), 1)))
    w.replace(
      "w",
      wide,
      Seq(Batch((0 until 100).map(i => Vec.fromValues(PType.Int64, Seq(i.toLong))).toArray, 1))
    )
    w.refresh()
    w.catalog.latest.commits.map(_._2.kind).toSeq shouldBe
      Seq("create_table,add_files", "create_table,attach_partition_set")
    w.table("w").scan(ScanSpec()).map(_.size).sum shouldBe 1
  }

  test("list the files of a write in a partition set, as inline rows would") {
    val w      = threeFiles(warehouse())
    val inline = threeFiles(warehouse(threshold = LogWarehouse.DefaultMaxInlineFileBytes))
    w.catalog.latest.commits.map(_._2.kind).toSeq.sorted shouldContain
      "create_table,attach_partition_set"
    inline.catalog.latest.sets.isEmpty shouldBe true
    filesOf(w) shouldBe filesOf(inline)
    ids(w.table("t")) shouldBe Seq(1L, 2L, 5L, 6L, 10L, 11L)
    relation(w, "partition_sets").size shouldBe 3
    relation(w, "partition_sets").map(_(3)) shouldBe Seq(1L, 1L, 1L)
    relation(w, "partitions").size shouldBe 3
    relation(w, "partition_set_stats")
      .filter(_(3) == "id")
      .map(r => (r(4), r(5)))
      .sortBy(_._1.toString) shouldBe Seq(("1", "2"), ("10", "11"), ("5", "6"))
    // A follower replays the pointers without validating the files again
    val follower = LogWarehouse(w.root)
    ids(follower.table("t")) shouldBe Seq(1L, 2L, 5L, 6L, 10L, 11L)
  }

  // Keeps the partition sets that were read
  private class CountingStorage(root: String) extends LocalLogStorage(IOPath.parse(root)):
    val sets = ConcurrentLinkedQueue[String]()

    override def read(path: String): Option[Array[Byte]] =
      if path.startsWith("partition_sets/") then
        sets.add(path)
      super.read(path)

  test("prune partition sets by their statistics before reading them") {
    val root    = threeFiles(warehouse()).root
    val storage = CountingStorage(root)
    val c       = LogCatalog.open(storage)
    val id      = c.latest.tableId("t").get
    storage.sets.clear()
    // Listed by a filter, only the sets that may match are read
    c.latest.files(id, Seq(ColumnRange(0, LongValue(6), LongValue(Long.MaxValue)))).size shouldBe 2
    storage.sets.asScala.toSet.size shouldBe 2
    val w = new LogWarehouse(root, c, maxInlineFileBytes = 0)
    val t = w.table("t").asInstanceOf[LogTable]
    val p = t.pruned(ParquetFilter.col("id") >= 6L).asInstanceOf[LogTable]
    p.logFiles.size shouldBe 2
    ids(p) shouldBe Seq(5L, 6L, 10L, 11L)
    w.parts("t", schema, Some(ParquetFilter.col("id") <= 2L))._1.size shouldBe 1
  }

  test("retire a file of a partition set with a removal row") {
    val w          = threeFiles(warehouse())
    val filter     = Some(ParquetFilter.col("id") <= 2L)
    val (parts, _) = w.parts("t", schema, filter)
    w.replaceFiles("t", schema, parts.map(_.filePath), rows(1), filter)
    w.refresh()
    ids(w.table("t")) shouldBe Seq(1L, 5L, 6L, 10L, 11L)
    // Three pointers, one with a removal row, plus the pointer of the rewritten file
    relation(w, "partition_sets").size shouldBe 4
    relation(w, "partitions").size shouldBe 3
  }

  test("let an attach outside a rewrite's filter commit first, and conflict inside it") {
    val w      = warehouse()
    val second = warehouse(w.root)
    w.replace("t", schema, rows(1, 2))
    val small      = Some(ParquetFilter.col("id") <= 2L)
    val (parts, _) = second.parts("t", schema, small)
    w.append("t", schema, rows(10))
    second.replaceFiles("t", schema, parts.map(_.filePath), rows(1), small)
    w.refresh()
    ids(w.table("t")) shouldBe Seq(1L, 10L)

    val (again, _) = second.parts("t", schema, small)
    w.append("t", schema, rows(2))
    val e = intercept[WvletLangException] {
      second.replaceFiles("t", schema, again.map(_.filePath), Nil, small)
    }
    e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
  }

  test("replace and clone a table of partition sets") {
    val w = threeFiles(warehouse())
    w.cloneTable("c", "t", None)
    w.append("c", schema, rows(20))
    w.replace("t", schema, rows(7))
    w.refresh()
    ids(w.table("t")) shouldBe Seq(7L)
    ids(w.table("c")) shouldBe Seq(1L, 2L, 5L, 6L, 10L, 11L, 20L)
    // save to over the clone retires its inherited partition sets as a whole
    w.replace("c", schema, rows(30))
    w.refresh()
    ids(w.table("c")) shouldBe Seq(30L)
  }

  test("refuse to read a table whose partition set has other bytes than its pointer records") {
    val root    = newRoot()
    val w       = threeFiles(warehouse(root))
    val storage = w.catalog.database
    val sets    = storage.list("partition_sets/")
    sets.size shouldBe 3
    // Another valid set, which would give rows of the second file twice
    storage.put(sets.head, storage.read(sets(1)).get)
    val reader = warehouse(root)
    val e      = intercept[WvletLangException](ids(reader.table("t")))
    e.statusCode shouldBe StatusCode.CORRUPTED_LOG_RECORD
    e.getMessage shouldContain sets.head
  }

  test("reject a partition set that doesn't match its pointer") {
    val w     = threeFiles(warehouse())
    val t     = w.catalog.latest.tableId("t").get
    val f     = DataFile("data/x.parquet", 1, 1)
    val bytes = PartitionSets.encode(t.toString, 1, Seq(0 -> PType.Int64, 1 -> PType.Str), Seq(f))
    w.catalog.database.put("partition_sets/x/1.parquet", bytes)
    val good = PartitionSets.pointer("partition_sets/x/1.parquet", bytes, Seq(0, 1), Seq(f))
    def stage(e: PartitionSet, table: LogId = t, version: Int = 1): String =
      val tx = w.catalog.begin()
      try
        intercept[WvletLangException](
          tx.stage(Seq(CatalogOp.AttachPartitionSet(table, version, e)))
        ).getMessage
      finally tx.discard()
    stage(good.copy(checksum = good.checksum + 1)) shouldContain "checksum"
    stage(good.copy(count = 2)) shouldContain "lists 2 files"
    w.catalog.commit(Seq(CatalogOp.CreateTable("u", Seq(ColumnDef("id", "long")))))
    stage(good, w.catalog.latest.tableId("u").get) shouldContain "is of table"
    stage(good.copy(path = "data/x.parquet")) shouldContain "doesn't exist"

    // A column of another type than the schema's
    val wrong = PartitionSets.encode(t.toString, 1, Seq(0 -> PType.Str, 1 -> PType.Str), Seq(f))
    w.catalog.database.put("partition_sets/x/2.parquet", wrong)
    stage(
      PartitionSets.pointer("partition_sets/x/2.parquet", wrong, Seq(0, 1), Seq(f))
    ) shouldContain "no column c0_min"

    val tx = w.catalog.begin()
    tx.stage(Seq(CatalogOp.AttachPartitionSet(t, 1, good)))
    tx.commit().isInstanceOf[wvlet.lang.lstore.CommitResult.Committed] shouldBe true
  }

end LogPartitionSetsTest
