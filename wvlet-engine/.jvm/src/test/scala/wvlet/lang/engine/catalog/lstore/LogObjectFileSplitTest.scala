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

import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.test.UniTest

import java.io.IOException

/** Writes of one process to an object store split a table's rows over several data files */
class LogObjectFileSplitTest extends UniTest:
  @volatile
  private var failPut: String => Boolean = _ => false

  private val store = MemoryObjectStore(beforeRequest =
    (call, uri) =>
      if call == "put" && failPut(uri.key) then
        throw IOException(s"injected failure of ${uri.key}")
  )

  LogDatabases.setStore("s3://file-split", store)

  private val schema = Schema(IndexedSeq(Field("id", PType.Int64)))

  // One batch, as a query's materialized result may be
  private def longs(from: Int, until: Int): Seq[Batch] = Seq(
    Batch(Array(Vec.fromValues(PType.Int64, (from until until).map(_.toLong))), until - from)
  )

  private def newWarehouse(dataFileBytes: Option[Long]): LogWarehouse =
    val root = s"s3://file-split/${System.nanoTime()}"
    new LogWarehouse(root, LogWarehouse.create(root), dataFileBytes = dataFileBytes)

  private def files(w: LogWarehouse): Seq[DataFile] =
    val v = w.catalog.latest
    v.files(v.tableId("t").get).map(_._2.file)

  private def ids(w: LogWarehouse): Seq[Long] =
    w.table("t")
      .scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(i => b.column(0).get(i).asInstanceOf[Long]))
      .toSeq

  private val Rows = 200000

  test("should split one large batch over several files in one commit") {
    val w      = newWarehouse(Some(1L))
    val before = w.catalog.head
    w.replace("t", schema, longs(0, Rows), Map.empty)
    w.catalog.head shouldBe before + 1
    val fs = files(w)
    fs.size shouldBe 4
    fs.map(_.path).distinct.size shouldBe 4
    fs.map(_.rows).sum shouldBe Rows.toLong
    ids(w) shouldBe (0L until Rows.toLong)
    // Each file has the statistics of its own rows
    w.table("t").columnRange("id") shouldBe Some((0L, Rows - 1L))
    fs.map(_.stats.head).distinct.size shouldBe 4

    w.append("t", schema, longs(Rows, Rows + 100000))
    files(w).size shouldBe 6
    ids(w) shouldBe (0L until Rows + 100000L)
    w.checkNow().issues shouldBe Nil
  }

  test("should end a file soon after its size limit") {
    val root  = s"s3://file-split/${System.nanoTime()}"
    val limit = 8L << 20
    val w     =
      new LogWarehouse(
        root,
        LogWarehouse.create(root),
        dataFileBytes = Some(limit),
        rowGroupRows = Some(100000)
      )
    // 32 MB that don't compress
    val rows   = 4000000
    val random = scala.util.Random(1)
    val values = Array.fill(rows)(random.nextLong())
    w.replace(
      "t",
      schema,
      Seq(Batch(Array(Vec.fromValues(PType.Int64, values.toIndexedSeq)), rows)),
      Map.empty
    )
    val fs = files(w)
    fs.filter(_.bytes >= 2 * limit) shouldBe Nil
    fs.map(_.rows).sum shouldBe rows.toLong
    (ids(w) == values.toSeq) shouldBe true
  }

  test("should write one file below the default size") {
    val w = newWarehouse(None)
    w.replace("t", schema, longs(0, Rows), Map.empty)
    files(w).size shouldBe 1
    ids(w) shouldBe (0L until Rows.toLong)
  }

  test("should split the delete file of an upsert") {
    val w = newWarehouse(Some(1L))
    w.replace("t", schema, longs(0, Rows), Map.empty)
    w.upsertByKey("t", schema, Seq("id"), longs(0, Rows), longs(0, 3))
    val v = w.catalog.latest
    v.deleteFiles(v.tableId("t").get).size shouldBe 4
    ids(w) shouldBe Seq(0L, 1L, 2L)
  }

  test("should merge split files into one") {
    val w = newWarehouse(Some(1L))
    w.replace("t", schema, longs(0, Rows), Map.empty)
    w.rewriteFiles("t").filesAfter shouldBe 1
    w.refresh()
    ids(w) shouldBe (0L until Rows.toLong)
  }

  test("should leave no files when a later file fails") {
    val w = newWarehouse(Some(1L))
    w.replace("t", schema, longs(0, 3), Map.empty)
    def stored: Set[String] = w.catalog.database.list("data/", limit = Int.MaxValue).toSet
    val before              = stored
    failPut = k => k.contains("/data/") && k.endsWith("-2.parquet")
    try intercept[IOException] {
        w.append("t", schema, longs(3, Rows))
      }
    finally failPut = _ => false
    stored shouldBe before
    ids(w) shouldBe Seq(0L, 1L, 2L)
  }

end LogObjectFileSplitTest
