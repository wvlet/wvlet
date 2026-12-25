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

import wvlet.lang.engine.catalog.FooterText
import wvlet.lang.engine.distributed.PublishResult
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.test.UniTest

import java.io.IOException
import scala.util.Random

/** The footer indexes that writes to L-Store tables keep, and their garbage collection */
class LogFooterIndexTest extends UniTest:
  @volatile
  private var failPut: String => Boolean = _ => false

  private val store = MemoryObjectStore(beforeRequest =
    (_, uri) =>
      if failPut(uri.key) then
        throw IOException(s"injected failure of ${uri.key}")
  )

  LogDatabases.setStore("s3://footer-index", store)

  private val schema = Schema(IndexedSeq(Field("id", PType.Int64)))

  private def longs(values: Seq[Long]): Seq[Batch] = Seq(
    Batch(Array(Vec.fromValues(PType.Int64, values)), values.size)
  )

  private def newWarehouse(footerBytes: Option[Long] = Some(0L)): LogWarehouse =
    val root = s"s3://footer-index/${System.nanoTime()}"
    new LogWarehouse(root, LogWarehouse.create(root), footerBytes = footerBytes)

  private def indexes(w: LogWarehouse): Seq[String] = w
    .catalog
    .database
    .list("indexes/", limit = Int.MaxValue)

  private def dataFiles(w: LogWarehouse): Seq[String] = w
    .catalog
    .database
    .list("data/", limit = Int.MaxValue)

  // Every stored data file has its footer in the index that its path names
  private def checkFooters(w: LogWarehouse): Unit = dataFiles(w).foreach { path =>
    val bytes = w.catalog.database.read(path).get
    val f     = Parquet.open(bytes)
    val index = FooterIndex.read(w.catalog.database, FooterIndex.pathOf(path).get).get
    index.footer(path, bytes.length).map(FooterText.text) shouldBe Some(FooterText.text(f.metadata))
    f.close()
  }

  private def collect(w: LogWarehouse): Unit =
    CatalogOrphans.remove(w.catalog, now = System.currentTimeMillis() + 1000, graceMillis = 0): Unit

  test("should keep the footers of all files of a transaction in one index") {
    val w = newWarehouse()
    w.replace("t", schema, longs(1L to 100L))
    indexes(w).size shouldBe 1
    w.beginTransaction()
    w.upsertByKey("t", schema, Seq("id"), longs(Seq(5L)), longs(Seq(5L)))
    w.append("t", schema, longs(101L to 200L))
    w.append("t", schema, longs(201L to 300L))
    indexes(w).size shouldBe 1
    w.endTransaction(publish = true)
    indexes(w).size shouldBe 2
    // Two appends, a delete file, and an upsert's rows
    dataFiles(w).size shouldBe 5
    checkFooters(w)
    w.checkNow().issues shouldBe Nil
  }

  test("should leave out files that are read whole, and local databases") {
    val w = newWarehouse(footerBytes = None)
    w.replace("t", schema, longs(1L to 100L))
    indexes(w) shouldBe Nil
    val random = Random(1)
    w.append("t", schema, longs(Seq.fill(200000)(random.nextLong())))
    indexes(w).size shouldBe 1
    FooterIndex.minFileBytes(onObjectStore = false) shouldBe None
  }

  test("should keep the footers of files that the tasks of a cluster wrote") {
    val w      = newWarehouse(footerBytes = None)
    val id     = "01testfooterindex"
    val target = LogTableTarget(w, "t", id, append = false)
    val sink   = target.sink(schema, IndexedSeq(0))
    val random = Random(1)
    val files  = (0 until 2).flatMap(task =>
      sink.write(s"${id}-${task}-0-", schema, longs(Seq.fill(200000)(random.nextLong())).iterator)
    )
    target.publish(target.version(), files) shouldBe PublishResult.Committed
    indexes(w).size shouldBe 1
    checkFooters(w)
  }

  test("should commit when the index can't be put") {
    val w = newWarehouse()
    failPut = _.contains("/indexes/")
    try w.replace("t", schema, longs(1L to 3L))
    finally failPut = _ => false
    indexes(w) shouldBe Nil
    w.catalog.latest.files(w.catalog.latest.tableId("t").get).size shouldBe 1
  }

  test("should collect an index only once all files of its transaction are gone") {
    val w = newWarehouse()
    w.beginTransaction()
    w.replace("t", schema, longs(1L to 3L))
    w.append("t", schema, longs(4L to 6L))
    w.endTransaction(publish = true)
    val index = indexes(w)
    index.size shouldBe 1
    collect(w)
    indexes(w) shouldBe index
    // One of its two files goes, then the other
    val Seq(a, b) = dataFiles(w): @unchecked
    w.catalog.database.delete(a)
    collect(w)
    indexes(w) shouldBe index
    w.catalog.database.delete(b)
    collect(w)
    indexes(w) shouldBe Nil
  }

  test("should collect the index of a transaction that didn't commit with its files") {
    val w = newWarehouse()
    w.replace("t", schema, longs(1L to 3L))
    val kept   = indexes(w)
    val orphan = "data/t9/01testorphan-0-0.parquet"
    val db     = w.catalog.database
    db.put(orphan, db.read(dataFiles(w).head).get)
    db.put(FooterIndex.pathOf(orphan).get, db.read(kept.head).get)
    // An index of a later format goes by the same rule
    db.put("indexes/t9/01testorphan.footers-2", Array[Byte](1))
    collect(w)
    indexes(w) shouldBe kept
    dataFiles(w).size shouldBe 1
  }

  test("should report a damaged index, and one with another size than an entry") {
    val w = newWarehouse()
    w.replace("t", schema, longs(1L to 100L))
    val db    = w.catalog.database
    val path  = indexes(w).head
    val bytes = db.read(path).get
    val bad   = bytes.clone()
    bad(bad.length - 1) = (bad.last ^ 1).toByte
    db.put(path, bad)
    w.checkNow().issues.map(i => (i.kind, i.path)) shouldBe Seq(("index", path))
    val moved = FooterIndex.ofBytes(path, bytes).footers.map(f => f.copy(size = f.size + 1))
    db.put(path, FooterIndex.encode(moved))
    w.checkNow().issues.map(_.detail).mkString shouldContain "but its entry has"
    db.delete(path)
    w.checkNow().issues shouldBe Nil
  }

  test("should write no index with log_footer_index off") {
    val off = OptimizerOptions().withDisabled(Optimization.LogFooterIndex)
    FooterIndex.minFileBytes(onObjectStore = true, off) shouldBe None
    FooterIndex.minFileBytes(onObjectStore = true, OptimizerOptions()) shouldBe Some(1L << 20)
  }

end LogFooterIndexTest
