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
import wvlet.lang.engine.catalog.FooterText
import wvlet.lang.engine.catalog.RemoteFiles
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.distributed.PublishResult
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.test.UniTest

import java.io.IOException
import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.*
import scala.util.Random

/** The footer indexes that writes to L-Store tables keep, and their garbage collection */
class LogFooterIndexTest extends UniTest:
  @volatile
  private var failPut: String => Boolean = _ => false

  // The requests for data files and indexes, as `<call> <data or indexes>/...`
  private val requests = ConcurrentLinkedQueue[String]()

  private val store = MemoryObjectStore(beforeRequest =
    (call, uri) =>
      Seq("/data/", "/indexes/")
        .map(uri.key.indexOf(_))
        .filter(_ >= 0)
        .foreach(i => requests.add(s"${call} ${uri.key.substring(i + 1)}"))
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
    FooterIndex.minBytes(onObjectStore = false) shouldBe None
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
    FooterIndex.minBytes(onObjectStore = true, off) shouldBe None
    FooterIndex.minBytes(onObjectStore = true, OptimizerOptions()) shouldBe Some(1L << 20)
  }

  private val wide = Schema(IndexedSeq.tabulate(4)(i => Field(s"c${i}", PType.Int64)))
  private val Rows = 60000

  // Three files of 1.9 MB that one transaction added
  private def newWideTable(): LogWarehouse =
    val w      = newWarehouse(footerBytes = None)
    val random = Random(7)
    w.beginTransaction()
    (0 until 3).foreach { f =>
      val first   = Vec.fromValues(PType.Int64, (0 until Rows).map(i => f * Rows + i.toLong))
      val others  = Seq.fill(3)(Vec.fromValues(PType.Int64, Seq.fill(Rows)(random.nextLong())))
      val batches = Seq(Batch((first +: others).toArray, Rows))
      if f == 0 then
        w.replace("t", wide, batches)
      else
        w.append("t", wide, batches)
    }
    w.endTransaction(publish = true)
    indexes(w).size shouldBe 1
    w

  // The sum of a column as a new process that opens the database reads it, and its requests for
  // data files and indexes
  private def sumOf(w: LogWarehouse, column: String): (Long, Seq[String]) =
    RemoteFiles.clear()
    val reader = new LogWarehouse(w.root, LogWarehouse.open(w.root))
    val table  = reader.table("t")
    requests.clear()
    val spec    = ScanSpec(columns = Some(Seq(column)), footerCache = true)
    val batches =
      table.scanSplits(spec) match
        case Some(s) =>
          try s.parts.flatMap(p => p().toSeq)
          finally s.close()
        case None =>
          table.scan(spec).toSeq
    val sum = batches.map(b => (0 until b.size).map(b.column(0).get(_).asInstanceOf[Long]).sum).sum
    (sum, requests.asScala.toSeq)

  private val sumOfRows = (0L until 3L * Rows).sum

  test("should scan with no request for a size or a footer") {
    val w             = newWideTable()
    val (sum, asked)  = sumOf(w, "c0")
    val (index, data) = asked.partition(_.contains(" indexes/"))
    sum shouldBe sumOfRows
    // The index fits its first request, and each file has one row group
    index.size shouldBe 1
    data.size shouldBe 3
    data.exists(_.startsWith("head")) shouldBe false
  }

  test("should scan a table with delete files with no request for a size") {
    val w = newWarehouse(footerBytes = None)
    w.replace("t", schema, longs(0L until 3L * Rows))
    w.upsertByKey("t", schema, Seq("id"), longs(Seq(5L, 7L)), longs(Seq(5L)))
    val (sum, asked) = sumOf(w, "id")
    sum shouldBe sumOfRows - 7
    dataFiles(w).size shouldBe 3
    // All three are small enough to be read whole
    asked.size shouldBe 3
    asked.forall(_.startsWith("get data/")) shouldBe true
  }

  test("should scan again with no request for a footer") {
    val w = newWideTable()
    // Without the index, the footers come from the files once per process
    w.catalog.database.delete(indexes(w).head)
    sumOf(w, "c0")
    val again = new LogWarehouse(w.root, LogWarehouse.open(w.root)).table("t")
    requests.clear()
    val spec = ScanSpec(columns = Some(Seq("c0")), footerCache = true)
    again.scan(spec).map(_.size).sum shouldBe 3 * Rows
    requests.asScala.count(_.startsWith("getRange data/")) shouldBe 3
    requests.size shouldBe 3
  }

  test("should read small files whole with one request each") {
    val w = newWarehouse(footerBytes = None)
    w.replace("t", wide, Seq(wideRow(1L)))
    w.append("t", wide, Seq(wideRow(2L)))
    val (sum, asked) = sumOf(w, "c0")
    sum shouldBe 3L
    asked.size shouldBe 2
    asked.forall(_.startsWith("get ")) shouldBe true
  }

  // Files with an index of more than its first read, as 60 files have 100 columns each
  private def newManyColumns(): LogWarehouse =
    val many   = Schema((0 until 100).map(i => Field(s"c${i}", PType.Int64)))
    val w      = newWarehouse(footerBytes = None)
    val random = Random(5)
    w.beginTransaction()
    (0 until 60).foreach { f =>
      val vecs = Array.fill[Vec](100)(Vec.fromValues(PType.Int64, Seq.fill(300)(random.nextLong())))
      if f == 0 then
        w.replace("t", many, Seq(Batch(vecs, 300)))
      else
        w.append("t", many, Seq(Batch(vecs, 300)))
    }
    w.endTransaction(publish = true)
    val bytes = w.catalog.database.read(indexes(w).head).get.length
    bytes > FooterIndex.FirstRead shouldBe true
    w

  test("should load only the parts of the index for the columns of a scan") {
    val w = newManyColumns()
    // The last column is beyond the first read
    sumOf(w, "c99")._2.count(_.contains(" indexes/")) shouldBe 2
  }

  test("should read the files' footers when an index is damaged after its first read") {
    val w        = newManyColumns()
    val (sum, _) = sumOf(w, "c99")
    val other    = newWarehouse()
    other.replace("t", schema, longs(1L to 10L))
    val db   = w.catalog.database
    val path = indexes(w).head
    // The file list of the second schema is at the end of the index
    val footers =
      FooterIndex.ofBytes(path, db.read(path).get).footers ++
        FooterIndex.ofBytes("other", other.catalog.database.read(indexes(other).head).get).footers
    val bytes = FooterIndex.encode(footers)
    db.put(path, bytes)
    sumOf(w, "c99")._1 shouldBe sum
    val bad = bytes
      .zipWithIndex
      .map((b, i) =>
        if i < FooterIndex.FirstRead then
          b
        else
          (b ^ 1).toByte
      )
    db.put(path, bad)
    sumOf(w, "c99")._1 shouldBe sum
  }

  test("should compare the size of a file once after its reads failed") {
    val w            = newWideTable()
    val table        = new LogWarehouse(w.root, LogWarehouse.open(w.root)).table("t")
    val spec         = ScanSpec(columns = Some(Seq("c0")), footerCache = true)
    def heads(): Int =
      // Another table object, as one keeps the files that it opened
      val table = new LogWarehouse(w.root, LogWarehouse.open(w.root)).table("t")
      requests.clear()
      table.scan(spec).map(_.size).sum shouldBe 3 * Rows
      requests.asScala.count(_.startsWith("head data/"))
    heads() shouldBe 0
    val path = s"${w.root}/${dataFiles(w).head}"
    (1 to 5).foreach(_ => LogDataFiles.forget(path))
    heads() shouldBe 1
    heads() shouldBe 0
  }

  test("should open files that are no longer kept without a HEAD, and tell their damage") {
    val w = newWideTable()
    sumOf(w, "c0")._1 shouldBe sumOfRows
    LogDataFiles.files.clear()
    requests.clear()
    val name = dataFiles(w).last
    val path = s"${w.root}/${name}"
    val file = LogDataFiles.find(path).get.open(cached = false).file
    file.metadata.numRows shouldBe Rows
    file.close()
    requests.asScala.count(_.startsWith("head ")) shouldBe 0
    w.catalog.database.delete(name)
    val e = intercept[WvletLangException](LogDataFiles.find(path).get.open(cached = false))
    e.statusCode shouldBe StatusCode.CORRUPTED_DATA_FILE
  }

  test("should use the index for small files that one transaction added") {
    val w      = newWarehouse(footerBytes = None)
    val random = Random(3)
    val n      = 10000
    w.beginTransaction()
    (0 until 5).foreach { f =>
      val vecs =
        Array.fill[Vec](4)(Vec.fromValues(PType.Int64, Seq.fill(n)(random.nextLong(1L << 40))))
      if f == 0 then
        w.replace("t", wide, Seq(Batch(vecs, n)))
      else
        w.append("t", wide, Seq(Batch(vecs, n)))
    }
    w.endTransaction(publish = true)
    val (_, asked) = sumOf(w, "c1")
    // Not whole files, as only one column is read
    asked.count(_.startsWith("getRange data/")) shouldBe 5
    asked.count(_.contains(" indexes/")) shouldBe 1
    asked.size shouldBe 6
  }

  test("should use the index for a file added with many tiny ones") {
    val w      = newWarehouse(footerBytes = None)
    val random = Random(4)
    w.beginTransaction()
    // Ten files of about 100 KB and one of 500 KB
    (Seq.fill(10)(3000) :+ 16000)
      .zipWithIndex
      .foreach { (n, f) =>
        val vecs = Array.fill[Vec](4)(Vec.fromValues(PType.Int64, Seq.fill(n)(random.nextLong())))
        if f == 0 then
          w.replace("t", wide, Seq(Batch(vecs, n)))
        else
          w.append("t", wide, Seq(Batch(vecs, n)))
      }
    w.endTransaction(publish = true)
    val (_, asked) = sumOf(w, "c1")
    asked.count(_.startsWith("get data/")) shouldBe 10
    asked.count(_.startsWith("getRange data/")) shouldBe 1
    asked.count(_.contains(" indexes/")) shouldBe 1
  }

  private def wideRow(v: Long): Batch = Batch(
    Array.fill[Vec](4)(Vec.fromValues(PType.Int64, Seq(v))),
    1
  )

  test("should read the footers of files without an index") {
    val w = newWideTable()
    w.catalog.database.delete(indexes(w).head)
    val (sum, asked) = sumOf(w, "c0")
    sum shouldBe sumOfRows
    asked.count(_.startsWith("head data/")) shouldBe 0
    // One request reads the end of a file with its footer, another its column
    asked.count(_.startsWith("getRange data/")) <= 6 shouldBe true
  }

  test("should go on with the files' footers when the index is deleted or damaged in use") {
    val w     = newWideTable()
    val bytes = w.catalog.database.read(indexes(w).head).get
    val head  = java.nio.ByteBuffer.wrap(bytes, 4, 4).order(java.nio.ByteOrder.LITTLE_ENDIAN).getInt
    Seq[Array[Byte] => Option[Array[Byte]]](_ => None, b => Some(b.map(x => (x ^ 1).toByte)))
      .foreach { damage =>
        var isDamaged = false
        val index     =
          FooterIndex
            .open("test") { (offset, length) =>
              val part = bytes.slice(offset.toInt, (offset + length).toInt)
              if offset == 0 then
                // The head alone
                Some(part.take(12 + head))
              else if isDamaged then
                damage(part)
              else
                Some(part)
            }
            .get
        val (file, size) = index.files.head
        isDamaged = true
        val own      = Parquet.open(w.catalog.database.read(file).get)
        val expected = FooterText.text(own.metadata)
        FooterText.text(index.footer(file, size, Some(() => own.metadata)).get) shouldBe expected
        own.close()
        intercept[WvletLangException](index.footer(file, size).get.rowGroups.head.columns(0))
      }
  }

  test("should tell that a file is missing or truncated when a query reads it") {
    val w    = newWideTable()
    val db   = w.catalog.database
    val path = dataFiles(w).last
    val all  = db.read(path).get
    db.put(path, all.take(1000))
    val cut = intercept[WvletLangException](sumOf(w, "c0"))
    cut.statusCode shouldBe StatusCode.CORRUPTED_DATA_FILE
    cut.getMessage shouldContain "is 1000 bytes, but its catalog entry records"
    db.delete(path)
    val gone = intercept[WvletLangException](sumOf(w, "c0"))
    gone.statusCode shouldBe StatusCode.CORRUPTED_DATA_FILE
    gone.getMessage shouldContain "is missing"
  }

  test("should fail the same way each time a query of a process reads a damaged file") {
    val large = newWideTable()
    val small = newWarehouse(footerBytes = None)
    small.replace("t", wide, Seq(wideRow(1L)))
    Seq(large, small).foreach { w =>
      val db    = w.catalog.database
      val path  = dataFiles(w).last
      val bytes = db.read(path).get
      RemoteFiles.clear()
      val table       = new LogWarehouse(w.root, LogWarehouse.open(w.root)).table("t")
      def scan(): Int = table.scan(ScanSpec(footerCache = true)).map(_.size).sum
      def failsWith(message: String): Unit = (1 to 3).foreach { _ =>
        val e = intercept[WvletLangException](scan())
        e.statusCode shouldBe StatusCode.CORRUPTED_DATA_FILE
        e.getMessage shouldContain message
      }
      db.put(path, bytes.take(100))
      failsWith("is 100 bytes")
      db.delete(path)
      failsWith("is missing")
      // The table reads again once the file is back
      db.put(path, bytes)
      scan() > 0 shouldBe true
    }
  }

  test("should use the index of a transaction whose files were read before its commit") {
    val w = newWarehouse(footerBytes = None)
    w.beginTransaction()
    val rows = Seq.fill(3)(Vec.fromValues(PType.Int64, Seq.fill(Rows)(Random.nextLong())))
    val ids  = Vec.fromValues(PType.Int64, (0 until Rows).map(_.toLong))
    w.replace("t", wide, Seq(Batch((ids +: rows).toArray, Rows)))
    w.table("t").scan(ScanSpec(footerCache = true)).map(_.size).sum shouldBe Rows
    w.endTransaction(publish = true)
    val table = w.table("t")
    requests.clear()
    table.scan(ScanSpec(columns = Some(Seq("c0")), footerCache = true)).map(_.size).sum shouldBe
      Rows
    requests.asScala.count(_.contains(" indexes/")) shouldBe 1
    requests.asScala.count(_.contains(" data/")) shouldBe 1
  }

  test("should ask for a lost index once") {
    val w         = newManyColumns()
    val (last, _) = sumOf(w, "c99")
    RemoteFiles.clear()
    val table = new LogWarehouse(w.root, LogWarehouse.open(w.root)).table("t")
    val spec  = ScanSpec(columns = Some(Seq("c0")), footerCache = true)
    table.scan(spec).map(_.size).sum shouldBe 60 * 300
    w.catalog.database.delete(indexes(w).head)
    requests.clear()
    table
      .scan(ScanSpec(footerCache = true))
      .map(b => (0 until b.size).map(b.column(99).get(_).asInstanceOf[Long]).sum)
      .sum shouldBe last
    requests.asScala.count(_.contains(" indexes/")) shouldBe 1
  }

end LogFooterIndexTest
