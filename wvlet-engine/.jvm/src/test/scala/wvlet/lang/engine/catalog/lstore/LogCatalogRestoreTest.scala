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
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import scala.jdk.CollectionConverters.*

/**
  * `restore table` of an L-Store database: a dropped table stays restorable for `dropped_days`
  * whatever `days` keeps, with its history, and a live table rolls back to an older version
  */
class LogCatalogRestoreTest extends UniTest:
  private val schema = Schema(IndexedSeq(Field("id", PType.Int64)))
  private val day    = 24L * 3600 * 1000

  private def rows(ids: Long*): Seq[Batch] = Seq(
    Batch(Array(Vec.fromValues(PType.Int64, ids)), ids.size)
  )

  private def warehouse(): LogWarehouse =
    val root =
      s"target/engine-lstore-restore/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
    new LogWarehouse(root, LogWarehouse.openOrCreate(root))

  private def ids(t: TableSource): Seq[Long] =
    t.scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(b.column(0).get(_).asInstanceOf[Long]))
      .toSeq
      .sorted

  private def dataFiles(w: LogWarehouse): Int =
    val walk = Files.walk(Paths.get(w.root, "data"))
    try walk.iterator().asScala.count(_.toString.endsWith(".parquet"))
    finally walk.close()

  private def droppedTables(w: LogWarehouse): Seq[Seq[Any]] =
    val t = w.systemTable("dropped_tables", w.catalog.head, "d").get
    t.scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(i => (0 until 6).map(c => b.column(c).get(i))))
      .toSeq

  // Expires a second later, past every commit, so days: 0 keeps only the latest version
  private def expire(w: LogWarehouse): Expiry = w
    .catalog
    .expire(now = System.currentTimeMillis() + 1000)

  private def restore(w: LogWarehouse, key: String, seq: Option[Long], as: Option[String]) =
    w.restoreTable(key, seq, as)._1

  private def expectCode(code: StatusCode)(body: => Any): WvletLangException =
    val e = intercept[WvletLangException](body)
    e.statusCode shouldBe code
    e

  test("should restore a dropped table with its history after days: 0 expiry") {
    val w = warehouse()
    w.setRetention(None, Some(0.0), Some(1))
    w.replace("t", schema, rows(1, 2))
    w.append("t", schema, rows(3))
    val id = w.catalog.latest.tableId("t").get
    w.drop("t")
    expire(w)
    dataFiles(w) shouldBe 2
    val dropped = droppedTables(w)
    dropped.map(_.take(4)) shouldBe Seq(Seq("t", "main", id.toString, w.catalog.head))
    dropped.head(5) shouldBe 3L

    val restored = restore(w, "t", None, None)
    ids(restored) shouldBe Seq(1L, 2L, 3L)
    w.catalog.latest.tableId("t") shouldBe Some(id)
    droppedTables(w) shouldBe Nil
    // The versions continue across the drop: the restore is a version of the same table
    val changes =
      w.versionsTable("t", "v")
        .scan(ScanSpec())
        .flatMap(b => (0 until b.size).map(b.column(2).get(_)))
        .toSeq
    changes shouldBe Seq("restore", "append", "create")
    expire(w)
    ids(w.table("t")) shouldBe Seq(1L, 2L, 3L)
  }

  test("should fail to restore after dropped_days") {
    val w = warehouse()
    w.setRetention(None, Some(0.0), Some(1), Some(1.0))
    w.replace("t", schema, rows(1))
    w.drop("t")
    w.catalog.expire(now = System.currentTimeMillis() + 2 * day)
    dataFiles(w) shouldBe 0
    droppedTables(w) shouldBe Nil
    val e = expectCode(StatusCode.VERSION_EXPIRED)(restore(w, "t", None, None))
    e.getMessage shouldContain "no version of it is restorable"
  }

  test("should not protect drops with dropped_days: 0") {
    val w = warehouse()
    w.setRetention(None, Some(0.0), Some(1), Some(0.0))
    w.replace("t", schema, rows(1))
    w.drop("t")
    expire(w)
    dataFiles(w) shouldBe 0
    expectCode(StatusCode.VERSION_EXPIRED)(restore(w, "t", None, None))
  }

  test("should restore a dropped table under another name when the name is taken again") {
    val w = warehouse()
    w.replace("t", schema, rows(1))
    w.drop("t")
    w.replace("t", schema, rows(2))
    expectCode(StatusCode.TABLE_ALREADY_EXISTS)(restore(w, "t", None, None))
    val old = restore(w, "t", None, Some("t_old"))
    ids(old) shouldBe Seq(1L)
    ids(w.table("t")) shouldBe Seq(2L)
  }

  test("should roll a live table back to an older version as a commit") {
    val w = warehouse()
    w.replace("t", schema, rows(1))
    val v1 = w.catalog.head
    w.append("t", schema, rows(2))
    w.replace("t", schema, rows(9))
    val restored = restore(w, "t", Some(v1), None)
    ids(restored) shouldBe Seq(1L)
    // Later versions stay readable
    ids(w.tableAtVersion("t", w.catalog.head - 1, "t9")) shouldBe Seq(9L)
    w.append("t", schema, rows(3))
    ids(w.table("t")) shouldBe Seq(1L, 3L)
  }

  test("should fail to roll back below the oldest retained version") {
    val w = warehouse()
    w.setRetention(None, Some(0.0), Some(1))
    w.replace("t", schema, rows(1))
    val v1 = w.catalog.head
    w.replace("t", schema, rows(2))
    expire(w)
    val e = expectCode(StatusCode.VERSION_EXPIRED)(restore(w, "t", Some(v1), None))
    e.getMessage shouldContain s"the oldest restorable version is ${w.catalog.head}"
  }

  test("should keep one dropped copy of a table dropped and re-created repeatedly") {
    val w = warehouse()
    w.setRetention(None, Some(0.0), Some(1))
    val versions = (1 to 5).map { i =>
      w.replace("orders", schema, rows(i))
      val v = w.catalog.head
      w.drop("orders")
      expire(w)
      v
    }
    // Only the latest drop is protected; earlier incarnations follow days: 0
    dataFiles(w) shouldBe 1
    droppedTables(w).map(_(0)) shouldBe Seq("orders")
    ids(restore(w, "orders", None, None)) shouldBe Seq(5L)
    expectCode(StatusCode.VERSION_EXPIRED)(restore(w, "orders", Some(versions(2)), Some("o3")))
  }

  test("should restore an earlier incarnation at a version inside the window") {
    val w = warehouse()
    w.setRetention(None, Some(1.0), Some(1))
    val versions = (1 to 3).map { i =>
      w.replace("orders", schema, rows(i))
      val v = w.catalog.head
      w.drop("orders")
      v
    }
    expire(w)
    // Every incarnation is still readable within the 1-day window
    droppedTables(w).map(_(0)) shouldBe Seq("orders", "orders", "orders")
    ids(restore(w, "orders", Some(versions(0)), None)) shouldBe Seq(1L)
    ids(restore(w, "orders", None, Some("latest"))) shouldBe Seq(3L)
  }

  test("should restore a snapshot's version of a table whose later versions expired") {
    val root =
      s"target/engine-lstore-restore/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
    // Every file in a partition set. Another process has none of them in memory
    def open() = new LogWarehouse(root, LogWarehouse.openOrCreate(root), maxInlineFileBytes = 0)
    val w      = open()
    w.setRetention(None, Some(0.0), Some(1), Some(0.0))
    w.replace("t", schema, rows(1))
    val v1 = w.createSnapshot("s")
    w.replace("t", schema, rows(2))
    w.drop("t")
    expire(w)
    dataFiles(w) shouldBe 1
    ids(restore(open(), "t", Some(v1), None)) shouldBe Seq(1L)
    expire(open())
    ids(open().table("t")) shouldBe Seq(1L)
  }

end LogCatalogRestoreTest
