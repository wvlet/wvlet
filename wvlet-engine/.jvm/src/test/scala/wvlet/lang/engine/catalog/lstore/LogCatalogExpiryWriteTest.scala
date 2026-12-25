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

import wvlet.lang.api.WvletLangException
import wvlet.lang.api.StatusCode
import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.TableWriter.AlterOp
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import scala.jdk.CollectionConverters.*

/**
  * Writes through the engine expire an L-Store database once they retire more than the warehouse's
  * budget of data files (`log_catalog_expiry`); the latest rows read the same after it
  */
class LogCatalogExpiryWriteTest extends UniTest:
  private val schema = Schema(IndexedSeq(Field("id", PType.Int64)))

  private def rows(ids: Long*): Seq[Batch] = Seq(
    Batch(Array(Vec.fromValues(PType.Int64, ids)), ids.size)
  )

  // A table replaced five times, keeping only its last version, with a 1-byte expiry budget
  private def replaced(
      expiryBytes: Long = 1,
      expiryFiles: Long = LogWarehouse.DefaultExpiryFiles
  ): LogWarehouse =
    val root =
      s"target/engine-lstore-expiry/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
    val w =
      new LogWarehouse(
        root,
        LogWarehouse.openOrCreate(root),
        expiryBytes = expiryBytes,
        expiryFiles = expiryFiles
      )
    w.setRetention(None, Some(0.0), Some(1))
    (1 to 5).foreach(i => w.replace("t", schema, rows(i)))
    w.refresh()
    // Quick commits get times ahead of the clock, and expiry keeps a version until its time passed
    val last = w.catalog.latest.commits.map(_._2.timeMillis).max
    while System.currentTimeMillis() <= last do
      Thread.sleep(1)
    w

  private def ids(t: TableSource): Seq[Long] =
    t.scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(b.column(0).get(_).asInstanceOf[Long]))
      .toSeq
      .sorted

  private def dataFiles(w: LogWarehouse): Int =
    val walk = Files.walk(Paths.get(w.root, "data"))
    try walk.iterator().asScala.count(_.toString.endsWith(".parquet"))
    finally walk.close()

  test("should fail changes() clearly when the files it needs have expired") {
    val root = s"target/engine-lstore-expiry/changes-${System.nanoTime()}"
    // Partition sets for every write, which expiry deletes with their files
    val w = new LogWarehouse(root, LogWarehouse.openOrCreate(root), maxInlineFileBytes = 0)
    w.replace("t", schema, rows(1))
    w.append("t", schema, rows(2))
    w.createSnapshot("s")
    (3 to 5).foreach(i => w.replace("t", schema, rows(i)))
    w.catalog.expire(Some(RetentionPolicy(0, 1)), System.currentTimeMillis() + 1000).partitionSets >
      0 shouldBe true
    val head                              = w.catalog.head
    def expired(from: Long, net: Boolean) =
      val e = intercept[WvletLangException](w.changesTable("t", from, head, net, Nil, "c"))
      e.statusCode shouldBe StatusCode.VERSION_EXPIRED
      e.getMessage
    expired(1, net = true) shouldContain "Version 1 of t has expired"
    // The snapshot retains version 2, but not the files that came and went after it
    expired(2, net = false) shouldContain "net: true"
    w.changesTable("t", 2, head, net = true, Nil, "c").scan(ScanSpec()).map(_.size).sum shouldBe 3
  }

  // A write through the engine, which changes only the table's properties
  private def write(engine: WvletEngine, w: LogWarehouse): Unit =
    engine.catalog.register(w.table("t"))
    TableWriter(engine, Some(w)).alterTable("t", Seq(AlterOp.SetDefault("id", 0L, PType.Int64)))
    w.refresh()

  test("expire after a write past the budget, keeping the latest rows") {
    val w = replaced()
    dataFiles(w) shouldBe 5
    write(WvletEngine(), w)
    dataFiles(w) shouldBe 1
    ids(w.table("t")) shouldBe Seq(5L)
    w.catalog.floor.floor shouldBe w.catalog.head
  }

  test("expire after a write that retired more files than the budget, whatever their bytes") {
    val w = replaced(expiryBytes = Long.MaxValue, expiryFiles = 3)
    write(WvletEngine(), w)
    dataFiles(w) shouldBe 1
    ids(w.table("t")) shouldBe Seq(5L)
  }

  test("keep files while the retired files stay within both budgets") {
    val w = replaced(expiryBytes = Long.MaxValue, expiryFiles = 4)
    write(WvletEngine(), w)
    dataFiles(w) shouldBe 5
  }

  test("never expire with log_catalog_expiry off") {
    val w   = replaced()
    val off = WvletEngine().withOptimizer(
      OptimizerOptions().withDisabled(Optimization.LogCatalogExpiry)
    )
    write(off, w)
    dataFiles(w) shouldBe 5
    w.expireNow().files shouldBe 4
    dataFiles(w) shouldBe 1
  }

end LogCatalogExpiryWriteTest
