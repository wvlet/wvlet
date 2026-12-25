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

import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.TableWriter.AlterOp
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.test.UniTest

/**
  * Writes through the engine compact an L-Store catalog once its inline rows pass the warehouse's
  * budget (`log_catalog_compaction`); reads and pruning see the same files after it
  */
class LogCatalogRootsTest extends UniTest:
  private val schema = Schema(IndexedSeq(Field("id", PType.Int64)))

  private def rows(ids: Long*): Seq[Batch] = Seq(
    Batch(Array(Vec.fromValues(PType.Int64, ids)), ids.size)
  )

  // A table of five appends, with a 1-byte compaction budget
  private def appended(): LogWarehouse =
    val root =
      s"target/engine-lstore-roots/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
    val w = new LogWarehouse(root, LogWarehouse.openOrCreate(root), compactionBytes = 1)
    w.replace("t", schema, rows(1, 2))
    (1 to 4).foreach(i => w.append("t", schema, rows(i * 10, i * 10 + 1)))
    w.refresh()
    w

  private def ids(t: TableSource): Seq[Long] =
    t.scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(b.column(0).get(_).asInstanceOf[Long]))
      .toSeq
      .sorted

  private def pruned(w: LogWarehouse): Seq[String] = w
    .table("t")
    .asInstanceOf[LogTable]
    .pruned(ParquetFilter.col("id") >= 30L)
    .asInstanceOf[LogTable]
    .logFiles
    .map(_.path)

  // A write through the engine: setting a default keeps the rows
  private def write(engine: WvletEngine, w: LogWarehouse): Unit =
    engine.catalog.register(w.table("t"))
    TableWriter(engine, Some(w)).alterTable("t", Seq(AlterOp.SetDefault("id", 0L, PType.Int64)))
    w.refresh()

  test("compact after a write past the budget, with the same reads") {
    val w      = appended()
    val before = (ids(w.table("t")), pruned(w))
    before._2.size shouldBe 2
    w.catalog.root shouldBe None
    write(WvletEngine(), w)
    w.catalog.root.isDefined shouldBe true
    w.catalog.inlineBytes shouldBe 0
    (ids(w.table("t")), pruned(w)) shouldBe before
    // Another process adopts the root when it opens the database
    val other = LogWarehouse(w.root)
    other.catalog.root shouldBe w.catalog.root
    (ids(other.table("t")), pruned(other)) shouldBe before
  }

  test("never compact with log_catalog_compaction off, or under the budget") {
    val w   = appended()
    val off = WvletEngine().withOptimizer(
      OptimizerOptions().withDisabled(Optimization.LogCatalogCompaction)
    )
    write(off, w)
    w.catalog.root shouldBe None
    val root  = s"${w.root}-big"
    val under = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
    under.replace("t", schema, rows(1))
    under.compactIfDue() shouldBe None
  }

end LogCatalogRootsTest
