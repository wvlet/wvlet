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
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.catalog.WarehouseTable
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

/** The tables that a transaction block on a sibling warehouse starts with */
class LogWarehouseSiblingTest extends UniTest:
  private val schema = Schema(IndexedSeq(Field("v", PType.Int64)))

  private def row(v: Long): Seq[Batch] = Seq(Batch(Array(Vec.fromValues(PType.Int64, Seq(v))), 1))

  private def valuesOf(t: TableSource): Seq[Any] =
    t.scan(ScanSpec()).flatMap(b => (0 until b.size).map(b.column(0).get)).toSeq

  // The tables a new block of `w` reads
  private def blockTables(w: LogWarehouse): Map[String, WarehouseTable] =
    val s = w.sibling()
    try s.beginTransactionWithTables().map(t => t.name -> t).toMap
    finally s.endTransaction(publish = false)

  test("should list only the tables changed since the last block again") {
    val root =
      s"target/engine-lstore-sibling/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
    val w = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
    w.replace("a", schema, row(1))
    w.replace("b", schema, row(1))
    val first = blockTables(w)
    // Another warehouse on the catalog commits; `w` hasn't refreshed
    w.sibling().replace("b", schema, row(2))
    val second = blockTables(w)
    second("a") shouldBeTheSameInstanceAs first("a")
    valuesOf(second("b")) shouldBe Seq(2L)
    w.drop("a")
    blockTables(w).keySet shouldBe Set("b")
  }

  test("should not reuse the tables of another branch") {
    val root =
      s"target/engine-lstore-sibling/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
    val w = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
    w.replace("a", schema, row(1))
    w.catalog.createBranch("dev")
    blockTables(w)
    w.useBranch("dev")
    w.replace("a", schema, row(2))
    valuesOf(blockTables(w)("a")) shouldBe Seq(2L)
    w.useBranch("main")
    w.replace("a", schema, row(3))
    valuesOf(blockTables(w)("a")) shouldBe Seq(3L)
  }

  test("should finish schema and snapshot statements of an imported database another one changed") {
    val root =
      s"target/engine-lstore-sibling/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
    val log                         = LogWarehouse.openOrCreate(root)
    val w                           = new LogWarehouse(root, log, alias = Some("db"))
    val other                       = new LogWarehouse(root, log)
    var n                           = 0
    def behind[A](command: => A): A =
      n += 1
      other.replace(s"t${n}", schema, row(n))
      command
    behind(w.createSnapshot("month_close"))
    behind(w.createSchema("a"))
    behind(w.renameSchema("a", "b"))
    w.hasSchema("b") shouldBe true
    behind(w.dropSchema("b"))
    w.hasSchema("b") shouldBe false
    w.catalog.latest.snapshot("month_close").isDefined shouldBe true
    w.refresh()
    w.tables.map(_.name) shouldBe (1 to 4).map(i => s"db.main.t${i}")
  }

end LogWarehouseSiblingTest
