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

import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogOperation
import wvlet.lang.lstore.LogValue.*
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

class LogCatalogSchemasTest extends UniTest:
  private val cols = Seq(ColumnDef("id", "int"))

  private def committed(r: CommitResult): Long =
    r match
      case CommitResult.Committed(seq) =>
        seq
      case other =>
        fail(s"Expected a commit: ${other}")

  test("should create and drop a schema with its table") {
    val c = LogCatalog.create(MemoryLogStorage())
    committed(c.commit(Seq(CreateTable("t", cols))))
    committed(c.commit(Seq(CreateSchema("s"), CreateTable("t", cols, Some(LogId.created(0))))))
    val s = c.latest.schemaRows.head._1
    val t = c.latest.tableId(Some(s), "t").get
    committed(c.commit(Seq(DropTable(t), DropSchema(s))))
    c.latest.schemaRows shouldBe Nil
  }

  test("should compare schema names ignoring ASCII case only") {
    val c = LogCatalog.create(MemoryLogStorage())
    committed(c.commit(Seq(CreateSchema("Sales"), CreateSchema("É"))))
    c.commit(Seq(CreateSchema("SALES"))).isInstanceOf[CommitResult.Conflict] shouldBe true
    c.commit(Seq(CreateSchema("MAIN"))).isInstanceOf[CommitResult.Conflict] shouldBe true
    committed(c.commit(Seq(CreateSchema("é"))))
  }

  test("should keep the hash of a database without schemas") {
    val c = LogCatalog.create(MemoryLogStorage())
    committed(c.commit(Seq(CreateTable("t", cols))))
    val before = CatalogStateHash.of(c.latest)
    committed(c.commit(Seq(CreateSchema("s"))))
    (CatalogStateHash.of(c.latest) == before) shouldBe false
    committed(c.commit(Seq(DropSchema(c.latest.schemaRows.head._1))))
    CatalogStateHash.of(c.latest) shouldBe before
  }

  test("should encode a table of main with a nil schema") {
    CatalogCodec.encode(CreateTable("t", Nil)) shouldBe
      LogOperation(1, Seq(StringValue("t"), ArrayValue(Nil), NullValue))
    Seq(None, Some(LogId(2, 0, 0))).foreach { schema =>
      val op = RenameTable(LogId(1, 0, 0), "u", schema)
      CatalogCodec.encode(op).fields.size shouldBe 3
      CatalogCodec.decode(CatalogCodec.encode(op)) shouldBe op
    }
  }

  test("should stage tables of a schema the changeset creates") {
    val c  = LogCatalog.create(MemoryLogStorage())
    val tx = c.begin()
    val s  = tx.stage(Seq(CreateSchema("s")))
    tx.stage(Seq(CreateTable("t", cols, Some(LogId.created(s)))))
    tx.tableRef("t", Some(LogId.created(s))).isDefined shouldBe true
    tx.tableRef("t").isDefined shouldBe false
  }

end LogCatalogSchemasTest
