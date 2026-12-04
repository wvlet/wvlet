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
package wvlet.lang.compiler.codegen

import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.parser.WvletParser
import wvlet.lang.model.DataType.EmptyRelationType
import wvlet.lang.model.plan.Relation
import wvlet.lang.model.plan.TablePin
import wvlet.lang.model.plan.TableScan
import wvlet.uni.test.UniTest

/**
  * The SQL of a federated statement's remote parts, generated per connector dialect: a part may run
  * on a connector whose dialect differs from the one the statement was compiled for
  */
class FragmentSqlTest extends UniTest:

  private given Context = Context.NoContext

  private val dialects = List(DBType.DuckDB, DBType.Trino, DBType.Snowflake)

  private def fragment(wv: String): Relation =
    var r: Option[Relation] = None
    WvletParser(CompilationUnit.fromWvletString(wv))
      .parse()
      .traverseOnce { case q: Relation =>
        r = Some(q)
      }
    r.get

  test("should read a connector's table by its catalog, schema, and name in each dialect") {
    val scan = TableScan(
      TableName(Some("memory"), Some("main"), "orders"),
      EmptyRelationType,
      Nil,
      Span.NoSpan,
      connectorName = Some("east")
    )
    dialects.foreach { d =>
      val sql = GenSQL.generateFragmentSQL(scan, d)
      debug(s"${d}: ${sql}")
      sql shouldContain "select *"
      sql shouldContain "from memory.main.orders"
    }
  }

  test("should render literals of a part exactly in each dialect") {
    val q = fragment("""from orders
        |where price = 100.25 and id = 9007199254740993 and name = 'O''Brien'
        |  and note is null and paid = true""".stripMargin)
    dialects.foreach { d =>
      val sql = GenSQL.generateFragmentSQL(q, d)
      debug(s"${d}: ${sql}")
      sql shouldContain "100.25"
      sql shouldContain "9007199254740993"
      sql shouldContain "'O''Brien'"
      sql shouldContain "is null"
      sql shouldContain "true"
    }
  }

  test("should generate a pinned scan for its connector, not the statement's dialect") {
    val scan = TableScan(
      TableName(Some("iceberg"), Some("sales"), "orders"),
      EmptyRelationType,
      Nil,
      Span.NoSpan,
      connectorName = Some("td"),
      pin = Some(TablePin.AtVersion(120))
    )
    // Compiled for the wvlet engine, sent to Trino
    GenSQL.generateFragmentSQL(scan, DBType.Trino) shouldContain
      "from iceberg.sales.orders FOR VERSION AS OF 120"
    List(DBType.DuckDB, DBType.Snowflake).foreach { d =>
      val e = intercept[WvletLangException] {
        GenSQL.generateFragmentSQL(scan, d)
      }
      e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    }
  }

end FragmentSqlTest
