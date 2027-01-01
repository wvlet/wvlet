/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.compiler.codegen

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Catalog.CreateMode
import wvlet.lang.catalog.Catalog.TableColumn
import wvlet.lang.catalog.Catalog.TableDef
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.Catalog.TableSchema
import wvlet.lang.catalog.InMemoryCatalog
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.model.DataType
import wvlet.uni.test.UniTest

/** Operators over texts with a declared length, as the columns of Trino's tables are */
class SizedTextTest extends UniTest:

  private def sql(select: String, dbType: DBType): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val catalog  = InMemoryCatalog("memory", Nil, dbType)
    catalog.createSchema(TableSchema(Some("memory"), "main"), CreateMode.CREATE_IF_NOT_EXISTS)
    catalog.createTable(
      TableDef(
        TableName(Some("memory"), Some("main"), "t"),
        List("a" -> "varchar(20)", "b" -> "varchar(20)", "code" -> "char(2)", "day" -> "date").map(
          (name, tpe) => TableColumn(name, DataType.parse(tpe))
        )
      ),
      CreateMode.CREATE_IF_NOT_EXISTS
    )
    compiler.setDefaultCatalog(catalog)
    val unit   = CompilationUnit.fromWvletString(s"from t ${select}")
    val result = compiler.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    GenSQL.generateSQL(unit)(using result.context).replaceAll("\\s+", " ")

  for dbType <- List(DBType.Trino, DBType.DuckDB, DBType.Hive) do
    test(s"should join texts with a declared length by +: ${dbType}") {
      for e <- List("a + b", "a + code", "code + a", "code + code", "code + 1", "a + 1", "a + '-'")
      do
        val text = sql(s"select ${e} as x", dbType)
        text shouldContain "concat("
        text.contains(" + ") shouldBe false
    }

  test("should compare texts with a declared length with others") {
    sql("where a < 'b' and code >= b", DBType.Trino) shouldContain "a < 'b'"
    sql("where day < a", DBType.Trino) shouldContain "day < a"
  }

  test("should not join a date with a text") {
    for text <- List("a", "code") do
      val e = intercept[WvletLangException](sql(s"select day + ${text} as x", DBType.Trino))
      e.statusCode shouldBe StatusCode.TYPE_ERROR
  }

end SizedTextTest
