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

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.model.plan.Query
import wvlet.uni.test.UniTest

class TrinoDivisionTest extends UniTest:
  private def generate(unit: CompilationUnit, dbType: DBType): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val result   = compiler.compileSingleUnit(unit)
    GenSQL.generateSQL(unit)(using result.context).toLowerCase.replaceAll("\\s+", " ")

  private def flow(wv: String, dbType: DBType = DBType.Trino): String = generate(
    CompilationUnit.fromWvletString(wv),
    dbType
  )

  test("should keep the fraction of a division of integers in a flow") {
    flow("select 7 / 2 as x") shouldContain "cast(7 as double) / 2"
    flow("from [[7, 2]] as t(a, b) select x = (a + 1) / (b + 1)") shouldContain
      "cast((a + 1) as double) / (b + 1)"
    flow("from [[7, 2]] as t(a, b) select x = a / b / 2") shouldContain "cast(a as double) / b / 2"
    flow("from [[7, 2]] as t(a, b) select x = 10 - a / b") shouldContain
      "10 - cast(a as double) / b"
  }

  test("should drop the fraction in div, also of sums and next to a division") {
    val t = "from [[7, 2]] as t(a, b) select x = "
    flow(s"${t}a.div(b)") shouldContain "(a / b)"
    flow(s"${t}a.div(b)") shouldNotContain "double"
    flow(s"${t}(a + 1).div(b + 1)") shouldContain "((a + 1) / (b + 1))"
    flow(s"${t}a.div(b) / b") shouldContain "cast((a / b) as double) / b"
  }

  test("should keep the fraction in the body of a def") {
    val q = "def ratio(a: int, b: int) = a / b\nfrom [[7, 2]] as t(a, b) select x = ratio(a, b)"
    flow(q) shouldContain "as double) / "
  }

  test("should type the division of integers as a double") {
    val unit     = CompilationUnit.fromWvletString("select 7 / 2 as x")
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.Trino))
    compiler.compileSingleUnit(unit)
    var types = List.empty[String]
    unit
      .resolvedPlan
      .traverse { case q: Query =>
        types = q.relationType.fields.map(_.dataType.typeName.name).toList
      }
    types shouldBe List("double")
  }

  test("should leave other divisions as they are") {
    flow("select 7.5 / 2 as x") shouldNotContain "double"
    flow("select 7 / 2 as x", DBType.DuckDB) shouldNotContain "cast"
  }

  test("should keep the division of Trino in SQL text") {
    generate(CompilationUnit.fromSqlString("select 7 / 2 as x"), DBType.Trino) shouldNotContain
      "double"
  }

  test("should keep the integer division of SQL converted to Wvlet") {
    def converted(sql: String, dbType: DBType = DBType.Trino) = WvletGenerator(
      CodeFormatterConfig(sqlDBType = dbType),
      fromSQL = true
    ).print(ParserPhase.parseOnly(CompilationUnit.fromSqlString(sql)))
    converted("select a / b as x from t") shouldContain "sql\"("
    converted("select a / b as x from t", DBType.DuckDB) shouldNotContain "sql\""
    converted("select a / 2.0 as x from t") shouldNotContain "sql\""
    converted("select cast(a as double) / b as x from t") shouldNotContain "sql\""
  }

end TrinoDivisionTest
