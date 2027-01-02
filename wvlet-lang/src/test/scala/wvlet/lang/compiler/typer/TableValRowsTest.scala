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
package wvlet.lang.compiler.typer

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.uni.test.UniTest

/** The queries in the rows of a table val, which are resolved where the val is read */
class TableValRowsTest extends UniTest:

  private def newCompiler: Compiler = Compiler(CompilerOptions(workEnv = WorkEnv(".")))

  private def sqlOf(compiler: Compiler, query: String, definitions: String*): String =
    val unit   = CompilationUnit.fromWvletString(query)
    val units  = definitions.map(CompilationUnit.fromWvletString(_)).toList
    val result = compiler.compileMultipleUnits(units, unit)
    result.failureReport.values.foreach(e => throw e)
    GenSQL.generateSQL(unit)(using result.context)

  test("should resolve an operator and another val in the rows") {
    val sql = sqlOf(
      newCompiler,
      """def p = where id = 1
        |val w(id, b) = [[1, 'a'], [2, 'c']]
        |val v(id, n) = [[1, (from w apply p | count)]]
        |from v""".stripMargin
    )
    sql shouldContain "id = 1"
    sql shouldNotContain "from w"
  }

  test("should reject a val that reads itself") {
    List(
      "val v(n) = [[(from v select max(n))]]\nfrom v",
      "val v(n) = [[(from w select n)]]\nval w(n) = [[(from v select n)]]\nfrom v"
    ).foreach { query =>
      val e = intercept[WvletLangException](sqlOf(newCompiler, query))
      e.statusCode shouldBe StatusCode.CYCLIC_SYMBOL_REFERENCE
      e.getMessage shouldContain "reads itself"
    }
  }

  test("should not take the parameter of a model for a val that the rows read") {
    val sql = sqlOf(
      newCompiler,
      """val t(id) = [[1], [2]]
        |val counts(n) = [[(from t select count(*))]]
        |model m(t: any) = { from counts }
        |from m('x')
        |from counts""".stripMargin
    )
    sql shouldNotContain "from t"
  }

  test("should take the type of a column from all rows") {
    def sqls(columns: String, rows: String, select: String): List[String] = List(
      sqlOf(newCompiler, s"val t(${columns}) = ${rows}\nfrom t select ${select}"),
      sqlOf(newCompiler, s"from ${rows} as t(${columns}) select ${select}")
    )
    sqls("id, v", "[[1, null], [2, 'Abc']]", "v.lower").foreach(_ shouldContain "lower(v)")
    sqls("x", "[[1], [2.5]]", "x.to_int").foreach(_ shouldContain "trunc(x)")
    sqls("id, v", "[[1, null], [2, 'Abc'.lower]]", "v.upper").foreach(_ shouldContain "upper(v)")
    sqls("x", "[[null], [1], [2.5]]", "x.to_int").foreach(_ shouldContain "trunc(x)")
  }

end TableValRowsTest
