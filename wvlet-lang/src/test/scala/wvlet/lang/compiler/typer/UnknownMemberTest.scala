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
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.uni.test.UniTest

/** A method that an array doesn't have is an error at compile time, on every target */
class UnknownMemberTest extends UniTest:

  private def sql(query: String, dbType: DBType = DBType.DuckDB): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val unit     = CompilationUnit.fromWvletString(query)
    val result   = compiler.compileSingleUnit(unit)
    result.failureReport.headOption.foreach((_, e) => throw e)
    GenSQL.generateSQL(unit)(using result.context)

  private def error(query: String, dbType: DBType = DBType.DuckDB): WvletLangException =
    intercept[WvletLangException](sql(query, dbType))

  test("report a method that an array doesn't have") {
    for t <- Seq(DBType.DuckDB, DBType.Trino, DBType.Wvlet) do
      val e = error("from [[[1, 2]]] as t(xs)\nselect xs.sqrt", t)
      e.statusCode shouldBe StatusCode.FUNCTION_NOT_FOUND
      e.getMessage shouldContain "'sqrt'"
    sql("from [[[1, 2]]] as t(xs)\nselect xs.size") shouldContain "xs"
    error("from [[[1, 2]]] as t(xs)\nselect xs.sqrt").getMessage shouldNotContain "group by"
    error("from [[[1, 2]]] as t(xs)\nselect xs.nosuch()", DBType.Wvlet).statusCode shouldBe
      StatusCode.FUNCTION_NOT_FOUND
  }

  test("pass a method call to a target that takes any function name") {
    // DuckDB has list_sum, which its catalog here lacks
    sql("from [[[1, 2]]] as t(xs)\nselect xs.list_sum()") shouldContain "list_sum"
  }

  test("accept members of values whose members aren't all known") {
    sql("from [[map {a: 1}]] as t(m)\nselect m.b")
    sql("from [['{\"a\": 1}'::json]] as t(j)\nselect j.b")
    sql("from no_such_table\nselect s.b, xs.sqrt")
    sql("from [[{a: 1}]] as t(s)\nselect s.a")
    // A relation alias is not a value
    sql("from [[1, [10]]] as t(id, xs)\ncross join unnest(xs) as u(x)\nselect t.id, x")
  }

end UnknownMemberTest
