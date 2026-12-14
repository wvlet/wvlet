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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.uni.test.UniTest

/**
  * A stdlib function called with ORDER BY or DISTINCT in its arguments keeps them: DuckDB gets the
  * plain call, and engines that name the function otherwise get an error
  */
class MethodCallArgOrderSqlTest extends UniTest:
  private def sql(q: String, dbType: DBType): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val unit     = CompilationUnit.fromSqlString(q)
    val result   = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    GenSQL
      .generateSQL(unit)(using result.context)
      .linesIterator
      .filterNot(_.startsWith("--"))
      .map(_.trim)
      .mkString(" ")

  private val t = "from (values (1), (2), (3)) t(a)"

  test("should keep the ORDER BY of a method call's arguments for DuckDB") {
    sql(s"select (a).string_agg(',' ORDER BY a DESC) as s ${t}", DBType.DuckDB) shouldContain
      "string_agg((a), ',' order by a desc)"
    sql(s"select a.string_agg(',' ORDER BY a DESC) as s ${t}", DBType.DuckDB) shouldContain
      "string_agg(a, ',' order by a desc)"
  }

  test("should put DISTINCT before the receiver") {
    sql(s"select a.string_agg(DISTINCT ',') as s ${t}", DBType.DuckDB) shouldContain
      "string_agg(distinct a, ',')"
  }

  test("should keep the ORDER BY of a bare call") {
    sql(s"select ntile(2 ORDER BY a) over (order by a) as n ${t}", DBType.DuckDB) shouldContain
      "ntile(2 order by a)"
  }

  test("should reject an argument ORDER BY for an engine that names the function otherwise") {
    val e = intercept[WvletLangException] {
      sql(s"select a.string_agg(',' ORDER BY a DESC) as s ${t}", DBType.Trino)
    }
    e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    e.getMessage shouldContain "has no translation to"
  }

end MethodCallArgOrderSqlTest
