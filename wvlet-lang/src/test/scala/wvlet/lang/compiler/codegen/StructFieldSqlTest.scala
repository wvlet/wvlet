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
import wvlet.uni.test.UniTest

/** What `a.b` names when a struct, a relation, and a method share a name */
class StructFieldSqlTest extends UniTest:

  private def sql(wv: String): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.DuckDB))
    val unit     = CompilationUnit.fromWvletString(wv)
    val result   = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    GenSQL.generateSQL(unit)(using result.context)

  test("should read a column of the relation t before a field of its column t") {
    sql("""model m = {
        |  from [[1, 'a']] as x(id, c)
        |  select {s: id} as t, c as s
        |}
        |
        |from m as t
        |select t.s.upper as u""".stripMargin) shouldContain "upper(t.s)"
  }

  test("should read a field named like an aggregation, and call one with parentheses") {
    val structs = "from [[1], [2]] as t(id)\nselect {max: id} as loc\n"
    sql(s"${structs}select loc.max as m") shouldContain "loc.max as m"
    sql(s"${structs}agg loc.max() as m") shouldContain "max(loc) as m"
  }

end StructFieldSqlTest
