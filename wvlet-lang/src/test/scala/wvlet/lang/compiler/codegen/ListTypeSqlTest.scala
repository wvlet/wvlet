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

/** DuckDB's list and array types after `::` are types, printed back as DuckDB reads them */
class ListTypeSqlTest extends UniTest:
  private def sql(q: String): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.DuckDB))
    val unit     = CompilationUnit.fromSqlString(q)
    val result   = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    GenSQL
      .generateSQL(unit)(using result.context)
      .linesIterator
      .filterNot(_.startsWith("--"))
      .map(_.trim)
      .mkString(" ")

  test("should print list, nested list, and fixed-size array types for DuckDB") {
    sql("select ['1', '2']::int[] as x") shouldContain "int[]"
    sql("select [[1, 2], [3]]::varchar[][] as x") shouldContain "string[][]"
    sql("select ['a', 'b', 'c']::varchar[3] as x") shouldContain "string[3]"
  }

end ListTypeSqlTest
