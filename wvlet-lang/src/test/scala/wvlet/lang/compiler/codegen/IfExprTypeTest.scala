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

import wvlet.uni.test.UniTest
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv

class IfExprTypeTest extends UniTest:
  private def generateSQL(wv: String, dbType: DBType): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val unit     = CompilationUnit.fromWvletString(wv)
    val result   = compiler.compileSingleUnit(unit)
    GenSQL.generateSQL(unit)(using result.context)

  private val query =
    """from [[1, 'a']] as t(x, s)
      |select u = if x = 1 then s else 'n'
      |select l = u.length
      |""".stripMargin

  test("should call length on a string produced by if-then-else for Trino") {
    val trino = generateSQL(query, DBType.Trino).replaceAll("\\s+", " ")
    trino shouldContain "length(u) as l"
    trino shouldNotContain "cardinality"
  }

  test("should call length on a string produced by if-then-else for DuckDB") {
    generateSQL(query, DBType.DuckDB).replaceAll("\\s+", " ") shouldContain "length(u) as l"
  }

  private val nestedQuery =
    """from [[1, 'a']] as t(x, s)
      |select u = if x = 1 then s else (if x = 2 then null else null)
      |select l = u.length
      |""".stripMargin

  test("should preserve NullType for nested null-only conditional branches") {
    val trino = generateSQL(nestedQuery, DBType.Trino).replaceAll("\\s+", " ")
    trino shouldContain "length(u) as l"
    trino shouldNotContain "cardinality"
    generateSQL(nestedQuery, DBType.DuckDB).replaceAll("\\s+", " ") shouldContain "length(u) as l"
  }

end IfExprTypeTest
