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

/** SQL's `x COLLATE name` reaches DuckDB as written, and is an error for other engines */
class CollateSqlTest extends UniTest:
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

  test("should pass a collation to DuckDB") {
    sql("select 'a' collate nocase = 'A' as b", DBType.DuckDB) shouldContain
      "'a' COLLATE nocase = 'A'"
    sql("select ['x' collate nocase] as a", DBType.DuckDB) shouldContain "['x' COLLATE nocase]"
    sql(
      "select min(s collate nocase.noaccent) as m from (values ('a')) t(s)",
      DBType.DuckDB
    ) shouldContain "min(s COLLATE nocase.noaccent)"
  }

  test("should keep parentheses around a collation that a postfix operator follows") {
    sql("select (s collate nocase)[1] as a from (values (['x'])) t(s)", DBType.DuckDB) shouldContain
      "(s COLLATE nocase)[1]"
  }

  test("should read collate as a column name when no collation follows") {
    sql("select collate from (values (1)) t(collate)", DBType.DuckDB) shouldContain "collate"
  }

  test("should reject a collation for Trino") {
    val e = intercept[WvletLangException] {
      sql("select 'a' collate nocase = 'A' as b", DBType.Trino)
    }
    e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    e.getMessage shouldContain "COLLATE nocase"
  }

end CollateSqlTest
