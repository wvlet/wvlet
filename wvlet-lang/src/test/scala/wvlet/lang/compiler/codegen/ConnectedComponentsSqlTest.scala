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
  * `connected_components` compiles to DuckDB's `WITH RECURSIVE … USING KEY`, and to an error for
  * engines without aggregating recursion
  */
class ConnectedComponentsSqlTest extends UniTest:
  private val edges = "from [[1, 2], [2, 3]] as e(src, dst)"

  private def sql(wv: String, dbType: DBType): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val unit     = CompilationUnit.fromWvletString(wv)
    val result   = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    GenSQL
      .generateSQL(unit)(using result.context)
      .linesIterator
      .filterNot(_.startsWith("--"))
      .map(_.trim)
      .mkString(" ")

  test("should compile to a min-label recursion for DuckDB") {
    val q = sql(s"${edges} apply connected_components(src, dst)", DBType.DuckDB)
    q shouldContain "with recursive"
    q shouldContain "__cc(node, component) using key (node)"
    q shouldContain "recurring.__cc"
    q shouldContain "where src is not null and dst is not null"
  }

  test("should nest the recursion as a subquery of later operators") {
    val q = sql(
      s"${edges} apply connected_components(src, dst) | where node != component | select node",
      DBType.DuckDB
    )
    q shouldContain "( with recursive"
    q shouldContain "where node != component"
  }

  test("should nest the recursion in the body of a with query") {
    val q = sql(
      s"with g as { ${edges} } from g apply connected_components(src, dst)",
      DBType.DuckDB
    )
    q shouldContain "from ( with recursive"
  }

  test("should report the engines that lack aggregating recursion") {
    for dbType <- Seq(DBType.Trino, DBType.Snowflake, DBType.Hive) do
      val e = intercept[WvletLangException] {
        sql(s"${edges} apply connected_components(src, dst)", dbType)
      }
      e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
      e.getMessage shouldContain dbType.toString
      e.getMessage shouldContain "Wvlet engine"
      e.getMessage shouldContain "for ... until"
  }

  test("should use a partial query of the same name instead of the operator") {
    val q = sql(
      s"""def connected_components(a: int, b: int) = select src + a + b as x
         |${edges} apply connected_components(1, 2)""".stripMargin,
      DBType.DuckDB
    )
    q shouldContain "src + 1 + 2"
    q.contains("recursive") shouldBe false
  }

end ConnectedComponentsSqlTest
