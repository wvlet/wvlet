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
  * `reachable` compiles to a keyed recursion on DuckDB, to a depth-bounded `UNION ALL` recursion on
  * Trino and Snowflake, and to an error elsewhere
  */
class ReachableSqlTest extends UniTest:
  private val edges = "from [['a', 'b'], ['b', 'c']] as e(src, dst)"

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

  test("should compile to a keyed recursion for DuckDB") {
    val q = sql(s"${edges} apply reachable(src, dst)", DBType.DuckDB)
    debug(q)
    q shouldContain "with recursive"
    q shouldContain "__rc(origin, node, depth) using key (origin, node)"
    q shouldContain "recurring.__rc"
    q shouldContain "where src is not null and dst is not null"
    q.contains("w.depth <") shouldBe false
  }

  test("should compile `apply reachable(...)` to the same SQL after `|`") {
    val applied = sql(s"${edges}\napply reachable(src, dst)\nwhere origin = 'a'", DBType.DuckDB)
    applied shouldBe
      sql(s"${edges} | apply reachable(src, dst) | where origin = 'a'", DBType.DuckDB)
  }

  test("should stop the rounds at max_depth") {
    val q = sql(s"${edges} apply reachable(src, dst, max_depth = 3)", DBType.DuckDB)
    q shouldContain "and w.depth < 3"
  }

  test("should fold a filter on origin into the seed rows") {
    val q = sql(
      s"${edges} apply reachable(src, dst) | where origin = 'a' and depth > 1",
      DBType.DuckDB
    )
    debug(q)
    q shouldContain "from __rc_edge where origin = 'a'"
    q shouldContain "depth > 1"
  }

  test("should keep a filter that reads other columns above the walks") {
    val q = sql(s"${edges} apply reachable(src, dst) | where origin = node", DBType.DuckDB)
    q.contains("from __rc_edge where") shouldBe false
    q shouldContain "where origin = node"
  }

  test("should keep a method call on another column above the walks") {
    val q = sql(s"${edges} apply reachable(src, dst) | where origin = node.lower()", DBType.DuckDB)
    q.contains("from __rc_edge where") shouldBe false
  }

  test("should compile to a depth-bounded union all for Trino and Snowflake") {
    for dbType <- Seq(DBType.Trino, DBType.Snowflake) do
      val q = sql(s"${edges} apply reachable(src, dst, max_depth = 5)", dbType)
      q shouldContain "union all"
      q shouldContain "where w.depth < 5"
      q shouldContain "min(depth) as depth from __rc group by origin, node"
      q.contains("using key") shouldBe false
  }

  test("should require max_depth on Trino and Snowflake") {
    for dbType <- Seq(DBType.Trino, DBType.Snowflake) do
      val e = intercept[WvletLangException] {
        sql(s"${edges} apply reachable(src, dst)", dbType)
      }
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage shouldContain "max_depth"
  }

  test("should report engines without recursion") {
    val e = intercept[WvletLangException] {
      sql(s"${edges} apply reachable(src, dst, max_depth = 2)", DBType.Hive)
    }
    e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
  }

  test("should reject a max_depth that is not a positive integer") {
    for arg <- Seq("max_depth = 0", "max_depth = 'x'", "depth => 2") do
      val e = intercept[WvletLangException] {
        sql(s"${edges} apply reachable(src, dst, ${arg})", DBType.DuckDB)
      }
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("should reject endpoints of different types") {
    val e = intercept[WvletLangException] {
      sql("from [[1, 'b']] as e(src, dst) apply reachable(src, dst)", DBType.DuckDB)
    }
    e.statusCode shouldBe StatusCode.TYPE_ERROR
  }

  test("should take its columns from an edge mapping") {
    val q = sql(
      s"""extend e as edge[string] = { def edge_src = src
         |  def edge_dst = dst
         | }
         |${edges} cast as e apply reachable(max_depth = 2)""".stripMargin,
      DBType.DuckDB
    )
    q shouldContain "select src, dst from"
    q shouldContain "w.depth < 2"
  }

end ReachableSqlTest
