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
  * `interval_depth` and `interval_merge` compile to plain window-function SQL on every dialect, and
  * a partial query of the same name takes precedence
  */
class IntervalOperatorsSqlTest extends UniTest:
  private val jobs     = "from [[1, 5], [3, 7]] as jobs(started_at, ended_at)"
  private val dialects = Seq(DBType.DuckDB, DBType.Trino, DBType.Snowflake, DBType.Hive)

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

  test("should compile interval_depth to a running sum of boundary events") {
    for dbType <- dialects do
      val q          = sql(s"${jobs} apply interval_depth(started_at, ended_at)", dbType)
      val boundaries =
        if dbType == DBType.Hive then
          "cross join table(values (1), (-1)) as"
        else
          "cross join (values (1), (-1)) as"
      q shouldContain boundaries
      q shouldContain "where started_at is not null and ended_at is not null"
      q shouldContain "and started_at < ended_at"
      q shouldContain "rows between unbounded preceding and current row"
      q shouldContain "as depth"
  }

  test("should compile interval_merge to ranges from the max end of earlier intervals") {
    for dbType <- dialects do
      val q = sql(s"${jobs} apply interval_merge(started_at, ended_at)", dbType)
      q shouldContain
        "order by started_at, ended_at rows between unbounded preceding and 1 preceding"
      q shouldContain "as start_at"
      q shouldContain "as end_at"
      q shouldContain "as intervals"
  }

  test("should substitute expressions for the bounds") {
    val q = sql(s"${jobs} apply interval_depth(started_at * 10, ended_at * 10)", DBType.DuckDB)
    q shouldContain "started_at * 10 < ended_at * 10"
  }

  test("should take the bounds as named arguments") {
    sql(
      s"${jobs} apply interval_depth(interval_end = ended_at, interval_start = started_at)",
      DBType.DuckDB
    ) shouldBe sql(s"${jobs} apply interval_depth(started_at, ended_at)", DBType.DuckDB)
  }

  test("should prefer a partial query of the same name") {
    val q = sql(
      s"""def interval_depth(a: any, b: any) = select a as mine
         |${jobs} apply interval_depth(started_at, ended_at)""".stripMargin,
      DBType.DuckDB
    )
    q shouldContain "started_at as mine"
  }

  test("should report a wrong number of arguments") {
    val e = intercept[WvletLangException] {
      sql(s"${jobs} apply interval_merge(started_at)", DBType.DuckDB)
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "interval_merge takes 2 arguments (interval_start, interval_end)"
  }

  test("should compile window frames with bounds on either side of the current row") {
    def frame(rows: String): String = sql(
      s"${jobs} | select started_at.sum over (order by started_at rows ${rows}) as x",
      DBType.DuckDB
    )
    frame("[, -1]") shouldContain "rows between unbounded preceding and 1 preceding"
    frame("[-2, 3]") shouldContain "rows between 2 preceding and 3 following"
    frame("[1, 2]") shouldContain "rows between 1 following and 2 following"
    frame("[-3, -1]") shouldContain "rows between 3 preceding and 1 preceding"
  }

end IntervalOperatorsSqlTest
