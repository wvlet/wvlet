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

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.uni.test.UniTest

/** A window of SQL's WINDOW clause is printed where it is used, for every target */
class WindowClauseSqlTest extends UniTest:

  private val t = "(values (1, 'a'), (2, 'b')) t(id, k)"

  private def sqlFor(db: DBType, sql: String): String =
    val unit   = CompilationUnit.fromSqlString(sql)
    val result = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = db))
      .compileSingleUnit(unit)
    result.failureReport.headOption.foreach((_, e) => throw e)
    val ctx = result.context.withCompilationUnit(unit).newContext(Symbol.NoSymbol)
    GenSQL.generateSQL(unit)(using ctx).replaceAll("\\s+", " ")

  test("write out the windows of a WINDOW clause") {
    Seq(DBType.DuckDB, DBType.Trino, DBType.Snowflake, DBType.Hive).foreach { db =>
      val sql = sqlFor(
        db,
        s"""select sum(id) over w as a, max(id) over (v order by id desc) as b from ${t}
           |window v as (partition by k), w as (v order by id)""".stripMargin
      )
      sql shouldContain "sum(id) over (partition by k order by id)"
      val nulls =
        if db == DBType.Hive then
          " nulls last"
        else
          ""
      sql shouldContain s"max(id) over (partition by k order by id desc${nulls})"
      sql.contains("window") shouldBe false
    }
  }

  test("reject a window that is not defined") {
    intercept[WvletLangException](
      sqlFor(DBType.DuckDB, s"select sum(id) over v from ${t} window w as ()")
    ).getMessage shouldContain "window v is not defined"
  }

  test("print unnest in a select list") {
    sqlFor(DBType.DuckDB, "select 1 as id, UNNEST([1, 2]) as e") shouldContain "([1, 2]) as e"
  }

end WindowClauseSqlTest
