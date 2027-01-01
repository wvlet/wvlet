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

/** The SQL of QUALIFY for targets with and without the clause */
class QualifySqlTest extends UniTest:

  private val t = "(values (1, 'a'), (2, 'b')) t(id, k)"

  private def sqlFor(db: DBType, sql: String): String =
    val unit   = CompilationUnit.fromSqlString(sql)
    val result = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = db))
      .compileSingleUnit(unit)
    result.failureReport.headOption.foreach((_, e) => throw e)
    val ctx = result.context.withCompilationUnit(unit).newContext(Symbol.NoSymbol)
    GenSQL.generateSQL(unit)(using ctx).replaceAll("\\s+", " ")

  private val first = "qualify row_number() over (partition by k order by id) = 1"

  test("keep QUALIFY where the target has it") {
    Seq(DBType.DuckDB, DBType.Snowflake, DBType.BigQuery).foreach { db =>
      sqlFor(db, s"select id from ${t} ${first} order by k") shouldContain " qualify row_number()"
    }
  }

  test("filter a subquery where the target has no QUALIFY") {
    Seq(DBType.Trino, DBType.Hive).foreach { db =>
      val sql = sqlFor(db, s"select id from ${t} ${first} order by k")
      // Hive reads a name that starts with an underscore only in backquotes
      def name(n: String) =
        if db == DBType.Hive then
          s"`${n}`"
        else
          n
      sql shouldContain s"= 1 as ${name("__wv_qualify")}"
      sql shouldContain s"where ${name("__wv_qualify")}"
      sql shouldContain s"order by ${name("__wv_sort1")}"
      sqlFor(db, s"select * from ${t} ${first}") shouldContain "select id, k from"
      sqlFor(db, s"select *, 1 as c from ${t} ${first}") shouldContain "select id, k, c from"
    }
  }

  test("write out the aliases inside a sort key") {
    sqlFor(DBType.Trino, s"select id * 2 as d from ${t} ${first} order by d + 1") shouldContain
      "(id * 2) + 1 as __wv_sort1"
  }

  test("sort distinct rows by the item that the key repeats, not by one that looks like it") {
    def sorted(items: String, key: String): String = sqlFor(
      DBType.Trino,
      s"select distinct ${items} from ${t} ${first} order by ${key}"
    )
    sorted("id::int as a, id::varchar as b", "id::varchar") shouldContain "order by 2"
    sorted("concat(k, 'x') as a, concat(k, 'X') as b", "concat(k, 'X')") shouldContain "order by 2"
    sorted("id + 1 as a, \"ID\" + 2 as b", "id + 2") shouldContain "order by 2"
  }

  test("ask for names where a subquery needs them") {
    def error(sql: String): String =
      intercept[WvletLangException](sqlFor(DBType.Trino, sql)).getMessage
    error(s"select id + 1 from ${t} ${first}") shouldContain "Add an alias"
    error(s"select id, k as id from ${t} ${first}") shouldContain "two columns are named id"
    error("select * from no_table qualify row_number() over (order by id) = 1") shouldContain
      "List them"
  }

end QualifySqlTest
