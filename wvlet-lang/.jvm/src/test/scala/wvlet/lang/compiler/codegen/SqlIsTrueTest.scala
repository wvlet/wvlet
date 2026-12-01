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

import java.io.File
import java.nio.file.Files
import java.sql.DriverManager
import scala.util.Using

/**
  * `x is true` is never NULL in SQL. The engine's conformance tests run the generated SQL as their
  * oracle, so the results are compared with SQL that DuckDB reads as written
  */
class SqlIsTrueTest extends UniTest:
  // The driver isn't registered by itself in sbt's JVM, where these tests run
  Class.forName("org.duckdb.DuckDBDriver")
  private val duckdb = DriverManager.getConnection("jdbc:duckdb:")

  override def afterAll: Unit = duckdb.close()

  private def rows(sql: String): List[List[Any]] =
    Using.resource(duckdb.createStatement()) { st =>
      Using.resource(st.executeQuery(sql)) { rs =>
        val n = rs.getMetaData.getColumnCount
        Iterator
          .continually(rs.next())
          .takeWhile(identity)
          .map(_ => (1 to n).map(i => rs.getString(i)).toList)
          .toList
      }
    }

  private def compile(name: String, text: String, dbType: DBType): String =
    val unit     = CompilationUnit(SourceFile.fromString(name, text))
    val compiler = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("target"), dbType = dbType)
    )
    val result = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    GenSQL.generateSQL(unit)(using result.context)

  private def fromSql(text: String, dbType: DBType = DBType.DuckDB): String = compile(
    "q.sql",
    text,
    dbType
  )

  private def fromWv(text: String, dbType: DBType = DBType.DuckDB): String = compile(
    "q.wv",
    text,
    dbType
  )

  private val data =
    "(values (1, true, 1), (2, false, 2), (3, cast(null as boolean), cast(null as int))) t(id, x, n)"

  private val truthTests = List(
    "x is true",
    "x is not true",
    "x is false",
    "x is not false",
    "X IS NOT TRUE",
    "not x is true",
    "n = 1 is not true",
    "n > 1 is true and x is not true",
    "(n = 1 or x) is not false",
    "n is null is true",
    "n + 1 = 2 is false",
    "coalesce(x is true, true)",
    "x is true = false",
    "case when x is not true then true else false end",
    "(select max(v) = 1 from (values (1)) s(v)) is true",
    "(x or n = 1) is not distinct from true"
  )

  // Wvlet has no null-safe comparison to write these with
  private val distinctFroms = List(
    "n is distinct from 1",
    "n is not distinct from null",
    "n + 1 is distinct from 2",
    "not (n is distinct from 1)",
    "x or n is distinct from 1",
    "(case when n = 1 then 'a}' end) is distinct from 'a\"b'",
    "(n is distinct from 1) is distinct from x",
    "x is distinct from x is not true",
    "(select n is not distinct from 1) is true"
  )

  for
    c <- truthTests ++ distinctFroms;
    q <- List(
      s"select id, ${c} as c from ${data} order by id",
      s"select id from ${data} where ${c} order by id"
    )
  do
    test(s"return the rows of ${q}") {
      val expected = rows(q)
      val sql      = attempt(q)(fromSql(q))
      attempt(sql)(rows(sql)) shouldBe expected
    }

    if truthTests.contains(c) then
      test(s"return the same rows through Wvlet: ${q}") {
        val expected = rows(q)
        val wv       = attempt(q)(toWv(q))
        val sql      = attempt(wv)(fromWv(wv))
        attempt(s"${wv}\n${sql}")(rows(sql)) shouldBe expected
      }

  for db <- List(DBType.Trino, DBType.Snowflake, DBType.BigQuery, DBType.Hive) do
    test(s"keep NULL apart from false in the SQL for ${db}") {
      fromSql(s"select x is not true as c from ${data}", db).toLowerCase shouldContain
        "x is distinct from true"
    }

  test("keep is as = in Wvlet") {
    fromWv("from [[true]] as t(x) select (x is true) as c") shouldContain "x = true"
  }

  private def toWv(q: String): String =
    val unit = CompilationUnit(SourceFile.fromString("q.sql", q))
    WvletGenerator().print(wvlet.lang.compiler.parser.ParserPhase.parseOnly(unit))

  private def attempt[A](label: String)(body: => A): A =
    try
      body
    catch
      case e: Throwable =>
        fail(s"${e.getMessage}\n${label}")

end SqlIsTrueTest
