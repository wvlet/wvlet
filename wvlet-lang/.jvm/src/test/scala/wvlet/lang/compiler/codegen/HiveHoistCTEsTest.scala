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
import wvlet.uni.test.UniTest

import java.sql.Connection
import java.sql.DriverManager

/**
  * The WITH clauses of a query for Hive are at the top of the statement, and the query keeps its
  * rows. DuckDB runs the SQL for Hive, whose syntax HiveSyntaxTest checks
  */
class HiveHoistCTEsTest extends UniTest:

  private def rowsOf(conn: Connection, sql: String): Seq[Seq[String]] =
    val rs      = conn.createStatement().executeQuery(sql)
    val columns = rs.getMetaData.getColumnCount
    Iterator
      .continually(rs)
      .takeWhile(_.next())
      .map(r => (1 to columns).map(r.getString))
      .toSeq
      .sortBy(_.mkString(","))

  private def withClauses(sql: String): Int = "\\bwith\\b".r.findAllIn(sql).size

  test("move CTEs out of subqueries and keep the rows") {
    Class.forName("org.duckdb.DuckDBDriver")
    val conn = DriverManager.getConnection("jdbc:duckdb:")
    try
      conn
        .createStatement()
        .execute("create table people as select * from (values (1), (2), (3)) t(id)")
      HiveCTEs
        .queries
        .foreach { q =>
          val sql = HiveCTEs.hiveSQL(q)
          debug(sql)
          withClauses(sql) shouldBe 1
          sql.linesIterator.filterNot(_.startsWith("--")).next() shouldContain "with "
          rowsOf(conn, sql) shouldBe rowsOf(conn, q)
        }
    finally
      conn.close()
  }

  test("move the CTEs of a model out of a subquery") {
    val sql = HiveCTEs.generate(CompilationUnit.fromWvletString("""model m = {
        |  with a as { from [[1]] as t(y) }
        |  from a
        |}
        |
        |from [[1], [2]] as s(id)
        |where id in (from m select y)""".stripMargin))
    withClauses(sql) shouldBe 1
    sql.replaceAll("\\s+", " ") shouldContain "in ( select y from a as m )"
  }

  test("rename a CTE whose name a raw SQL text reads as a table") {
    val sql = HiveCTEs.generate(CompilationUnit.fromWvletString("""model m = {
        |  with orders as { from [[1]] as t(id) }
        |  from orders
        |}
        |
        |from sql"select * from orders"
        |where id in (from m select id)""".stripMargin))
    sql.replaceAll("\\s+", " ") shouldContain "with orders_1 as ("
    sql shouldContain "select * from orders"
  }

  test("put the WITH clause before INSERT") {
    HiveCTEs
      .inserts
      .foreach { q =>
        val sql = HiveCTEs.hiveSQL(q)
        sql.linesIterator.filterNot(_.startsWith("--")).next() shouldContain "with "
        withClauses(sql) shouldBe 1
        sql.replaceAll("\\s+", " ") shouldContain ") insert into z"
      }
  }

end HiveHoistCTEsTest
