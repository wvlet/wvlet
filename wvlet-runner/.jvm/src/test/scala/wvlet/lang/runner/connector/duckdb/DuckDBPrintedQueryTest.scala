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
package wvlet.lang.runner.connector.duckdb

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.connector.duckdb.DuckDBConnector
import wvlet.lang.runner.connector.MapQueries
import wvlet.lang.runner.connector.PrintedQueries
import wvlet.uni.test.UniTest

/** Printed and converted queries return the same rows. See also TrinoPrintedQueryTest */
class DuckDBPrintedQueryTest extends UniTest:
  private given QueryProgressMonitor = QueryProgressMonitor.noOp

  private val db = DuckDBConnector(WorkEnv())

  override def afterAll: Unit = db.close()

  private def rows(sql: String, isOrdered: Boolean): List[String] = db.withConnection { conn =>
    val rs      = conn.createStatement().executeQuery(sql)
    val columns = rs.getMetaData.getColumnCount
    val result  = List.newBuilder[String]
    while rs.next() do
      result += (1 to columns).map(rs.getString(_)).mkString(",")
    if isOrdered then
      result.result()
    else
      result.result().sorted
  }

  private val ordered =
    PrintedQueries.stepsAfterDefs ++ PrintedQueries.stepsInDefs ++ PrintedQueries.stepsAfterLimit

  for sql <- PrintedQueries.groupedByName ++ ordered do
    test(s"should keep the rows of ${sql}") {
      val isOrdered = ordered.contains(sql)
      val expected  = rows(sql, isOrdered)
      expected shouldNotBe Nil
      // The text for Trino has the expression of a name in GROUP BY, which DuckDB reads as well
      for db <- List(DBType.DuckDB, DBType.Trino) do
        (db, rows(MapQueries.printed(sql, db), isOrdered)) shouldBe (db, expected)
      if PrintedQueries.stepsInDefs.contains(sql) then
        intercept[WvletLangException](MapQueries.throughWvlet(sql, DBType.DuckDB))
          .statusCode shouldBe StatusCode.NOT_IMPLEMENTED
      else
        rows(MapQueries.throughWvlet(sql, DBType.DuckDB), isOrdered) shouldBe expected
    }

end DuckDBPrintedQueryTest
