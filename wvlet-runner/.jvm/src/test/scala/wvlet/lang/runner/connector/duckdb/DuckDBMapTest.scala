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

import wvlet.lang.compiler.DBType.DuckDB
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.connector.duckdb.DuckDBConnector
import wvlet.lang.runner.connector.MapQueries
import wvlet.uni.test.UniTest

import java.sql.SQLException

/** `map(...)` returns the same rows after it is printed and converted. See also the Trino test */
class DuckDBMapTest extends UniTest:
  private given QueryProgressMonitor = QueryProgressMonitor.noOp

  private val db = DuckDBConnector(WorkEnv())

  override def afterAll: Unit = db.close()

  // SQL that DuckDB runs as it is, where array(bigint) is bigint[]
  private def rows(sql: String): List[String] = db.withConnection { conn =>
    val rs     = conn.createStatement().executeQuery(sql)
    val result = List.newBuilder[String]
    while rs.next() do
      result += String.valueOf(rs.getObject(1))
    result.result()
  }

  private def direct(sql: String): List[String] = rows(sql.replace("array(bigint)", "bigint[]"))

  for sql <- MapQueries.queries do
    test(s"should keep the rows of ${sql}") {
      val expected = direct(sql)
      expected.size shouldBe 1
      (sql, rows(MapQueries.printed(sql, DuckDB))) shouldBe (sql, expected)
      (sql, rows(MapQueries.throughWvlet(sql, DuckDB))) shouldBe (sql, expected)
    }

  for (sql, same) <- MapQueries.pairs do
    test(s"should read pairs in ${sql}") {
      val expected = direct(same)
      (sql, rows(MapQueries.printed(sql, DuckDB))) shouldBe (sql, expected)
      (sql, rows(MapQueries.throughWvlet(sql, DuckDB))) shouldBe (sql, expected)
    }

  for sql <- MapQueries.rejected do
    test(s"should leave the error to DuckDB in ${sql}") {
      intercept[SQLException](direct(sql))
      intercept[SQLException](rows(MapQueries.printed(sql, DuckDB)))
    }

end DuckDBMapTest
