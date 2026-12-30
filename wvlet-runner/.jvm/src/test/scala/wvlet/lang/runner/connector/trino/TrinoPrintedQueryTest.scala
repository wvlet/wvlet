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
package wvlet.lang.runner.connector.trino

import wvlet.lang.compiler.DBType.Trino
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.connector.trino.TrinoConfig
import wvlet.lang.connector.trino.TrinoConnector
import wvlet.lang.runner.connector.MapQueries
import wvlet.lang.runner.connector.PrintedQueries
import wvlet.lang.test.WvletDITest

/** Printed queries return the rows of the query on Trino. See also DuckDBPrintedQueryTest */
class TrinoPrintedQueryTest extends WvletDITest:

  initDesign { d =>
    d.bindInstance[TestTrinoServer](new TestTrinoServer().withMemoryPlugin)
      .bindProvider { (server: TestTrinoServer) =>
        TrinoConfig(
          catalog = "memory",
          schema = "main",
          hostAndPort = server.address,
          useSSL = false,
          user = Some("test"),
          password = Some("")
        )
      }
  }

  private given QueryProgressMonitor = QueryProgressMonitor.noOp

  private def rows(sql: String): List[String] =
    dep[TrinoConnector]
      .asSqlConnector
      .execute(sql)
      .rows
      .map(_.values.map(_.getOrElse("null")).mkString(","))
      .toList

  test("should group by the expression of a name") {
    // The rows that DuckDB returns for the queries as they are
    val expected = List(List("1,5", "4,5"), List("2,2", "5,1"), List("1,5"))
    PrintedQueries.groupedByName.size shouldBe expected.size
    for (sql, result) <- PrintedQueries.groupedByName.zip(expected) do
      intercept[Exception](rows(sql))
      (sql, rows(MapQueries.printed(sql, Trino)).sorted) shouldBe (sql, result)
  }

  test("should keep the rows of steps after a WITH query") {
    // The rows that DuckDB returns. Trino has no WITH in parentheses
    val expected = List(List("5", "3"), List("3"))
    PrintedQueries.stepsAfterDefs.size shouldBe expected.size
    for (sql, result) <- PrintedQueries.stepsAfterDefs.zip(expected) do
      intercept[Exception](rows(sql))
      (sql, rows(MapQueries.printed(sql, Trino))) shouldBe (sql, result)
      (sql, rows(MapQueries.throughWvlet(sql, Trino))) shouldBe (sql, result)
  }

end TrinoPrintedQueryTest
