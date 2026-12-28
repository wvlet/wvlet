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
import wvlet.lang.test.WvletDITest

/** `map(...)` returns the same rows after it is printed and converted. See also DuckDBMapTest */
class TrinoMapTest extends WvletDITest:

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

  private def rows(sql: String): List[List[Any]] =
    dep[TrinoConnector]
      .asSqlConnector
      .execute(s"select json_format(cast(m as json)) from (${sql})")
      .rows
      .map(_.values.toList)
      .toList

  test("should keep the rows of a map") {
    for sql <- MapQueries.queries ++ MapQueries.trinoQueries do
      val expected = rows(sql)
      expected.size shouldBe 1
      (sql, rows(MapQueries.printed(sql, Trino))) shouldBe (sql, expected)
      (sql, rows(MapQueries.throughWvlet(sql, Trino))) shouldBe (sql, expected)
  }

  test("should read pairs of a key and a value") {
    for (sql, same) <- MapQueries.pairs do
      val expected = rows(same)
      (sql, rows(MapQueries.printed(sql, Trino))) shouldBe (sql, expected)
      (sql, rows(MapQueries.throughWvlet(sql, Trino))) shouldBe (sql, expected)
  }

  test("should leave errors to Trino") {
    for sql <- MapQueries.rejected do
      intercept[Exception](rows(sql))
      intercept[Exception](rows(MapQueries.printed(sql, Trino)))
  }

end TrinoMapTest
