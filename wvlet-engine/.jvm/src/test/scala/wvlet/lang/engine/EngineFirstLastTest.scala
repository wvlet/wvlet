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
package wvlet.lang.engine

import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.KnownDifferences
import wvlet.uni.test.UniTest

/** first() and last() return the first and last values, NULLs included, as in DuckDB */
class EngineFirstLastTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def check(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      Option.when(d != e)(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  test("should return a NULL first or last value") {
    check(
      "SELECT first(x), last(x), any_value(x) FROM (VALUES (NULL::INTEGER), (1), (3)) t(x)",
      "SELECT first(x), last(x), any_value(x) FROM (VALUES (NULL::INTEGER[]), ([1, 2]), ([3])) t(x)",
      "SELECT g, first(x), last(x) FROM (VALUES (1, NULL::INTEGER), (1, 2), (2, 5), (2, NULL)) t(g, x) GROUP BY g ORDER BY g",
      "SELECT x, first(x) OVER (ORDER BY x NULLS FIRST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM (VALUES (NULL::INTEGER), (1)) t(x) ORDER BY x NULLS FIRST"
    )
  }

end EngineFirstLastTest
