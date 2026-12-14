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

/** Quantiles with an ORDER BY inside the call, compared with DuckDB */
class EngineQuantileOrderTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def sameAsDuckDB(q: String): Unit =
    val (d, e) = runner.results(
      KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
    )
    e shouldBe d

  private val t       = "(VALUES (1, 4), (2, 3), (3, 2), (4, 1)) t(x, y)"
  private val numbers = (0 until 500).map(i => s"(${i})").mkString("(VALUES ", ", ", ")")

  test("should take the quantile from the largest value with one descending key") {
    Seq(
      "SELECT quantile_cont(x, 0.0 ORDER BY x DESC) FROM (VALUES (1), (2), (2), (NULL)) t(x)",
      "SELECT quantile_disc(x, 0.0 ORDER BY x DESC) FROM (VALUES (1), (2), (2), (NULL)) t(x)",
      s"SELECT quantile_cont(x, 0.25 ORDER BY x DESC) FROM ${t}",
      s"SELECT quantile_disc(x, 0.25 ORDER BY y DESC) FROM ${t}",
      s"SELECT x % 2 g, quantile_cont(x, 0.25 ORDER BY x DESC) FROM ${t} GROUP BY 1 ORDER BY 1",
      s"SELECT quantile_cont(x, 0.25 ORDER BY x DESC) FILTER (WHERE x > 1) FROM ${t}",
      "SELECT quantile_disc(s, 0.25 ORDER BY s DESC) FROM (VALUES ('a'), ('b'), ('c'), ('d')) t(s)",
      s"SELECT r % 3 AS g, quantile_disc(r, 0.1 ORDER BY r DESC) AS q FROM (SELECT a.n * 500 + b.n AS r FROM ${numbers} a(n), ${numbers} b(n)) GROUP BY 1 ORDER BY 1"
    ).foreach(sameAsDuckDB)
  }

  test("should keep the quantile with other ORDER BY clauses") {
    Seq(
      s"SELECT quantile_disc(x, 0.25 ORDER BY y) FROM ${t}",
      s"SELECT quantile_disc(x, 0.25 ORDER BY x DESC, y DESC) FROM ${t}",
      s"SELECT quantile(x, 0.25 ORDER BY x DESC) FROM ${t}",
      "SELECT median(x ORDER BY x DESC) FROM (VALUES ('a'), ('b'), ('c'), ('d')) t(x)",
      "SELECT quantile_disc(DISTINCT x, 0.5 ORDER BY y) FROM (VALUES (1, 1), (1, 2), (5, 3), (9, 4)) t(x, y)",
      "SELECT quantile_disc(DISTINCT x, 0.5 ORDER BY y DESC) FROM (VALUES (1, 1), (1, 2), (5, 3), (9, 4)) t(x, y)"
    ).foreach(sameAsDuckDB)
  }

end EngineQuantileOrderTest
