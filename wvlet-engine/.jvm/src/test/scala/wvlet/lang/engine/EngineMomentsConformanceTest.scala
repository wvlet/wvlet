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

/**
  * Higher moments give DuckDB's values. Results are rounded: the last digits of a double depend on
  * the order of summing
  */
class EngineMomentsConformanceTest extends UniTest:
  private val runner = DifferentialRunner()

  private def check(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      Option.when(d != e)(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  test("skewness and kurtosis of nearly equal values keep their precision") {
    check(
      "select round(skewness(x), 9) as s from (values (1000000.0), (1000000.0), (1000000.001)) as t(x)",
      "select round(kurtosis(x), 6) as k from (values (1000000.0), (1000000.0), (1000000.001), (1000000.002)) as t(x)",
      "select g, round(skewness(x), 9) as s from (values (1, 1.0), (1, 2.0), (1, 4.0), (2, 1e9), (2, 1e9), (2, 1e9 + 1)) as t(g, x) group by g order by g",
      "select round(skewness(x), 9) as s, round(kurtosis(x), 9) as k from (values (null), (1.0), (2.0), (3.0), (10.0)) as t(x)",
      "select skewness(x) as s, kurtosis(x) as k from (values (5.0), (5.0), (5.0), (5.0)) as t(x)",
      "select round(skewness(x) over (order by i rows between unbounded preceding and current row), 9) as s from (values (1, 1000000.0), (2, 1000000.0), (3, 1000000.001)) as t(i, x) order by i"
    )
  }

end EngineMomentsConformanceTest
