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

/** Aggregates over boolean and text arguments give DuckDB's rows, or fail where DuckDB does */
class EngineAggregateArgConformanceTest extends UniTest:
  private val runner = DifferentialRunner()

  private def rowsOf(text: String): String =
    if text.startsWith("error:") then
      "error"
    else
      text.substring(text.indexOf(':') + 1)

  private def check(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      Option.when(rowsOf(d) != rowsOf(e))(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  test("median of booleans and text is the lower middle value") {
    check(
      "select median(b) as x from (values (true), (false)) t(b)",
      "select median(b) as x from (values (true), (false), (true)) t(b)",
      "select median(s) as x from (values ('a'), ('b'), ('c'), ('d')) t(s)",
      "select g, median(s) as x from (values (1, 'a'), (1, 'b'), (2, 'z')) t(g, s) group by g order by g",
      "select median(b) over () as x from (values (true), (false)) t(b)",
      "select median(i) as x from (values (1), (2)) t(i)"
    )
  }

  test("avg, stddev, variance and quantile_cont of booleans fail") {
    check(
      "select avg(b) as x from (values (true), (false)) t(b)",
      "select stddev(b) as x from (values (true), (false)) t(b)",
      "select variance(b) as x from (values (true), (false)) t(b)",
      "select quantile_cont(b, 0.5) as x from (values (true), (false)) t(b)"
    )
  }

  test("bool_and and bool_or take booleans only") {
    check(
      "select bool_and(i) as x from (values (1), (0)) t(i)",
      "select bool_or(i) as x from (values (1), (0)) t(i)",
      "select bool_and(b) as a, bool_or(b) as b from (values (true), (false)) t(b)",
      "select bool_or(NULL) as x"
    )
  }

  test("median and quantile_cont of infinities") {
    check(
      "select median(x) as m from (values ('inf'::double)) t(x)",
      "select median(x) as m from (values ('-inf'::double), ('-inf'::double)) t(x)",
      "select quantile_cont(x, 0.75) as m from (values (1.0::double), ('inf'::double), ('inf'::double)) t(x)",
      "select median(x) as m from (values ('-inf'::double), ('inf'::double)) t(x)"
    )
  }

  test("mode and histogram count equal values as one, also NaN, lists, and intervals") {
    check(
      "select mode(x) as m from (values (1.0::double), ('nan'::double), ('nan'::double)) t(x)",
      "select mode(x) as m from (values ([1.0::double]), (['nan'::double]), (['nan'::double])) t(x)",
      "select mode(x) as m from (values (interval 5 day), (interval 1 month), (interval 30 day)) t(x)",
      "select histogram(x)::varchar as m from (values (1.0::double), ('nan'::double), ('nan'::double)) t(x)",
      "select cardinality(histogram(x))::integer as n from (values (interval 1 month), (interval 30 day)) t(x)",
      "select mode(x) as m from (values ('b'), ('a'), ('b'), (NULL)) t(x)"
    )
  }

end EngineAggregateArgConformanceTest
