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
  * Aggregates of dates and timestamps follow DuckDB: AVG, MEDIAN, and QUANTILE_CONT give a
  * timestamp, and SUM, STDDEV, and VARIANCE fail
  */
class EngineTemporalAggregateTest extends UniTest:
  private val runner = DifferentialRunner()

  private def check(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      // Rows only: DuckDB names some types differently (timestamp_ns, timestamp with time zone)
      def rows(r: String) =
        if r.startsWith("error:") then
          "error"
        else
          r.substring(r.indexOf(':') + 1)
      Option.when(rows(d) != rows(e))(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  private val ts =
    "(values (timestamp '2024-02-29 12:00:00'), (timestamp '2024-03-01 00:00:01')) as t(a)"

  test("AVG of timestamps and dates is a timestamp") {
    check(
      s"select avg(a) as x from ${ts}",
      "select avg(a) as x from (values (cast('2024-02-29 12:00:00' as timestamp))) as t(a)",
      "select avg(a) as x from (values (timestamptz '2024-02-29 12:00:00+00'), (timestamptz '2024-03-01 00:00:00+00')) as t(a)",
      "select avg(a) as x from (values (date '2024-02-29'), (date '2024-03-01')) as t(a)",
      "select avg(a) as x from (values (timestamp '1960-02-29 12:00:00.000001'), (timestamp '1960-02-29 12:00:00.000002')) as t(a)",
      "select avg(a) as x from (values (cast(null as timestamp))) as t(a)",
      "select avg(distinct a) as x, count(*) as n from (values (timestamp '2024-02-29 12:00:00'), (timestamp '2024-02-29 12:00:00'), (timestamp '2024-03-01 00:00:01')) as t(a)",
      s"select avg(a) filter (where a > timestamp '2024-03-01') as x from ${ts}",
      "select median(x) as m from (values (timestamp '294247-01-10 04:00:54'), (timestamp '294247-01-10 04:00:54')) as t(x)",
      "select median(x) as m, quantile_cont(x, 0.25) as q from (values (timestamp '2024-01-01 00:00:00'), (timestamp '2024-01-01 00:00:00.000003'), (timestamp '2024-01-01 00:00:00.000010')) as t(x)",
      "select avg(a order by b) as x from (values (timestamp '2024-02-29 12:00:00', 2), (timestamp '2024-03-01 00:00:01', 1)) as t(a, b)",
      "select g, avg(a) as x from (values (1, timestamp '2024-02-29 12:00:00'), (1, null), (2, null)) as t(g, a) group by g order by g"
    )
  }

  test("MEDIAN and QUANTILE_CONT of timestamps and dates are timestamps") {
    check(
      "select median(a) as x from (values (date '2024-02-29'), (date '2024-03-01')) as t(a)",
      s"select quantile_cont(a, 0.5) as x, median(a) as m from ${ts}"
    )
  }

  test("SUM, STDDEV, and VARIANCE of dates, timestamps, and text fail") {
    check(
      "select sum(a) as x from (values (date '2024-02-29')) as t(a)",
      "select sum(a) as x from (values (timestamp '2024-02-29 12:00:00')) as t(a)",
      "select sum(a) as x from (values ('1')) as t(a)",
      "select avg(a) as x from (values ('1')) as t(a)",
      "select stddev(a) as x from (values (date '2024-02-29')) as t(a)",
      "select variance(a) as x from (values (timestamp '2024-02-29 12:00:00')) as t(a)",
      "select sum(a) over (order by i) as x from (values (1, date '2024-02-29')) as t(i, a)"
    )
  }

end EngineTemporalAggregateTest
