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

/** The table functions `range` and `generate_series` return the rows that DuckDB returns */
class SeriesTableFunctionTest extends UniTest:

  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  /** The queries whose results on DuckDB and on the engine don't satisfy `expected` */
  private def check(queries: String*)(expected: (String, String) => Boolean): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      Option.when(!expected(d, e))(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  private def isError(result: String): Boolean = result.startsWith("error:")

  test("return DuckDB's rows") {
    check(
      "select * from range(3)",
      "select range from range(3)",
      "select t.range from range(3) t",
      "select n from range(3) t(n)",
      "select * from generate_series(3)",
      "select * from generate_series(1, 6, 2)",
      "select * from range(5, 1)",
      "select * from range(5, 1, -2)",
      "select * from range('3')",
      "select * from range(null)",
      "select * from range(1, null)",
      "select * from range((select 3))",
      "select * from range(9223372036854775806, 9223372036854775807)",
      "select * from generate_series(9223372036854775806, 9223372036854775807)",
      "select t.n, i from (values (2), (0), (3)) t(n), range(t.n) r(i) order by 1, 2",
      "select n, i from (values (2), (0)) t(n) left join range(n) r(i) on true order by 1, 2",
      "select a.i, b.i as j from range(4) a(i) join range(2, 9) b(i) on a.i = b.i order by 1",
      "select id, i from (values (1), (7)) t(id) left join range(5) r(i) on t.id = r.i order by 1",
      "select id, i from (values (1), (7)) t(id) right join range(3) r(i) on t.id = r.i order by 2",
      "select id, i from (values (1), (7)) t(id) full join range(3) r(i) on t.id = r.i order by 1, 2",
      // More rows than a batch of the operator holds
      "select count(*) as c, sum(i)::bigint as s, min(i) as l, max(i) as h from range(200000) t(i)",
      "select n, count(*) as c, max(i) as h from (values (70000), (3), (140000)) t(n), range(n) r(i) group by n order by n",
      "select * from range(date '2024-01-01', date '2024-01-04', interval 1 day)",
      "select * from generate_series(timestamp '2024-01-31', timestamp '2024-05-01', interval 1 month)",
      "select * from generate_series(date '2024-01-01', '2024-01-03', interval 12 hour)",
      "select * from range(timestamp '2024-01-31', timestamp '2024-01-01', interval 1 day)",
      // Stops early
      "select i from range(2000000000) t(i) limit 3",
      // Aggregates over a series: a median of decimals is cut to their scale
      "select median(i::decimal(4,1)) as a, median((-i)::decimal(9,2)) as b, median(i::decimal(38,1)) as c, median(i::hugeint) as d from range(10) t(i)",
      "select quantile_cont((-i)::decimal(4,1), 0.33) as a, quantile_cont(i::decimal(18,2), 0.3) as b, quantile_cont(i::decimal(38,2), 0.3) as c from range(10) t(i)",
      "select first_value(i respect nulls) over (order by i) as f from range(3) t(i)"
    )((d, e) => d == e && !isError(d))
  }

  test("reject what DuckDB rejects") {
    check(
      "select * from range(1, 5, 0)",
      "select * from range(1.5)",
      "select * from range(true)",
      "select * from range()",
      "select * from range(1, 2, 3, 4)",
      "select * from range(3, stop := 4)",
      "select * from (select '5'::varchar as s) t, range(s) r(i)",
      "select sum(i respect nulls) over () from range(3) t(i)",
      "select * from range(date '2024-01-01', date '2024-01-04')",
      "select * from range(timestamp '2024-01-01', timestamp '2024-01-04', interval 0 day)"
    )((d, e) => isError(d) && isError(e))
  }

end SeriesTableFunctionTest
