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
  * Calls of volatile functions give DuckDB's rows: each window call has its own draws, and lists of
  * draws keep their element type. Queries compare what doesn't depend on the drawn values
  */
class EngineVolatileConformanceTest extends UniTest:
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

  test("two window calls over a volatile function draw apart") {
    check(
      "select id_a = id_b as same from (select any_value(uuid()::varchar) over (partition by g) as id_a, any_value(uuid()::varchar) over (partition by g) as id_b from (values (1), (1)) as t(g))",
      "select count(distinct a) as n, count(distinct b) as m, min(a = b) as same from (select any_value(uuid()::varchar) over (partition by g) as a, any_value(uuid()::varchar) over (partition by g) as b from (values (1), (1), (2)) as t(g))",
      // A window over a column of draws is shared, as the column is
      "select a = b as same from (select max(r) over () as a, max(r) over () as b from (select random() as r from (values (1), (2)) as t(x)))",
      "select x = y as same from (select sum(g) over (partition by g) as x, sum(g) over (partition by g) as y from (values (1), (1)) as t(g))"
    )
  }

  test("a reduce over a list of draws or of decimals keeps the element type") {
    check(
      "select list_reduce(list_concat([random()], [random()]), lambda x, y: x + y) + 1 > 0 as ok",
      "select list_reduce(list_sort([random(), random()]), lambda x, y: x + y) + 1 > 0 as ok",
      "select list_reduce(list_reverse(list_distinct([random(), random()])), lambda x, y: x + y) + 1 > 0 as ok",
      "select list_reduce(list_slice([random(), random(), random()], 1, 2), lambda x, y: x + y) + 1 > 0 as ok",
      "select list_reduce(list_concat([random()], [1]), lambda x, y: x + y) + 1 > 0 as ok",
      "select list_reduce(list_concat([1.5], [2.5]), lambda x, y: x + y) + 1 as v",
      "select list_reduce([1.5, 2.25], lambda x, y: x + y) + 1 as v",
      "select reduce([1, 1000, 3], lambda x, y: x + y, 100) as a, reduce([1, 1e308, 3], lambda x, y: x + y, 100) as b",
      "select list_reduce([a, b], lambda x, y: x + y) + 1 as v from (values (1, 2), (3, 4)) as t(a, b)"
    )
  }

end EngineVolatileConformanceTest
