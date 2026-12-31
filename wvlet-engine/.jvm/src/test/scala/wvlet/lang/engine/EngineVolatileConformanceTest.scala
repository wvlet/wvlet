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

  test("a BETWEEN draws its operand once per row") {
    // Two draws would keep 18,000 and 82,000 rows
    check(
      "select count(*) between 9000 and 11000 as ok from range(100000) where random() between 0.1 and 0.2",
      "select count(*) between 89000 and 91000 as ok from range(100000) where random() not between 0.1 and 0.2",
      "select count(*) filter (where b) between 9000 and 11000 as ok from (select random() between 0.1 and 0.2 as b from range(100000))",
      "select count(*) between 9000 and 11000 as ok from range(100000) where case when range >= 0 then random() between 0.1 and 0.2 end"
    )
  }

  test("a BETWEEN over a volatile operand compares FLOAT as other comparisons do") {
    check(
      "select (0.7 + 0 * floor(random()))::float between 0.7 and 0.8 as a, (0.1 + 0 * floor(random()))::decimal(2, 1) between 0.1::float and 0.1::float as b, (0.1 + 0 * floor(random()))::decimal(2, 1) between 0.1::float and 0.5 as c, (0.7 + 0 * floor(random()))::decimal(2, 1) between 0 and 0.7::float as d",
      "select (1 + floor(random())) between null and 0 as a, (1 + floor(random())) between null and 2 as b, (1 + floor(random())) not between 1 and 1 as c"
    )
  }

end EngineVolatileConformanceTest
