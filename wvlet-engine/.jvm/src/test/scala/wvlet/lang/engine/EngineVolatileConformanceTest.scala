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

  test(
    "a group key over a volatile function is drawn once per row, also in a parallel aggregation"
  ) {
    // Enough rows for an aggregation that routes them to partitions by their keys
    def groups(calls: String, from: String): String =
      s"select count(*) as n, count(distinct g) as d, sum(c)::bigint as rows from (select (random() * 4)::int as g, count(*) as c, ${calls} from ${from} group by 1) s"
    check(
      groups("median(i) as m", "range(300000) t(i)"),
      groups("sum(i) as m", "range(300000) t(i)"),
      groups("count(distinct i) as m", "range(300000) t(i)"),
      "select count(*) as n, sum(c)::bigint as rows from (select i % 3 as k, (random() * 4)::int as g, count(*) as c, median(i) as m from range(300000) t(i) group by 1, 2) s",
      "select count(*) as n from (select distinct (random() * 4)::int as g from range(300000) t(i)) s"
    )
  }

  test("a volatile key of a rollup or of grouping sets is drawn once per row") {
    // One row per group and set. The input behind a sort with a limit isn't read in parallel
    val large = "(select i from range(400000) t(i) order by i limit 300000) t"
    check(
      Seq("range(300000) t(i)", large).flatMap(input =>
        Seq(
          s"select count(*) as n, sum(c)::bigint as rows from (select (random() * 4)::int as g, count(*) as c from ${input} group by rollup (1)) s",
          s"select count(*) as n, sum(c)::bigint as rows from (select i % 3 as k, (random() * 4)::int as g, count(*) as c from ${input} group by grouping sets ((1, 2), (1), ())) s"
        )
      )*
    )
  }

  // The engine's rows alone: DuckDB refuses window keys such as random()
  private def engineRows(q: String): String =
    runner.results(KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", ""))._2

  test("the first rows by a volatile key are a fair sample of all rows") {
    // The last 5 rows are a batch of their own: 40 samples of 10 rows keep 0.5 of them on average
    val input = "(select i from range(4096) t(i) union all select i + 4096 from range(5) t(i)) u"
    Seq(
      s"(select i, row_number() over (order by random()) as r from ${input}) s where r <= 10",
      s"(select i from ${input} order by random() limit 10) s"
    ).foreach { sample =>
      val kept = (0 until 40).count { _ =>
        !engineRows(s"select count(*) as n, count(*) filter (where i >= 4096) as m from ${sample}")
          .endsWith("(10, 0)")
      }
      kept < 10 shouldBe true
    }
  }

  test("a volatile window key is drawn once per row") {
    // Each partition has one first row
    engineRows(
      "select count(*) as n, count(distinct g) as d from (select (random() * 4)::int as g, i from range(300000) t(i)) s"
    ) shouldContain "(300000, 5)"
    engineRows(
      "select count(*) as n from (select row_number() over (partition by (random() * 4)::int order by i) as r from range(300000) t(i)) s where r = 1"
    ) shouldContain "(5)"
    // The columns of the input and of the other calls keep their places
    engineRows(
      "select i, r between 1 and 3 as ok, s from (select i, row_number() over (order by random()) as r, sum(i) over (order by i) as s from range(3) t(i)) q order by i"
    ) shouldContain "(0, boolean true, 0) (1, boolean true, 1) (2, boolean true, 3)"
  }

  test("a DISTINCT aggregate over a volatile expression draws it once per row") {
    // The input behind a sort with a limit isn't read in parallel, and its rows are then routed
    val large = "(select i from range(400000) t(i) order by i limit 300000) t"
    check(
      Seq("range(300000) t(i)", large).map(input =>
        s"select count(distinct floor(random() * 3)) as n, count(*) as c from ${input}"
      )*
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

  test("a volatile condition over a join keeps whole groups and filters each joined row") {
    check(
      // The counts of the groups it keeps are those without it
      "select count(*) filter (where c <> 1000) as cut from (select k, count(*) as c from (select i % 3 as k from range(3000) t(i)) group by k) g join (values (0), (1), (2)) d(j) on k = j where random() < (k + 1) * 0.3"
    )
    // Every key keeps one of its 1,000 joined rows
    check(
      "select count(*) as n from (select distinct a.k from (select i as k from range(100) t(i)) a join (select i % 100 as j from range(100000) t(i)) b on a.k = b.j where random() < 0.5)",
      "select count(distinct k) as n from (select k from (select i as k from range(100) t(i)) a left join (select i % 100 as k from range(100000) t(i)) b using (k) where random() < 0.5)"
    )
    // A draw per joined row keeps about half of 3,000 rows, and never all or none of a key's rows
    val q =
      "select count(distinct k) as keys, max(n) < 1000 as cut from (select k, count(*) as n from range(3000) e(i) join (values (0, 0.5), (1, 0.5), (2, 0.5)) r(k, rate) on i % 3 = k where random() < rate group by k)"
    val (_, e) = runner.results(
      KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
    )
    e shouldContain "(3, boolean true)"
  }

end EngineVolatileConformanceTest
