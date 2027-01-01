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
  * An error in a row that CASE, AND, OR, COALESCE, or if() excludes doesn't fail the query: as in
  * DuckDB, a guarded expression runs only on the rows that reach it (rule 1 of SQL semantics)
  */
class EngineGuardedErrorsTest extends UniTest:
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

  private val t   = "(values (1::bigint, 0), (-5::bigint, 2)) t(a, b)"
  private val big = "9223372036854775807"

  test("CASE evaluates a branch only on the rows that take it") {
    check(
      s"select case when b <> 0 then a + ${big} else 0 end as x from ${t}",
      s"select case when b = 0 then 0 else a + ${big} end as x from ${t}",
      s"select case when b <> 0 then a + ${big} end as x from ${t}",
      s"select case when b = 0 then 'z' when a + ${big} > 0 then 'p' else 'n' end as x from ${t}",
      s"select case when b <> 0 then a + ${big} when b = 0 then a * 2 end as x from ${t}"
    )
  }

  test("an aggregate of a CASE evaluates the value only on the rows that take it") {
    val text = "(values ('num', '1.5'), ('txt', 'abc'), ('num', '2')) t(kind, v)"
    val d    = "(values (6::bigint, 2::bigint), (1::bigint, 0::bigint)) t(a, b)"
    check(
      s"select sum(case when b <> 0 then a + ${big} end)::varchar as x from ${t}",
      s"select sum(case when kind = 'num' then cast(v as double) end) as x from ${text}",
      s"select kind, max(case when kind = 'num' then cast(v as double) end) as x from ${text} group by kind order by kind",
      s"select sum(case when b <> 0 then a // b end)::varchar as x from ${d}",
      // Shared by two aggregates
      s"select min(case when b <> 0 then a // b end) as x, max(case when b <> 0 then a // b end) as y from ${d}"
    )
  }

  test("AND and OR evaluate the right side only where the left doesn't decide") {
    check(
      s"select a from ${t} where b <> 0 and a + ${big} > 0",
      s"select a from ${t} where b = 0 or a + ${big} > 0 order by a",
      s"select b <> 0 and a + ${big} > 0 as x from ${t}",
      s"select b = 0 or a + ${big} > 0 as x from ${t}",
      // Shared subexpressions don't move a right side that can fail below the guard
      s"select a from ${t} where b <> 0 and (a + ${big})::varchar <> '' and (a + ${big})::varchar <> '0'"
    )
  }

  test("a constant that fails does so only when a row reaches it") {
    val bad = Seq(
      "cast('abc' as int)",
      "cast('2024-13-01' as date)",
      "cast('x' as double)",
      "date '2024-13-01'",
      "decimal 'abc'",
      "1::utinyint + decimal ''",
      "timestamp '2024-01-01 25:00:00'",
      "year(timestamp_s '2024-13-01 00:00:00')",
      "date '2024-01-01' < 'abc'",
      "d < 'abc'",
      "d in ('2024-01-01', 'abc')",
      "d between '2023-01-01' and 'abc'"
    )
    val rows = "(values (0, date '2024-01-01'), (1, date '2024-01-02')) t(i, d)"
    check(bad.map(b => s"select case when i >= 5 then ${b} end as x from ${rows}")*)
    check(bad.map(b => s"select ${b} as x from ${rows} where i > 9")*)
    for b <- bad do
      val q      = s"select ${b} as x from ${rows}"
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      (q, d.startsWith("error:"), e.startsWith("error:")) shouldBe (q, true, true)
  }

  test("a BETWEEN over another BETWEEN reads the rows that its guard selects") {
    val people =
      "(values (1, '', 0), (2, '10.00', 999), (3, '10.00', 40), (4, '10.00', 20)) t(id, amount, age)"
    val bucket =
      "case when (case when age between 0 and 120 then age else 0 end) between 18 and 25 then 0.9 else 1.0 end"
    val texts = "(values (0, 'x'), (1, '5'), (9, '5'), (4, '5')) t(x, s)"
    val inner = "(case when x between 0 and 9 then x else 0 end) between 3 and 5"
    check(
      s"select id, case when amount <> '' then cast(amount as decimal(10, 2)) * (${bucket}) end as price from ${people} order by id",
      s"select id, case when amount <> '' then cast(amount as decimal(10, 2)) * (case when age between 18 and 25 then 0.9 else 1.0 end) end as price from ${people} order by id",
      s"select x, case when s <> 'x' then cast(s as decimal(10, 2)) + (case when ${inner} then 1 else 0 end) end as y from ${texts} order by x",
      s"select x, case when s <> 'x' then cast(s as decimal(10, 2)) + (case when not (${inner}) then 1 else 0 end) end as y from ${texts} order by x"
    )
  }

  test("COALESCE and if() evaluate an argument only where it is needed") {
    check(
      s"select coalesce(b, a + ${big}) as x from ${t}",
      s"select coalesce(nullif(b, 0), a + ${big}) as x from (values (1::bigint, 3), (-5::bigint, null)) t(a, b)",
      s"select if(b <> 0, a + ${big}, 0) as x from ${t}"
    )
  }

  test("nested guards plan in linear time and fail promptly on an error in a needed row") {
    val ladder = (1 to 60).foldRight(s"a + ${big}")((k, e) => s"if(b <> ${k}, ${e}, ${k})")
    val (_, e) = runner.results(
      KnownDifferences.Entry(
        "ladder",
        "",
        KnownDifferences.Language.Sql,
        s"select ${ladder} as x from ${t}",
        "",
        ""
      )
    )
    e shouldContain "out of the range"
  }

  test("an error in a row the guard selects still fails") {
    Seq(
      s"select case when b = 0 then a + ${big} else 0 end as x from ${t}",
      s"select case when b = 0 then 0 when a < 0 then a else a + ${big} end as x from (values (1::bigint, 1)) t(a, b)",
      s"select coalesce(nullif(b, 0), a + ${big}) as x from ${t}",
      s"select max(case when b = 0 then a + ${big} end) as x from ${t}",
      // DuckDB folds `a + c > 0` into `a > -c`, so the guarded part reads the sum as text
      s"select b = 0 and (a + ${big})::varchar <> '' as x from ${t}",
      s"select b <> 0 or (a + ${big})::varchar <> '' as x from ${t}"
    ).foreach { q =>
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      d shouldContain "Overflow"
      e shouldContain "out of the range"
    }
  }

  test("an OR of ANDs evaluates a condition of its branches only where their guards hold") {
    val text = "(values ('a', '7'), ('b', '9'), ('c', 'zzz')) t(kind, v)"
    val five = "cast(v as int) > 5"
    check(
      s"select v from ${text} where (kind = 'a' and ${five}) or (kind = 'b' and ${five}) order by v",
      // Factored by the planner, as the branches have subqueries
      s"select v from ${text} where (kind = 'a' and ${five} and exists (select 1)) or (kind = 'b' and ${five} and exists (select 1)) order by v",
      // Nothing guards the condition of the first branch
      "select v from (values ('7', 'a'), ('9', 'b'), ('1', 'a')) t(v, kind) where (cast(v as int) > 5 and kind = 'a') or (cast(v as int) > 5 and kind = 'b') order by v"
    )
  }

  test("a correlated subquery finds its key in every branch of an OR") {
    val s  = "(values (1, 1, 10), (2, 1, 20), (3, 1, 40), (2, 2, 5)) s(a, k, v)"
    val t  = "(values (1), (2), (3)) t(k)"
    val on = "(s.a = 1 and s.k = t.k) or (s.a = 2 and s.k = t.k)"
    check(
      s"select k, (select max(s.v) from ${s} where ${on}) as x from ${t} order by k",
      s"select k from ${t} where exists (select 1 from ${s} where ${on}) order by k",
      s"select k from ${t} where 20 in (select s.v from ${s} where ${on}) order by k"
    )
  }

  test("an OR of ANDs over a join evaluates a condition only where its guards hold") {
    // DuckDB fails on both: it moves the guarded condition
    def rows(q: String) =
      runner.results(KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", ""))._2
    rows(
      "select v from (values ('2', 'x'), ('0', 'y'), ('5', 'x')) t(v, w) where (cast(v as int) > 0 and 10 // cast(v as int) > 1) or (cast(v as int) > 0 and w = 'y') order by v"
    ) shouldContain "(2) (5)"
    rows(
      "select a.id from (values (1, '7'), (2, 'x')) a(id, s) join (values (1, 'n'), (2, 's')) b(id, kind) on a.id = b.id where (b.kind = 'n' and cast(a.s as int) > 3) or (b.kind = 's' and a.s = 'x') order by 1"
    ) shouldContain "(1) (2)"
  }

end EngineGuardedErrorsTest
