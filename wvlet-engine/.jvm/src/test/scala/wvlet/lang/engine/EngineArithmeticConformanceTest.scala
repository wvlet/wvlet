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
  * Division by zero, the text of -0.0, and IN over an empty list, compared with DuckDB
  */
class EngineArithmeticConformanceTest extends UniTest:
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

  test("division by zero gives an infinity or NaN") {
    check(
      "select 1 / a as x, -1 / a as y, 0 / a as z from (values (0)) as t(a)",
      "select cast('1' as double) % a as x from (values (cast('0' as double))) as t(a)",
      "select cast('-1' as double) / a as x, a / a as y from (values (cast('-0.0' as double))) as t(a)",
      "select 1.5 / a as x from (values (0.0)) as t(a)",
      "select a / 0 as x from (values (1.5)) as t(a)",
      "select cast(a as bigint) / 0 as x from (values (1)) as t(a)",
      "select a / b as x from (values (1, 0), (2, 1)) as t(a, b) where b = 0"
    )
  }

  test("// and % by zero fail for integers, decimals, and doubles") {
    Seq(
      "select 1 % a as x from (values (0)) as t(a)",
      "select 1 // a as x from (values (0)) as t(a)",
      "select cast(1 as bigint) % a as x from (values (cast(0 as bigint))) as t(a)",
      "select 1.5 % a as x from (values (0.0)) as t(a)",
      "select 1.5 // a as x from (values (0.0)) as t(a)",
      "select cast(1 as decimal(20,0)) % a as x from (values (cast(0 as decimal(20,0)))) as t(a)",
      "select cast(1.5 as double) // a as x from (values (cast(0 as double))) as t(a)",
      "select mod(7, a) as x from (values (0)) as t(a)"
    ).foreach { q =>
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      d shouldContain "Division by zero"
      e shouldContain "Division by zero"
    }
  }

  test("// and % by zero in rows a guard excludes, or by NULL, don't fail") {
    check(
      "select case when b <> 0 then a % b end as x, case when b <> 0 then a // b else -1 end as y from (values (7, 0), (7, 2)) as t(a, b)",
      "select a % b as x from (values (7, 0), (7, 2)) as t(a, b) where b <> 0",
      "select coalesce(case when b = 0 then -1 end, a % b) as x from (values (7, 0), (7, 2)) as t(a, b)",
      "select a % b as x, a // b as y from (values (7, cast(null as int))) as t(a, b)"
    )
  }

  test("INTEGER arithmetic stays INTEGER and fails past 32 bits") {
    Seq(
      "select a + 1 as x from (values (2147483647)) as t(a)",
      "select a * 2 as x from (values (2147483647)) as t(a)",
      "select a - 2 as x from (values (-2147483647)) as t(a)",
      "select sum(a + a) as x from (values (2000000000)) as t(a)"
    ).foreach { q =>
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      d shouldContain "Overflow"
      e shouldContain "out of the range"
    }
    check(
      "select a + 1 as x, typeof(a + 1) = 'INTEGER' or typeof(a + 1) = 'int' as y from (values (5)) as t(a)",
      "select a + b as x from (values (2147483647, cast(1 as bigint))) as t(a, b)",
      "select case when a < 2147483647 then a + 1 end as x from (values (2147483647), (5)) as t(a)",
      "select a * b as x from (values (46340, 46340), (cast(null as int), 2)) as t(a, b)",
      // A row the join drops doesn't fail, even when an aggregate could run before the join
      "select cast(sum(a.x * a.y) as bigint) as s from (values (1, 2, 3), (2, 100000, 100000)) as a(k, x, y) join (values (1)) as b(k) on a.k = b.k"
    )
  }

  test("AVG over no values stays NULL") {
    check(
      "select avg(a) as x from (values (cast(null as int))) t(a)",
      "select g, avg(a) as x from (values (1, cast(null as int)), (2, 3)) t(g, a) group by g order by g"
    )
  }

  test("-0.0 as text keeps its sign") {
    check(
      "select cast(a as varchar) as x from (values (cast('-0.0' as double))) as t(a)",
      "select cast(-1 * cast('0' as double) as varchar) as x",
      "select cast(-0.0 as varchar) as x"
    )
  }

  test("ROUND of a negative number to zero keeps the sign, near a midpoint too") {
    check(
      "select round(-0.4::double)::varchar as x",
      "select round(-0.49999999999999994::double)::varchar as x",
      "select round(-4.9999999999999995e-11::double, 10)::varchar as x",
      "select round(-4.0::double, -1)::varchar as x",
      "select round(0.49999999999999994::double)::varchar as x"
    )
  }

  test("IN over an empty list is NULL for NULL") {
    check(
      "select a in () as x, not a in () as y from (values (1), (null)) as t(a)",
      "select a from (values (1), (null)) as t(a) where not a in ()",
      "select a from (values (1), (null)) as t(a) where a not in ()"
    )
  }

end EngineArithmeticConformanceTest
