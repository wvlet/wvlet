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

/** Arithmetic of TINYINT and SMALLINT fails past the type, as in DuckDB */
class EngineNarrowIntArithmeticTest extends UniTest:
  private val runner = DifferentialRunner()

  private def results(q: String): (String, String) = runner.results(
    KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
  )

  // The engine holds narrow values in wider types: compare the values
  private def values(r: String) = r.substring(r.indexOf(": ") + 2)

  private def same(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = results(q)
      Option.when(d.startsWith("error") || values(d) != values(e))(
        s"${q}\n  duckdb: ${d}\n  engine: ${e}"
      )
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  private def fails(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = results(q)
      Option.when(!d.startsWith("error") || !e.startsWith("error"))(
        s"${q}\n  duckdb: ${d}\n  engine: ${e}"
      )
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  test("TINYINT and SMALLINT + - * // fail past the type") {
    fails(
      "select 100::tinyint + 50::tinyint x",
      "select 100::tinyint + 50 x",
      "select -2::smallint - 32767::smallint x",
      "select 15000::smallint * 3::smallint x",
      "select (-128)::tinyint // (-1)::tinyint x",
      "select 100::tinyint - -50 x"
    )
    same(
      "select 100::tinyint + 27::tinyint x",
      "select 100::tinyint + 200 x",
      "select 100::tinyint + 1000::smallint x",
      "select 100::tinyint * 2.0 x",
      "select 100::tinyint / 3::tinyint x",
      "select 100::tinyint % 3::tinyint x, (-128)::tinyint % (-1)::tinyint y",
      "select 100::tinyint + 50::bigint x, 100::tinyint + 50::integer y",
      "select 30000::smallint + 2767 x, -(127::tinyint) y"
    )
  }

  test("negating the minimum INTEGER or BIGINT fails") {
    fails(
      "select -i as x from (values ((-2147483648)::integer)) v(i)",
      "select -b as x from (values ((-9223372036854775808)::bigint)) v(b)"
    )
    same(
      "select -i as x from (values ((-2147483647)::integer), (null)) v(i)",
      "select -b as x from (values ((-9223372036854775807)::bigint), (null)) v(b)"
    )
  }

  test(
    "a narrow signed integer with an unsigned one keeps the signed type only when it holds both"
  ) {
    same("select 100::tinyint + 200::utinyint x", "select 30000::smallint + 200::utinyint x")
    fails("select 32767::smallint + 1::utinyint x")
  }

  test(
    "a column of a union or VALUES whose first branch is narrow is as wide as its widest branch"
  ) {
    same(
      "select x + 50 as y from (select 100::tinyint as x union all select 1000) t",
      "select x + 50 as y from (values (100::tinyint), (1000)) v(x)"
    )
  }

  test("a sum of negations below a join skips the rows the join drops") {
    same("""select sum(-a.x) as s from (values (1, (-2147483648)::integer), (2, 5::integer)) a(k, x)
        |join (values (2)) b(k) on a.k = b.k""".stripMargin)
  }

end EngineNarrowIntArithmeticTest
