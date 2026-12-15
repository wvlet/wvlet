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
      "select -t as x from (values ((-128)::tinyint)) v(t)",
      "select i * 15::tinyint as x from (values (10::tinyint)) v(i)",
      "select a + b as x from (select 100::tinyint as a, 100::tinyint as b) t",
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

  test("a narrow signed integer with an unsigned one is computed wider") {
    same("select 100::tinyint + 200::utinyint x", "select 30000::smallint + 200::utinyint x")
  }

end EngineNarrowIntArithmeticTest
