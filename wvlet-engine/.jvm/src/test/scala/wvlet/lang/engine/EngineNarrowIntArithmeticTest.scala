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
      Option.when(!d.startsWith("error") || !e.matches("error: .*out of the range.*"))(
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

  test("a column keeps its narrow type through subqueries, CTEs, and unions of that type") {
    fails(
      "select a + b as x from (select 100::tinyint as a, 100::tinyint as b) t",
      "with t as (select 100::tinyint as a) select t.a * 2::tinyint as x from t",
      "with t(k) as (select 100::tinyint) select x.k + y.k as x from t x, t y",
      "select a + 100::tinyint as x from (select * from (select 100::tinyint as a) t) u where a > 0",
      "select -a as x from (select (-128)::tinyint as a union all select (-1)::tinyint) t",
      "select a + a as x from (select 200::utinyint as a) t",
      "select -t as x from (values ((-128)::tinyint)) v(t)",
      "select x + x as y from (select a as x from (select 100::tinyint as a) t group by a) u",
      "select x + x as y from (select max(a) as x from (select 200::utinyint as a) t) u",
      "select a + a as x from (select 100::tinyint as a) t join (select 100::tinyint as a) u using (a)",
      "select a + a as x from (select 100::tinyint as a) t join (select 100 as a) u using (a)"
    )
    same(
      "select a + b as x from (select 100::tinyint as a, 27::tinyint as b) t",
      "select a + 100::tinyint as x from (select 100::tinyint as a union all select 1000::smallint) t",
      "select a + 100::tinyint as x from (select 100::tinyint as a intersect select 100) t",
      "select a + b as x from (select 100::tinyint as a, 100 as b) t",
      "select sum(a) as x from (select 100::tinyint as a union all select 100::tinyint) t",
      "select a + a as x from (select a::integer as a from (select 100::tinyint as a) t) u",
      "select -t as x from (values ((-128)::tinyint), (-1000)) v(t)",
      "select a + a as x from (select 200::utinyint as a union all select 1000) t",
      "select a + a as x from (values (200::utinyint), (1000)) v(a)",
      "select a + a as x from (select 100::tinyint as a) t right join (select 100 as a) u using (a)",
      "select a + a as x from (select 100::tinyint as a) t full join (select 100 as a) u using (a)"
    )
  }

  test("a Parquet column has the integer type its file declares") {
    val dir  = java.nio.file.Files.createTempDirectory("wvlet-narrow")
    val file = dir.resolve("t.parquet")
    val conn = generated.DuckDB.connect()
    try generated
        .DuckDB
        .execute(
          conn,
          s"""copy (select 100::tinyint as t, 30000::smallint as s, 200::utinyint as ut,
             |60000::usmallint as us, 4000000000::uinteger as ui, 100 as i)
             |to '${file}' (format parquet)""".stripMargin
        )
    finally conn.close()
    fails(
      s"select t + 100::tinyint as x from '${file}'",
      s"select s + t * 300::smallint as x from '${file}'",
      s"select ut + ut as x from '${file}'",
      s"select us * 2 as x from '${file}'",
      s"select ui + ui as x from '${file}'",
      s"select x + x as y from (select t as x from '${file}') a"
    )
    same(
      s"select t + 27 as x, s + t as y, t + i as z, ui - 1 as u from '${file}'",
      s"select sum(t) + 100 as x, max(t) as y from '${file}'",
      s"select try_cast(i * 3 as tinyint) as x, try_cast(ui as uinteger) as y from '${file}'"
    )
  }

  test("a sum of negations below a join skips the rows the join drops") {
    same("""select sum(-a.x) as s from (values (1, (-2147483648)::integer), (2, 5::integer)) a(k, x)
        |join (values (2)) b(k) on a.k = b.k""".stripMargin)
  }

end EngineNarrowIntArithmeticTest
