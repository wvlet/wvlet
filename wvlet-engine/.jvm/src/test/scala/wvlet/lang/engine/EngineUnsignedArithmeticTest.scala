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

/** Arithmetic of unsigned integers fails past the unsigned type, as in DuckDB */
class EngineUnsignedArithmeticTest extends UniTest:
  private val runner = DifferentialRunner()

  private def results(q: String): (String, String) = runner.results(
    KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
  )

  // The engine holds unsigned values in signed types: compare the values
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

  test("unsigned + - * fail past the unsigned type") {
    fails(
      "select 200::utinyint + 100::utinyint x",
      "select 1::ubigint - 2 x",
      "select cast(18446744073709551615 as ubigint) + 1 x",
      "select cast(1 as uinteger) - 2 x",
      "select 0::uhugeint - 1::uhugeint x",
      "select -(50::uhugeint) x",
      "select '34028236692093846346'::uhugeint * '33746074317682114556'::uhugeint x",
      "select a - b as x from (values (cast(1 as ubigint), cast(2 as ubigint))) t(a, b)"
    )
    same(
      "select 200::utinyint + 55::utinyint x",
      "select 2 - 1::ubigint x",
      "select -(0::utinyint) x",
      "select (1::ubigint + 1) * 2 x",
      "select 7::ubigint // 2 x, 7::ubigint % 2 y, 1::ubigint / 2 z",
      "select 1::uhugeint + 1::ubigint x",
      "select a - b as x from (values (cast(3 as ubigint), cast(2 as ubigint))) t(a, b)"
    )
  }

  test("unsigned with a signed integer is a signed type") {
    same(
      // A literal that doesn't fit the unsigned type is signed
      "select 1::utinyint + 300 x, 1::utinyint - -1 y",
      "select 1::ubigint + -1 x, 1::ubigint - 2::integer y",
      // No integer type holds a UHUGEINT and a signed integer: DOUBLE
      "select 10000000000000000000::uhugeint + 100::tinyint x",
      "select 10000000000000000000::uhugeint + -100000000000000000000 x",
      "select round('1329227995784915872903807060280344576'::uhugeint, 0) x",
      "select floor('1329227995784915872903807060280344576'::uhugeint) x"
    )
  }

end EngineUnsignedArithmeticTest
