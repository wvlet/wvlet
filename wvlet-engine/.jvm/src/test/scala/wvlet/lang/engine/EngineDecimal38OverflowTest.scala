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

/** A DECIMAL(38, 0) fails past 38 digits, as in DuckDB; a HUGEINT may pass them */
class EngineDecimal38OverflowTest extends UniTest:
  private val runner = DifferentialRunner()
  private val n38    = "99999999999999999999999999999999999999"

  private def results(q: String): (String, String) = runner.results(
    KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
  )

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

  test("DECIMAL(38, 0) arithmetic and rounding fail past 38 digits") {
    fails(
      s"select ${n38}::decimal(38,0) + 1::decimal(38,0) x",
      s"select ${n38}::decimal(38,0) + 1 x",
      s"select ${n38}::decimal(38,0) - (-1)::decimal(38,0) x",
      s"select -(${n38}::decimal(38,0)) - 1 x",
      s"select round(${n38}::decimal(38,0), -1) x",
      s"select round_even(99999999999999999999999999999999999995::decimal(38,0), -1) x"
    )
    same(
      s"select ${n38}::decimal(38,0) - 1 x",
      s"select round(99999999999999999999999999999999999994::decimal(38,0), -1) x",
      s"select (${n38}::decimal(38,0) - 1) / 2 x"
    )
  }

  test("an integer literal past BIGINT passes 38 digits, as DuckDB's HUGEINT does") {
    same(s"select ${n38} + 1 x")
  }

  test("adding an exponent literal does not fail, as DuckDB reads it as a DOUBLE") {
    val q      = s"select ${n38} + 2.5e1 x"
    val (d, e) = results(q)
    d.startsWith("error") shouldBe false
    e.startsWith("error") shouldBe false
  }

end EngineDecimal38OverflowTest
