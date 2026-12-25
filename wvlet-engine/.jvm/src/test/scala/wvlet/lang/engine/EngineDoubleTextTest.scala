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

/** Doubles as text, text as doubles, and NaN, compared with DuckDB */
class EngineDoubleTextTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def check(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      def same =
        if d.startsWith("error:") then
          e.startsWith("error:")
        else
          d == e
      Option.when(!same)(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  test("should print doubles in fixed form from 1e-4 to below 1e16, and otherwise as 1.5e+16") {
    check(
      Seq(
        "1e15",
        "1e16",
        "1.5e16",
        "1.2345e-5",
        "0.0001",
        "0.00012345",
        "1e100",
        "1e-100",
        "1.7976931348623157e308",
        "12345678901234567.0",
        "123456789.125",
        "1e-7",
        "-1.5e20",
        "1234567.0",
        "-0.00001",
        "1e21",
        "2.5e-5",
        "0.1",
        "-0.0",
        "0.0005",
        "0.001",
        "-12.5",
        "9999999.5",
        "1e7 + 0.5"
      ).map(x => s"SELECT CAST(${x}::DOUBLE AS VARCHAR)")*
    )
  }

  test("should read inf, infinity, and nan with any case and sign") {
    check(
      Seq(
        "inf",
        "-inf",
        "+inf",
        "Infinity",
        "-infinity",
        "INF",
        "nan",
        "NaN",
        "+nan",
        " inf ",
        "infinit",
        "+-inf",
        "-+inf",
        "--inf",
        "-+nan",
        "+-infinity",
        "+-1",
        "-+1",
        "0.0005",
        "-12.5"
      ).map(x => s"SELECT TRY_CAST('${x}' AS DOUBLE)")*
    )
  }

  test("should count NaN as one value in histogram, and reject NaN seconds in make_timestamp") {
    check(
      "WITH d(v) AS (VALUES (1.0::DOUBLE), ('nan'::DOUBLE), ('nan'::DOUBLE), (1.0)) " +
        "SELECT cardinality(histogram(v))::INTEGER FROM d",
      "SELECT make_timestamp(2000, 1, 1, 12, 30, 'nan'::DOUBLE)",
      "SELECT make_timestamp(2000, 1, 1, 12, 30, 'inf'::DOUBLE)",
      "SELECT make_timestamp(2000, 1, 1, 12, 30, 1.5::DOUBLE)"
    )
  }

end EngineDoubleTextTest
