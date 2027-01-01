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

/** Casts of text to numbers and booleans, and of doubles to DECIMAL, compared with DuckDB */
class EngineTextAndDecimalCastTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def check(queries: Seq[String]): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      Option.when(d.startsWith("error:") || d != e)(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  private val numbers = Seq(
    // _ between digits, a suffix, hexadecimal, and the digits of other scripts
    "1_000",
    "1__0",
    "_1",
    "1_",
    "-1_0",
    "1_0.5",
    "1.5_0",
    "1._5",
    "1_.5",
    "1e1_0",
    "1.2_5e0_1",
    "1e_1",
    "5F",
    "5f",
    "10d",
    "5D",
    "0x1p3",
    "0x1F",
    "１２３",
    "12１",
    "٣",
    "１.5",
    // Controls
    " 12 ",
    "+5",
    "+ 5",
    "1.",
    ".5",
    ".",
    "2.5",
    "-2.5",
    "1e3",
    "1e",
    "inf",
    ""
  )

  private def column(texts: Seq[String]) = texts.map(t => s"('${t}')").mkString(", ")

  for to <- Seq("int", "bigint", "decimal(12,2)", "double", "float") do
    test(s"should read text as ${to} as DuckDB does") {
      check(
        s"select s, try_cast(s as ${to}) from (values ${column(numbers)}) t(s)" +:
          numbers.map(t => s"select try_cast('${t}' as ${to})")
      )
    }

  test("should read y and n as booleans, and no text with spaces") {
    val texts =
      Seq("y", "Y", "n", "N", "yes", "NO", "t", "F", "1", "0", "tRuE") ++
        Seq(" true ", "true ", " t", "on", "1.0", "")
    check(
      s"select s, try_cast(s as boolean) from (values ${column(texts)}) t(s)" +:
        texts.map(t => s"select try_cast('${t}' as boolean)")
    )
  }

  test("should round a double to a DECIMAL as DuckDB does") {
    val doubles = Seq("1.005", "0.285", "2.675", "1.15", "0.125", "-0.125", "2.345", "1234567.895")
    val values  = doubles.map(d => s"(${d}::double)").mkString(", ")
    check(
      Seq("decimal(10,2)", "decimal(10,0)", "decimal(18,17)", "decimal(38,20)").flatMap(t =>
        s"select x, try_cast(x as ${t}) from (values ${values}) t(x)" +:
          doubles.map(d => s"select try_cast(${d}::double as ${t})")
      ) ++
        Seq(
          "select 2.675::float::decimal(10,2), 0.1::float::decimal(38,20), 1e20::double::decimal(38,2)",
          "select x::decimal(10,0) as a, x::decimal(20,1) as b from (values (0.49999999999999994::double), " +
            "(-0.5::double), (0.5::double), (-2.5::double), (-0.04::double), (450359962.5::double), " +
            "(0::double)) t(x)",
          "select x::decimal(38,0) as a, x::decimal(38,2) as b from (values (9007199254740993::double), " +
            "(-9007199254740992::double), (90071992547409.915::double), (1e25::double)) t(x)",
          "select try_cast(99999999.995::double as decimal(10,2)), try_cast('nan'::double as decimal(10,2))"
        )
    )
  }

  test("should cast in a flow query as its SQL for DuckDB does") {
    Seq(
      "from [['1_000'], ['12']] as t(s) select s.to_int as i, s.to_double as d" -> "1000",
      "from [['y'], ['No']] as t(s) select s.to_boolean as b"                   -> "true",
      "from [[1.005], [2.675]] as t(x) select x.to_double::decimal[10,2] as d"  -> "2.68"
    ).foreach { (flow, value) =>
      val rows = FlowRows.engine(flow)
      rows.mkString shouldContain value
      rows shouldBe FlowRows.generated(flow)
    }
  }

end EngineTextAndDecimalCastTest
