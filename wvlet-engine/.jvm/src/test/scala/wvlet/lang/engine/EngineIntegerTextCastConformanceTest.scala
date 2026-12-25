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
  * Casts to DuckDB's unsigned and 128-bit integer types and of hexadecimal and binary text to
  * integers give DuckDB's rows. Column types aren't compared: the engine holds them in wider ones
  */
class EngineIntegerTextCastConformanceTest extends UniTest:
  private val runner = DifferentialRunner()

  private def resultOf(q: String): (String, String) = runner.results(
    KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
  )

  private def rowsOf(text: String): String =
    if text.startsWith("error:") then
      "error"
    else
      text.substring(text.indexOf(':') + 1)

  private def check(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = resultOf(q)
      Option.when(rowsOf(d) != rowsOf(e))(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  test("UINT8 to UINT64 check their ranges") {
    check(
      "select '255'::uint8 as x",
      "select '256'::uint8 as x",
      "select try_cast('256' as uint8) as x",
      "select '65535'::uint16 as a, '4294967295'::uint32 as b",
      "select (-1)::uint64 as x",
      "select try_cast(-1 as uint32) as x",
      "select '1e2'::uint16 as a, '1.5'::uint8 as b"
    )
  }

  test("text exponents are 16-bit integers, as DuckDB reads them") {
    check(
      "select '1e-100000'::int as x",
      "select '0e32768'::int as x",
      "select '1e-32769'::decimal(4, 1) as x",
      "select '1e-32768'::int as a, '0e32767'::bigint as b, '1e-0000001'::int as c",
      "select try_cast('1e-100000' as int) as x"
    )
  }

  test("integer division and FLOAT precisions fail where DuckDB fails") {
    check(
      "select (-9223372036854775808)::BIGINT // (-1)::BIGINT as x",
      "select (-2147483648)::INT // (-1)::INT as x",
      "select (-9223372036854775808)::BIGINT % (-1)::BIGINT as x",
      "select cast(NULL as FLOAT(0)) as x",
      "select cast(NULL as FLOAT(54)) as x",
      "select cast(NULL as FLOAT(1.5)) as x",
      "select cast(1 as FLOAT(53)) as a, cast(1 as FLOAT(1)) as b"
    )
  }

  test("LEAST and GREATEST fail for types without a common one") {
    check(
      "select least(DATE '1992-01-01', 'hello', 123) as x",
      "select greatest(DATE '1992-01-01', 123) as x",
      "select least(1, NULL) as a, greatest(1, '2') as b, least(true, 1) as c"
    )
  }

  test("hexadecimal and binary text casts to integers") {
    check(
      "select '0x10'::int as a, '0b1010'::bigint as b, '0x1_0'::int as c",
      "select '0xFF'::uint8 as a, '0xFFFFFFFFFFFFFFFF'::uint64 as b",
      "select '0x7FFFFFFFFFFFFFFF'::bigint as x",
      "select '0x8000000000000000'::bigint as x",
      "select try_cast('0x100' as uint8) as a, try_cast('0b102' as int) as b",
      "select '0x'::int as x",
      "select '-0x10'::int as x",
      "select ' 0x10 '::int as x",
      "select '0x10'::double as x"
    )
  }

  test("128-bit integer types up to 38 digits, and INT128 as HUGEINT") {
    check(
      "select '7'::uhugeint as a, 1::int128 as b, '0.5'::uhugeint as c, '1e2'::uhugeint as d",
      "select (-42)::uhugeint as x",
      "select try_cast(-1 as uhugeint) as x",
      "select '0xFF'::uhugeint as x",
      "select 42::uhugeint + 1 as x",
      "select '0xFFFFFFFFFFFFFFFF'::uhugeint as x"
    )
    val big = "select '99999999999999999999'::int128 as x"
    resultOf(big)._2 shouldBe resultOf(big.replace("int128", "hugeint"))._2
  }

  test("a cast of a value to the NULL type fails") {
    check("""select 42::bigint::"null" as x""", """select 42::uhugeint::"null" as x""")
  }

  test("128-bit integers past 38 digits fail on the engine") {
    val (_, e) = resultOf("select '340282366920938463463374607431768211455'::uhugeint as x")
    e shouldContain "out of the range"
  }

end EngineIntegerTextCastConformanceTest
