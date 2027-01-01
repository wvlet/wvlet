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

import wvlet.lang.engine.expr.TextFunctions
import wvlet.uni.test.UniTest

/** upper, lower, logarithms, and replace, compared with DuckDB in SQL and in flow queries */
class EngineCaseLogReplaceTest extends UniTest:
  test("should map every code point alone to the one of its case") {
    for
      upper <- Seq(true, false)
      cp    <- 0 to Character.MAX_CODE_POINT
    do
      val s        = String(Character.toChars(cp))
      val expected =
        if !upper then
          Character.toLowerCase(cp)
        else if cp == 'ß' then
          'ẞ'.toInt
        else
          Character.toUpperCase(cp)
      if TextFunctions.mapCase(s"a${s}b", upper) !=
          TextFunctions.mapCase("a", upper) +
          String(Character.toChars(expected)) + TextFunctions.mapCase("b", upper)
      then
        fail(f"U+${cp}%X, upper = ${upper}")
  }

  private def same(sql: String): Unit =
    (sql, FlowRows.engineSql(sql)) shouldBe (sql, FlowRows.duckdb(sql))

  private def sameFlow(flow: String): Unit =
    (flow, FlowRows.engine(flow)) shouldBe (flow, FlowRows.generated(flow))

  private val words = Seq(
    "Straße",
    "ﬁn",
    "ΟΔΥΣΣΕΥΣ",
    "İstanbul",
    "ısı",
    "é",
    "ǆ",
    "ŉ",
    "𐐨𐐀",
    "abc",
    "",
    "ẞß"
  )

  test("should map the case of each code point as DuckDB does") {
    val values = words.map(w => s"('${w}')").mkString(", ")
    same(s"select s, upper(s) as u, lower(s) as l from (values ${values}) t(s)")
    words.foreach(w => same(s"select upper('${w}') as u, lower('${w}') as l"))
    sameFlow(
      s"from [${words
          .map(w => s"['${w}']")
          .mkString(", ")}] as t(s) select s, s.upper as u, s.lower as l"
    )
  }

  test("should map every letter of the older scripts as DuckDB does") {
    // Letters that only Java knows yet, such as U+019B's upper case of Unicode 16, are past these
    Seq(1 -> 0x19b, 0x19c -> 0x24f, 0x370 -> 0x530, 0x1e00 -> 0x2000, 0x2c00 -> 0x2d30).foreach {
      (from, to) =>
        same(
          s"select i, upper(chr(i::int)) as u, lower(chr(i::int)) as l from range(${from}, ${to}) t(i)"
        )
    }
  }

  test("should give the whole logarithms of powers") {
    def powers(base: Long, last: Int) = (0 to last)
      .map(i => s"(${BigInt(base).pow(i)}::bigint)")
      .mkString(", ")
    same(s"select x, log(10, x) as y, log(x) as z from (values ${powers(10, 18)}) t(x)")
    same(s"select x, log(2, x) as y, log2(x) as z from (values ${powers(2, 62)}) t(x)")
    same("select log(5, 125) as a, log(0.5, 4) as b, log(1, 5) as c, log2(3) as d, log(100) as e")
    same("select floor(log(10, 1000)) as a, ceil(log2(536870912)) as b")
    sameFlow("from [[536870912], [8], [3]] as t(x) select x.log2 as y")
  }

  test("should keep a text whose replaced part is empty") {
    same(
      "select replace('abc', '', 'x') as a, replace('', '', 'x') as b, replace('abc', '', '') as c"
    )
    same(
      "select replace('abc', '', null) as a, replace('abc', 'b', '') as b, replace('😀', '', 'x') as c"
    )
    same(
      "select replace(s, p, 'x') as r from (values ('abc', ''), ('abc', 'b'), (null, '')) t(s, p)"
    )
    sameFlow("from [['abc', ''], ['abc', 'b']] as t(s, p) select s.replace(p, 'x') as r")
  }

end EngineCaseLogReplaceTest
