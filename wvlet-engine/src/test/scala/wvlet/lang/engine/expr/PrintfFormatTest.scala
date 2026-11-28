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
package wvlet.lang.engine.expr

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.vector.PType
import wvlet.uni.test.UniTest

import java.math.BigDecimal as JBigDecimal

/** Runs on every platform; results against DuckDB are checked in EngineStdlibStringTest */
class PrintfFormatTest extends UniTest:
  private val dec = PType.decimal(38, 3)

  private def format(template: String, args: (Any, PType)*): String = PrintfFormat
    .parse(template, args.map(_._2))
    .format(i => args(i)._1)

  private def d(template: String, v: Long): String   = format(template, v -> PType.Int64)
  private def f(template: String, v: Double): String = format(template, v -> PType.Float64)
  private def n(template: String, v: String): String = format(template, JBigDecimal(v) -> dec)
  private def s(template: String, v: String): String = format(template, v -> PType.Str)

  private def errorOf(template: String, types: PType*): String =
    val e = intercept[WvletLangException] {
      PrintfFormat.parse(template, types)
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage

  test("should fill %s and %%") {
    s("100%% %s", "x") shouldBe "100% x"
    format("%s:%s", "a" -> PType.Str, "b" -> PType.Str) shouldBe "a:b"
    s("no args", "x") shouldBe "no args"
    s("%5s|", "日本") shouldBe "   日本|"
    s("%-3s|", "😀") shouldBe "😀  |"
    s("%1s", "long") shouldBe "long"
  }

  test("should format integers with %d") {
    d("%d", 42) shouldBe "42"
    d("%5d", -42) shouldBe "  -42"
    d("%05d", -42) shouldBe "-0042"
    d("%-5d|", 42) shouldBe "42   |"
    d("%+05d", 42) shouldBe "+0042"
    d("%020d", Long.MinValue) shouldBe "-9223372036854775808"
    format("%03d", 7 -> PType.Int32) shouldBe "007"
    format("%s=%d", "x" -> PType.Str, 3 -> PType.Int32) shouldBe "x=3"
  }

  test("should round a double by its exact binary value, ties to even") {
    f("%f", 1.5) shouldBe "1.500000"
    f("%.2f", 2.675) shouldBe "2.67"
    f("%.2f", 0.125) shouldBe "0.12"
    f("%.0f", 2.5) shouldBe "2"
    f("%.1f", 1.0) shouldBe "1.0"
    f("%.0f", 1e20) shouldBe "100000000000000000000"
    f("%.20f", 0.1) shouldBe "0.10000000000000000555"
    f("%08.2f", -1.5) shouldBe "-0001.50"
  }

  test("should keep the sign of negative zero") {
    f("%.2f", -0.0) shouldBe "-0.00"
    f("%.2f", -0.001) shouldBe "-0.00"
    f("%.1f", 0.0) shouldBe "0.0"
    n("%.2f", "-0.001") shouldBe "-0.00"
  }

  test("should format NaN and infinity without zero padding") {
    f("%.2f", Double.NaN) shouldBe "nan"
    f("%+f", Double.PositiveInfinity) shouldBe "+inf"
    f("%06.1f", Double.NegativeInfinity) shouldBe "  -inf"
  }

  test("should round a decimal exactly, half up") {
    n("%.2f", "1.005") shouldBe "1.01"
    n("%.0f", "2.5") shouldBe "3"
    n("%.2f", "-1.005") shouldBe "-1.01"
    n("%.2f", "12345678901234567890.125") shouldBe "12345678901234567890.13"
    n("%f", "1.5") shouldBe "1.500000"
  }

  test("should name the specifier and the fix on a type mismatch") {
    errorOf("%s", PType.Int32) shouldContain
      "%s takes text, but argument 1 is int; cast it with to_string or use %d"
    errorOf("%s", dec) shouldContain "use %f"
    errorOf("%s=%d", PType.Str, PType.Float64) shouldContain
      "%d takes an integer, but argument 2 is double; cast it with to_long or use %f"
    errorOf("%.2f", PType.Int64) shouldContain
      "%.2f takes a double or decimal, but argument 1 is long; cast it with to_double or use %d"
    errorOf("%d", PType.Str) shouldContain "cast it with to_long or use %s"
    errorOf("%d", PType.Bool) shouldContain "%d takes an integer"
    errorOf("%d", PType.AnyT) shouldContain "%d takes an integer"
  }

  test("should reject unsupported specifiers by name") {
    errorOf("id %x", PType.Int64) shouldContain "%x is not supported: use %d, %f, %s, or %%"
    errorOf("%1$s", PType.Str) shouldContain "%1$ is not supported"
    errorOf("%,d", PType.Int64) shouldContain "flag ','"
    errorOf("%05s", PType.Str) shouldContain "flag '0'"
    errorOf("%-05d", PType.Int64) shouldContain "cannot be used together"
    errorOf("%-d", PType.Int64) shouldContain "need a width"
    errorOf("%.2s", PType.Str) shouldContain "does not take a precision"
    errorOf("%.3d", PType.Int64) shouldContain "does not take a precision"
    errorOf("%.f", PType.Float64) shouldContain "needs digits"
    errorOf("%++d", PType.Int64) shouldContain "repeated"
    errorOf("%99999999999d", PType.Int64) shouldContain "at most 1000"
    errorOf("50%", PType.Str) shouldContain "write %% for a literal %"
    errorOf("%s %s", PType.Str) shouldContain "%s needs argument 2, but got 1"
  }

  test("should accept any specifier for a NULL literal and skip extra arguments") {
    PrintfFormat.parse("%d %f %s", Seq(PType.Null, PType.Null, PType.Null))
    s("a", "x") shouldBe "a"
  }

end PrintfFormatTest
