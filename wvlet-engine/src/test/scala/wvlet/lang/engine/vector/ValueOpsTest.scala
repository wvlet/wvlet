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
package wvlet.lang.engine.vector

import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

class ValueOpsTest extends UniTest:

  test("should cast integers to strings without a fraction") {
    // On Scala.js an Int is a JS number, which also matches Double
    ValueOps.cast(1, PType.Int32, PType.Str) shouldBe "1"
    ValueOps.cast(-42, PType.Int32, PType.Str) shouldBe "-42"
    ValueOps.cast(7L, PType.Int64, PType.Str) shouldBe "7"
  }

  test("should cast doubles to strings with a fraction") {
    ValueOps.cast(1.0, PType.Float64, PType.Str) shouldBe "1.0"
    ValueOps.cast(2.5, PType.Float64, PType.Str) shouldBe "2.5"
  }

  test("should format dates and timestamps by their type") {
    ValueOps.toStr(0, PType.Date) shouldBe "1970-01-01"
    ValueOps.toStr(1, PType.Int32) shouldBe "1"
  }

  test("should cast doubles to longs rounding half to even and reject out-of-range values") {
    ValueOps.toLong(2.5) shouldBe 2L
    ValueOps.toLong(3.5) shouldBe 4L
    ValueOps.toLong(-2.5) shouldBe -2L
    ValueOps.toLong(-9.223372036854775808e18) shouldBe Long.MinValue
    for d <- Seq(9.223372036854775808e18, -9.3e18, Double.NaN, Double.PositiveInfinity) do
      intercept[WvletLangException] {
        ValueOps.toLong(d)
      }
  }

  test("should cast non-zero numbers to true") {
    ValueOps.toBoolean(0.0) shouldBe false
    ValueOps.toBoolean(-0.0) shouldBe false
    ValueOps.toBoolean(0.1) shouldBe true
    ValueOps.toBoolean(Double.NaN) shouldBe true
    ValueOps.toBoolean(java.math.BigDecimal("0.00")) shouldBe false
    ValueOps.toBoolean(java.math.BigDecimal("-0.5")) shouldBe true
  }

  test("should print dates near the end of the DATE range without overflow") {
    // As LocalDate.ofEpochDay(2147483646): DuckDB's largest finite date
    ValueOps.formatDate(Int.MaxValue - 1) shouldBe "5881580-07-10"
    ValueOps.civilFromDays(Int.MaxValue - 1) shouldBe (5881580, 7, 10)
  }

  test("should print DuckDB's infinite dates and timestamps as infinity") {
    ValueOps.toStr(Int.MaxValue, PType.Date) shouldBe "infinity"
    ValueOps.toStr(-Int.MaxValue, PType.Date) shouldBe "-infinity"
    ValueOps.toStr(Long.MaxValue, PType.Timestamp) shouldBe "infinity"
    ValueOps.toStr(-Long.MaxValue, PType.Timestamp) shouldBe "-infinity"
    ValueOps.toStr(-Long.MaxValue, PType.TimestampTz) shouldBe "-infinity"
    ValueOps.toStr(Long.MaxValue - 1, PType.Timestamp) shouldBe "294247-01-10 04:00:54.775806"
  }

end ValueOpsTest
