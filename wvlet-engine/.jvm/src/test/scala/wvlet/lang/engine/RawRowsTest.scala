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

import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import java.math.BigDecimal as JBigDecimal

/** The comparison of [[VerificationModesTest]] must see the differences it exists for */
class RawRowsTest extends UniTest:
  private def result(t: PType, values: Any*): EngineResult = EngineResult(
    Schema(IndexedSeq(Field("c", t))),
    Seq(Batch(Array(Vec.fromValues(t, values)), values.size))
  )

  private def differs(a: Any, b: Any): Boolean =
    RawRows.diffRows(Seq(RawRows.canonical(a)), Seq(RawRows.canonical(b))).isDefined

  test("should tell values of different classes apart, also nested") {
    differs(1, 1L) shouldBe true
    differs(Seq(1), Seq("1")) shouldBe true
    differs(Seq(1), Seq(1L)) shouldBe true
    differs(Map("a" -> Seq(1)), Map("a" -> Seq(1L))) shouldBe true
    differs(Seq(null), Seq("null")) shouldBe true
    differs(JBigDecimal("1.0"), JBigDecimal("1.00")) shouldBe true
    differs(0.0, -0.0) shouldBe true
    differs(null, 0) shouldBe true
  }

  test("should accept equal values, in any row order") {
    differs(Seq(1, null, Double.NaN), Seq(1, null, Double.NaN)) shouldBe false
    differs(Map("a" -> 1, "b" -> 2), Map("b" -> 2, "a" -> 1)) shouldBe false
    RawRows.diff(result(PType.Int64, 1L, 2L, 2L), result(PType.Int64, 2L, 1L, 2L)) shouldBe None
  }

  test("should compare the order of rows") {
    val (a, b) = (result(PType.Int64, 1L, 2L), result(PType.Int64, 2L, 1L))
    RawRows.diff(a, b) shouldBe None
    RawRows.orderDiff(a, b, Seq(0)).isDefined shouldBe true
    RawRows.orderDiff(a, a, Seq(0)) shouldBe None
  }

  test("should count duplicate rows") {
    RawRows
      .diff(result(PType.Int64, 1L, 2L, 2L), result(PType.Int64, 1L, 1L, 2L))
      .isDefined shouldBe true
  }

  test("should compare column types of empty results") {
    RawRows.diff(result(PType.Int64), result(PType.Int32)).isDefined shouldBe true
  }

  test("should allow only the last digits of doubles to differ") {
    differs(0.1 + 0.2, 0.3) shouldBe false
    differs(Seq("a", 0.1 + 0.2), Seq("a", 0.3)) shouldBe false
    differs(Seq("a", 0.1 + 0.2), Seq("b", 0.3)) shouldBe true
    differs(1.0, 1.001) shouldBe true
    differs(0.0, 1e-13) shouldBe true
    differs(1.0, Double.NaN) shouldBe true
    differs(1.0, Double.PositiveInfinity) shouldBe true
    differs(Double.NegativeInfinity, Double.PositiveInfinity) shouldBe true
    differs(Double.PositiveInfinity, Double.PositiveInfinity) shouldBe false
  }

  test("should pair rows that are close to several others") {
    // 1.0 is close to both actual rows, 1 + 8e-10 and 1 - 8e-10; 1 + 1.6e-9 only to the first
    val expected = Seq(1.0, 1.0 + 1.6e-9).map(RawRows.canonical)
    val actual   = Seq(1.0 + 8e-10, 1.0 - 8e-10).map(RawRows.canonical)
    RawRows.diffRows(expected, actual) shouldBe None
  }

end RawRowsTest
