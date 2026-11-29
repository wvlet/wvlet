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

import wvlet.uni.test.UniTest

import java.math.BigDecimal as JBigDecimal

class ElementEqualityTest extends UniTest:
  private def d(s: String): Any        = JBigDecimal(s)
  private val decimals: Map[Any, Any]  = Map(d("1.00") -> "a", d("2.50") -> "b", d("1E+30") -> "c")
  private val integers: Map[Any, Any]  = Map(1L -> "a", 2L -> "b")
  private val notFinite: Map[Any, Any] = Map(Double.NaN -> "a", 1.5 -> "b")

  test("should find a decimal key by value") {
    Seq[Any](1, 1L, 1.0, d("1"), d("2.5"), 2.5, d("1000000000000000000000000000000")).map(
      ElementEquality.get(decimals, _)
    ) shouldBe Seq("a", "a", "a", "a", "b", "b", "c")
    ElementEquality.contains(decimals, 3L) shouldBe false
    ElementEquality.get(integers, d("2.0")) shouldBe "b"
    ElementEquality.get(integers, 3L) shouldBe null
    ElementEquality.get(decimals, "1.00") shouldBe null
  }

  test("should find no decimal for NaN and infinities, and fail on none") {
    Seq[Any](Double.NaN, Double.PositiveInfinity, Double.NegativeInfinity).foreach { v =>
      ElementEquality.contains(decimals, v) shouldBe false
    }
    ElementEquality.get(notFinite, d("1.50")) shouldBe "b"
    ElementEquality.contains(notFinite, d("7")) shouldBe false
  }

  test("should give equal decimals and integers one key") {
    Seq[Any](1, 1L, d("1"), d("1.00")).map(ElementEquality.key).distinct.size shouldBe 1
    Seq[Any](d("0"), d("0.00"), 0).map(ElementEquality.key).distinct.size shouldBe 1
    Seq[Any](d("2.5"), d("2.50")).map(ElementEquality.key).distinct.size shouldBe 1
    Seq[Any](d("100"), 100L, d("1E+2")).map(ElementEquality.key).distinct.size shouldBe 1
    Seq[Any](Long.MaxValue, d(Long.MaxValue.toString), d(Long.MaxValue.toString + ".0"))
      .map(ElementEquality.key)
      .distinct
      .size shouldBe 1
  }

end ElementEqualityTest
