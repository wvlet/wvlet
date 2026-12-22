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

import wvlet.uni.test.UniTest

class PTypeTest extends UniTest:
  private def struct(fields: (String, PType)*) = PType.StructT(fields.toList)

  test("should combine structs by the names of their fields") {
    val a = struct("x" -> PType.Int64, "y" -> PType.Null)
    val b = struct("Y" -> PType.Date, "z" -> PType.Str, "x" -> PType.Float64)
    PType.common(a, b) shouldBe struct("x" -> PType.Float64, "y" -> PType.Date, "z" -> PType.Str)
    // Neither is read as the other
    PType.common(struct("x" -> PType.Str), struct("x" -> PType.Int64)) shouldBe PType.AnyT
  }

  test("should compare the decimals of structs exactly") {
    val a = PType.Decimal(38, 0)
    val b = PType.Decimal(38, 1)
    PType.common(struct("x" -> a), struct("x" -> b)) shouldBe struct("x" -> PType.common(a, b))
    PType.commonValue(struct("x" -> a), struct("x" -> b)) shouldBe
      struct("x" -> PType.commonValue(a, b))
    val t = PType.common(a, b)
    ValueOps.compare(
      ValueOps.cast(java.math.BigDecimal("2"), a, t),
      ValueOps.cast(java.math.BigDecimal("1.5"), b, t)
    ) shouldBe 1
  }

end PTypeTest
