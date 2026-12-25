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

import wvlet.lang.engine.vector.PType
import wvlet.uni.test.UniTest

class JsonTextTest extends UniTest:

  test("should write integers in arrays without a fraction on every platform") {
    JsonText.of(Seq(1, 2L, null), PType.AnyT) shouldBe "[1,2,null]"
  }

  test("should write a whole double with a fraction") {
    JsonText.of(2.0, PType.Float64) shouldBe "2.0"
  }

  test("should spell non-finite doubles as DuckDB") {
    JsonText.of(Double.NaN, PType.Float64) shouldBe "NaN"
    JsonText.of(Double.PositiveInfinity, PType.Float64) shouldBe "Infinity"
    JsonText.of(Double.NegativeInfinity, PType.Float64) shouldBe "-Infinity"
  }

  test("should switch to exponent notation outside 1e-6 to 1e20") {
    JsonText.of(1e20, PType.Float64) shouldBe "100000000000000000000.0"
    JsonText.of(1e21, PType.Float64) shouldBe "1e21"
    JsonText.of(1e-6, PType.Float64) shouldBe "0.000001"
    JsonText.of(-1.5e-7, PType.Float64) shouldBe "-1.5e-7"
  }

  test("should write maps with escaped strings") {
    JsonText.of(Seq(Map("k" -> "v\"")), PType.AnyT) shouldBe "[{\"k\":\"v\\\"\"}]"
  }

end JsonTextTest
