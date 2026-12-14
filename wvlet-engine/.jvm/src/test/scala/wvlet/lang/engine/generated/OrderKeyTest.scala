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
package wvlet.lang.engine.generated

import wvlet.uni.test.UniTest
import wvlet.uni.test.result.ResultCompare
import wvlet.uni.test.result.ResultCompareConfig

class OrderKeyTest extends UniTest:
  private def diff(rows: Seq[Seq[Any]], key: Seq[Any] => Seq[Any]): Option[String] = ResultCompare
    .diff(rows, rows, ResultCompareConfig().withOrderedBy[Seq[Any]](key))

  test("should keep 4.9E-324 and 0.0 apart in an ORDER BY key") {
    // Sorted by (c4, w5): the value tolerance would merge the first and third keys
    val rows = Seq(Seq(0.0, 25), Seq(0.0, 55), Seq(4.9e-324, 25), Seq(4.9e-324, 55))
    diff(rows, r => Seq(r(0), r(1))).getOrElse("") shouldContain "not in sort order"
    diff(rows, DifferentialRunner.orderKey(Seq(0, 1))) shouldBe None
  }

  test("should read -0.0 and 0.0 as one ORDER BY key, and every NaN as one") {
    val ties = Seq(Seq(-0.0, 1), Seq(0.0, 2), Seq(-0.0, 3), Seq(Double.NaN, 4), Seq(Double.NaN, 5))
    diff(ties, DifferentialRunner.orderKey(Seq(0))) shouldBe None
    val text = Seq(Seq("double -0.0"), Seq("double 0.0"), Seq("double 4.9E-324"))
    DifferentialRunner.orderKey(Seq(0))(text(0)) shouldBe
      DifferentialRunner.orderKey(Seq(0))(text(1))
    diff(text, DifferentialRunner.orderKey(Seq(0))) shouldBe None
  }

  test("should report a result that is out of order") {
    val rows = Seq(Seq(0.0), Seq(4.9e-324), Seq(0.0))
    diff(rows, DifferentialRunner.orderKey(Seq(0))).getOrElse("") shouldContain "not in sort order"
  }

end OrderKeyTest
