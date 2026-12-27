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

import wvlet.lang.engine.expr.*
import wvlet.uni.test.UniTest

class DoublesTest extends UniTest:
  // In order, with the two zeros equal
  private val values = Seq(
    Double.NegativeInfinity,
    -1.5,
    -Double.MinPositiveValue,
    -0.0,
    0.0,
    Double.MinPositiveValue,
    2.0,
    Double.PositiveInfinity,
    Double.NaN
  )

  // A NaN of other bits than the canonical one
  private val otherNaN = java.lang.Double.longBitsToDouble(0x7ff8000000000001L)

  private def rank(x: Double): Int =
    if x == 0.0 then
      4
    else if x.isNaN then
      8
    else
      values.indexOf(x)

  test("order doubles with equal zeros and NaN last") {
    for
      x <- values :+ otherNaN
      y <- values :+ otherNaN
    do
      val expected = Integer.compare(rank(x), rank(y))
      s"${x} ${y} ${Integer.signum(Doubles.compare(x, y))}" shouldBe s"${x} ${y} ${expected}"
      Integer.signum(ValueOps.compare(x, y)) shouldBe expected
      (Doubles.keyBits(x) == Doubles.keyBits(y)) shouldBe (expected == 0)
      java.util.Objects.equals(Doubles.boxedKey(x), Doubles.boxedKey(y)) shouldBe (expected == 0)
  }

  test("compare vectors as single values") {
    val all = (values :+ otherNaN).toArray
    val n   = all.length
    for
      op <- CmpOp.values
      y  <- all
    do
      val scalar = new Array[Boolean](n)
      Doubles.compareScalar(op, all, y, n, scalar)
      val vector = new Array[Boolean](n)
      Doubles.compareAll(op, all, Array.fill(n)(y), n, vector)
      val expected = all.map(x => op.test(Integer.compare(rank(x), rank(y)))).toSeq
      s"${op} ${y} ${scalar.toSeq}" shouldBe s"${op} ${y} ${expected}"
      s"${op} ${y} ${vector.toSeq}" shouldBe s"${op} ${y} ${expected}"
      val ks = Kernels.compareScalar(op, DoubleVec(all, null), y, PType.Float64)
      (0 until n).map(ks.get(_)).toList shouldBe expected.toList
      val kv = Kernels.compare(op, DoubleVec(all, null), DoubleVec(Array.fill(n)(y), null))
      (0 until n).map(kv.get(_)).toList shouldBe expected.toList
  }

  test("keep other boxed keys as they are") {
    Doubles.boxedKey("a") shouldBe "a"
    Doubles.boxedKey(1L) shouldBe 1L
    Doubles.boxedKey(null) shouldBe null
  }

  test("should print whole doubles in lists with a fraction") {
    ValueOps.toStr(Seq(4.0, 0.5, null), PType.ListT(PType.Float64)) shouldBe "[4.0, 0.5, NULL]"
  }

end DoublesTest
