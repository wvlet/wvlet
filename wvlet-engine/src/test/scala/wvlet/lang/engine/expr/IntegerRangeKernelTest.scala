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

import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

/** `vector_integer_range` gives the values and errors of the row function */
class IntegerRangeKernelTest extends UniTest:

  private def cast(v: Vec, to: String, t: PType, tryCast: Boolean, vector: Boolean): Vec = RowFns(
    "cast",
    Seq(ColRef(0, v.ptype, "x")),
    t
  )("integer_range_cast", to, v.ptype, tryCast, vector).eval(Batch(Array(v), v.size))

  private def values(v: Vec): Seq[Any] = (0 until v.size).map(v.get)

  private def ints(xs: Any*)  = Vec.fromValues(PType.Int32, xs)
  private def longs(xs: Any*) = Vec.fromValues(PType.Int64, xs)

  private val inRange = Seq(
    ("tinyint", PType.Int32, ints(-128, 0, null, 127)),
    ("smallint", PType.Int32, ints(-32768, 32767)),
    ("utinyint", PType.Int32, ints(0, 255, null)),
    ("uinteger", PType.Int64, longs(0L, 4294967295L, null)),
    ("tinyint", PType.Int32, longs(1L, -5L)),
    ("tinyint", PType.Int32, ints())
  )

  private val outOfRange = Seq(
    ("tinyint", PType.Int32, ints(1, 128)),
    ("tinyint", PType.Int32, ints(-129, null)),
    ("usmallint", PType.Int32, ints(-1, 5)),
    ("uinteger", PType.Int64, longs(4294967296L))
  )

  test("return the rows of the row function") {
    for (to, t, v) <- inRange do
      val out = cast(v, to, t, tryCast = false, vector = true)
      out.ptype shouldBe t
      values(out) shouldBe values(cast(v, to, t, tryCast = false, vector = false))
    for (to, t, v) <- inRange ++ outOfRange do
      values(cast(v, to, t, tryCast = true, vector = true)) shouldBe
        values(cast(v, to, t, tryCast = true, vector = false))
  }

  test("keep the vector when every row is in the range") {
    val v = ints(1, null, 100)
    (cast(v, "tinyint", PType.Int32, tryCast = false, vector = true) eq v) shouldBe true
  }

  test("ignore the value held under a NULL") {
    val v = IntVec(PType.Int32, Array(1, 1000), Array(false, true))
    values(cast(v, "tinyint", PType.Int32, tryCast = false, vector = true)) shouldBe Seq(1, null)
  }

  test("fail as the row function when a row is out of the range") {
    for (to, t, v) <- outOfRange do
      def message(vector: Boolean) =
        intercept[WvletLangException](cast(v, to, t, tryCast = false, vector)).getMessage
      message(vector = true) shouldBe message(vector = false)
  }

end IntegerRangeKernelTest
