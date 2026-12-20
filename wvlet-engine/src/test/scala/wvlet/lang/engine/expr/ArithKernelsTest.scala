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

import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

/** INTEGER and DOUBLE arithmetic kernels against their reference results */
class ArithKernelsTest extends UniTest:
  private val doubles = Seq(
    0.0,
    -0.0,
    1.0,
    -1.0,
    2.0,
    -2.0,
    3.0,
    7.0,
    -7.0,
    16.0,
    0.5,
    -2.5,
    1e15,
    -1e15,
    9007199254740991.0,
    9007199254740992.0,
    -9007199254740993.0,
    9.223372036854775807e18,
    -9.223372036854775808e18,
    1e300,
    Double.MinPositiveValue,
    Double.PositiveInfinity,
    Double.NegativeInfinity,
    Double.NaN
  )

  private def bits(d: Double): Long = java.lang.Double.doubleToRawLongBits(d)

  test("compute double remainders bit for bit as the JVM's %") {
    for
      x <- doubles
      y <- doubles
    do
      val r = Kernels.doubleMod(x, y)
      val e = x % y
      if bits(r) != bits(e) && !(r.isNaN && e.isNaN) then
        fail(s"${x} % ${y}: ${r} != ${e}")
  }

  test("compute random whole and fractional double remainders as the JVM's %") {
    val rnd = scala.util.Random(7)
    (0 until 200000).foreach { _ =>
      val x =
        rnd.nextInt(3) match
          case 0 =>
            rnd.nextInt(1000) - 500.0
          case 1 =>
            rnd.nextLong().toDouble
          case _ =>
            rnd.nextGaussian() * 1000
      val y =
        rnd.nextInt(3) match
          case 0 =>
            rnd.nextInt(17) - 8.0
          case 1 =>
            rnd.nextLong().toDouble
          case _ =>
            rnd.nextGaussian() * 10
      val r = Kernels.doubleMod(x, y)
      val e = x % y
      if bits(r) != bits(e) && !(r.isNaN && e.isNaN) then
        fail(s"${x} % ${y}: ${r} != ${e}")
    }
  }

  private def ints(xs: Int*): IntVec = IntVec(PType.Int32, xs.toArray, null)

  private def values(v: Vec): Seq[Any] = (0 until v.size).map(i =>
    if v.isNull(i) then
      null
    else
      v.get(i)
  )

  test("compute INTEGER operators as the 64-bit path narrowed to INTEGER") {
    val edge = Seq(
      0,
      1,
      -1,
      2,
      -2,
      7,
      -7,
      1000,
      46341,
      Int.MaxValue,
      Int.MinValue,
      Int.MinValue + 1
    )
    val ps =
      for
        x <- edge
        y <- edge
      yield (x, y)
    val a                                = ints(ps.map(_._1)*)
    val b                                = ints(ps.map(_._2)*)
    def reference(op: ArithOp): Seq[Any] =
      val l = Kernels.cast(a, PType.Int64, tryCast = false)
      val r = Kernels.cast(b, PType.Int64, tryCast = false)
      // Rows past the INTEGER range fail in both; compare the rows that fit
      values(Kernels.arith(op, l, r, PType.Int64))
    for op <- Seq(ArithOp.Add, ArithOp.Sub, ArithOp.Mul) do
      val expected = reference(op)
      val fits     = expected.indices.filter(i => expected(i).asInstanceOf[Long].isValidInt)
      val got      = values(
        Kernels.arith(op, ints(fits.map(ps(_)._1)*), ints(fits.map(ps(_)._2)*), PType.Int32)
      )
      got shouldBe fits.map(i => expected(i).asInstanceOf[Long].toInt)
    val nonZero = ps.filter(_._2 != 0)
    val x       = ints(nonZero.map(_._1)*)
    val y       = ints(nonZero.map(_._2)*)
    values(Kernels.arith(ArithOp.Mod, x, y, PType.Int32)) shouldBe
      nonZero.map((p, q) => (p.toLong % q).toInt)
  }

  test("fail INTEGER % and // by zero, but not on NULL rows") {
    intercept[Exception](Kernels.arith(ArithOp.Mod, ints(1, 2), ints(1, 0), PType.Int32))
    intercept[Exception](Kernels.arith(ArithOp.IntDiv, ints(1, 2), ints(1, 0), PType.Int32))
    val withNull = IntVec(PType.Int32, Array(5, 9), Array(false, true))
    values(Kernels.arith(ArithOp.Mod, withNull, ints(3, 0), PType.Int32)) shouldBe Seq(2, null)
  }

  test("fail INTEGER results past the INTEGER range") {
    intercept[ArithmeticException](
      Kernels.arith(ArithOp.Add, ints(Int.MaxValue), ints(1), PType.Int32)
    )
    intercept[ArithmeticException](
      Kernels.arith(ArithOp.IntDiv, ints(Int.MinValue), ints(-1), PType.Int32)
    )
  }

end ArithKernelsTest
