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

/** Integer casts of INTEGER quotients rounded in integers (`int_quotient`) */
class IntQuotientTest extends UniTest:
  private val edges = Array(
    0,
    1,
    -1,
    2,
    -2,
    3,
    -3,
    5,
    -5,
    7,
    -7,
    10,
    1000,
    -1000,
    46341,
    Int.MaxValue,
    Int.MaxValue - 1,
    Int.MinValue,
    Int.MinValue + 1
  )

  private def x = ColRef(0, PType.Int32, "x")
  private def y = ColRef(1, PType.Int32, "y")

  private def batch(a: Array[Int], b: Array[Int], nulls: Array[Boolean] = null): Batch = Batch(
    Array[Vec](IntVec(PType.Int32, a, nulls), IntVec(PType.Int32, b, null)),
    a.length
  )

  private def cast(to: PType, tryCast: Boolean = false): CastExpr = CastExpr(
    Arith(ArithOp.Div, x, y, PType.Float64),
    to,
    tryCast = tryCast
  )

  private def values(v: Vec): Seq[Any] = (0 until v.size).map(i =>
    if v.isNull(i) then
      null
    else
      v.get(i)
  )

  private def sameAsDoubles(b: Batch, to: PType): Unit =
    val c     = cast(to)
    val fused = IntQuotient.rewrite(c).asInstanceOf[CastExpr]
    fused.intQuotient shouldBe true
    values(fused.eval(b)) shouldBe values(c.eval(b))

  test("round as the cast of the double quotient does, ties to even") {
    val pairs =
      for
        p <- edges
        q <- edges
        if q != 0 && !(p == Int.MinValue && q == -1)
      yield (p, q)
    val b = batch(pairs.map(_._1), pairs.map(_._2))
    sameAsDoubles(b, PType.Int32)
    sameAsDoubles(b, PType.Int64)
  }

  test("agree with the double path on random INTEGER pairs") {
    val rnd = scala.util.Random(42)
    val n   = 100000
    val a   = Array.fill(n)(rnd.nextInt())
    val b   =
      Array.fill(n)(
        rnd.nextInt(4) match
          case 0 =>
            rnd.nextInt(16) + 1
          case 1 =>
            -(rnd.nextInt(1000) + 1)
          case _ =>
            val v = rnd.nextInt()
            if v == 0 then
              7
            else
              v
      )
    sameAsDoubles(batch(a, b), PType.Int32)
    sameAsDoubles(batch(a, b), PType.Int64)
  }

  test("keep NULL rows, whatever their divisor") {
    val b = batch(Array(5, 0, 7), Array(2, 0, -2), Array(false, true, false))
    values(IntQuotient.rewrite(cast(PType.Int32)).eval(b)) shouldBe Seq(2, null, -4)
  }

  test("report the double path's errors for a zero divisor and past the INTEGER range") {
    val zero = batch(Array(1, 2), Array(1, 0))
    intercept[Exception](IntQuotient.rewrite(cast(PType.Int32)).eval(zero))
    values(IntQuotient.rewrite(cast(PType.Int32, tryCast = true)).eval(zero)) shouldBe
      values(cast(PType.Int32, tryCast = true).eval(zero))

    val min = batch(Array(Int.MinValue), Array(-1))
    intercept[Exception](IntQuotient.rewrite(cast(PType.Int32)).eval(min))
    values(IntQuotient.rewrite(cast(PType.Int64)).eval(min)) shouldBe Seq(2147483648L)
  }

  test("leave casts of other quotients alone") {
    val longs = CastExpr(
      Arith(ArithOp.Div, ColRef(0, PType.Int64, "x"), y, PType.Float64),
      PType.Int32
    )
    (IntQuotient.rewrite(longs) eq longs) shouldBe true
    val toDouble = CastExpr(Arith(ArithOp.Div, x, y, PType.Float64), PType.Float64)
    (IntQuotient.rewrite(toDouble) eq toDouble) shouldBe true
  }

end IntQuotientTest
