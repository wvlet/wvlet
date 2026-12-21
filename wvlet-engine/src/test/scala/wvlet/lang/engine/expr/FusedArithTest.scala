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

import scala.util.Random

class FusedArithTest extends UniTest:
  private val types = IndexedSeq(PType.Int32, PType.Int64, PType.Float64)

  // Small values without zero, so that most divisions succeed
  private def nonZero(rnd: Random): Int = (rnd.nextInt(20) + 1) * (rnd.nextInt(2) * 2 - 1)

  // Two columns of each type: small values, and values with edge cases
  // NULL slots hold 0, which divides by zero unless the NULL is skipped
  private def column(t: PType, edge: Boolean, n: Int, rnd: Random): Vec =
    val nulls =
      if rnd.nextBoolean() then
        Array.fill(n)(rnd.nextInt(7) == 0)
      else
        null
    def zeroNulls(v: Vec): Vec =
      if nulls != null then
        nulls
          .indices
          .filter(nulls(_))
          .foreach { i =>
            v match
              case x: IntVec =>
                x.values(i) = 0
              case x: LongVec =>
                x.values(i) = 0
              case x: DoubleVec =>
                x.values(i) = 0
              case _ =>
          }
      v
    zeroNulls(valuesOf(t, edge, n, rnd, nulls))

  private def valuesOf(t: PType, edge: Boolean, n: Int, rnd: Random, nulls: Array[Boolean]): Vec =
    t match
      case PType.Int32 =>
        val edges = Array(Int.MinValue, Int.MaxValue, 0, -1, 1, 46341)
        IntVec(
          PType.Int32,
          Array.fill(n)(
            if edge && rnd.nextInt(500) == 0 then
              edges(rnd.nextInt(edges.length))
            else
              nonZero(rnd)
          ),
          nulls
        )
      case PType.Int64 =>
        val edges = Array(Long.MinValue, Long.MaxValue, 0L, -1L, 3037000500L)
        LongVec(
          PType.Int64,
          Array.fill(n)(
            if edge && rnd.nextInt(500) == 0 then
              edges(rnd.nextInt(edges.length))
            else
              nonZero(rnd).toLong
          ),
          nulls
        )
      case _ =>
        val edges = Array(Double.NaN, Double.PositiveInfinity, -0.0, 0.0, 3e9, -3e19, 2.5, -2.5)
        DoubleVec(
          Array.fill(n)(
            if edge && rnd.nextInt(200) == 0 then
              edges(rnd.nextInt(edges.length))
            else
              (rnd.nextInt(401) - 200) / 8.0
          ),
          nulls
        )
    end match

  end valuesOf

  private def batch(edge: Boolean, n: Int, seed: Int): Batch =
    val rnd = Random(seed)
    Batch(types.flatMap(t => Seq(column(t, false, n, rnd), column(t, edge, n, rnd))).toArray, n)

  private def leaf(t: PType, rnd: Random): VExpr =
    if rnd.nextInt(4) == 0 then
      t match
        case PType.Int32 =>
          Const(rnd.nextInt(9) - 2, t)
        case PType.Int64 =>
          Const(rnd.nextLong(9) - 2, t)
        case _ =>
          Const((rnd.nextInt(17) - 4) / 2.0, t)
    else
      val k = types.indexOf(t) * 2 + rnd.nextInt(2)
      ColRef(k, t, s"c${k}")

  // A random tree of type t
  private def tree(t: PType, depth: Int, rnd: Random): VExpr =
    if depth == 0 then
      leaf(t, rnd)
    else
      rnd.nextInt(8) match
        case 0 =>
          leaf(t, rnd)
        case 1 =>
          Negate(tree(t, depth - 1, rnd))
        case 2 =>
          CastExpr(tree(types(rnd.nextInt(3)), depth - 1, rnd), t, tryCast = rnd.nextInt(4) == 0)
        case _ =>
          val op     = ArithOp.values(rnd.nextInt(ArithOp.values.length))
          val (l, r) =
            t match
              case PType.Float64 =>
                (types(rnd.nextInt(3)), types(rnd.nextInt(3)))
              case PType.Int64 =>
                (types(rnd.nextInt(2)), types(rnd.nextInt(2)))
              case _ =>
                (PType.Int32, PType.Int32)
          Arith(op, tree(l, depth - 1, rnd), tree(r, depth - 1, rnd), t)

  // The rows of an evaluation, or its error
  private def outcome(e: VExpr, b: Batch): Either[String, Seq[Any]] =
    try
      val v = e.eval(b)
      Right(
        (0 until v.size).map { i =>
          if v.isNull(i) then
            null
          else
            v.get(i) match
              case d: Double =>
                java.lang.Double.doubleToLongBits(d)
              case other =>
                other
        }
      )
    catch
      case e: Exception =>
        Left(s"${e.getClass.getName}: ${e.getMessage}")

  // Equal outcomes; the JIT throws hot overflows of `Math.addExact` and the like without their
  // messages, so a missing message matches any of the same class
  private def same(a: Either[String, Seq[Any]], b: Either[String, Seq[Any]]): Boolean =
    (a, b) match
      case (Left(x), Left(y)) if x.endsWith(": null") || y.endsWith(": null") =>
        x.takeWhile(_ != ':') == y.takeWhile(_ != ':')
      case _ =>
        a == b

  test("evaluate random trees as their kernels do, with the same errors") {
    val rnd   = Random(11)
    var fused = 0
    var ok    = 0
    (0 until 600).foreach { k =>
      val t = types(k % 3)
      val e = tree(t, 2 + rnd.nextInt(4), rnd)
      FusedArith.rewrite(e) match
        case f: FusedArith =>
          fused += 1
          f.display shouldBe e.display
          f.id shouldBe e.id
          Seq(false, true).foreach { edge =>
            val b      = batch(edge, 2500, k)
            val o      = outcome(f, b)
            val kernel = outcome(e, b)
            if !same(o, kernel) then
              o shouldBe kernel
            if o.isRight then
              ok += 1
          }
        case _ =>
    }
    (fused >= 300) shouldBe true
    debug(s"fused ${fused}, succeeded ${ok}")
    (ok >= 300) shouldBe true
  }

  test("fuse only trees of at least two operators") {
    val x   = ColRef(0, PType.Int32, "x")
    val y   = ColRef(1, PType.Float64, "y")
    val one = Arith(ArithOp.Add, x, Const(1, PType.Int32), PType.Int32)
    FusedArith.rewrite(one) shouldBe one
    val two = Arith(ArithOp.Mul, one, Const(2, PType.Int32), PType.Int32)
    FusedArith.rewrite(two) shouldBe FusedArith(two)
    // A tree under a string cast fuses below it
    val s = CastExpr(Arith(ArithOp.Div, two, y, PType.Float64), PType.Str)
    FusedArith.rewrite(s) shouldBe CastExpr(FusedArith(s.child), PType.Str)
    // Decimal arithmetic stays as it is
    val d   = ColRef(2, PType.Decimal(10, 2), "d")
    val dec = Arith(ArithOp.Mul, Arith(ArithOp.Add, d, d, d.ptype), d, PType.Decimal(21, 4))
    FusedArith.rewrite(dec) shouldBe dec
  }

  test("round doubles cast to integers half to even, and fail past the type as the cast does") {
    val y = ColRef(0, PType.Float64, "y")
    val e = CastExpr(Arith(ArithOp.Div, y, Const(2, PType.Int32), PType.Float64), PType.Int32)
    val f = FusedArith.rewrite(e)
    f shouldMatch { case _: FusedArith =>
    }
    val b = Batch(Array(DoubleVec(Array(1.0, 3.0, 5.0, -1.0, -3.0), null)), 5)
    outcome(f, b) shouldBe Right(Seq(0, 2, 2, 0, -2))
    val big = Batch(Array(DoubleVec(Array(1.0, 1e10), null)), 2)
    outcome(f, big) shouldBe outcome(e, big)
    outcome(f, big).isLeft shouldBe true
  }

end FusedArithTest
