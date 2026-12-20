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

/**
  * An INTEGER or BIGINT cast of `a / b` over two INTEGER vectors (`int_quotient`), computed as the
  * quotient rounded half to even in integers, without the doubles `/` returns and the cast rounds.
  * The double of an INTEGER quotient is never far enough from the exact value to change which
  * integer it rounds to, so the results are the same. A batch with a zero divisor, or whose result
  * leaves the INTEGER range, takes the double path, which reports the cast's error
  */
object IntQuotient:

  /** `e` with each such cast marked ([[CastExpr.intQuotient]]) */
  def rewrite(e: VExpr): VExpr =
    if !contains(e) then
      e
    else
      try
        wvlet.lang.engine.plan.VExprs.mapChildren(e, rewrite) match
          case c: CastExpr if applies(c) =>
            c.copy(intQuotient = true)
          case other =>
            other
      catch
        case _: IllegalStateException =>
          e

  private def contains(e: VExpr): Boolean =
    e match
      case c: CastExpr if applies(c) =>
        true
      case _ =>
        e.children.exists(contains)

  private def applies(c: CastExpr): Boolean =
    !c.intQuotient &&
      (c.ptype == PType.Int32 || c.ptype == PType.Int64) && (
        c.child match
          case Arith(ArithOp.Div, l, r, PType.Float64) =>
            l.ptype == PType.Int32 && r.ptype == PType.Int32
          case _ =>
            false
      )

  /** The cast `c` of `a`, its child, over batch `b` */
  def eval(c: CastExpr, a: Arith, b: Batch): Vec =
    val lv = a.left.eval(b)
    val rv = a.right.eval(b)
    val v  =
      (lv, rv) match
        case (x: IntVec, y: IntVec) if x.ptype == PType.Int32 && y.ptype == PType.Int32 =>
          quotients(x, y, c.ptype)
        case _ =>
          null
    if v != null then
      v
    else
      Kernels.cast(Kernels.arith(a.op, lv, rv, a.ptype), c.ptype, c.tryCast, c.checked)

  /** The rounded quotients as `out`, or null when some row needs the double path */
  private[expr] def quotients(x: IntVec, y: IntVec, out: PType): Vec =
    val n     = x.size
    val a     = x.values
    val d     = y.values
    val nulls = Kernels.orNulls(x.nulls, y.nulls, n)
    if out == PType.Int64 then
      val o = new Array[Long](n)
      var i = 0
      while i < n do
        if nulls == null || !nulls(i) then
          if d(i) == 0 then
            return null
          o(i) = rounded(a(i), d(i))
        i += 1
      LongVec(PType.Int64, o, nulls)
    else
      val o = new Array[Int](n)
      var i = 0
      while i < n do
        if nulls == null || !nulls(i) then
          val q = d(i)
          // Zero, and MinValue / -1 past the INTEGER range
          if q == 0 || (q == -1 && a(i) == Int.MinValue) then
            return null
          o(i) = rounded(a(i), q).toInt
        i += 1
      IntVec(PType.Int32, o, nulls)

  /** `p / q` rounded half to even, as `Math.rint` rounds the double quotient; `q` is not 0 */
  private inline def rounded(p: Int, q: Int): Long =
    val r = p.toLong / q
    val m = Math.abs(p.toLong - r * q) * 2
    val e = Math.abs(q.toLong)
    if m > e || (m == e && (r & 1L) != 0) then
      if (p ^ q) < 0 then
        r - 1
      else
        r + 1
    else
      r

end IntQuotient
