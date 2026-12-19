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
  * The function of `substring(s, start, len)` with constants `start` and `len >= 0`, evaluated over
  * a whole string vector by [[RowFn.eval]] (`vector_substring`). With `start >= 1`, a string
  * without surrogate chars up to the region's end has its code points at its char positions, so the
  * region is cut by char index without counting code points, and a one-char result below U+0100 is
  * a cached String. Any other row builds its result as [[ScalarFunctions.utf8Substring]] does
  */
final case class SubstringKernel(start: Long, len: Long) extends (Array[Any] => Any):
  def apply(a: Array[Any]): Any =
    val s = a(0).asInstanceOf[String]
    if a(1) == start && a(2) == len then
      substring(s)
    else
      ScalarFunctions.utf8Substring(s, a(1).asInstanceOf[Long], Some(a(2).asInstanceOf[Long]))

  /** Whether `args` are a string and this kernel's constants, so that [[eval]] computes the call */
  def accepts(args: Seq[VExpr]): Boolean =
    args match
      case Seq(_, Const(k, _), Const(l, _)) =>
        k == start && l == len
      case _ =>
        false

  /** The substring of every row of `v`, NULL where `v` is NULL */
  def eval(v: StrVec, n: Int): StrVec =
    val out = new Array[String](n)
    var i   = 0
    while i < n do
      if !v.isNull(i) then
        out(i) = substring(v.values(i))
      i += 1
    StrVec(out, v.nulls)

  private def substring(s: String): String =
    if start < 1 then
      ScalarFunctions.utf8Substring(s, start, Some(len))
    else
      val begin = start - 1
      val limit = math.min(s.length.toLong, ScalarFunctions.regionEnd(begin, len)).toInt
      var k     = 0
      while k < limit && !Character.isSurrogate(s.charAt(k)) do
        k += 1
      if k < limit then
        ScalarFunctions.utf8Substring(s, start, Some(len))
      else if begin >= limit then
        ""
      else
        val from = begin.toInt
        if limit - from == 1 then
          SubstringKernel.char(s.charAt(from))
        else
          s.substring(from, limit)

end SubstringKernel

object SubstringKernel:
  private val latin1: Array[String] = Array.tabulate(256)(c => String.valueOf(c.toChar))

  private def char(c: Char): String =
    if c < 256 then
      latin1(c)
    else
      String.valueOf(c)

  /**
    * `e` with each `substring(s, start, len)` of constant `start` and `len >= 0` over a string
    * evaluated by a [[SubstringKernel]]. Parts of unknown expression types stay as they are
    */
  def rewrite(e: VExpr): VExpr =
    if !contains(e) then
      e
    else
      try
        wvlet.lang.engine.plan.VExprs.mapChildren(e, rewrite) match
          case r: RowFn =>
            kernelOf(r).map(k => r.copy(f = k)).getOrElse(r)
          case other =>
            other
      catch
        case _: IllegalStateException =>
          e

  private def contains(e: VExpr): Boolean =
    e match
      case r: RowFn if kernelOf(r).isDefined =>
        true
      case _ =>
        e.children.exists(contains)

  private def kernelOf(r: RowFn): Option[SubstringKernel] =
    r match
      case RowFn("substring", Seq(s, Const(k: Long, _), Const(l: Long, _)), PType.Str, f, false, _)
          if l >= 0 && s.ptype == PType.Str && !f.isInstanceOf[SubstringKernel] =>
        Some(SubstringKernel(k, l))
      case _ =>
        None

end SubstringKernel
