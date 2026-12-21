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
  * INTEGER and BIGINT casts to a string written as ASCII digits into one byte array with offsets
  * (`integer_text_bytes`), as `java.lang.Long.toString` writes them, instead of one String and its
  * byte array per row. The vector holds its rows as ASCII bytes ([[StrVec.ofBytes]]): readers of
  * bytes ([[Utf8Kernel]], string equality with a constant, group and join keys with
  * `string_key_bytes`) never build the Strings, and other readers build them once per vector
  */
object IntegerTextBytes:

  /** `e` with each INTEGER or BIGINT cast to a string writing bytes */
  def rewrite(e: VExpr): VExpr =
    if !contains(e) then
      e
    else
      try
        wvlet.lang.engine.plan.VExprs.mapChildren(e, rewrite) match
          case c: CastExpr if applies(c) =>
            c.copy(textBytes = true)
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
    c.ptype == PType.Str && !c.textBytes &&
      (c.child.ptype == PType.Int64 || c.child.ptype == PType.Int32)

  /** [[Kernels.cast]], writing the text of INTEGER and BIGINT vectors as bytes */
  def cast(v: Vec, to: PType, tryCast: Boolean, checked: Boolean): Vec =
    (v, to) match
      case (l: LongVec, PType.Str) if l.ptype == PType.Int64 =>
        val x = l.values
        text(x.length, l.nulls, k => x(k))
      case (i: IntVec, PType.Str) if i.ptype == PType.Int32 =>
        val x = i.values
        text(x.length, i.nulls, k => x(k).toLong)
      case _ =>
        Kernels.cast(v, to, tryCast, checked)

  /**
    * `a = y` (or `a != y` without `eq`) over a vector holding ASCII bytes ([[StrVec.asciiBytes]]),
    * into `o`: bytes compare as their Strings do, so no row builds one
    */
  def equalTo(a: StrVec, y: String, eq: Boolean, o: Array[Boolean]): Vec =
    val hb    = StrVec.asciiBytes(a)
    val nulls = a.nulls
    val n     = a.size
    var i     = 0
    if hb == null then
      // The bytes were dropped since the caller saw them: compare the Strings
      val x = a.values
      while i < n do
        o(i) = (nulls != null && nulls(i)) || (x(i).equals(y) == eq)
        i += 1
    else
      while i < n do
        val r = hb.rowOf(i)
        o(i) =
          r < 0 ||
            (nulls != null && nulls(i)) ||
            (StrVec.asciiEquals(y, hb.data, hb.offsets(r), hb.offsets(r + 1)) == eq)
        i += 1
    BoolVec(o, nulls)

  /** The decimal text of n integers as one ASCII byte array: sized first, then written */
  private inline def text(n: Int, nulls: Array[Boolean], inline value: Int => Long): StrVec =
    val offsets = new Array[Int](n + 1)
    var total   = 0L
    var i       = 0
    while i < n do
      if nulls == null || !nulls(i) then
        total += size(value(i))
      offsets(i + 1) = total.toInt
      i += 1
    if total > Int.MaxValue - 16 then
      throw IllegalStateException(s"integer text of ${n} rows exceeds 2 GiB")
    val data = new Array[Byte](total.toInt)
    i = 0
    while i < n do
      if nulls == null || !nulls(i) then
        write(value(i), data, offsets(i + 1))
      i += 1
    StrVec.ofBytes(data, offsets, nulls, n, ascii = true)

  /** The length of `java.lang.Long.toString(x)` */
  private[expr] def size(x: Long): Int =
    // Digits of the negative value, whose range holds Long.MinValue
    var d = 1
    var q = x
    if x >= 0 then
      d = 0
      q = -x
    var p = -10L
    var k = 1
    while k < 19 do
      if q > p then
        return k + d
      p *= 10
      k += 1
    19 + d

  /** Writes the text of `x` into `data`, ending just before `end` */
  private[expr] def write(x: Long, data: Array[Byte], end: Int): Unit =
    var q =
      if x < 0 then
        x
      else
        -x
    var k = end
    while
      val r = q / 10
      k -= 1
      data(k) = ('0' - (q - r * 10)).toByte
      q = r
      q != 0
    do
      (
    )
    if x < 0 then
      data(k - 1) = '-'.toByte

end IntegerTextBytes
