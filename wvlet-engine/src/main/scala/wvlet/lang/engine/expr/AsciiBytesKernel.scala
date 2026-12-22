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
  * The function of a string call that, over inputs held as ASCII bytes ([[StrVec.asciiBytes]]),
  * writes its result as ASCII bytes instead of one String per row: concatenation (`concat_bytes`)
  * and `lower`/`upper` (`case_map_bytes`). [[evalBytes]] returns null for any other input, and the
  * call then runs `fallback` row by row, as it did without the kernel
  */
final case class AsciiBytesKernel(op: AsciiBytesKernel.Op, fallback: Array[Any] => Any)
    extends (Array[Any] => Any):
  import AsciiBytesKernel.*

  def apply(a: Array[Any]): Any = fallback(a)

  /** The call over the evaluated arguments `vs` of `args` as ASCII bytes, or null */
  def evalBytes(args: Seq[VExpr], vs: Array[Vec], n: Int): Vec =
    op match
      case Op.Concat | Op.ConcatSkipNulls =>
        concat(args, vs, n, skipNulls = op == Op.ConcatSkipNulls)
      case Op.Lower =>
        mapCase(vs(0), n, upper = false)
      case Op.Upper =>
        mapCase(vs(0), n, upper = true)

end AsciiBytesKernel

object AsciiBytesKernel:

  enum Op:
    /** `||`: NULL when an argument is NULL */
    case Concat

    /** `concat` and Wvlet's `+` and string interpolation: NULL arguments add nothing */
    case ConcatSkipNulls
    case Lower
    case Upper

  /**
    * `e` with each concatenation of strings (`concat`) and each `lower` and `upper` (`caseMap`)
    * writing ASCII bytes
    */
  def rewrite(e: VExpr, concat: Boolean, caseMap: Boolean): VExpr =
    val cases = caseMap && asciiCaseIsRoot
    if !concat && !cases then
      e
    else
      val concats =
        if concat then
          concatOp
        else
          (_: RowFn) => None
      val maps =
        if cases then
          caseOp
        else
          (_: RowFn) => None
      rewrite(e, r => concats(r).orElse(maps(r)))

  // String.toLowerCase/toUpperCase use the default locale, which maps ASCII letters as the byte
  // path does in every locale but Turkish and Azeri (dotted and dotless i)
  private[expr] val asciiCaseIsRoot: Boolean =
    val upper = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
    val lower = "abcdefghijklmnopqrstuvwxyz"
    upper.toLowerCase == lower && lower.toUpperCase == upper

  private def concatOp(r: RowFn): Option[Op] =
    r.name match
      case "||" if !r.nullSafe =>
        Some(Op.Concat)
      case "concat" | "string_concat" | "string_interpolation"
          if r.nullSafe && r.ptype == PType.Str =>
        Some(Op.ConcatSkipNulls)
      case _ =>
        None

  private def caseOp(r: RowFn): Option[Op] =
    r.name match
      case "lower" if r.args.size == 1 =>
        Some(Op.Lower)
      case "upper" if r.args.size == 1 =>
        Some(Op.Upper)
      case _ =>
        None

  private def rewrite(e: VExpr, opOf: RowFn => Option[Op]): VExpr =
    def kernelOf(r: RowFn): Option[AsciiBytesKernel] =
      if applies(r) then
        opOf(r).map(AsciiBytesKernel(_, r.f))
      else
        None

    def applies(r: RowFn): Boolean =
      r.ptype == PType.Str && !r.f.isInstanceOf[AsciiBytesKernel] && opOf(r).isDefined

    def contains(e: VExpr): Boolean =
      e match
        case r: RowFn if applies(r) =>
          true
        case _ =>
          e.children.exists(contains)

    def go(e: VExpr): VExpr =
      if !contains(e) then
        e
      else
        try
          wvlet.lang.engine.plan.VExprs.mapChildren(e, go) match
            case r: RowFn =>
              kernelOf(r).map(k => r.copy(f = k)).getOrElse(r)
            case other =>
              other
        catch
          case _: IllegalStateException =>
            e

    go(e)

  end rewrite

  /** The ASCII bytes of `s`, or null when it has a non-ASCII char */
  private def asciiOf(s: String): Array[Byte] =
    val out = new Array[Byte](s.length)
    var k   = 0
    while k < s.length do
      val c = s.charAt(k)
      if c >= 0x80 then
        return null
      out(k) = c.toByte
      k += 1
    out

  private def concat(args: Seq[VExpr], vs: Array[Vec], n: Int, skipNulls: Boolean): Vec =
    val m = vs.length
    // A constant argument as its bytes (null for a NULL constant), else the argument's bytes view
    val consts = new Array[Array[Byte]](m)
    val fixed  = new Array[Boolean](m)
    val views  = new Array[StrVec.Bytes](m)
    var j      = 0
    while j < m do
      args(j) match
        case Const(null, _) =>
          if !skipNulls then
            return null
          fixed(j) = true
        case Const(s: String, _) =>
          val b = asciiOf(s)
          if b == null then
            return null
          fixed(j) = true
          consts(j) = b
        case _ =>
          val hb = StrVec.asciiBytes(vs(j))
          if hb == null then
            return null
          views(j) = hb
      j += 1

    // Sizes first, then the bytes
    val offsets               = new Array[Int](n + 1)
    var nulls: Array[Boolean] = null
    var total                 = 0L
    var i                     = 0
    while i < n do
      var len    = 0L
      var isNull = false
      j = 0
      while j < m do
        if fixed(j) then
          if consts(j) != null then
            len += consts(j).length
        else
          val hb = views(j)
          val r  = hb.rowOf(i)
          if r < 0 || vs(j).isNull(i) then
            if !skipNulls then
              isNull = true
          else
            len += hb.offsets(r + 1) - hb.offsets(r)
        j += 1
      if isNull then
        if nulls == null then
          nulls = new Array[Boolean](n)
        nulls(i) = true
      else
        total += len
        if total > Int.MaxValue - 16 then
          return null
      offsets(i + 1) = total.toInt
      i += 1

    val data = new Array[Byte](total.toInt)
    i = 0
    while i < n do
      if nulls == null || !nulls(i) then
        var at = offsets(i)
        j = 0
        while j < m do
          if fixed(j) then
            val c = consts(j)
            if c != null then
              System.arraycopy(c, 0, data, at, c.length)
              at += c.length
          else
            val hb = views(j)
            val r  = hb.rowOf(i)
            if r >= 0 && !vs(j).isNull(i) then
              val from = hb.offsets(r)
              val len  = hb.offsets(r + 1) - from
              System.arraycopy(hb.data, from, data, at, len)
              at += len
          j += 1
      i += 1
    StrVec.ofBytes(data, offsets, nulls, n, ascii = true)

  end concat

  private def mapCase(v: Vec, n: Int, upper: Boolean): Vec =
    val hb = StrVec.asciiBytes(v)
    if hb == null then
      return null
    val (from, to) =
      if upper then
        ('a'.toByte, 'z'.toByte)
      else
        ('A'.toByte, 'Z'.toByte)
    val shift: Int =
      if upper then
        'A' - 'a'
      else
        'a' - 'A'
    val nulls   = v.nulls
    val offsets = new Array[Int](n + 1)
    var total   = 0L
    var i       = 0
    while i < n do
      val r = hb.rowOf(i)
      if r >= 0 && (nulls == null || !nulls(i)) then
        total += hb.offsets(r + 1) - hb.offsets(r)
        if total > Int.MaxValue - 16 then
          return null
      offsets(i + 1) = total.toInt
      i += 1
    val data = new Array[Byte](total.toInt)
    i = 0
    while i < n do
      val r = hb.rowOf(i)
      if r >= 0 && (nulls == null || !nulls(i)) then
        var k  = hb.offsets(r)
        val e  = hb.offsets(r + 1)
        var at = offsets(i)
        while k < e do
          val c = hb.data(k)
          data(at) =
            if c >= from && c <= to then
              (c + shift).toByte
            else
              c
          k += 1
          at += 1
      i += 1
    StrVec.ofBytes(data, offsets, nulls, n, ascii = true)

  end mapCase

end AsciiBytesKernel
