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
  * The function of `to_utf8(s)` and `encode(s)`, evaluated over a whole vector by [[RowFn.eval]]
  * (`vector_utf8`). The text of an INTEGER or BIGINT cast to a string is written as ASCII digits
  * without building the String; other text is encoded row by row, copying ASCII chars as bytes
  */
case object Utf8Kernel extends (Array[Any] => Any):
  def apply(a: Array[Any]): Any = Blob.utf8(a(0).asInstanceOf[String])

  /** Whether `args` are one string, so that [[eval]] computes the call */
  def accepts(args: Seq[VExpr]): Boolean = args.size == 1 && args.head.ptype == PType.Str

  /** The UTF-8 bytes of every row of `arg`, NULL where it is NULL */
  def eval(arg: VExpr, b: Batch): Vec =
    arg match
      case CastExpr(i, PType.Str, _, _, _, _) if isInteger(i.ptype) =>
        i.eval(b) match
          case v: LongVec if v.ptype == PType.Int64 =>
            digits(v.nulls, b.size, k => v.values(k))
          case v: IntVec if v.ptype == PType.Int32 =>
            digits(v.nulls, b.size, k => v.values(k).toLong)
          case v =>
            text(Kernels.asStrVec(Kernels.cast(v, PType.Str, tryCast = false)), b.size)
      case _ =>
        text(Kernels.asStrVec(arg.eval(b)), b.size)

  /** `e` with each `to_utf8` and `encode` of a string evaluated by this kernel */
  def rewrite(e: VExpr): VExpr =
    if !contains(e) then
      e
    else
      try
        wvlet.lang.engine.plan.VExprs.mapChildren(e, rewrite) match
          case r: RowFn if applies(r) =>
            r.copy(f = this)
          case other =>
            other
      catch
        case _: IllegalStateException =>
          e

  private def contains(e: VExpr): Boolean =
    e match
      case r: RowFn if applies(r) =>
        true
      case _ =>
        e.children.exists(contains)

  private def applies(r: RowFn): Boolean =
    (r.name == "to_utf8" || r.name == "encode") && r.ptype == PType.BinaryT && !r.nullSafe &&
      r.f != this && accepts(r.args)

  private def isInteger(t: PType): Boolean = t == PType.Int64 || t == PType.Int32

  private def text(v: StrVec, n: Int): Vec =
    val out = new Array[AnyRef](n)
    val hb  = StrVec.asciiBytes(v)
    var i   = 0
    if hb != null then
      // ASCII rows held as bytes (`integer_text_bytes`) are their own UTF-8
      while i < n do
        val r = hb.rowOf(i)
        if r >= 0 && !v.isNull(i) then
          out(i) = Blob.wrap(
            java.util.Arrays.copyOfRange(hb.data, hb.offsets(r), hb.offsets(r + 1))
          )
        i += 1
    else
      while i < n do
        if !v.isNull(i) then
          out(i) = encode(v.str(i))
        i += 1
    ObjVec(PType.BinaryT, out, v.nulls)

  private def encode(s: String): Blob =
    val n = s.length
    val a = new Array[Byte](n)
    var k = 0
    while k < n do
      val c = s.charAt(k)
      if c >= 0x80 then
        return Blob.utf8(s)
      a(k) = c.toByte
      k += 1
    Blob.wrap(a)

  private inline def digits(nulls: Array[Boolean], n: Int, inline value: Int => Long): Vec =
    val out = new Array[AnyRef](n)
    val buf = new Array[Byte](20)
    var i   = 0
    while i < n do
      if nulls == null || !nulls(i) then
        out(i) = Blob.wrap(ascii(value(i), buf))
      i += 1
    ObjVec(PType.BinaryT, out, nulls)

  /** The bytes of `java.lang.Long.toString(v)`, written backwards into `buf` (20 bytes) first */
  private[expr] def ascii(v: Long, buf: Array[Byte] = new Array[Byte](20)): Array[Byte] =
    // Digits of the negative value, whose range holds Long.MinValue
    var q =
      if v < 0 then
        v
      else
        -v
    var k = buf.length
    while
      val r = q / 10
      k -= 1
      buf(k) = ('0' - (q - r * 10)).toByte
      q = r
      q != 0
    do
      (
    )
    if v < 0 then
      k -= 1
      buf(k) = '-'.toByte
    java.util.Arrays.copyOfRange(buf, k, buf.length)

end Utf8Kernel
