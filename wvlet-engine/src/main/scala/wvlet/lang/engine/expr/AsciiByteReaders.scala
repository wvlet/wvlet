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
  * Readers of string vectors held as ASCII bytes ([[StrVec.asciiBytes]], `ascii_byte_readers`) that
  * build no String per row: `length` and `strlen` (the byte length), the `sha256`, `md5` and `sha1`
  * digests (of the row's bytes), and string IN lists ([[InList.asciiBytes]]). Other vectors take
  * the String path, so results are the same either way
  */
object AsciiByteReaders:

  /**
    * A row function of one string argument evaluated over a whole vector by [[RowFn.eval]]. Each is
    * a case object, so equal calls stay `==`
    */
  sealed trait Kernel extends (Array[Any] => Any):
    /** The function's name in [[ScalarFunctions]] */
    def name: String

    /** The result type */
    def ptype: PType

    /** The value of one non-null row's text */
    def ofString(s: String): Any

    /** The value of one non-null row's ASCII bytes from `from` until `to` */
    def ofAscii(data: Array[Byte], from: Int, to: Int): Any

    def apply(a: Array[Any]): Any = ofString(a(0).asInstanceOf[String])

    /** Whether `args` are one string, so that [[eval]] computes the call */
    def accepts(args: Seq[VExpr]): Boolean = args.size == 1 && args.head.ptype == PType.Str

    /** The value of every row of `arg`, NULL where it is NULL */
    def eval(arg: VExpr, b: Batch): Vec =
      val v     = Kernels.asStrVec(arg.eval(b))
      val n     = b.size
      val nulls = v.nulls
      val hb    = StrVec.asciiBytes(v)
      val out   = VecBuilder(ptype, n)
      var i     = 0
      if hb != null then
        while i < n do
          val r = hb.rowOf(i)
          if r < 0 || (nulls != null && nulls(i)) then
            out.addNull()
          else
            out.add(ofAscii(hb.data, hb.offsets(r), hb.offsets(r + 1)))
          i += 1
      else
        while i < n do
          if nulls != null && nulls(i) then
            out.addNull()
          else
            out.add(ofString(v.str(i)))
          i += 1
      out.result()

  end Kernel

  /** `length` (code points), whose count over ASCII is the byte length */
  case object Length extends Kernel:
    def name                                                = "length"
    def ptype                                               = PType.Int64
    def ofString(s: String): Any                            = s.codePointCount(0, s.length).toLong
    def ofAscii(data: Array[Byte], from: Int, to: Int): Any = (to - from).toLong
    override def eval(arg: VExpr, b: Batch): Vec            = lengths(this, arg, b)

  /** `strlen` and `octet_length` of a string (UTF-8 bytes) */
  case object OctetLength extends Kernel:
    def name                                                = "strlen"
    def ptype                                               = PType.Int64
    def ofString(s: String): Any                            = TextFunctions.octetLength(s)
    def ofAscii(data: Array[Byte], from: Int, to: Int): Any = (to - from).toLong
    override def eval(arg: VExpr, b: Batch): Vec            = lengths(this, arg, b)

  /** Lowercase hex SHA-256 of the UTF-8 bytes */
  case object Sha256Hex extends Kernel:
    def name                                                = "sha256"
    def ptype                                               = PType.Str
    def ofString(s: String): Any                            = Encoding.sha256(s)
    def ofAscii(data: Array[Byte], from: Int, to: Int): Any = Encoding.sha256(
      java.util.Arrays.copyOfRange(data, from, to)
    )

  /** Lowercase hex MD5 of the UTF-8 bytes */
  case object Md5Hex extends Kernel:
    def name                                                = "md5"
    def ptype                                               = PType.Str
    def ofString(s: String): Any                            = Encoding.md5(s)
    def ofAscii(data: Array[Byte], from: Int, to: Int): Any = Encoding.md5(
      java.util.Arrays.copyOfRange(data, from, to)
    )

  /** Lowercase hex SHA-1 of the UTF-8 bytes */
  case object Sha1Hex extends Kernel:
    def name                                                = "sha1"
    def ptype                                               = PType.Str
    def ofString(s: String): Any                            = Encoding.sha1(s)
    def ofAscii(data: Array[Byte], from: Int, to: Int): Any = Encoding.sha1(
      java.util.Arrays.copyOfRange(data, from, to)
    )

  private val kernels: Map[String, Kernel] =
    Seq(Length, OctetLength, Sha256Hex, Md5Hex, Sha1Hex).map(k => k.name -> k).toMap +
      ("octet_length" -> OctetLength)

  // Lengths into a long array, with no boxing per row
  private def lengths(k: Kernel, arg: VExpr, b: Batch): Vec =
    val v     = Kernels.asStrVec(arg.eval(b))
    val n     = b.size
    val nulls = v.nulls
    val hb    = StrVec.asciiBytes(v)
    val out   = new Array[Long](n)
    var i     = 0
    if hb != null then
      while i < n do
        val r = hb.rowOf(i)
        if r >= 0 && (nulls == null || !nulls(i)) then
          out(i) = hb.offsets(r + 1) - hb.offsets(r)
        i += 1
    else
      while i < n do
        if nulls == null || !nulls(i) then
          out(i) = k.ofString(v.str(i)).asInstanceOf[Long]
        i += 1
    LongVec(PType.Int64, out, nulls)

  /**
    * `e` with each string `length`, `strlen` and digest call evaluated by a [[Kernel]], and each IN
    * list over a string compared by bytes where its input holds ASCII bytes
    */
  def rewrite(e: VExpr): VExpr =
    if !contains(e) then
      e
    else
      try
        wvlet.lang.engine.plan.VExprs.mapChildren(e, rewrite) match
          case r: RowFn if kernelOf(r) != null =>
            r.copy(f = kernelOf(r))
          case x: InList if inListApplies(x) =>
            x.copy(asciiBytes = true)
          case other =>
            other
      catch
        case _: IllegalStateException =>
          e

  private def contains(e: VExpr): Boolean =
    e match
      case r: RowFn if kernelOf(r) != null =>
        true
      case x: InList if inListApplies(x) =>
        true
      case _ =>
        e.children.exists(contains)

  private def kernelOf(r: RowFn): Kernel =
    kernels.get(r.name) match
      case Some(k) if r.ptype == k.ptype && !r.nullSafe && r.f != k && k.accepts(r.args) =>
        k
      case _ =>
        null

  private def inListApplies(x: InList): Boolean =
    !x.asciiBytes && x.child.ptype == PType.Str && x.values.nonEmpty &&
      x.values.forall(_.isInstanceOf[String])

  /**
    * The values of a string IN list in a table keyed by `String.hashCode`, which rows held as ASCII
    * bytes probe with [[StrVec.asciiHash]] and [[StrVec.asciiEquals]]
    */
  final class StringSet private (slots: Array[String], hashes: Array[Int]):
    private val mask = slots.length - 1

    /**
      * The IN result of `v` with [[InList]]'s NULL semantics, or null unless it holds ASCII bytes
      */
    def eval(v: Vec, n: Int, hasNullValue: Boolean, negate: Boolean): Vec =
      val hb = StrVec.asciiBytes(v)
      if hb == null then
        return null
      val vn                    = v.nulls
      val o                     = new Array[Boolean](n)
      var nulls: Array[Boolean] = null
      var i                     = 0
      while i < n do
        val r = hb.rowOf(i)
        if r < 0 || (vn != null && vn(i)) then
          if nulls == null then
            nulls = new Array[Boolean](n)
          nulls(i) = true
        else
          val found = contains(hb.data, hb.offsets(r), hb.offsets(r + 1))
          if !found && hasNullValue then
            if nulls == null then
              nulls = new Array[Boolean](n)
            nulls(i) = true
          else
            o(i) = found != negate
        i += 1
      BoolVec(o, nulls)

    end eval

    private def contains(data: Array[Byte], from: Int, to: Int): Boolean =
      val h    = StrVec.asciiHash(data, from, to)
      var slot = StringSet.mix(h) & mask
      while true do
        val c = slots(slot)
        if c == null then
          return false
        if hashes(slot) == h && StrVec.asciiEquals(c, data, from, to) then
          return true
        slot = (slot + 1) & mask
      false

  end StringSet

  object StringSet:
    private def mix(h: Int): Int = h ^ (h >>> 16)

    /** The table of `values`, which are non-null strings */
    def of(values: Set[Any]): StringSet =
      // At most half full, so that every probe reaches a free slot
      val size   = Integer.highestOneBit(math.max(1, values.size) * 2) * 2
      val slots  = new Array[String](size)
      val hashes = new Array[Int](size)
      values.foreach { x =>
        val s    = x.asInstanceOf[String]
        val h    = s.hashCode
        var slot = mix(h) & (size - 1)
        while slots(slot) != null do
          slot = (slot + 1) & (size - 1)
        slots(slot) = s
        hashes(slot) = h
      }
      StringSet(slots, hashes)

end AsciiByteReaders
