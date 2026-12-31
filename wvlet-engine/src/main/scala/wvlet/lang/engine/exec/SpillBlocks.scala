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
package wvlet.lang.engine.exec

import wvlet.lang.engine.vector.*

import java.math.BigDecimal as JBigDecimal
import java.nio.ByteBuffer

/**
  * The block format of spill files: one batch as bytes, with every column as the engine holds it.
  * Per column a tag, a null flag (and one byte per row when it has nulls), then its values:
  * primitives as arrays, strings as their chars with a length per row (-1 for null), strings held
  * as batch entries as the entries and the codes, and BigDecimal decimals as scale and unscaled
  * bytes. A column's strings are Latin-1 bytes when those read back as the same strings
  * (`latin1_spill_strings`), else UTF-16 chars, which keep any String exactly. The column types
  * come from the schema on read. Intervals are a presence byte and 16 bytes each. Lists, maps, and
  * structs (`AnyT`) are their [[SpillValues]] bytes: exchange pages carry them, while operators
  * still don't spill them ([[spillable]]).
  */
object SpillBlocks:
  private final val TBool    = 0
  private final val TInt     = 1
  private final val TLong    = 2
  private final val TDouble  = 3
  private final val TStr     = 4
  private final val TEntries = 5
  private final val TBigDec  = 6
  private final val TNull    = 7
  // TStr and TEntries with the strings as Latin-1 bytes
  private final val TStrLatin1     = 8
  private final val TEntriesLatin1 = 9
  private final val TInterval      = 10
  private final val TAny           = 11
  private final val TBinary        = 12

  /** Whether operators spill batches of `schema` ([[encode]] takes any schema) */
  def spillable(schema: Schema): Boolean = schema.types.forall(!_.isNested)

  /**
    * The bytes of `b`'s rows (its deferred columns gathered). With `latin1Strings`, a column's
    * strings are written as Latin-1 bytes when they all fit. The block starts after `reserve`
    * leading bytes, left zero for the caller's header
    */
  def encode(b: Batch, latin1Strings: Boolean = true, reserve: Int = 0): Array[Byte] =
    val cols = b.columns.map(c => dedup(withNulls(c)))
    // Bytes made before the block: the Latin-1 bytes of a column's strings, the values of an any
    // column, or null
    val pre = cols.map {
      case o: ObjVec if o.ptype.isNested =>
        SpillValues.encode(o.size, o.get)
      case v =>
        if latin1Strings then
          latin1Of(v)
        else
          null
    }
    var bytes = 8L
    var i     = 0
    while i < cols.length do
      bytes += columnBytes(cols(i), pre(i))
      i += 1
    require(bytes + reserve <= Int.MaxValue, s"A spill block of ${bytes} bytes is too large")
    val buf = ByteBuffer.allocate(reserve + bytes.toInt)
    buf.position(reserve)
    buf.putInt(b.size)
    buf.putInt(cols.length)
    i = 0
    while i < cols.length do
      putColumn(buf, cols(i), pre(i))
      i += 1
    buf.array()

  /** The batch of `schema` written as `bytes` by [[encode]] */
  def decode(schema: Schema, bytes: Array[Byte]): Batch = decode(schema, bytes, 0, bytes.length)

  /** The batch of `schema` written by [[encode]] as the `length` bytes of `bytes` from `offset` */
  def decode(schema: Schema, bytes: Array[Byte], offset: Int, length: Int): Batch =
    WireInput.reading("A block of rows") {
      val buf = ByteBuffer.wrap(bytes, offset, length)
      val n   = buf.getInt()
      val nc  = buf.getInt()
      require(nc == schema.size, s"A spill block of ${nc} columns read as ${schema.size}")
      val cols = Array.tabulate[Vec](nc)(c => getColumn(buf, schema(c).ptype, n))
      Batch(cols, n)
    }

  // Rows of the null type take a byte each, so that a block's size bounds what reading it takes
  private def withNulls(v: Vec): Vec =
    if v.ptype == PType.Null && v.nulls == null then
      Vec.nullVec(PType.Null, v.size)
    else
      v

  /**
    * A plain string vector whose values repeat (at most half distinct) as entries and codes, so the
    * block holds each string once and reads back coded, for grouping by codes
    */
  private def dedup(v: Vec): Vec =
    v match
      case s: StrVec if s.holdsEntries =>
        // Only the entries the rows use: a gathered piece keeps its batch's whole dictionary
        val e     = entriesOf(s)
        val n     = s.size
        val codes = s.codes
        val remap = Array.fill(e.length)(-1)
        val used  = scala.collection.mutable.ArrayBuffer.empty[String]
        val out   = new Array[Int](n)
        var i     = 0
        while i < n do
          val c = codes(i)
          if c < 0 then
            out(i) = -1
          else
            if remap(c) < 0 then
              remap(c) = used.size
              used += e(c)
            out(i) = remap(c)
          i += 1
        if used.size == e.length then
          v
        else
          StrVec.ofEntries(used.toArray, out, s.nulls, n)
      case s: StrVec if s.size >= 64 =>
        val n      = s.size
        val values = s.values
        val ids    = java.util.HashMap[String, Integer]()
        val codes  = new Array[Int](n)
        val limit  = n / 2
        var i      = 0
        while i < n do
          // Mostly distinct strings (comments, names): stop after a sample
          if i == 1024 && ids.size > 512 then
            return v
          val x = values(i)
          if x == null then
            codes(i) = -1
          else
            var c = ids.get(x)
            if c == null then
              if ids.size >= limit then
                return v
              c = ids.size
              ids.put(x, c)
            codes(i) = c
          i += 1
        val entries = new Array[String](ids.size)
        ids.forEach((x, c) => entries(c) = x)
        StrVec.ofEntries(entries, codes, s.nulls, n)
      case _ =>
        v

  // The Latin-1 bytes of a string column's values (its entries, held as entries), or null when it
  // isn't a string column or they don't all read back from Latin-1
  private def latin1Of(v: Vec): Array[Byte] =
    v match
      case s: StrVec if s.holdsEntries =>
        val e = entriesOf(s)
        SpillStrings.latin1(e, e.length)
      case s: StrVec =>
        SpillStrings.latin1(s.values, s.size)
      case _ =>
        null

  private def columnBytes(v: Vec, pre: Array[Byte]): Long =
    val n     = v.size.toLong
    val nulls =
      if v.nulls != null then
        n
      else
        0L
    2L + nulls + (
      v match
        case _: BoolVec =>
          n
        case _: IntVec =>
          4L * n
        case _: LongVec =>
          8L * n
        case _: DoubleVec =>
          8L * n
        case s: StrVec if s.holdsEntries =>
          val e = entriesOf(s)
          4L + strBytes(e, e.length, pre) + 4L * n
        case s: StrVec =>
          strBytes(s.values, s.size, pre)
        case o: ObjVec if o.ptype == PType.Null =>
          0L
        case o: ObjVec if o.ptype == PType.IntervalT =>
          17L * n
        case o: ObjVec if o.ptype == PType.BinaryT =>
          var total = 4L * n
          var i     = 0
          while i < o.size do
            o.values(i) match
              case b: Blob =>
                total += b.length
              case _ =>
            i += 1
          total
        case o: ObjVec if o.ptype.isNested =>
          4L + pre.length
        case o: ObjVec =>
          var total = 0L
          var i     = 0
          while i < o.size do
            total += 8L
            o.values(i) match
              case d: JBigDecimal =>
                total += d.unscaledValue().bitLength() / 8 + 1
              case null =>
              case x    =>
                unsupported(o.ptype, x)
            i += 1
          total
    )

  end columnBytes

  private def unsupported(t: PType, x: Any): Nothing =
    throw IllegalArgumentException(s"Cannot spill a ${t} value of ${x.getClass.getName}")

  private def strBytes(values: Array[String], n: Int, latin1: Array[Byte]): Long =
    var total = 4L * n
    if latin1 != null then
      return total + latin1.length
    var i = 0
    while i < n do
      val s = values(i)
      if s != null then
        total += 2L * s.length
      i += 1
    total

  // The entries of a vector held as entries, read through rows' codes
  private def entriesOf(s: StrVec): Array[String] =
    val e = s.entryStrings
    if e != null then
      e
    else
      Array.empty

  private def putColumn(buf: ByteBuffer, v: Vec, pre: Array[Byte]): Unit =
    val tag =
      v match
        case _: BoolVec =>
          TBool
        case _: IntVec =>
          TInt
        case _: LongVec =>
          TLong
        case _: DoubleVec =>
          TDouble
        case s: StrVec if s.holdsEntries =>
          if pre != null then
            TEntriesLatin1
          else
            TEntries
        case _: StrVec =>
          if pre != null then
            TStrLatin1
          else
            TStr
        case o: ObjVec if o.ptype == PType.Null =>
          TNull
        case o: ObjVec if o.ptype == PType.IntervalT =>
          TInterval
        case o: ObjVec if o.ptype == PType.BinaryT =>
          TBinary
        case o: ObjVec if o.ptype.isNested =>
          TAny
        case _: ObjVec =>
          TBigDec
    buf.put(tag.toByte)
    val nulls = v.nulls
    if nulls == null then
      buf.put(0.toByte)
    else
      buf.put(1.toByte)
      var i = 0
      while i < v.size do
        buf.put(
          if nulls(i) then
            1.toByte
          else
            0.toByte
        )
        i += 1
    v match
      case b: BoolVec =>
        var i = 0
        while i < b.size do
          buf.put(
            if b.values(i) then
              1.toByte
            else
              0.toByte
          )
          i += 1
      case x: IntVec =>
        buf.asIntBuffer().put(x.values, 0, x.size)
        skip(buf, 4L * x.size)
      case x: LongVec =>
        buf.asLongBuffer().put(x.values, 0, x.size)
        skip(buf, 8L * x.size)
      case x: DoubleVec =>
        buf.asDoubleBuffer().put(x.values, 0, x.size)
        skip(buf, 8L * x.size)
      case s: StrVec if s.holdsEntries =>
        val e = entriesOf(s)
        buf.putInt(e.length)
        putStrings(buf, e, e.length, pre)
        buf.asIntBuffer().put(s.codes, 0, s.size)
        skip(buf, 4L * s.size)
      case s: StrVec =>
        putStrings(buf, s.values, s.size, pre)
      case o: ObjVec if o.ptype == PType.Null =>
      case o: ObjVec if o.ptype.isNested      =>
        buf.putInt(pre.length)
        buf.put(pre)
      case o: ObjVec if o.ptype == PType.BinaryT =>
        var i = 0
        while i < o.size do
          o.values(i) match
            case b: Blob =>
              buf.putInt(b.length)
              buf.put(b.array)
            case _ =>
              buf.putInt(-1)
          i += 1
      case o: ObjVec if o.ptype == PType.IntervalT =>
        var i = 0
        while i < o.size do
          o.values(i) match
            case iv: Interval =>
              buf.put(1.toByte)
              buf.putInt(iv.months)
              buf.putInt(iv.days)
              buf.putLong(iv.micros)
            case _ =>
              buf.put(0.toByte)
              buf.putInt(0)
              buf.putInt(0)
              buf.putLong(0L)
          i += 1
      case o: ObjVec =>
        var i = 0
        while i < o.size do
          o.values(i) match
            case d: JBigDecimal =>
              val u = d.unscaledValue().toByteArray
              buf.putInt(d.scale())
              buf.putInt(u.length)
              buf.put(u)
            case null =>
              buf.putInt(0)
              buf.putInt(-1)
            case x =>
              unsupported(o.ptype, x)
          i += 1
    end match

  end putColumn

  private def skip(buf: ByteBuffer, bytes: Long): Unit = buf.position(buf.position() + bytes.toInt)

  private def putStrings(
      buf: ByteBuffer,
      values: Array[String],
      n: Int,
      latin1: Array[Byte]
  ): Unit =
    val lens = buf.asIntBuffer()
    var i    = 0
    while i < n do
      val s = values(i)
      lens.put(
        if s == null then
          -1
        else
          s.length
      )
      i += 1
    skip(buf, 4L * n)
    if latin1 != null then
      buf.put(latin1)
      return
    val chars = buf.asCharBuffer()
    var total = 0L
    i = 0
    while i < n do
      val s = values(i)
      if s != null && s.length > 0 then
        chars.put(s)
        total += s.length
      i += 1
    skip(buf, 2L * total)

  end putStrings

  private def getStrings(buf: ByteBuffer, n: Int, latin1: Boolean): Array[String] =
    val lens = new Array[Int](WireInput.checkCount(n, 4, buf.remaining()))
    buf.asIntBuffer().get(lens)
    skip(buf, 4L * n)
    if latin1 then
      val (out, read) = SpillStrings.fromLatin1(
        buf.array(),
        buf.arrayOffset() + buf.position(),
        lens
      )
      skip(buf, read)
      return out
    var total = 0L
    var i     = 0
    while i < n do
      if lens(i) > 0 then
        total += lens(i)
      i += 1
    if total * 2 > buf.remaining() then
      WireInput.damaged(s"${total} chars with ${buf.remaining()} bytes left")
    val chars = new Array[Char](total.toInt)
    buf.asCharBuffer().get(chars)
    skip(buf, 2L * total)
    val out = new Array[String](n)
    var off = 0
    i = 0
    while i < n do
      val len = lens(i)
      if len >= 0 then
        out(i) = String(chars, off, len)
        off += len
      i += 1
    out

  end getStrings

  private def getColumn(buf: ByteBuffer, t: PType, n: Int): Vec =
    val tag = buf.get().toInt
    // A row takes at least a byte in every kind of column
    WireInput.checkCount(n, 1, buf.remaining())
    val nulls =
      if buf.get() == 0 then
        null
      else
        val a = new Array[Boolean](n)
        var i = 0
        while i < n do
          a(i) = buf.get() != 0
          i += 1
        a
    tag match
      case TBool =>
        val a = new Array[Boolean](n)
        var i = 0
        while i < n do
          a(i) = buf.get() != 0
          i += 1
        BoolVec(a, nulls)
      case TInt =>
        val a = new Array[Int](n)
        buf.asIntBuffer().get(a)
        skip(buf, 4L * n)
        IntVec(t, a, nulls)
      case TLong =>
        val a = new Array[Long](n)
        buf.asLongBuffer().get(a)
        skip(buf, 8L * n)
        LongVec(t, a, nulls)
      case TDouble =>
        val a = new Array[Double](n)
        buf.asDoubleBuffer().get(a)
        skip(buf, 8L * n)
        DoubleVec(a, nulls)
      case TStr | TStrLatin1 =>
        StrVec(getStrings(buf, n, tag == TStrLatin1), nulls)
      case TEntries | TEntriesLatin1 =>
        val e     = getStrings(buf, buf.getInt(), tag == TEntriesLatin1)
        val codes = new Array[Int](n)
        buf.asIntBuffer().get(codes)
        skip(buf, 4L * n)
        StrVec.ofEntries(e, codes, nulls, n)
      case TNull =>
        Vec.nullVec(t, n)
      case TInterval =>
        val a = new Array[AnyRef](n)
        var i = 0
        while i < n do
          val present = buf.get() != 0
          val months  = buf.getInt()
          val days    = buf.getInt()
          val micros  = buf.getLong()
          if present then
            a(i) = Interval(months, days, micros)
          i += 1
        ObjVec(t, a, nulls)
      case TBinary =>
        val a = new Array[AnyRef](n)
        var i = 0
        while i < n do
          val len = buf.getInt()
          if len >= 0 then
            val b = new Array[Byte](WireInput.checkCount(len, 1, buf.remaining()))
            buf.get(b)
            a(i) = Blob.wrap(b)
          i += 1
        ObjVec(t, a, nulls)
      case TAny =>
        // On Scala Native, a stream over an array goes on after the end of the array
        val len    = WireInput.checkCount(buf.getInt(), 1, buf.remaining())
        val values = SpillValues.decode(buf.array(), buf.arrayOffset() + buf.position(), len, n)
        skip(buf, len)
        ObjVec(t, values, nulls)
      case TBigDec =>
        val a = new Array[AnyRef](n)
        var i = 0
        while i < n do
          val scale = buf.getInt()
          val len   = buf.getInt()
          if len >= 0 then
            val u = new Array[Byte](WireInput.checkCount(len, 1, buf.remaining()))
            buf.get(u)
            a(i) = WireInput.decimal(u, scale)
          i += 1
        ObjVec(t, a, nulls)
      case other =>
        throw IllegalStateException(s"Unknown spill column tag ${other}")
    end match

  end getColumn

end SpillBlocks
