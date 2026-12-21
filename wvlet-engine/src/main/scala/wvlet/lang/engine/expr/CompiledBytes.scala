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

import CompiledExpr.*

/**
  * Byte registers of [[CompiledExpr]] programs: strings as their UTF-8 bytes and binary values as
  * their bytes, each row a view (start and length) into the chunk's base array. A string register
  * holds valid UTF-8 only, so that bytes compare, slice, and digest as the Strings do: a String
  * with an unpaired surrogate, or bytes that aren't UTF-8, make the batch fall back to the kernels.
  * A NULL or skipped row is an empty view
  */
private[expr] object CompiledBytes:

  /** The bytes a register's arena starts with */
  final val InitArena = 4096

  /** The longest row a register writes; a longer one falls back to the kernels */
  final val MaxRow = 1 << 20

  /** The most bytes a chunk of one register holds */
  final val MaxArena = 1 << 26

  private val Empty = new Array[Byte](0)

  private final val Sha256 = 0
  private final val Sha1   = 1
  private final val Md5    = 2

  private def digestLength(alg: Int): Int =
    alg match
      case Sha256 =>
        32
      case Sha1 =>
        20
      case _ =>
        16

  /** A function over bytes that the program computes */
  enum Fn:
    /** A substring of constant bounds (`len` < 0: to the end), of text or of binary values */
    case Substring(start: Long, len: Long, binary: Boolean)

    /** `concat` (`skipNulls`: NULL adds nothing) or `||` (NULL when an argument is) */
    case Concat(skipNulls: Boolean)

    /** A digest of the bytes, as lowercase hex text or as bytes */
    case Digest(alg: Int, hex: Boolean)

    /** `to_utf8`: a string's bytes as a binary value */
    case Utf8
    case BigEndian64
    case Xor

    /**
      * Whether the function runs on a guard's active rows only: it can fail, or costs enough per
      * row that skipping rows pays
      */
    def onActiveRows: Boolean =
      this match
        case _: Fn.Concat | _: Fn.Digest | Fn.BigEndian64 =>
          true
        case _ =>
          false

  end Fn

  /** The function over bytes `r` computes, if the program computes it */
  def fnOf(r: RowFn): Option[Fn] =
    def args(ts: PType*): Boolean = r.args.size == ts.size && r.args.map(_.ptype) == ts
    def bound(e: VExpr): Option[Long] =
      e match
        case Const(v: Long, PType.Int64) =>
          Some(v)
        case _ =>
          None
    r.name match
      case "substring" if !r.nullSafe && (r.args.size == 2 || r.args.size == 3) =>
        val binary = r.ptype == PType.BinaryT
        val len    =
          if r.args.size == 3 then
            bound(r.args(2))
          else
            Some(-1L)
        (bound(r.args(1)), len) match
          case (Some(k), Some(l)) if (r.args.size == 2 || l >= 0) &&
                (r.ptype == PType.Str || binary) && r.args.head.ptype == r.ptype =>
            Some(Fn.Substring(k, l, binary))
          case _ =>
            None
      case "||" if !r.nullSafe && r.ptype == PType.Str && r.args.forall(_.ptype == PType.Str) =>
        Some(Fn.Concat(skipNulls = false))
      case "concat" | "string_concat" | "string_interpolation"
          if r.nullSafe && r.ptype == PType.Str && r.args.forall(_.ptype == PType.Str) =>
        Some(Fn.Concat(skipNulls = true))
      case "sha256" | "sha1" | "md5"
          if !r.nullSafe && r.ptype == PType.Str && (args(PType.Str) || args(PType.BinaryT)) =>
        Some(Fn.Digest(algOf(r.name), hex = true))
      case "sha256_binary" | "md5_binary"
          if !r.nullSafe && r.ptype == PType.BinaryT && args(PType.BinaryT) =>
        Some(Fn.Digest(algOf(r.name.stripSuffix("_binary")), hex = false))
      case "to_utf8" | "encode" if !r.nullSafe && r.ptype == PType.BinaryT && args(PType.Str) =>
        Some(Fn.Utf8)
      case "from_big_endian_64" if !r.nullSafe && r.ptype == PType.Int64 && args(PType.BinaryT) =>
        Some(Fn.BigEndian64)
      case "xor" if !r.nullSafe && r.ptype == PType.Int64 && args(PType.Int64, PType.Int64) =>
        Some(Fn.Xor)
      case _ =>
        None
    end match

  end fnOf

  private def algOf(name: String): Int =
    name match
      case "sha256" =>
        Sha256
      case "sha1" =>
        Sha1
      case _ =>
        Md5

  /** Whether `c` is a cast the program computes over bytes */
  def isByteCast(c: CastExpr): Boolean =
    val from = c.child.ptype
    val to   = c.ptype
    (to == PType.Str && (from == PType.Int32 || from == PType.Int64)) ||
    (from == PType.Str && (to == PType.Int32 || to == PType.Int64)) ||
    (from == to && (to == PType.Str || to == PType.BinaryT))

  /** Whether `c` is a string IN list the program computes */
  def isByteIn(c: InList): Boolean =
    c.child.ptype == PType.Str && !c.substringRegions &&
      c.values
        .forall {
          case s: String =>
            validText(s)
          case _ =>
            false
        }

  /** Whether `s` has no unpaired surrogate, so that its UTF-8 bytes read back as `s` */
  def validText(s: String): Boolean =
    var k = 0
    while k < s.length do
      val c = s.charAt(k)
      if Character.isHighSurrogate(c) then
        if k + 1 >= s.length || !Character.isLowSurrogate(s.charAt(k + 1)) then
          return false
        k += 2
      else if Character.isLowSurrogate(c) then
        return false
      else
        k += 1
    true

  /** The bytes of a non-NULL string or binary constant, if the program can hold them */
  def constBytes(e: VExpr): Option[Array[Byte]] =
    e match
      case Const(s: String, PType.Str) if validText(s) =>
        Some(s.getBytes(java.nio.charset.StandardCharsets.UTF_8))
      case Const(b: Blob, PType.BinaryT) =>
        Some(b.array)
      case _ =>
        None

  /** Whether `e` is no constant the program can't hold as bytes */
  def constOk(e: VExpr): Boolean =
    e match
      case c @ Const(v, PType.Str | PType.BinaryT) if v != null =>
        constBytes(c).isDefined
      case _ =>
        true

  private def isAscii(b: Array[Byte]): Boolean = b.forall(_ >= 0)

  /** Constant byte values, one after another in `data`, as the branches of a switch */
  final class Consts(val data: Array[Byte], val starts: Array[Int], val lens: Array[Int]):
    val ascii: Boolean = isAscii(data)

  object Consts:
    /** The values (None for NULL) */
    def of(values: Seq[Option[Array[Byte]]]): Consts =
      val starts = new Array[Int](values.size)
      val lens   = new Array[Int](values.size)
      val out    = java.io.ByteArrayOutputStream()
      values
        .zipWithIndex
        .foreach { (v, k) =>
          starts(k) = out.size()
          v.foreach(b => out.write(b, 0, b.length))
          lens(k) = out.size() - starts(k)
        }
      Consts(out.toByteArray, starts, lens)

  /** A hash table of byte strings to values, probed by a row's bytes */
  final class ByteTable(keys: Array[Array[Byte]], values: Array[Int]):
    private val mask =
      var c = 4
      while c < keys.length * 2 do
        c *= 2
      c - 1
    private val slots = Array.fill(mask + 1)(-1)
    keys
      .indices
      .foreach { k =>
        val key = keys(k)
        var i   = hash(key, 0, key.length) & mask
        while slots(i) >= 0 && !same(keys(slots(i)), key, 0, key.length) do
          i = (i + 1) & mask
        // The first of equal keys wins
        if slots(i) < 0 then
          slots(i) = k
      }

    /** The value of the key `data(from until from + len)`, or -1 */
    def find(data: Array[Byte], from: Int, len: Int): Int =
      var i = hash(data, from, len) & mask
      while
        val k = slots(i)
        if k < 0 then
          return -1
        if same(keys(k), data, from, len) then
          return values(k)
        true
      do
        i = (i + 1) & mask
      -1

  end ByteTable

  private def hash(data: Array[Byte], from: Int, len: Int): Int =
    var h = len * 0x9e3779b9
    var k = 0
    while k < len do
      h = (h ^ data(from + k)) * 0x01000193
      k += 1
    h ^ (h >>> 16)

  private def same(key: Array[Byte], data: Array[Byte], from: Int, len: Int): Boolean =
    if key.length != len then
      false
    else
      var k = 0
      while k < len && key(k) == data(from + k) do
        k += 1
      k == len

  /**
    * The branch of a CASE over a string operand: a table indexed by the byte when every constant is
    * one ASCII char, else a hash table; `m` (ELSE) for any other row
    */
  final class ByteSwitch(consts: IndexedSeq[Array[Byte]], m: Int):
    // The first WHEN of each constant
    private val byChar: Array[Int] =
      if consts.forall(c => c.length == 1 && c(0) >= 0) then
        val t = Array.fill(256)(m)
        consts.zipWithIndex.reverse.foreach((c, k) => t(c(0)) = k)
        t
      else
        null

    private val table: ByteTable =
      if byChar == null then
        ByteTable(consts.toArray, consts.indices.toArray)
      else
        null

    inline def branch(data: Array[Byte], from: Int, len: Int): Int =
      if byChar != null then
        if len == 1 then
          byChar(data(from) & 0xff)
        else
          m
      else
        val k = table.find(data, from, len)
        if k < 0 then
          m
        else
          k

  end ByteSwitch

  // ---- Arenas

  /** Register r's arena, with room for `need` bytes */
  private def arena(f: Frame, r: Int, need: Long): Array[Byte] =
    val a = f.arenas(r)
    if a.length >= need then
      a
    else
      if need > MaxArena then
        throw Bail
      val b = new Array[Byte](math.max(need, math.min(MaxArena.toLong, a.length * 2L)).toInt)
      f.arenas(r) = b
      b

  private def grow(a: Array[Byte], need: Long): Array[Byte] =
    if a.length >= need then
      a
    else
      if need > Int.MaxValue - 16 then
        throw Bail
      java.util.Arrays.copyOf(a, math.max(need, math.min(Int.MaxValue - 16L, a.length * 2L)).toInt)

  /** Every row empty, as a NULL register holds them */
  def empty(f: Frame, dst: Int, n: Int): Unit =
    java.util.Arrays.fill(f.starts(dst), 0, n, 0)
    java.util.Arrays.fill(f.lens(dst), 0, n, 0)
    f.bases(dst) = Empty
    f.ascii(dst) = true

  /**
    * src's rows of `mask` into acc, with their NULLs; with `pending` (COALESCE), only those where
    * src isn't NULL. Rows over another base are copied into acc's arena, unless acc holds no other
    * bytes and src's base outlives the chunk
    */
  def blend(f: Frame, acc: Int, src: Int, mask: Array[Boolean], n: Int, pending: Boolean): Unit =
    val sn =
      if f.has(src) then
        f.nulls(src)
      else
        NoNulls
    val an  = f.nulls(acc)
    val st  = f.starts(acc)
    val ln  = f.lens(acc)
    val sst = f.starts(src)
    val sln = f.lens(src)
    inline def take(i: Int): Boolean = mask(i) && !(pending && sn(i))
    val sameBase                     =
      (f.bases(acc) eq f.bases(src)) || {
        // acc holds no bytes outside the rows src takes, and src's base isn't its arena
        !(f.bases(src) eq f.arenas(src)) && {
          var i     = 0
          var other = false
          while i < n do
            other |= ln(i) != 0 && !take(i)
            i += 1
          if !other then
            f.bases(acc) = f.bases(src)
            f.ascii(acc) = f.ascii(src)
            var i = 0
            while i < n do
              if !take(i) then
                st(i) = 0
              i += 1
          !other
        }
      }
    var i = 0
    if sameBase then
      while i < n do
        if take(i) then
          st(i) = sst(i)
          ln(i) = sln(i)
          an(i) = sn(i)
        i += 1
    else
      var total = 0L
      while i < n do
        total +=
          (
            if take(i) then
              sln(i)
            else
              ln(i)
          )
        i += 1
      if total > MaxArena then
        throw Bail
      if f.spare.length < total then
        f.spare = new Array[Byte](math.max(total, f.spare.length * 2L).toInt)
      val out = f.spare
      val ab  = f.bases(acc)
      val sb  = f.bases(src)
      var at  = 0
      i = 0
      while i < n do
        if take(i) then
          val l = sln(i)
          System.arraycopy(sb, sst(i), out, at, l)
          ln(i) = l
          an(i) = sn(i)
        else
          System.arraycopy(ab, st(i), out, at, ln(i))
        st(i) = at
        at += ln(i)
        i += 1
      f.spare = f.arenas(acc)
      f.arenas(acc) = out
      f.bases(acc) = out
    end if
    f.ascii(acc) &= f.ascii(src)

  end blend

  /** A register's chunk copied into a slot over the whole batch */
  def spill(f: Frame, reg: Int, slot: Int, s: Int, n: Int): Unit =
    val st    = f.starts(reg)
    val ln    = f.lens(reg)
    val b     = f.bases(reg)
    var total = 0L
    var i     = 0
    while i < n do
      total += ln(i)
      i += 1
    var at = f.slotPos(slot)
    val d  = grow(f.slotData(slot), at + total)
    f.slotData(slot) = d
    val os = f.slotStarts(slot)
    val ol = f.slotLens(slot)
    i = 0
    while i < n do
      val l = ln(i)
      System.arraycopy(b, st(i), d, at, l)
      os(s + i) = at
      ol(s + i) = l
      at += l
      i += 1
    f.slotPos(slot) = at
    f.slotAscii(slot) &= f.ascii(reg)

  /** The result register's chunk into the output */
  def store(f: Frame, reg: Int, s: Int, n: Int): Unit =
    val st    = f.starts(reg)
    val ln    = f.lens(reg)
    val b     = f.bases(reg)
    val off   = f.outOffsets
    var total = off(s).toLong
    var i     = 0
    while i < n do
      total += ln(i)
      i += 1
    val d = grow(f.outData, total)
    f.outData = d
    var at = off(s)
    i = 0
    while i < n do
      val l = ln(i)
      System.arraycopy(b, st(i), d, at, l)
      at += l
      off(s + i + 1) = at
      i += 1
    f.outAscii &= f.ascii(reg)

  /** The output as a vector of `t` */
  def result(f: Frame, t: PType, nulls: Array[Boolean]): Vec =
    val n    = f.outLength
    val off  = f.outOffsets
    val used = off(n)
    if t == PType.Str then
      val data =
        if f.outData.length > used + used / 4 + 64 then
          java.util.Arrays.copyOf(f.outData, used)
        else
          f.outData
      StrVec.ofBytes(data, off, nulls, n, ascii = f.outAscii)
    else
      val out = new Array[AnyRef](n)
      var i   = 0
      while i < n do
        if nulls == null || !nulls(i) then
          out(i) = Blob.wrap(java.util.Arrays.copyOfRange(f.outData, off(i), off(i + 1)))
        i += 1
      ObjVec(PType.BinaryT, out, nulls)

  // ---- Leaves

  /**
    * Leaf k's bytes over the batch: a byte-held string vector's own bytes (validated as UTF-8 when
    * not known to be ASCII), the entries of a dictionary-coded one, other strings encoded once, and
    * binary values copied
    */
  def setLeaf(f: Frame, k: Int, v: Vec, binary: Boolean): Unit =
    val n = v.size
    if binary then
      val blobs = new Array[Blob](n)
      var total = 0L
      var i     = 0
      while i < n do
        if !v.isNull(i) then
          val b = v.get(i).asInstanceOf[Blob]
          blobs(i) = b
          total += b.length
        i += 1
      if total > Int.MaxValue - 16 then
        throw Bail
      val data    = new Array[Byte](total.toInt)
      val offsets = new Array[Int](n + 1)
      var at      = 0
      i = 0
      while i < n do
        val b = blobs(i)
        if b != null then
          System.arraycopy(b.array, 0, data, at, b.length)
          at += b.length
        offsets(i + 1) = at
        i += 1
      setBytes(f, k, data, offsets, null, v.nulls, ascii = false)
    else
      val sv = Kernels.asStrVec(v)
      val hb = sv.bytesView
      if hb != null then
        val nulls = withPadding(sv.nulls, hb.index, n)
        val ascii = hb.ascii || validRows(hb.data, hb.offsets, hb.index, nulls, n)
        setBytes(f, k, hb.data, hb.offsets, hb.index, nulls, ascii)
      else if sv.holdsEntries then
        val entries = sv.entryStrings
        val codes   = sv.codes
        val (data, offsets, ascii) = encode(entries.length, entries(_))
        setBytes(f, k, data, offsets, codes, withPadding(sv.nulls, codes, n), ascii)
      else
        val values                 = sv.values
        val nulls                  = sv.nulls
        val (data, offsets, ascii) = encode(
          n,
          i =>
            if nulls != null && nulls(i) then
              null
            else
              values(i)
        )
        setBytes(f, k, data, offsets, null, nulls, ascii)
    end if

  end setLeaf

  private def setBytes(
      f: Frame,
      k: Int,
      data: Array[Byte],
      offsets: Array[Int],
      index: Array[Int],
      nulls: Array[Boolean],
      ascii: Boolean
  ): Unit =
    f.leafData(k) = data
    f.leafOffsets(k) = offsets
    f.leafIndex(k) = index
    f.leafNulls(k) = nulls
    f.leafAscii(k) = ascii

  // NULLs that also mark the rows without a source row (index -1)
  private def withPadding(nulls: Array[Boolean], index: Array[Int], n: Int): Array[Boolean] =
    if index == null then
      nulls
    else
      var out = nulls
      var i   = 0
      while i < n do
        if index(i) < 0 && (out == null || !out(i)) then
          if out eq nulls then
            out =
              if nulls == null then
                new Array[Boolean](n)
              else
                nulls.clone()
          out(i) = true
        i += 1
      out

  // Whether every row is ASCII; fails over to the kernels on a row that isn't UTF-8
  private def validRows(
      data: Array[Byte],
      offsets: Array[Int],
      index: Array[Int],
      nulls: Array[Boolean],
      n: Int
  ): Boolean =
    var ascii = true
    var i     = 0
    while i < n do
      if nulls == null || !nulls(i) then
        val r =
          if index == null then
            i
          else
            index(i)
        val from = offsets(r)
        val to   = offsets(r + 1)
        var k    = from
        while k < to && data(k) >= 0 do
          k += 1
        if k < to then
          ascii = false
          if !validUtf8(data, k, to) then
            throw Bail
      i += 1
    ascii

  /** Whether bytes `from until to` are well-formed UTF-8 (Unicode table 3-7) */
  private def validUtf8(d: Array[Byte], from: Int, to: Int): Boolean =
    inline def cont(k: Int, lo: Int = 0x80, hi: Int = 0xbf): Boolean =
      k < to && {
        val b = d(k) & 0xff
        b >= lo && b <= hi
      }
    var k = from
    while k < to do
      val b = d(k) & 0xff
      val step =
        if b < 0x80 then
          1
        else if b >= 0xc2 && b <= 0xdf && cont(k + 1) then
          2
        else if b == 0xe0 && cont(k + 1, 0xa0) && cont(k + 2) then
          3
        else if (b >= 0xe1 && b <= 0xec || b == 0xee || b == 0xef) && cont(k + 1) && cont(k + 2)
        then
          3
        else if b == 0xed && cont(k + 1, 0x80, 0x9f) && cont(k + 2) then
          3
        else if b == 0xf0 && cont(k + 1, 0x90) && cont(k + 2) && cont(k + 3) then
          4
        else if b >= 0xf1 && b <= 0xf3 && cont(k + 1) && cont(k + 2) && cont(k + 3) then
          4
        else if b == 0xf4 && cont(k + 1, 0x80, 0x8f) && cont(k + 2) && cont(k + 3) then
          4
        else
          0
      if step == 0 then
        return false
      k += step
    true

  end validUtf8

  /**
    * The UTF-8 bytes of `count` strings (null: empty), with offsets and whether all are ASCII.
    * Fails over to the kernels on an unpaired surrogate, which UTF-8 can't hold
    */
  private def encode(count: Int, str: Int => String): (Array[Byte], Array[Int], Boolean) =
    val offsets = new Array[Int](count + 1)
    var total   = 0L
    var ascii   = true
    var i       = 0
    while i < count do
      val s = str(i)
      if s != null then
        val l = utf8Length(s)
        if l != s.length then
          ascii = false
        total += l
        if total > Int.MaxValue - 16 then
          throw Bail
      offsets(i + 1) = total.toInt
      i += 1
    val data = new Array[Byte](total.toInt)
    i = 0
    while i < count do
      val s = str(i)
      if s != null then
        var at = offsets(i)
        var k  = 0
        while k < s.length do
          val c = s.charAt(k)
          if c < 0x80 then
            data(at) = c.toByte
            at += 1
          else if c < 0x800 then
            data(at) = (0xc0 | (c >> 6)).toByte
            data(at + 1) = (0x80 | (c & 0x3f)).toByte
            at += 2
          else if Character.isHighSurrogate(c) then
            val cp = Character.toCodePoint(c, s.charAt(k + 1))
            data(at) = (0xf0 | (cp >> 18)).toByte
            data(at + 1) = (0x80 | ((cp >> 12) & 0x3f)).toByte
            data(at + 2) = (0x80 | ((cp >> 6) & 0x3f)).toByte
            data(at + 3) = (0x80 | (cp & 0x3f)).toByte
            at += 4
            k += 1
          else
            data(at) = (0xe0 | (c >> 12)).toByte
            data(at + 1) = (0x80 | ((c >> 6) & 0x3f)).toByte
            data(at + 2) = (0x80 | (c & 0x3f)).toByte
            at += 3
          k += 1
      i += 1
    (data, offsets, ascii)

  end encode

  private def utf8Length(s: String): Int =
    var l = 0
    var k = 0
    while k < s.length do
      val c = s.charAt(k)
      if c < 0x80 then
        l += 1
      else if c < 0x800 then
        l += 2
      else if Character.isHighSurrogate(c) then
        if k + 1 >= s.length || !Character.isLowSurrogate(s.charAt(k + 1)) then
          throw Bail
        l += 4
        k += 1
      else if Character.isLowSurrogate(c) then
        throw Bail
      else
        l += 3
      k += 1
    l

  // ---- Steps

  /** A byte leaf's rows as views into its bytes */
  final class Load(leaf: Int, dst: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      if f.leafAllNull(leaf) then
        empty(f, dst, n)
        java.util.Arrays.fill(f.nulls(dst), 0, n, true)
        f.has(dst) = true
      else
        val off = f.leafOffsets(leaf)
        val idx = f.leafIndex(leaf)
        val ln  = f.leafNulls(leaf)
        val st  = f.starts(dst)
        val le  = f.lens(dst)
        var i   = 0
        if idx == null && ln == null then
          while i < n do
            val from = off(s + i)
            st(i) = from
            le(i) = off(s + i + 1) - from
            i += 1
        else
          while i < n do
            if ln != null && ln(s + i) then
              st(i) = 0
              le(i) = 0
            else
              val r =
                if idx == null then
                  s + i
                else
                  idx(s + i)
              val from = off(r)
              st(i) = from
              le(i) = off(r + 1) - from
            i += 1
        f.bases(dst) = f.leafData(leaf)
        f.ascii(dst) = f.leafAscii(leaf)
        if ln != null then
          System.arraycopy(ln, s, f.nulls(dst), 0, n)
          f.has(dst) = true
        else
          f.has(dst) = false

  end Load

  /** A constant in every row */
  final class Fill(bytes: Array[Byte], dst: Int) extends Step:
    private val ascii = isAscii(bytes)

    def run(f: Frame, s: Int, n: Int): Unit =
      java.util.Arrays.fill(f.starts(dst), 0, n, 0)
      java.util.Arrays.fill(f.lens(dst), 0, n, bytes.length)
      f.bases(dst) = bytes
      f.ascii(dst) = ascii
      f.has(dst) = false

  /** INTEGER or BIGINT values as their decimal text, on the active rows */
  final class IntToStr(src: Int, dst: Int, act: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      copyNulls(f, src, dst, n)
      val v     = f.longs(src)
      val nl    = nullsOf(f, dst)
      val ac    = activeOf(f, act)
      val st    = f.starts(dst)
      val ln    = f.lens(dst)
      var total = 0L
      var i     = 0
      while i < n do
        if !skip(nl, ac, i) then
          total += IntegerTextBytes.size(v(i))
        i += 1
      val a  = arena(f, dst, total)
      var at = 0
      i = 0
      while i < n do
        if skip(nl, ac, i) then
          st(i) = 0
          ln(i) = 0
        else
          val l = IntegerTextBytes.size(v(i))
          IntegerTextBytes.write(v(i), a, at + l)
          st(i) = at
          ln(i) = l
          at += l
        i += 1
      f.bases(dst) = a
      f.ascii(dst) = true

  end IntToStr

  /**
    * Text of an optional sign and decimal digits as INTEGER (`int32`) or BIGINT; any other text,
    * and a value past the type, is left to the kernels
    */
  final class StrToInt(src: Int, dst: Int, int32: Boolean, act: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      copyNulls(f, src, dst, n)
      val b  = f.bases(src)
      val st = f.starts(src)
      val ln = f.lens(src)
      val o  = f.longs(dst)
      val nl = nullsOf(f, dst)
      val ac = activeOf(f, act)
      var i  = 0
      while i < n do
        o(i) =
          if skip(nl, ac, i) then
            0L
          else
            val v = parse(b, st(i), ln(i))
            if int32 && v != v.toInt then
              throw Bail
            v
        i += 1

    private def parse(b: Array[Byte], from: Int, len: Int): Long =
      var k   = from
      val end = from + len
      val neg = k < end && b(k) == '-'
      if k < end && (b(k) == '-' || b(k) == '+') then
        k += 1
      // At most 18 digits, which never overflow
      if k == end || end - k > 18 then
        throw Bail
      var v = 0L
      while k < end do
        val d = b(k) - '0'
        if d < 0 || d > 9 then
          throw Bail
        v = v * 10 + d
        k += 1
      if neg then
        -v
      else
        v

  end StrToInt

  /**
    * `substring(s, start, len)` of text, in place: by bytes in an ASCII chunk, else walking code
    * points, as [[ScalarFunctions.utf8Substring]] counts them
    */
  final class SubstrText(reg: Int, start: Long, len: Long) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      val st = f.starts(reg)
      val ln = f.lens(reg)
      var i  = 0
      if f.ascii(reg) then
        while i < n do
          val size  = ln(i)
          val begin =
            if start > 0 then
              start - 1
            else if start == 0 then
              -1L
            else
              size + start
          val e =
            if len < 0 then
              size.toLong
            else
              math.min(size.toLong, ScalarFunctions.regionEnd(begin, len))
          val b = math.max(0L, begin)
          if b < e then
            st(i) += b.toInt
            ln(i) = (e - b).toInt
          else
            ln(i) = 0
          i += 1
      else
        val d = f.bases(reg)
        while i < n do
          cut(d, st, ln, i)
          i += 1

    // One row of UTF-8 by code points
    private def cut(d: Array[Byte], st: Array[Int], ln: Array[Int], i: Int): Unit =
      val from  = st(i)
      val to    = from + ln(i)
      val begin =
        if start > 0 then
          start - 1
        else if start == 0 then
          -1L
        else
          codePoints(d, from, to) + start
      val e =
        if len < 0 then
          Long.MaxValue
        else
          ScalarFunctions.regionEnd(begin, len)
      val b = math.max(0L, begin)
      if b >= e then
        ln(i) = 0
      else
        var k  = from
        var cp = 0L
        while cp < b && k < to do
          k += seqLength(d(k))
          cp += 1
        val head = k
        while cp < e && k < to do
          k += seqLength(d(k))
          cp += 1
        st(i) = head
        ln(i) = k - head

  end SubstrText

  private inline def seqLength(b: Byte): Int =
    if b >= 0 then
      1
    else if (b & 0xe0) == 0xc0 then
      2
    else if (b & 0xf0) == 0xe0 then
      3
    else
      4

  private def codePoints(d: Array[Byte], from: Int, to: Int): Long =
    var c = 0L
    var k = from
    while k < to do
      if (d(k) & 0xc0) != 0x80 then
        c += 1
      k += 1
    c

  /**
    * Trino's substr of binary values, in place ([[BinaryFunctions.slice]]): `start` counts from the
    * end when negative, and the result is empty at 0 or past either end
    */
  final class SubstrBinary(reg: Int, start: Long, len: Long) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      val st = f.starts(reg)
      val ln = f.lens(reg)
      var i  = 0
      while i < n do
        val size = ln(i).toLong
        val from =
          if start < 0 then
            size + start + 1
          else
            start
        if from < 1 || from > size then
          ln(i) = 0
        else
          val l =
            if len < 0 then
              size - from + 1
            else
              math.min(len, size - from + 1)
          st(i) += (from - 1).toInt
          ln(i) = l.toInt
        i += 1

  end SubstrBinary

  /**
    * The parts (registers, or constants where `parts(j)` is -1) one after another, on the active
    * rows. With `skipNulls`, a NULL part adds nothing (its row is empty); without, the row is NULL
    */
  final class Concat(
      parts: Array[Int],
      consts: Array[Array[Byte]],
      dst: Int,
      skipNulls: Boolean,
      act: Int
  ) extends Step:
    private val constLength = consts.map(c => if c == null then 0 else c.length).sum
    private val constAscii  = consts.forall(c => c == null || isAscii(c))
    private val regs        = parts.filter(_ >= 0)

    def run(f: Frame, s: Int, n: Int): Unit =
      // NULLs: none with skipNulls, else those of any part
      var has = false
      if !skipNulls then
        val o = f.nulls(dst)
        var j = 0
        while j < regs.length do
          val r = regs(j)
          if f.has(r) then
            val x = f.nulls(r)
            if !has then
              System.arraycopy(x, 0, o, 0, n)
            else
              var i = 0
              while i < n do
                o(i) |= x(i)
                i += 1
            has = true
          j += 1
      f.has(dst) = has
      val nl    = nullsOf(f, dst)
      val ac    = activeOf(f, act)
      val st    = f.starts(dst)
      val ln    = f.lens(dst)
      var total = 0L
      var ascii = constAscii
      var i     = 0
      while i < n do
        if !skip(nl, ac, i) then
          var l = constLength.toLong
          var j = 0
          while j < regs.length do
            l += f.lens(regs(j))(i)
            j += 1
          if l > MaxRow then
            throw Bail
          total += l
        i += 1
      var j = 0
      while j < regs.length do
        ascii &= f.ascii(regs(j))
        j += 1
      val a  = arena(f, dst, total)
      var at = 0
      i = 0
      while i < n do
        st(i) = at
        if !skip(nl, ac, i) then
          var j = 0
          while j < parts.length do
            val r = parts(j)
            if r >= 0 then
              val l = f.lens(r)(i)
              System.arraycopy(f.bases(r), f.starts(r)(i), a, at, l)
              at += l
            else
              val c = consts(j)
              if c != null then
                System.arraycopy(c, 0, a, at, c.length)
                at += c.length
            j += 1
        ln(i) = at - st(i)
        i += 1
      f.bases(dst) = a
      f.ascii(dst) = ascii

    end run

  end Concat

  /** Equality (or inequality with `negate`) of a and b, or a and the constant `c` when b is -1 */
  final class Equal(a: Int, b: Int, c: Array[Byte], dst: Int, negate: Boolean) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      strictNulls(f, Operand(a, 0, 0), Operand(b, 0, 0), dst, n)
      val o   = f.bools(dst)
      val ad  = f.bases(a)
      val ast = f.starts(a)
      val aln = f.lens(a)
      var i   = 0
      if b < 0 then
        val cl = c.length
        while i < n do
          o(i) = (aln(i) == cl && same(c, ad, ast(i), cl)) != negate
          i += 1
      else
        val bd  = f.bases(b)
        val bst = f.starts(b)
        val bln = f.lens(b)
        while i < n do
          val l = aln(i)
          o(i) =
            (
              l == bln(i) && {
                val x = ast(i)
                val y = bst(i)
                var k = 0
                while k < l && ad(x + k) == bd(y + k) do
                  k += 1
                k == l
              }
            ) != negate
          i += 1

  end Equal

  /** `a IN (values)`, as [[InList]] evaluates it with its NULL rules */
  final class In(a: Int, values: ByteTable, hasNullValue: Boolean, noValues: Boolean, negate: Boolean, dst: Int)
      extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      val ad  = f.bases(a)
      val ast = f.starts(a)
      val aln = f.lens(a)
      val an  = nullsOf(f, a)
      val o   = f.bools(dst)
      val on  = f.nulls(dst)
      var has = false
      var i   = 0
      while i < n do
        if an != null && an(i) then
          o(i) = negate && noValues
          on(i) = !noValues
        else
          val found = values.find(ad, ast(i), aln(i)) >= 0
          o(i) = found != negate
          on(i) = !found && hasNullValue
        has |= on(i)
        i += 1
      f.has(dst) = has

  end In

  /** A digest of each active row, as hex text or as bytes */
  final class Digest(src: Int, dst: Int, alg: Int, hex: Boolean, act: Int) extends Step:
    private val raw  = digestLength(alg)
    private val size =
      if hex then
        raw * 2
      else
        raw

    def run(f: Frame, s: Int, n: Int): Unit =
      copyNulls(f, src, dst, n)
      val nl  = nullsOf(f, dst)
      val ac  = activeOf(f, act)
      val b   = f.bases(src)
      val sst = f.starts(src)
      val sln = f.lens(src)
      val st  = f.starts(dst)
      val ln  = f.lens(dst)
      val a   = arena(f, dst, n.toLong * size)
      var at  = 0
      var i   = 0
      while i < n do
        if skip(nl, ac, i) then
          st(i) = 0
          ln(i) = 0
        else
          if hex then
            // The raw digest into the second half of the row's room, then hex from its start
            Encoding.digestInto(alg, b, sst(i), sln(i), a, at + raw)
            var k = 0
            while k < raw do
              val v = a(at + raw + k) & 0xff
              a(at + 2 * k) = HexDigits(v >>> 4)
              a(at + 2 * k + 1) = HexDigits(v & 0x0f)
              k += 1
          else
            Encoding.digestInto(alg, b, sst(i), sln(i), a, at)
          st(i) = at
          ln(i) = size
          at += size
        i += 1
      f.bases(dst) = a
      f.ascii(dst) = hex

  end Digest

  private val HexDigits: Array[Byte] = Array.tabulate(16)(k => "0123456789abcdef".charAt(k).toByte)

  /** 8 bytes as a big-endian BIGINT; another length is left to the kernels, which fail on it */
  final class BigEndian64(src: Int, dst: Int, act: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      copyNulls(f, src, dst, n)
      val nl = nullsOf(f, dst)
      val ac = activeOf(f, act)
      val b  = f.bases(src)
      val st = f.starts(src)
      val ln = f.lens(src)
      val o  = f.longs(dst)
      var i  = 0
      while i < n do
        o(i) =
          if skip(nl, ac, i) then
            0L
          else
            if ln(i) != 8 then
              throw Bail
            val k = st(i)
            var v = 0L
            var j = 0
            while j < 8 do
              v = (v << 8) | (b(k + j) & 0xffL)
              j += 1
            v
        i += 1

  end BigEndian64

  /** Each row's branch of a CASE over a string operand x, into dst (a long register) */
  final class SwitchBranch(x: Int, table: ByteSwitch, dst: Int, m: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      val d  = f.bases(x)
      val st = f.starts(x)
      val ln = f.lens(x)
      val nl = nullsOf(f, x)
      val o  = f.longs(dst)
      val t  = table
      var i  = 0
      if nl == null then
        while i < n do
          o(i) = t.branch(d, st(i), ln(i))
          i += 1
      else
        while i < n do
          o(i) =
            if nl(i) then
              m
            else
              t.branch(d, st(i), ln(i))
          i += 1
      f.has(dst) = false

  end SwitchBranch

end CompiledBytes
