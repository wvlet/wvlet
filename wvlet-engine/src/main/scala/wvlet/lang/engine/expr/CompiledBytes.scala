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
private[engine] object CompiledBytes:

  /** The bytes a register's arena starts with */
  final val InitArena = 4096

  /** The longest row a register writes; a longer one falls back to the kernels */
  final val MaxRow = 1 << 20

  /** The most bytes a chunk of one register holds */
  final val MaxArena = 1 << 26

  private[expr] val Empty = new Array[Byte](0)

  import DigestCompat.{Md5, Sha1, Sha256}

  private[expr] def digestLength(alg: Int): Int =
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

    /** `length`: code points of text, or bytes of binary values */
    case Length(binary: Boolean)

    /** `lower` or `upper` */
    case CaseMap(upper: Boolean)

    /** `trim`, `ltrim`, or `rtrim` of DuckDB's spaces ([[TrimSpaces]]) */
    case Trim(left: Boolean, right: Boolean)

    /** `starts_with` */
    case StartsWith

    /** `replace` of a non-empty constant by a constant */
    case Replace(from: Array[Byte], to: Array[Byte])

    /**
      * Whether the function runs on a guard's active rows only: it can fail, or costs enough per
      * row that skipping rows pays
      */
    def onActiveRows: Boolean =
      this match
        case _: Fn.Concat | _: Fn.Digest | Fn.BigEndian64 | _: Fn.CaseMap | _: Fn.Replace =>
          true
        case _ =>
          false

  end Fn

  /** The function over bytes `r` computes, if the program computes it */
  def fnOf(r: RowFn): Option[Fn] =
    def args(ts: PType*): Boolean     = r.args.size == ts.size && r.args.map(_.ptype) == ts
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
          case (Some(k), Some(l))
              if (r.args.size == 2 || l >= 0) &&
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
      case "length" if !r.nullSafe && r.ptype == PType.Int64 && args(PType.Str) =>
        Some(Fn.Length(binary = false))
      case "length" if !r.nullSafe && r.ptype == PType.Int64 && args(PType.BinaryT) =>
        Some(Fn.Length(binary = true))
      case "lower" | "upper"
          if !r.nullSafe && r.ptype == PType.Str && args(PType.Str) &&
            AsciiBytesKernel.asciiCaseIsRoot =>
        Some(Fn.CaseMap(upper = r.name == "upper"))
      case "trim" | "ltrim" | "rtrim" if !r.nullSafe && r.ptype == PType.Str && args(PType.Str) =>
        Some(Fn.Trim(left = r.name != "rtrim", right = r.name != "ltrim"))
      case "starts_with" if !r.nullSafe && r.ptype == PType.Bool && args(PType.Str, PType.Str) =>
        Some(Fn.StartsWith)
      case "replace"
          if !r.nullSafe && r.ptype == PType.Str && args(PType.Str, PType.Str, PType.Str) =>
        (constBytes(r.args(1)), constBytes(r.args(2))) match
          case (Some(from), Some(to)) if from.nonEmpty =>
            Some(Fn.Replace(from, to))
          case _ =>
            None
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

  private[expr] def isAscii(b: Array[Byte]): Boolean = b.forall(_ >= 0)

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

  private[expr] def hash(data: Array[Byte], from: Int, len: Int): Int =
    var h = len * 0x9e3779b9
    var k = 0
    while k < len do
      h = (h ^ data(from + k)) * 0x01000193
      k += 1
    h ^ (h >>> 16)

  private[expr] def same(key: Array[Byte], data: Array[Byte], from: Int, len: Int): Boolean =
    if key.length != len then
      false
    else
      var k = 0
      while k < len && key(k) == data(from + k) do
        k += 1
      k == len

  private[expr] def same(a: Array[Byte], x: Int, b: Array[Byte], y: Int, len: Int): Boolean =
    var k = 0
    while k < len && a(x + k) == b(y + k) do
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
  private[expr] def arena(f: Frame, r: Int, need: Long): Array[Byte] =
    val a = f.arenas(r)
    if a.length >= need then
      a
    else
      if need > MaxArena then
        throw Bail
      val b = new Array[Byte](math.max(need, math.min(MaxArena.toLong, a.length * 2L)).toInt)
      f.arenas(r) = b
      b

  private[expr] def grow(a: Array[Byte], need: Long): Array[Byte] =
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
    val an                           = f.nulls(acc)
    val st                           = f.starts(acc)
    val ln                           = f.lens(acc)
    val sst                          = f.starts(src)
    val sln                          = f.lens(src)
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
        total += (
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

  /** A result register's chunk into output `j` */
  def store(f: Frame, reg: Int, s: Int, n: Int, j: Int): Unit =
    val st    = f.starts(reg)
    val ln    = f.lens(reg)
    val b     = f.bases(reg)
    val off   = f.outOffsets(j)
    var total = off(s).toLong
    var i     = 0
    while i < n do
      total += ln(i)
      i += 1
    val d = grow(f.outData(j), total)
    f.outData(j) = d
    var at = off(s)
    i = 0
    while i < n do
      val l = ln(i)
      System.arraycopy(b, st(i), d, at, l)
      at += l
      off(s + i + 1) = at
      i += 1
    f.outAscii(j) &= f.ascii(reg)

  /** Output `j` as a vector of `t` */
  def result(f: Frame, t: PType, nulls: Array[Boolean], j: Int): Vec =
    val n    = f.outLength
    val off  = f.outOffsets(j)
    val used = off(n)
    val out  = f.outData(j)
    val data =
      if out.length > used + used / 4 + 64 then
        java.util.Arrays.copyOf(out, used)
      else
        out
    if t == PType.Str then
      StrVec.ofBytes(data, off, nulls, n, ascii = f.outAscii(j))
    else
      ObjVec.ofBinaryBytes(data, off, nulls, n)

  // ---- Leaves

  /**
    * Leaf k's bytes over the batch: a byte-held string vector's own bytes (validated as UTF-8 when
    * not known to be ASCII), the entries of a dictionary-coded one, other strings encoded once, and
    * binary values copied
    */
  def setLeaf(f: Frame, k: Int, v: Vec, binary: Boolean, prefix: Int = -1): Unit =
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
        val entries                = sv.entryStrings
        val codes                  = sv.codes
        val (data, offsets, ascii) = encode(entries.length, entries(_), prefix)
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
          ,
          prefix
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
  private[expr] def validUtf8(d: Array[Byte], from: Int, to: Int): Boolean =
    inline def cont(k: Int, lo: Int = 0x80, hi: Int = 0xbf): Boolean =
      k < to && {
        val b = d(k) & 0xff
        b >= lo && b <= hi
      }
    var k = from
    while k < to do
      val b    = d(k) & 0xff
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
    * The UTF-8 bytes of `count` strings (null: empty), with offsets and whether all are ASCII, each
    * cut after its first `prefix` code points when `prefix` is not negative (a leaf read only
    * through substrings ending there). Fails over to the kernels on an unpaired surrogate, which
    * UTF-8 can't hold
    */
  private def encode(
      count: Int,
      str: Int => String,
      prefix: Int = -1
  ): (Array[Byte], Array[Int], Boolean) =
    val offsets = new Array[Int](count + 1)
    val ends    =
      if prefix < 0 then
        null
      else
        new Array[Int](count)
    var total = 0L
    var ascii = true
    var i     = 0
    while i < count do
      val s = str(i)
      if s != null then
        val end = cutAt(s, prefix)
        if ends != null then
          ends(i) = end
        val l = utf8Length(s, end)
        if l != end then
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
        val end =
          if ends == null then
            s.length
          else
            ends(i)
        var at = offsets(i)
        var k  = 0
        while k < end do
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
      end if
      i += 1
    end while
    (data, offsets, ascii)

  end encode

  // The end, in chars, of the first `prefix` code points of s (all of s when prefix < 0)
  private def cutAt(s: String, prefix: Int): Int =
    if prefix < 0 || s.length <= prefix then
      s.length
    else
      var k  = 0
      var cp = 0
      while cp < prefix && k < s.length do
        if Character.isHighSurrogate(s.charAt(k)) && k + 1 < s.length &&
          Character.isLowSurrogate(s.charAt(k + 1))
        then
          k += 2
        else
          k += 1
        cp += 1
      k

  private def utf8Length(s: String, end: Int): Int =
    var l = 0
    var k = 0
    while k < end do
      val c = s.charAt(k)
      if c < 0x80 then
        l += 1
      else if c < 0x800 then
        l += 2
      else if Character.isHighSurrogate(c) then
        if k + 1 >= end || !Character.isLowSurrogate(s.charAt(k + 1)) then
          throw Bail
        l += 4
        k += 1
      else if Character.isLowSurrogate(c) then
        throw Bail
      else
        l += 3
      k += 1
    l

end CompiledBytes
