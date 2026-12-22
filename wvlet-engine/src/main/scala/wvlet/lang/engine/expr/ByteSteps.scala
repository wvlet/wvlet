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
import CompiledBytes.*

/** The steps of [[CompiledExpr]] programs over byte registers ([[CompiledBytes]]) */
private[expr] object ByteSteps:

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

    end run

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

    end cut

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
    private val constLength =
      consts
        .map(c =>
          if c == null then
            0
          else
            c.length
        )
        .sum

    private val constAscii = consts.forall(c => c == null || isAscii(c))
    private val regs       = parts.filter(_ >= 0)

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
          o(i) = (l == bln(i) && same(ad, ast(i), bd, bst(i), l)) != negate
          i += 1

  end Equal

  /** `a IN (values)`, as [[InList]] evaluates it with its NULL rules */
  final class In(
      a: Int,
      values: ByteTable,
      hasNullValue: Boolean,
      noValues: Boolean,
      negate: Boolean,
      dst: Int
  ) extends Step:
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

    end run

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
        var v = 0L
        if !skip(nl, ac, i) then
          if ln(i) != 8 then
            throw Bail
          val k = st(i)
          var j = 0
          while j < 8 do
            v = (v << 8) | (b(k + j) & 0xffL)
            j += 1
        o(i) = v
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

  /** `length` of each row: its code points as text, or its bytes as a binary value */
  final class Length(src: Int, dst: Int, binary: Boolean) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      copyNulls(f, src, dst, n)
      val ln = f.lens(src)
      val o  = f.longs(dst)
      var i  = 0
      if binary || f.ascii(src) then
        while i < n do
          o(i) = ln(i)
          i += 1
      else
        val d  = f.bases(src)
        val st = f.starts(src)
        while i < n do
          o(i) = codePoints(d, st(i), st(i) + ln(i))
          i += 1

  end Length

  /**
    * `lower` or `upper` of each active row: ASCII letters by byte, other rows through their String,
    * as the kernels map them
    */
  final class CaseMap(src: Int, dst: Int, upper: Boolean, act: Int) extends Step:
    private var mapped: Array[Array[Byte]] = new Array[Array[Byte]](0)

    def run(f: Frame, s: Int, n: Int): Unit =
      copyNulls(f, src, dst, n)
      val nl    = nullsOf(f, dst)
      val ac    = activeOf(f, act)
      val b     = f.bases(src)
      val sst   = f.starts(src)
      val sln   = f.lens(src)
      val st    = f.starts(dst)
      val ln    = f.lens(dst)
      val ascii = f.ascii(src)
      if !ascii && mapped.length < n then
        mapped = new Array[Array[Byte]](n)
      var total = 0L
      var i     = 0
      while i < n do
        if !skip(nl, ac, i) then
          if ascii || asciiRow(b, sst(i), sln(i)) then
            total += sln(i)
          else
            val t = String(b, sst(i), sln(i), java.nio.charset.StandardCharsets.UTF_8)
            val m =
              if upper then
                t.toUpperCase
              else
                t.toLowerCase
            val bytes = m.getBytes(java.nio.charset.StandardCharsets.UTF_8)
            if bytes.length > MaxRow then
              throw Bail
            mapped(i) = bytes
            total += bytes.length
        i += 1
      val a  = arena(f, dst, total)
      val lo =
        if upper then
          'a'
        else
          'A'
      val hi = lo + 25
      val by =
        if upper then
          'A' - 'a'
        else
          'a' - 'A'
      var at = 0
      i = 0
      while i < n do
        st(i) = at
        if skip(nl, ac, i) then
          ln(i) = 0
        else
          val m =
            if ascii then
              null
            else
              mapped(i)
          if m == null then
            val from = sst(i)
            val l    = sln(i)
            var k    = 0
            while k < l do
              val c = b(from + k)
              a(at + k) =
                if c >= lo && c <= hi then
                  (c + by).toByte
                else
                  c
              k += 1
            at += l
          else
            System.arraycopy(m, 0, a, at, m.length)
            at += m.length
            mapped(i) = null
          ln(i) = at - st(i)
        i += 1
      f.bases(dst) = a
      f.ascii(dst) = ascii

    end run

  end CaseMap

  private def asciiRow(b: Array[Byte], from: Int, len: Int): Boolean =
    var k = 0
    while k < len do
      if b(from + k) < 0 then
        return false
      k += 1
    true

  /** `trim`, `ltrim`, or `rtrim` of DuckDB's spaces ([[TrimSpaces]]), in place */
  final class Trim(reg: Int, left: Boolean, right: Boolean) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      val d  = f.bases(reg)
      val st = f.starts(reg)
      val ln = f.lens(reg)
      var i  = 0
      while i < n do
        var from = st(i)
        var to   = from + ln(i)
        if left then
          var w = spaceAt(d, from, to)
          while w > 0 do
            from += w
            w = spaceAt(d, from, to)
        if right then
          var w = spaceBefore(d, from, to)
          while w > 0 do
            to -= w
            w = spaceBefore(d, from, to)
        st(i) = from
        ln(i) = to - from
        i += 1

  end Trim

  /** The byte length of the space that starts at `k`, or 0 when no space starts there */
  private def spaceAt(d: Array[Byte], k: Int, to: Int): Int =
    if k >= to then
      0
    else
      val b = d(k)
      if b == ' ' then
        1
      else if b >= 0 || (b & 0xc0) == 0x80 then
        0
      else
        val l = seqLength(b)
        if k + l > to then
          0
        else if TrimSpaces.isSpace(codePointAt(d, k, l)) then
          l
        else
          0

  /** The byte length of the space that ends at `to`, or 0 when none does */
  private def spaceBefore(d: Array[Byte], from: Int, to: Int): Int =
    if to <= from then
      0
    else if d(to - 1) == ' ' then
      1
    else if d(to - 1) >= 0 then
      0
    else
      var k = to - 1
      while k > from && (d(k) & 0xc0) == 0x80 do
        k -= 1
      val l = to - k
      if l == seqLength(d(k)) && TrimSpaces.isSpace(codePointAt(d, k, l)) then
        l
      else
        0

  // The code point of the l-byte UTF-8 sequence at k
  private def codePointAt(d: Array[Byte], k: Int, l: Int): Int =
    l match
      case 2 =>
        (d(k) & 0x1f) << 6 | (d(k + 1) & 0x3f)
      case 3 =>
        (d(k) & 0x0f) << 12 | (d(k + 1) & 0x3f) << 6 | (d(k + 2) & 0x3f)
      case _ =>
        (d(k) & 0x07) << 18 | (d(k + 1) & 0x3f) << 12 | (d(k + 2) & 0x3f) << 6 | (d(k + 3) & 0x3f)

  /** `starts_with(a, b)`, or with the constant prefix `c` when b is -1 */
  final class StartsWith(a: Int, b: Int, c: Array[Byte], dst: Int) extends Step:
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
          o(i) = aln(i) >= cl && same(c, ad, ast(i), cl)
          i += 1
      else
        val bd  = f.bases(b)
        val bst = f.starts(b)
        val bln = f.lens(b)
        while i < n do
          val l = bln(i)
          o(i) = aln(i) >= l && same(bd, bst(i), ad, ast(i), l)
          i += 1

  end StartsWith

  /** LIKE of a pattern [[LikeBytes]] matches, over each row's bytes */
  final class Like(src: Int, matcher: LikeBytes, negate: Boolean, dst: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      copyNulls(f, src, dst, n)
      val o  = f.bools(dst)
      val d  = f.bases(src)
      val st = f.starts(src)
      val ln = f.lens(src)
      var i  = 0
      while i < n do
        o(i) = matcher.matches(d, st(i), st(i) + ln(i)) != negate
        i += 1

  end Like

  /** `replace(s, from, to)` of each active row, `from` a non-empty constant */
  final class Replace(src: Int, from: Array[Byte], to: Array[Byte], dst: Int, act: Int)
      extends Step:
    private val grows = to.length - from.length

    def run(f: Frame, s: Int, n: Int): Unit =
      copyNulls(f, src, dst, n)
      val nl    = nullsOf(f, dst)
      val ac    = activeOf(f, act)
      val b     = f.bases(src)
      val sst   = f.starts(src)
      val sln   = f.lens(src)
      val st    = f.starts(dst)
      val ln    = f.lens(dst)
      var total = 0L
      var i     = 0
      while i < n do
        if !skip(nl, ac, i) then
          var l = sln(i).toLong
          if grows != 0 then
            l += matches(b, sst(i), sst(i) + sln(i)).toLong * grows
          if l > MaxRow then
            throw Bail
          total += l
        i += 1
      val a  = arena(f, dst, total)
      var at = 0
      i = 0
      while i < n do
        st(i) = at
        if !skip(nl, ac, i) then
          var k   = sst(i)
          val end = k + sln(i)
          var m   = LikeBytes.indexOf(b, k, end, from)
          while m >= 0 do
            System.arraycopy(b, k, a, at, m - k)
            at += m - k
            System.arraycopy(to, 0, a, at, to.length)
            at += to.length
            k = m + from.length
            m = LikeBytes.indexOf(b, k, end, from)
          System.arraycopy(b, k, a, at, end - k)
          at += end - k
        ln(i) = at - st(i)
        i += 1
      f.bases(dst) = a
      f.ascii(dst) = f.ascii(src) && isAscii(to)

    end run

    private def matches(b: Array[Byte], from0: Int, end: Int): Int =
      var c = 0
      var m = LikeBytes.indexOf(b, from0, end, from)
      while m >= 0 do
        c += 1
        m = LikeBytes.indexOf(b, m + from.length, end, from)
      c

  end Replace

end ByteSteps
