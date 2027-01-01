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

import wvlet.lang.api.StatusCode

import java.nio.charset.StandardCharsets
import java.util.regex.Pattern

/** Platform differences in text handling */
trait TextCompat:
  /** Unicode NFC normalization */
  def nfcNormalize(s: String): String

  /**
    * A regular expression with RE2's meaning of `.` (all but `\n`, or any character with `dotAll`)
    * and Unicode case folding. `p` is the result of [[RegexSyntax.toJava]]
    */
  def compileRegex(p: String, caseInsensitive: Boolean, dotAll: Boolean): Pattern

  /** Whether the platform's regex library has lookahead and lookbehind */
  def regexLookaround: Boolean

  /** How case-insensitive patterns become RE2's */
  def regexCaseFolding: CaseFolding

/**
  * String functions with DuckDB's semantics, in pure Scala so that they run on every platform.
  * Results against DuckDB are checked in EngineStdlibStringTest
  */
object TextFunctions extends TextCompatImpl:

  /**
    * `upper` or `lower`, one code point at a time as in DuckDB and in every locale: `ß` is `ẞ`, not
    * `SS`, and a sigma at the end of a word is `σ`
    */
  def mapCase(s: String, upper: Boolean): String =
    val from =
      if upper then
        'a'
      else
        'A'
    val to      = from + 25
    var ascii   = true
    var changes = false
    var i       = 0
    while ascii && i < s.length do
      val c = s.charAt(i)
      if c >= 128 then
        ascii = false
      else if c >= from && c <= to then
        changes = true
      i += 1
    if !ascii then
      mapCodePoints(s, upper)
    else if !changes then
      s
    else
      val out = s.getBytes(StandardCharsets.ISO_8859_1)
      i = 0
      while i < out.length do
        val c = out(i)
        if c >= from && c <= to then
          // The cases of an ASCII letter differ in this bit only
          out(i) = (c ^ 0x20).toByte
        i += 1
      String(out, StandardCharsets.ISO_8859_1)

  end mapCase

  private def mapCodePoints(s: String, upper: Boolean): String =
    def mapped(cp: Int): Int =
      if !upper then
        Character.toLowerCase(cp)
      else if cp == 'ß' then
        'ẞ'
      else
        Character.toUpperCase(cp)
    // Both cases of a letter take the same number of characters
    val out = s.toCharArray
    var i   = 0
    while i < out.length do
      val c = out(i)
      if Character.isHighSurrogate(c) && i + 1 < out.length then
        Character.toChars(mapped(s.codePointAt(i)), out, i)
        i += Character.charCount(s.codePointAt(i))
      else
        out(i) = mapped(c).toChar
        i += 1
    String(out)

  private def codePoints(s: String): Array[Int] =
    val out = Array.newBuilder[Int]
    var i   = 0
    while i < s.length do
      val cp = s.codePointAt(i)
      out += cp
      i += Character.charCount(cp)
    out.result()

  /**
    * The code point mapping of translate(s, from, to): each code point of `from` maps to the one at
    * the same position in `to`, or to -1 (removed) when `to` is shorter. The first occurrence in
    * `from` wins
    */
  def translation(from: String, to: String): Map[Int, Int] =
    val f = codePoints(from)
    val t = codePoints(to)
    f.indices
      .foldLeft(Map.empty[Int, Int]) { (m, i) =>
        if m.contains(f(i)) then
          m
        else
          m.updated(
            f(i),
            if i < t.length then
              t(i)
            else
              -1
          )
      }

  def translate(s: String, mapping: Map[Int, Int]): String =
    val sb = java.lang.StringBuilder()
    for cp <- codePoints(s) do
      val c = mapping.getOrElse(cp, cp)
      if c >= 0 then
        sb.appendCodePoint(c)
    sb.toString

  def translate(s: String, from: String, to: String): String = translate(s, translation(from, to))

  /** The text of the non-NULL values, in order, in one buffer of the total length */
  def concat(a: Array[Any]): String =
    var len = 0
    var i   = 0
    while i < a.length do
      if a(i) != null then
        len += a(i).toString.length
      i += 1
    val sb = java.lang.StringBuilder(len)
    i = 0
    while i < a.length do
      if a(i) != null then
        sb.append(a(i).toString)
      i += 1
    sb.toString

  def octetLength(s: String): Long = s.getBytes(StandardCharsets.UTF_8).length.toLong

  private val HexUpper = "0123456789ABCDEF"

  private def unreserved(b: Int): Boolean =
    (b >= 'A' && b <= 'Z') ||
      (b >= 'a' && b <= 'z') ||
      (b >= '0' && b <= '9') || b == '-' || b == '_' || b == '.' || b == '~'

  /** RFC 3986 percent-encoding of the UTF-8 bytes: unreserved characters stay, a space is %20 */
  def urlEncode(s: String): String =
    val bytes = s.getBytes(StandardCharsets.UTF_8)
    val sb    = StringBuilder(bytes.length)
    for b <- bytes do
      val v = b & 0xff
      if unreserved(v) then
        sb.append(v.toChar)
      else
        sb.append('%').append(HexUpper.charAt(v >>> 4)).append(HexUpper.charAt(v & 0x0f))
    sb.toString

  private def hexDigit(c: Char): Int =
    if c >= '0' && c <= '9' then
      c - '0'
    else if c >= 'a' && c <= 'f' then
      c - 'a' + 10
    else if c >= 'A' && c <= 'F' then
      c - 'A' + 10
    else
      -1

  /**
    * Decode %XX escapes as UTF-8 bytes. As DuckDB, '+' stays '+' and malformed escapes stay as they
    * are; decoded bytes that are not valid UTF-8 fail
    */
  def urlDecode(s: String): String =
    if s.indexOf('%') < 0 then
      s
    else
      val src = s.getBytes(StandardCharsets.UTF_8)
      val out = java.io.ByteArrayOutputStream(src.length)
      var i   = 0
      while i < src.length do
        val b = src(i)
        if b == '%' && i + 2 < src.length then
          val hi = hexDigit(src(i + 1).toChar)
          val lo = hexDigit(src(i + 2).toChar)
          if hi >= 0 && lo >= 0 then
            out.write((hi << 4) | lo)
            i += 3
          else
            out.write(b)
            i += 1
        else
          out.write(b)
          i += 1
      try
        Encoding.utf8(out.toByteArray)
      catch
        case _: wvlet.lang.api.WvletLangException =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"URL-decoded value of '${s}' is not valid UTF-8")

  /** Number of differing characters of two non-empty strings of the same length, as DuckDB */
  def hamming(a: String, b: String): Long =
    val x = codePoints(a)
    val y = codePoints(b)
    if x.isEmpty || y.isEmpty then
      throw StatusCode.INVALID_ARGUMENT.newException("hamming_distance: strings must not be empty")
    if x.length != y.length then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException("hamming_distance: strings must have the same length")
    var n = 0L
    var i = 0
    while i < x.length do
      if x(i) != y(i) then
        n += 1
      i += 1
    n

  /** Jaro similarity of two code point sequences; 0 when either is empty, as DuckDB */
  private def jaro(x: Array[Int], y: Array[Int]): Double =
    if x.isEmpty || y.isEmpty then
      0.0
    else
      val window  = math.max(0, math.max(x.length, y.length) / 2 - 1)
      val xm      = new Array[Boolean](x.length)
      val ym      = new Array[Boolean](y.length)
      var matches = 0
      var i       = 0
      while i < x.length do
        val lo    = math.max(0, i - window)
        val hi    = math.min(y.length - 1, i + window)
        var j     = lo
        var found = false
        while !found && j <= hi do
          if !ym(j) && x(i) == y(j) then
            xm(i) = true
            ym(j) = true
            matches += 1
            found = true
          j += 1
        i += 1
      if matches == 0 then
        0.0
      else
        var transpositions = 0
        var k              = 0
        i = 0
        while i < x.length do
          if xm(i) then
            while !ym(k) do
              k += 1
            if x(i) != y(k) then
              transpositions += 1
            k += 1
          i += 1
        val m = matches.toDouble
        (m / x.length + m / y.length + (m - transpositions / 2) / m) / 3.0

  /** Jaro-Winkler similarity (prefix scale 0.1, up to 4 characters), as DuckDB */
  def jaroWinkler(a: String, b: String): Double =
    val x   = codePoints(a)
    val y   = codePoints(b)
    val sim = jaro(x, y)
    if sim <= 0.7 then
      sim
    else
      var prefix = 0
      while prefix < 4 && prefix < x.length && prefix < y.length && x(prefix) == y(prefix) do
        prefix += 1
      sim + prefix * 0.1 * (1.0 - sim)

  /**
    * How many times repeat copies a value of `size` elements or characters: none for n <= 0, and an
    * error past what a list or string holds, as DuckDB's "the result is too large"
    */
  def repeatCount(size: Int, n: Long, what: String): Int =
    if n <= 0 || size == 0 then
      0
    else if n > Int.MaxValue / size then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Cannot create a ${what} of size: '${size}' * '${n}', " + "the result is too large"
        )
    else
      n.toInt

  /** The elements of `xs` repeated `n` times, or an error when the list is too large */
  def repeated(xs: Seq[Any], n: Long): Seq[Any] =
    val count = repeatCount(xs.size, n, "list")
    TextSize.checkList("repeat", xs.size.toLong * count)
    Seq.fill(count)(xs).flatten

  /** `s` repeated `n` times, or an error when the text is too large */
  def repeated(s: String, n: Long): String =
    val count = repeatCount(s.length, n, "string")
    TextSize.checkOne("repeat", s.length.toLong * count)
    s * count

  /** The character of a Unicode code point */
  def chr(code: Long): String =
    if code < 0 || code > Character.MAX_CODE_POINT then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Not a Unicode code point: ${code}")
    String(Character.toChars(code.toInt))

  /**
    * The first match of the pattern, or the given group of it, empty without one. As DuckDB, only a
    * negative group and a missing one past 9 are errors
    */
  def regexpExtract(s: String, p: Pattern, group: Long): String =
    val m = p.matcher(s)
    if !m.find() then
      ""
    else if group < 0 || (group > 9 && group > m.groupCount()) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"regexp_extract: pattern has no group ${group}")
    else if group > m.groupCount() then
      ""
    else
      Option(m.group(group.toInt)).getOrElse("")

  /** All matches of the pattern: the whole match or the given group, NULL for a missing group */
  def regexpExtractAll(s: String, p: Pattern, group: Long): Seq[String] =
    val m = p.matcher(s)
    if group < 0 || group > m.groupCount() then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"regexp_extract_all: pattern has no group ${group}")
    val out  = Seq.newBuilder[String]
    var more = m.find()
    while more do
      out += m.group(group.toInt)
      more = RegexSyntax.findNext(m, s)
    out.result()

  /**
    * `s` padded with `pad` to `n` characters (code points) on the left or right, or cut to its
    * first `n`. As DuckDB, an empty `pad` fails when padding is needed
    */
  def pad(name: String, s: String, n: Long, pad: String, left: Boolean): String =
    val len = s.codePointCount(0, s.length)
    if n <= 0 then
      ""
    else if len >= n then
      s.substring(0, s.offsetByCodePoints(0, n.toInt))
    else if pad.isEmpty then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Insufficient padding in ${name.toUpperCase}")
    else
      TextSize.checkOne(name, n)
      val sb      = StringBuilder()
      val padLen  = pad.codePointCount(0, pad.length)
      var missing = n - len
      while missing > 0 do
        val k = math.min(missing, padLen.toLong).toInt
        sb.append(pad.substring(0, pad.offsetByCodePoints(0, k)))
        missing -= k
      if left then
        sb.append(s).toString
      else
        s + sb.toString

  /**
    * Split around the separator, keeping empty strings. As DuckDB, an empty separator splits into
    * code points, none of an empty string
    */
  def split(s: String, separator: String): IndexedSeq[String] =
    val out  = IndexedSeq.newBuilder[String]
    var last = 0
    if separator.isEmpty then
      while last < s.length do
        val end = last + Character.charCount(s.codePointAt(last))
        out += s.substring(last, end)
        last = end
    else
      var i = s.indexOf(separator)
      while i >= 0 do
        out += s.substring(last, i)
        last = i + separator.length
        i = s.indexOf(separator, last)
      out += s.substring(last)
    out.result()

  /**
    * Split around matches of the pattern, keeping empty strings. As DuckDB, an empty match at the
    * start of the rest of the text splits after its first character, unless that is the last one
    */
  def regexpSplit(s: String, p: Pattern): Seq[String] =
    val m    = p.matcher(s)
    val out  = Seq.newBuilder[String]
    var last = 0
    var more = last < s.length && m.find(last)
    while more do
      val emptyAtStart = m.end() == last
      val start        =
        if emptyAtStart then
          last + Character.charCount(s.codePointAt(last))
        else
          m.start()
      val end =
        if emptyAtStart then
          start
        else
          m.end()
      if emptyAtStart && start == s.length then
        more = false
      else
        out += s.substring(last, start)
        last = end
        more = last < s.length && m.find(last)
    out += s.substring(last)
    out.result()

end TextFunctions
