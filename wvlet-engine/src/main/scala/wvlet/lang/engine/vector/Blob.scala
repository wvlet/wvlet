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
package wvlet.lang.engine.vector

/**
  * A binary value (BLOB, VARBINARY): an immutable byte sequence that equals, hashes, and orders by
  * its bytes, compared as unsigned bytes as DuckDB and Trino do. The array is never modified after
  * construction
  */
final class Blob private (private val data: Array[Byte]) extends Ordered[Blob]:
  def length: Int = data.length

  def apply(i: Int): Byte = data(i)

  /** A copy of the bytes */
  def toArray: Array[Byte] = data.clone()

  /** The bytes themselves, for reading only */
  private[engine] def array: Array[Byte] = data

  /** The bytes from `from` (0-based) for `n` bytes, clamped to the value */
  def slice(from: Int, n: Int): Blob =
    val s = math.max(0, math.min(from, data.length))
    val e = math.max(s, math.min(data.length.toLong, s.toLong + math.max(0, n)).toInt)
    Blob.wrap(java.util.Arrays.copyOfRange(data, s, e))

  override def equals(o: Any): Boolean =
    o match
      case b: Blob =>
        java.util.Arrays.equals(data, b.data)
      case _ =>
        false

  override def hashCode: Int = java.util.Arrays.hashCode(data)

  override def compare(o: Blob): Int =
    val n = math.min(data.length, o.data.length)
    var i = 0
    while i < n do
      val c = (data(i) & 0xff) - (o.data(i) & 0xff)
      if c != 0 then
        return c
      i += 1
    Integer.compare(data.length, o.data.length)

  /**
    * DuckDB's text of a BLOB: printable ASCII other than quotes and backslashes as is, other bytes
    * as `\xAB`
    */
  override def toString: String =
    val sb = StringBuilder(data.length)
    var i  = 0
    while i < data.length do
      val b = data(i) & 0xff
      if b >= 0x20 && b < 0x7f && b != '\\' && b != '"' && b != '\'' then
        sb.append(b.toChar)
      else
        sb.append("\\x")
        sb.append(Blob.HexUpper(b >>> 4))
        sb.append(Blob.HexUpper(b & 0xf))
      i += 1
    sb.toString

end Blob

object Blob:
  private val HexUpper: Array[Char] = "0123456789ABCDEF".toCharArray
  private val HexLower: Array[Char] = "0123456789abcdef".toCharArray

  val empty: Blob = new Blob(Array.emptyByteArray)

  /** A value of a copy of `a` */
  def apply(a: Array[Byte]): Blob = new Blob(a.clone())

  /** A value of `a` itself: the caller must not modify `a` afterwards */
  def wrap(a: Array[Byte]): Blob = new Blob(a)

  def utf8(s: String): Blob = wrap(s.getBytes(java.nio.charset.StandardCharsets.UTF_8))

  /** The bytes as hex digits, in upper or lower case */
  def hex(b: Blob, upper: Boolean): String =
    val digits =
      if upper then
        HexUpper
      else
        HexLower
    val out = new Array[Char](b.length * 2)
    var i   = 0
    while i < b.length do
      val v = b(i) & 0xff
      out(2 * i) = digits(v >>> 4)
      out(2 * i + 1) = digits(v & 0xf)
      i += 1
    String(out)

  /**
    * DuckDB's cast of text to a BLOB: `\\xAB` escapes are bytes, other ASCII characters their
    * codes. A non-ASCII character or a broken escape is an error
    */
  def parseEscaped(s: String): Blob =
    def fail(why: String) = wvlet
      .lang
      .api
      .StatusCode
      .INVALID_ARGUMENT
      .newException(s"Could not convert '${s}' to blob: ${why}")
    val out = java.io.ByteArrayOutputStream(s.length)
    var i   = 0
    while i < s.length do
      val c = s.charAt(i)
      if c == '\\' then
        if i + 3 >= s.length then
          throw fail("an unterminated escape")
        if s.charAt(i + 1) != 'x' then
          throw fail("an invalid escape")
        val hi = Character.digit(s.charAt(i + 2), 16)
        val lo = Character.digit(s.charAt(i + 3), 16)
        if hi < 0 || lo < 0 then
          throw fail("an invalid hex escape")
        out.write((hi << 4) | lo)
        i += 4
      else if c >= 0x80 then
        throw fail("non-ASCII characters must be escaped as \\xAA")
      else
        out.write(c.toInt)
        i += 1
    wrap(out.toByteArray)

  /** The 8 bytes of `v`, most significant first */
  def bigEndian64(v: Long): Blob =
    val out = new Array[Byte](8)
    var i   = 0
    while i < 8 do
      out(i) = (v >>> (56 - 8 * i)).toByte
      i += 1
    wrap(out)

  /** The signed 64-bit integer of exactly 8 bytes, most significant first */
  def toLongBigEndian(b: Blob): Long =
    if b.length != 8 then
      throw wvlet
        .lang
        .api
        .StatusCode
        .INVALID_ARGUMENT
        .newException(s"Expected 8 bytes for a big-endian 64-bit integer, but got ${b.length}")
    var v = 0L
    var i = 0
    while i < 8 do
      v = (v << 8) | (b(i) & 0xffL)
      i += 1
    v

end Blob
