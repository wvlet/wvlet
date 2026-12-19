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

import java.nio.ByteBuffer
import java.nio.charset.CharacterCodingException
import java.nio.charset.StandardCharsets

/**
  * Base64, hex, and SHA/MD5 digests of bytes or a string's UTF-8 bytes. Digests come from
  * [[DigestCompat]]: the JDK's MessageDigest on the JVM, pure Scala elsewhere
  */
object Encoding extends DigestCompatImpl:
  private val HexDigits = "0123456789abcdef".toCharArray

  /** Lowercase hex of the bytes */
  def hex(bytes: Array[Byte]): String =
    val out = new Array[Char](bytes.length * 2)
    var i   = 0
    while i < bytes.length do
      val v = bytes(i) & 0xff
      out(2 * i) = HexDigits(v >>> 4)
      out(2 * i + 1) = HexDigits(v & 0x0f)
      i += 1
    String(out)

  private def hexValue(c: Char, s: String): Int =
    // ASCII only: Character.digit also accepts e.g. fullwidth digits, which DuckDB rejects
    if c >= '0' && c <= '9' then
      c - '0'
    else if c >= 'a' && c <= 'f' then
      c - 'a' + 10
    else if c >= 'A' && c <= 'F' then
      c - 'A' + 10
    else
      throw StatusCode.INVALID_ARGUMENT.newException(s"Invalid hex string: '${s}'")

  /** Bytes of a hex string; either case. An odd length reads a leading 0, as DuckDB's unhex */
  def unhex(s: String): Array[Byte] =
    val odd = s.length % 2
    val out = new Array[Byte]((s.length + odd) / 2)
    var i   = 0
    while i < out.length do
      val hi =
        if i == 0 && odd == 1 then
          0
        else
          hexValue(s.charAt(2 * i - odd), s)
      val lo = hexValue(s.charAt(2 * i + 1 - odd), s)
      out(i) = ((hi << 4) | lo).toByte
      i += 1
    out

  def toBase64(s: String): String = toBase64(s.getBytes(StandardCharsets.UTF_8))

  def toBase64(bytes: Array[Byte]): String = java.util.Base64.getEncoder.encodeToString(bytes)

  /** URL-safe Base64 (- and _ for + and /) with = padding, as Trino's to_base64url */
  def toBase64Url(bytes: Array[Byte]): String = java.util.Base64.getUrlEncoder.encodeToString(bytes)

  def fromBase64(s: String): Array[Byte] =
    try
      java.util.Base64.getDecoder.decode(s)
    catch
      case _: IllegalArgumentException =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"Invalid base64 string: '${s}'")

  /** Decode bytes as UTF-8, failing on invalid sequences rather than replacing them */
  def utf8(bytes: Array[Byte]): String =
    try
      StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString
    catch
      case _: CharacterCodingException =>
        throw StatusCode.INVALID_ARGUMENT.newException("The decoded bytes are not valid UTF-8")

  /** Lowercase hex SHA-1 digest of the string's UTF-8 bytes */
  def sha1(s: String): String = sha1(s.getBytes(StandardCharsets.UTF_8))

  /** Lowercase hex SHA-1 digest of `bytes` */
  def sha1(bytes: Array[Byte]): String = sha1Hex(bytes)

  /** Lowercase hex SHA-256 digest of the string's UTF-8 bytes */
  def sha256(s: String): String = sha256(s.getBytes(StandardCharsets.UTF_8))

  /** Lowercase hex SHA-256 digest of `bytes` */
  def sha256(bytes: Array[Byte]): String = sha256Hex(bytes)

  /** Lowercase hex MD5 digest of the string's UTF-8 bytes */
  def md5(s: String): String = md5(s.getBytes(StandardCharsets.UTF_8))

  /** Lowercase hex MD5 digest of `bytes` */
  def md5(bytes: Array[Byte]): String = md5Hex(bytes)

end Encoding
