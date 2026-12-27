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
package wvlet.lang.oltp

import java.nio.charset.StandardCharsets
import java.util.Arrays

/**
  * An immutable byte string, ordered as unsigned bytes. Keys and values of the store are Bytes;
  * tables and indexes are key prefixes the caller encodes.
  */
final class Bytes private (private val data: Array[Byte]) extends Ordered[Bytes]:
  def length: Int                        = data.length
  def apply(i: Int): Byte                = data(i)
  def isEmpty: Boolean                   = data.length == 0
  def toArray: Array[Byte]               = data.clone()
  override def compare(that: Bytes): Int = Arrays.compareUnsigned(data, that.data)

  /** Whether this starts with `prefix` */
  def startsWith(prefix: Bytes): Boolean =
    prefix.length <= length && Arrays.equals(data, 0, prefix.length, prefix.data, 0, prefix.length)

  /** This followed by `other` */
  def ++(other: Bytes): Bytes =
    val a = Arrays.copyOf(data, data.length + other.data.length)
    System.arraycopy(other.data, 0, a, data.length, other.data.length)
    new Bytes(a)

  /** The bytes from `from` (inclusive) to `until` (exclusive) */
  def slice(from: Int, until: Int): Bytes = new Bytes(Arrays.copyOfRange(data, from, until))

  /** The text when this is UTF-8 */
  def utf8: String = String(data, StandardCharsets.UTF_8)

  private[oltp] def unsafeArray: Array[Byte] = data

  override def equals(other: Any): Boolean =
    other match
      case b: Bytes =>
        Arrays.equals(data, b.data)
      case _ =>
        false

  override def hashCode(): Int = Arrays.hashCode(data)

  override def toString: String =
    if data.forall(b => b >= 0x20 && b < 0x7f) then
      s"'${utf8}'"
    else
      data.map(b => f"${b & 0xff}%02x").mkString("0x", "", "")

end Bytes

object Bytes:
  val empty: Bytes = Bytes(Array.emptyByteArray)

  /** A copy of `a` */
  def apply(a: Array[Byte]): Bytes = new Bytes(a.clone())

  /** The UTF-8 bytes of `s` */
  def apply(s: String): Bytes = new Bytes(s.getBytes(StandardCharsets.UTF_8))

  /** Wraps `a` without a copy; the caller must not change it afterwards */
  private[oltp] def wrap(a: Array[Byte]): Bytes = new Bytes(a)

  /**
    * `n` as 8 big-endian bytes, so the unsigned byte order matches the order of non-negative longs
    */
  def ofLong(n: Long): Bytes =
    val a = new Array[Byte](8)
    var i = 0
    while i < 8 do
      a(i) = (n >>> (56 - 8 * i)).toByte
      i += 1
    new Bytes(a)

  /** The long that [[ofLong]] encoded at `offset` */
  def readLong(b: Bytes, offset: Int): Long =
    var n = 0L
    var i = 0
    while i < 8 do
      n = (n << 8) | (b(offset + i) & 0xffL)
      i += 1
    n

  /**
    * The smallest key greater than every key starting with `prefix`, or None when there is none
    * (the prefix is all 0xff)
    */
  def prefixEnd(prefix: Bytes): Option[Bytes] =
    val a = prefix.toArray
    var i = a.length - 1
    while i >= 0 && a(i) == 0xff.toByte do
      i -= 1
    if i < 0 then
      None
    else
      a(i) = (a(i) + 1).toByte
      Some(new Bytes(Arrays.copyOf(a, i + 1)))

end Bytes
