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
package wvlet.lang.lstore.index

import wvlet.lang.lstore.CheckedBytes.byteAt
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.Arrays

/** A byte array that grows, with the integers of the segment format */
private[index] class ByteSink(initial: Int = 1024):
  private var buf  = new Array[Byte](initial)
  private var used = 0

  def size: Int          = used
  def bytes: Array[Byte] = buf

  def clear(): Unit = used = 0

  private def reserve(n: Int): Unit =
    if n > buf.length - used then
      val wanted = used.toLong + n
      if wanted > ByteSink.MaxSize then
        throw IllegalStateException("A part of an index file is larger than 2 GB")
      buf = Arrays.copyOf(buf, math.min(math.max(buf.length * 2L, wanted), ByteSink.MaxSize).toInt)

  def byte(b: Int): Unit =
    reserve(1)
    buf(used) = b.toByte
    used += 1

  /** A number from 0, 7 bits per byte from the lowest, the high bit telling that more follow */
  def varint(n: Int): Unit =
    reserve(5)
    var v = n
    while (v & ~0x7f) != 0 do
      buf(used) = ((v & 0x7f) | 0x80).toByte
      used += 1
      v >>>= 7
    buf(used) = v.toByte
    used += 1

  /** `width` bytes from the lowest */
  def fixed(n: Int, width: Int): Unit =
    reserve(width)
    var i = 0
    while i < width do
      buf(used) = (n >>> (8 * i)).toByte
      used += 1
      i += 1

  /** The four bytes of a float, from the lowest */
  def float(x: Float): Unit = fixed(java.lang.Float.floatToIntBits(x), 4)

  def append(from: Array[Byte], offset: Int, length: Int): Unit =
    reserve(length)
    System.arraycopy(from, offset, buf, used, length)
    used += length

  def append(other: ByteSink): Unit = append(other.buf, 0, other.used)

  /** `count` numbers from 0, each in the same number of bits, from the lowest bit of each byte */
  def packed(values: Array[Int], count: Int): Unit =
    var all = 0
    var i   = 0
    while i < count do
      all |= values(i)
      i += 1
    val width = 32 - Integer.numberOfLeadingZeros(all)
    byte(width)
    var acc  = 0L
    var bits = 0
    i = 0
    while i < count do
      acc |= (values(i) & 0xffffffffL) << bits
      bits += width
      while bits >= 8 do
        byte(acc.toInt & 0xff)
        acc >>>= 8
        bits -= 8
      i += 1
    if bits > 0 then
      byte(acc.toInt & 0xff)

end ByteSink

private[index] object ByteSink:
  // Arrays can't be larger on some JVMs
  final val MaxSize = Int.MaxValue - 16L

/** Reads what a [[ByteSink]] wrote. Reading past the end throws IndexOutOfBoundsException */
private[index] class ByteReader(val bytes: Array[Byte], var at: Int = 0):
  def varint(): Int =
    var b = bytes.byteAt(at)
    at += 1
    if b >= 0 then
      b
    else
      var v     = b & 0x7f
      var shift = 7
      while
        b = bytes.byteAt(at)
        at += 1
        v |= (b & 0x7f) << shift
        shift += 7
        b < 0
      do
        if shift > 28 then
          throw corrupted("a number is too long")
      v

  def fixed(width: Int): Int =
    var v = 0
    var i = 0
    while i < width do
      v |= (bytes.byteAt(at + i) & 0xff) << (8 * i)
      i += 1
    at += width
    v

  def ints(count: Int): Array[Int] =
    val in  = next(count, 4)
    val out = new Array[Int](count)
    in.asIntBuffer().get(out)
    out

  def longs(count: Int): Array[Long] =
    val in  = next(count, 8)
    val out = new Array[Long](count)
    in.asLongBuffer().get(out)
    out

  def floats(count: Int): Array[Float] =
    val in  = next(count, 4)
    val out = new Array[Float](count)
    in.asFloatBuffer().get(out)
    out

  // The next `count` numbers of `width` bytes
  private def next(count: Int, width: Int): ByteBuffer =
    val length = count.toLong * width
    if length > bytes.length - at then
      throw IndexOutOfBoundsException(s"${length} bytes at ${at} of ${bytes.length}")
    val in = ByteBuffer.wrap(bytes, at, length.toInt).slice().order(ByteOrder.LITTLE_ENDIAN)
    at += length.toInt
    in

  /** What [[ByteSink.packed]] wrote */
  def packed(out: Array[Int], count: Int): Unit =
    val width = bytes.byteAt(at)
    at += 1
    if width == 0 then
      Arrays.fill(out, 0, count, 0)
    else if width < 0 || width > 32 then
      throw corrupted(s"numbers of ${width} bits")
    else
      val mask = 0xffffffffL >>> (32 - width)
      var acc  = 0L
      var bits = 0
      var p    = at
      var i    = 0
      while i < count do
        while bits < width do
          acc |= (bytes.byteAt(p) & 0xffL) << bits
          p += 1
          bits += 8
        out(i) = (acc & mask).toInt
        acc >>>= width
        bits -= width
        i += 1
      at = p

end ByteReader

private[index] object TermBytes:
  /**
    * A term's UTF-16 units, each in the one to three bytes that UTF-8 would give it alone. Then any
    * text can be a term, half a surrogate pair too, and bytes sort as Strings do
    */
  def of(term: CharSequence): Array[Byte] =
    val out = ByteSink(term.length * 3)
    var i   = 0
    while i < term.length do
      val c = term.charAt(i)
      if c < 0x80 then
        out.byte(c)
      else if c < 0x800 then
        out.byte(0xc0 | (c >> 6))
        out.byte(0x80 | (c & 0x3f))
      else
        out.byte(0xe0 | (c >> 12))
        out.byte(0x80 | ((c >> 6) & 0x3f))
        out.byte(0x80 | (c & 0x3f))
      i += 1
    Arrays.copyOf(out.bytes, out.size)
