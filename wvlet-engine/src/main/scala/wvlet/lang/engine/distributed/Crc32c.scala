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
package wvlet.lang.engine.distributed

/** CRC32C (Castagnoli) of byte ranges: one implementation per platform */
trait Crc32cCompat:
  /** The CRC32C of `len` bytes of `b` from `off` */
  def of(b: Array[Byte], off: Int, len: Int): Int

  /** The CRC32C of `len1` bytes of `b` from `off1` followed by `len2` bytes from `off2` */
  def of(b: Array[Byte], off1: Int, len1: Int, off2: Int, len2: Int): Int

/**
  * CRC32C, the checksum of exchange pages and spool indexes: hardware-assisted
  * `java.util.zip.CRC32C` on the JVM, [[Crc32cScala]] elsewhere. Both compute the same values
  */
object Crc32c extends Crc32cCompatImpl:
  /** The CRC32C of all bytes of `b` */
  def of(b: Array[Byte]): Int = of(b, 0, b.length)

/**
  * CRC32C in plain Scala, for every platform. Eight bytes per step with eight tables (slicing-by-8)
  */
object Crc32cScala extends Crc32cCompat:
  private val Poly = 0x82f63b78

  private val tables: Array[Array[Int]] =
    val t = Array.ofDim[Int](8, 256)
    var i = 0
    while i < 256 do
      var c = i
      var k = 0
      while k < 8 do
        c =
          if (c & 1) != 0 then
            (c >>> 1) ^ Poly
          else
            c >>> 1
        k += 1
      t(0)(i) = c
      i += 1
    i = 0
    while i < 256 do
      var k = 1
      while k < 8 do
        t(k)(i) = (t(k - 1)(i) >>> 8) ^ t(0)(t(k - 1)(i) & 0xff)
        k += 1
      i += 1
    t

  def of(b: Array[Byte], off: Int, len: Int): Int = update(0, b, off, len)

  def of(b: Array[Byte], off1: Int, len1: Int, off2: Int, len2: Int): Int = update(
    update(0, b, off1, len1),
    b,
    off2,
    len2
  )

  /** `crc` (of earlier bytes) extended over `len` bytes of `b` from `off` */
  def update(crc: Int, b: Array[Byte], off: Int, len: Int): Int =
    val t0  = tables(0)
    val t1  = tables(1)
    val t2  = tables(2)
    val t3  = tables(3)
    val t4  = tables(4)
    val t5  = tables(5)
    val t6  = tables(6)
    val t7  = tables(7)
    var c   = ~crc
    var i   = off
    val end = off + len
    while i + 8 <= end do
      val lo =
        c ^ (
          (b(i) & 0xff) | (b(i + 1) & 0xff) << 8 | (b(i + 2) & 0xff) << 16 | (b(i + 3) & 0xff) << 24
        )
      c =
        t7(lo & 0xff) ^ t6((lo >>> 8) & 0xff) ^ t5((lo >>> 16) & 0xff) ^ t4(lo >>> 24) ^
          t3(b(i + 4) & 0xff) ^ t2(b(i + 5) & 0xff) ^ t1(b(i + 6) & 0xff) ^ t0(b(i + 7) & 0xff)
      i += 8
    while i < end do
      c = (c >>> 8) ^ t0((c ^ b(i)) & 0xff)
      i += 1
    ~c

end Crc32cScala
