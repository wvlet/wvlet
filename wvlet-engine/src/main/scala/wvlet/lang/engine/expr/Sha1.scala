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

/**
  * An incremental SHA-1 digest in pure Scala, for every platform: feed bytes with [[update]] in any
  * number of pieces, then read the 20-byte digest once with [[digest]].
  */
class Sha1:
  private val h      = Array(0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476, 0xc3d2e1f0)
  private val w      = new Array[Int](80)
  private val block  = new Array[Byte](64)
  private var filled = 0
  private var length = 0L
  private var done   = false

  /** Add `len` bytes of `bytes` from `off` */
  def update(bytes: Array[Byte], off: Int, len: Int): Sha1 =
    if done then
      throw StatusCode.UNEXPECTED_STATE.newException("The SHA-1 digest was already read")
    var i   = off
    val end = off + len
    length += len
    while i < end do
      val n = math.min(64 - filled, end - i)
      System.arraycopy(bytes, i, block, filled, n)
      filled += n
      i += n
      if filled == 64 then
        compress()
        filled = 0
    this

  /** Add all of `bytes` */
  def update(bytes: Array[Byte]): Sha1 = update(bytes, 0, bytes.length)

  /** Pad the message and return its 20-byte digest; the digest takes no more input */
  def digest(): Array[Byte] =
    if !done then
      val bitLen = length * 8
      block(filled) = 0x80.toByte
      filled += 1
      if filled > 56 then
        java.util.Arrays.fill(block, filled, 64, 0.toByte)
        compress()
        filled = 0
      java.util.Arrays.fill(block, filled, 56, 0.toByte)
      var i = 0
      while i < 8 do
        block(63 - i) = ((bitLen >>> (8 * i)) & 0xff).toByte
        i += 1
      compress()
      done = true
    val out = new Array[Byte](20)
    var i   = 0
    while i < 5 do
      out(4 * i) = (h(i) >>> 24).toByte
      out(4 * i + 1) = (h(i) >>> 16).toByte
      out(4 * i + 2) = (h(i) >>> 8).toByte
      out(4 * i + 3) = h(i).toByte
      i += 1
    out

  /** The digest as lowercase hex */
  def hexDigest(): String = Encoding.hex(digest())

  private def compress(): Unit =
    var t = 0
    while t < 16 do
      val o = 4 * t
      w(t) =
        ((block(o) & 0xff) << 24) |
          ((block(o + 1) & 0xff) << 16) |
          ((block(o + 2) & 0xff) << 8) |
          (block(o + 3) & 0xff)
      t += 1
    while t < 80 do
      w(t) = Integer.rotateLeft(w(t - 3) ^ w(t - 8) ^ w(t - 14) ^ w(t - 16), 1)
      t += 1
    var a = h(0)
    var b = h(1)
    var c = h(2)
    var d = h(3)
    var e = h(4)
    t = 0
    while t < 80 do
      var f = 0
      var k = 0
      if t < 20 then
        f = (b & c) | (~b & d)
        k = 0x5a827999
      else if t < 40 then
        f = b ^ c ^ d
        k = 0x6ed9eba1
      else if t < 60 then
        f = (b & c) | (b & d) | (c & d)
        k = 0x8f1bbcdc
      else
        f = b ^ c ^ d
        k = 0xca62c1d6
      val tmp = Integer.rotateLeft(a, 5) + f + e + k + w(t)
      e = d
      d = c
      c = Integer.rotateLeft(b, 30)
      b = a
      a = tmp
      t += 1
    h(0) += a
    h(1) += b
    h(2) += c
    h(3) += d
    h(4) += e

  end compress

end Sha1
