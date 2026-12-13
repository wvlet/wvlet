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
package wvlet.lang.oltp.pg

/** MD5 (RFC 1321), for PostgreSQL's md5 password exchange; Scala Native has no MessageDigest */
private[pg] object Md5:
  private val S = Array(
    7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5, 9,
    14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10, 15, 21,
    6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21
  )

  private val K = Array.tabulate(64)(i => (math.abs(math.sin(i + 1.0)) * 4294967296.0).toLong.toInt)

  def digest(message: Array[Byte]): Array[Byte] =
    val bitLen = message.length.toLong * 8
    val padLen = ((message.length + 8) / 64 + 1) * 64
    val m      = java.util.Arrays.copyOf(message, padLen)
    m(message.length) = 0x80.toByte
    var i = 0
    while i < 8 do
      m(padLen - 8 + i) = (bitLen >>> (8 * i)).toByte
      i += 1
    var a0    = 0x67452301
    var b0    = 0xefcdab89
    var c0    = 0x98badcfe
    var d0    = 0x10325476
    val w     = new Array[Int](16)
    var chunk = 0
    while chunk < padLen do
      var j = 0
      while j < 16 do
        val o = chunk + j * 4
        w(j) =
          (m(o) & 0xff) |
            ((m(o + 1) & 0xff) << 8) |
            ((m(o + 2) & 0xff) << 16) |
            ((m(o + 3) & 0xff) << 24)
        j += 1
      var a = a0
      var b = b0
      var c = c0
      var d = d0
      var k = 0
      while k < 64 do
        var f = 0
        var g = 0
        if k < 16 then
          f = (b & c) | (~b & d)
          g = k
        else if k < 32 then
          f = (d & b) | (~d & c)
          g = (5 * k + 1) % 16
        else if k < 48 then
          f = b ^ c ^ d
          g = (3 * k + 5) % 16
        else
          f = c ^ (b | ~d)
          g = (7 * k) % 16
        f = f + a + K(k) + w(g)
        a = d
        d = c
        c = b
        b = b + Integer.rotateLeft(f, S(k))
        k += 1
      a0 += a
      b0 += b
      c0 += c
      d0 += d
      chunk += 64
    end while
    val out = new Array[Byte](16)
    Seq(a0, b0, c0, d0)
      .zipWithIndex
      .foreach { (v, n) =>
        var b = 0
        while b < 4 do
          out(n * 4 + b) = (v >>> (8 * b)).toByte
          b += 1
      }
    out

  end digest

  def hex(message: Array[Byte]): String = digest(message).map(b => f"${b & 0xff}%02x").mkString

  /** What a client sends for md5 auth: `md5` + md5(md5(password + user) + salt) */
  def password(user: String, password: String, salt: Array[Byte]): String =
    val inner = hex((password + user).getBytes("UTF-8"))
    "md5" + hex(inner.getBytes("UTF-8") ++ salt)

end Md5
