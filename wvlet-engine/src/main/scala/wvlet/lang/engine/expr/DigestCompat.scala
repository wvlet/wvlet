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

/**
  * Digests of bytes, raw or as lowercase hex; each platform's [[DigestCompatImpl]] picks the
  * implementation of the raw digests
  */
trait DigestCompat:
  def sha256Bytes(bytes: Array[Byte]): Array[Byte]
  def sha1Bytes(bytes: Array[Byte]): Array[Byte]
  def md5Bytes(bytes: Array[Byte]): Array[Byte]

  /**
    * The raw digest of `data(from until from + len)` into `out` at `at`, by algorithm `alg`
    * ([[DigestCompat.Sha256]], [[DigestCompat.Sha1]], or [[DigestCompat.Md5]])
    */
  def digestInto(
      alg: Int,
      data: Array[Byte],
      from: Int,
      len: Int,
      out: Array[Byte],
      at: Int
  ): Unit =
    val bytes = java.util.Arrays.copyOfRange(data, from, from + len)
    val d     =
      alg match
        case DigestCompat.Sha256 =>
          sha256Bytes(bytes)
        case DigestCompat.Sha1 =>
          sha1Bytes(bytes)
        case _ =>
          md5Bytes(bytes)
    System.arraycopy(d, 0, out, at, d.length)

  def sha256(bytes: Array[Byte]): String = Encoding.hex(sha256Bytes(bytes))
  def sha1(bytes: Array[Byte]): String   = Encoding.hex(sha1Bytes(bytes))
  def md5(bytes: Array[Byte]): String    = Encoding.hex(md5Bytes(bytes))

end DigestCompat

/** The algorithm ids of [[DigestCompat.digestInto]] */
object DigestCompat:
  final val Sha256 = 0
  final val Sha1   = 1
  final val Md5    = 2

/** The pure-Scala digests, used on Scala.js and Native, and as the JVM tests' reference */
object PortableDigests extends DigestCompat:
  def sha256Bytes(bytes: Array[Byte]): Array[Byte] = Sha256.digest(bytes)
  def sha1Bytes(bytes: Array[Byte]): Array[Byte]   = Sha1().update(bytes).digest()
  def md5Bytes(bytes: Array[Byte]): Array[Byte]    = Encoding.unhex(MD5.hex(bytes))
  // MD5 is built as hex text, so skip the bytes round trip for the hex form
  override def md5(bytes: Array[Byte]): String = MD5.hex(bytes)
