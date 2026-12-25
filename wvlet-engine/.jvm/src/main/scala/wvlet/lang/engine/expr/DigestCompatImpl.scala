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

import java.security.MessageDigest

/**
  * Digests from the JDK's MessageDigest, which uses the CPU's SHA instructions. One instance per
  * algorithm per thread, since a MessageDigest is not thread-safe; `digest` resets it
  */
trait DigestCompatImpl extends DigestCompat:
  private val sha256Digest = ThreadLocal.withInitial(() => MessageDigest.getInstance("SHA-256"))
  private val sha1Digest   = ThreadLocal.withInitial(() => MessageDigest.getInstance("SHA-1"))
  private val md5Digest    = ThreadLocal.withInitial(() => MessageDigest.getInstance("MD5"))

  def sha256Bytes(bytes: Array[Byte]): Array[Byte] = sha256Digest.get().digest(bytes)
  def sha1Bytes(bytes: Array[Byte]): Array[Byte]   = sha1Digest.get().digest(bytes)
  def md5Bytes(bytes: Array[Byte]): Array[Byte]    = md5Digest.get().digest(bytes)

  override def digestInto(
      alg: Int,
      data: Array[Byte],
      from: Int,
      len: Int,
      out: Array[Byte],
      at: Int
  ): Unit =
    val md =
      alg match
        case DigestCompat.Sha256 =>
          sha256Digest.get()
        case DigestCompat.Sha1 =>
          sha1Digest.get()
        case _ =>
          md5Digest.get()
    md.update(data, from, len)
    md.digest(out, at, md.getDigestLength)
