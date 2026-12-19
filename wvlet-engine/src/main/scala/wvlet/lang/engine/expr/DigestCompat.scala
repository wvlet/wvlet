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

/** Lowercase hex digests of bytes; each platform's [[DigestCompatImpl]] picks the implementation */
trait DigestCompat:
  def sha256Hex(bytes: Array[Byte]): String
  def sha1Hex(bytes: Array[Byte]): String
  def md5Hex(bytes: Array[Byte]): String

/** The pure-Scala digests, used on Scala.js and Native, and as the JVM tests' reference */
object PortableDigests extends DigestCompat:
  def sha256Hex(bytes: Array[Byte]): String = Sha256.hex(bytes)
  def sha1Hex(bytes: Array[Byte]): String   = Sha1().update(bytes).hexDigest()
  def md5Hex(bytes: Array[Byte]): String    = MD5.hex(bytes)
