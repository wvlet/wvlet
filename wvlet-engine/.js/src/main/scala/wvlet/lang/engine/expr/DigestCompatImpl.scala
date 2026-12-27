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

/** Pure-Scala digests */
trait DigestCompatImpl extends DigestCompat:
  def sha256Bytes(bytes: Array[Byte]): Array[Byte] = PortableDigests.sha256Bytes(bytes)
  def sha1Bytes(bytes: Array[Byte]): Array[Byte]   = PortableDigests.sha1Bytes(bytes)
  def md5Bytes(bytes: Array[Byte]): Array[Byte]    = PortableDigests.md5Bytes(bytes)
