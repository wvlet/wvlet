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

/** CRC32C in plain Scala */
trait Crc32cCompatImpl extends Crc32cCompat:
  def of(b: Array[Byte], off: Int, len: Int): Int = Crc32cScala.of(b, off, len)

  def of(b: Array[Byte], off1: Int, len1: Int, off2: Int, len2: Int): Int = Crc32cScala.of(
    b,
    off1,
    len1,
    off2,
    len2
  )
