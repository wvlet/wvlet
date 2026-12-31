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
package wvlet.lang.lstore

/**
  * Reads bytes of files that may be damaged. A plain `bytes(i)` past the end isn't an error in the
  * optimized code of Scala.js, which goes on with a wrong value
  */
object CheckedBytes:
  extension (bytes: Array[Byte])
    /** The byte at `i`, or an IndexOutOfBoundsException on every platform */
    inline def byteAt(i: Int): Byte =
      val at = i
      if at < 0 || at >= bytes.length then
        outOfBounds(at, bytes.length)
      bytes(at)

  def outOfBounds(i: Int, length: Int): Nothing =
    throw IndexOutOfBoundsException(s"Index ${i} out of bounds for length ${length}")

end CheckedBytes
