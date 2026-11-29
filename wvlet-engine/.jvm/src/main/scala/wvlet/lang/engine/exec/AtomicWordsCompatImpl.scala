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
package wvlet.lang.engine.exec

import java.lang.invoke.MethodHandles
import java.lang.invoke.VarHandle

/** Atomic ORs of array elements */
trait AtomicWordsCompatImpl extends AtomicWordsCompat:
  def isSupported: Boolean = true

  def or(words: Array[Long], i: Int, mask: Long): Unit =
    // Bits are only ever set, so a stale read can only cause an OR that wasn't needed
    if (words(i) & mask) != mask then
      val before: Long = AtomicWordsCompatImpl.elements.getAndBitwiseOr(words, i, mask)

private object AtomicWordsCompatImpl:
  val elements: VarHandle = MethodHandles.arrayElementVarHandle(classOf[Array[Long]])
