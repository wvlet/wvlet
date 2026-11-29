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

/**
  * Setting bits of a shared array of words from several threads: one implementation per platform.
  * Only the JVM has one; elsewhere, whoever fills an array does so on one thread
  */
trait AtomicWordsCompat:
  /** Whether [[or]] may be called from several threads at once */
  def isSupported: Boolean

  /**
    * Set the bits `mask` of word `i`, losing no bit another thread sets at the same time. The words
    * are read only after whoever set them was waited for, so this orders nothing else
    */
  def or(words: Array[Long], i: Int, mask: Long): Unit

object AtomicWords extends AtomicWordsCompatImpl
