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
import wvlet.lang.engine.exec.SpillCompat

/**
  * The bound of the texts that a function makes: a few arguments, as in `rpad(s, 2000000000, ' ')`,
  * make a text that fills the heap, which fails other queries of the process too
  */
private[expr] object TextSize:
  /** Functions whose results may be much larger than their arguments */
  val growing: Set[String] = Set(
    "repeat",
    "lpad",
    "rpad",
    "replace",
    "regexp_replace",
    "concat",
    "concat_ws",
    "array_to_string"
  )

  // A reference and a boxed value take about as much as eight characters
  private val CharsPerValue = 8

  /** The characters of a text, or as many as take the memory of a list's values */
  def of(v: Any): Long =
    v match
      case s: String =>
        s.length
      case xs: Seq[?] =>
        xs.size.toLong * CharsPerValue
      case _ =>
        0L

  // Two bytes a character, in at most a quarter of the heap
  private lazy val maxChars: Long = SpillCompat.maxHeapBytes / 8

  // One text also takes at most 1 GiB, however large the heap is
  private lazy val maxCharsOfOne: Long = math.min(maxChars, 1L << 29)

  /** Fail when `function` is about to make a text of `chars` characters that is too large */
  def checkOne(function: String, chars: Long): Unit = check(function, "texts", chars, maxCharsOfOne)

  /** Fail when `function` is about to make a list of `size` values that is too large */
  def checkList(function: String, size: Long): Unit = check(
    function,
    "lists",
    size,
    maxCharsOfOne / CharsPerValue
  )

  /** Fail when the texts and lists that `function` made for a batch don't fit in memory */
  def checkBatch(function: String, chars: Long): Unit = check(function, "texts", chars, maxChars)

  private def check(function: String, what: String, size: Long, max: Long): Unit =
    if size > max then
      throw StatusCode
        .RESOURCE_EXHAUSTED
        .newException(
          s"${function} makes ${what} of ${size} ${
              if what == "texts" then
                "characters"
              else
                "values"
            }, more than the ${max} that fit in memory: make shorter ones, or give the process more heap"
        )

end TextSize
