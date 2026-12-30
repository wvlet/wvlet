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
package wvlet.lang.compiler.parser

/**
  * The tokens that are always written the same way, such as keywords and operators, looked up from
  * the characters of a text without creating a string. Of tokens with the same text, the last one
  * is found
  */
class KeywordTable[Token](tokens: Iterable[(String, Token)]):
  private val texts: IndexedSeq[(String, Token)] = tokens.toMap.toIndexedSeq
  private val maxLength: Int                     = texts.map(_._1.length).maxOption.getOrElse(0)
  // Open addressing: the index in `texts`, or -1. At most a quarter of the slots are used
  private val slots: Array[Int] =
    val size = Integer.highestOneBit(math.max(texts.size, 1)) * 8
    val a    = Array.fill(size)(-1)
    texts
      .indices
      .foreach { i =>
        val s    = texts(i)._1
        var slot = hash(s.toCharArray, 0, s.length) & (size - 1)
        while a(slot) >= 0 do
          slot = (slot + 1) & (size - 1)
        a(slot) = i
      }
    a

  private val keys: Array[String]   = texts.map(_._1).toArray
  private val values: Vector[Token] = texts.map(_._2).toVector

  /** The index of the token written as these characters, or -1 */
  def indexOf(chars: Array[Char], start: Int, length: Int): Int =
    if length > maxLength then
      -1
    else
      val mask  = slots.length - 1
      var slot  = hash(chars, start, length) & mask
      var index = slots(slot)
      while index >= 0 && !isAt(keys(index), chars, start, length) do
        slot = (slot + 1) & mask
        index = slots(slot)
      index

  /**
    * The index of the token written in lower case as these characters, which have upper and lower
    * case letters, as in `Select`. Otherwise -1. Only ASCII letters have a case, as in keywords
    */
  def indexOfMixedCase(chars: Array[Char], start: Int, length: Int): Int =
    def exists(from: Char, to: Char): Boolean =
      var i = start
      while i < start + length && (chars(i) < from || chars(i) > to) do
        i += 1
      i < start + length
    if length > maxLength || !exists('A', 'Z') || !exists('a', 'z') then
      -1
    else
      val lower =
        Array.tabulate(length) { i =>
          val c = chars(start + i)
          if c >= 'A' && c <= 'Z' then
            (c + 32).toChar
          else
            c
        }
      indexOf(lower, 0, length)

  /** Whether a token is written as these characters */
  def contains(chars: Array[Char], start: Int, length: Int): Boolean =
    indexOf(chars, start, length) >= 0

  /** The token at an index that indexOf returned */
  def tokenAt(index: Int): Token = values(index)

  /** The text of that token, the same string for each call */
  def textAt(index: Int): String = keys(index)

  private def isAt(key: String, chars: Array[Char], start: Int, length: Int): Boolean =
    if key.length != length then
      false
    else
      var i = 0
      while i < length && key.charAt(i) == chars(start + i) do
        i += 1
      i == length

  private def hash(chars: Array[Char], start: Int, length: Int): Int =
    var h = 0
    var i = start
    while i < start + length do
      h = h * 31 + chars(i)
      i += 1
    h ^ (h >>> 15)

end KeywordTable
