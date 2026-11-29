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

import java.nio.charset.StandardCharsets

/** The strings of a spilled column as Latin-1 bytes (`latin1_spill_strings`) */
private[exec] object SpillStrings:
  // Strings looked at before the others are appended, to leave text outside Latin-1 early
  private inline val SampledStrings = 16

  /**
    * The first `n` strings of `values` (null for NULL) as Latin-1 bytes, one after another, or null
    * when they don't read back as the same strings: a char above 0xFF or an unpaired surrogate
    * would be written as `?`.
    *
    * The check compares the whole block's text with the text its bytes decode to, so that copying,
    * encoding, decoding, and comparing are bulk operations on compact strings instead of a loop
    * over chars
    */
  def latin1(values: Array[String], n: Int): Array[Byte] =
    var total   = 0L
    var sampled = 0
    var i       = 0
    while i < n do
      val s = values(i)
      if s != null && s.length > 0 then
        total += s.length
        if sampled < SampledStrings then
          sampled += 1
          if !isLatin1(s) then
            return null
      i += 1
    if total > Int.MaxValue - 16 then
      return null
    val text = java.lang.StringBuilder(total.toInt)
    i = 0
    while i < n do
      val s = values(i)
      if s != null then
        text.append(s)
      i += 1
    val all   = text.toString
    val bytes = all.getBytes(StandardCharsets.ISO_8859_1)
    if bytes.length == all.length && String(bytes, StandardCharsets.ISO_8859_1) == all then
      bytes
    else
      null

  private def isLatin1(s: String): Boolean =
    var i = 0
    while i < s.length && s.charAt(i) <= 0xff do
      i += 1
    i == s.length

  /**
    * The strings of lengths `lens` (negative for NULL) that [[latin1]] wrote at `offset` of
    * `bytes`, and the bytes they took
    */
  def fromLatin1(bytes: Array[Byte], offset: Int, lens: Array[Int]): (Array[String], Long) =
    val out = new Array[String](lens.length)
    var at  = offset
    var i   = 0
    while i < lens.length do
      val len = lens(i)
      if len >= 0 then
        out(i) = String(bytes, at, len, StandardCharsets.ISO_8859_1)
        at += len
      i += 1
    (out, (at - offset).toLong)

end SpillStrings
