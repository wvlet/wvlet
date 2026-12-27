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
package wvlet.lang.lstore.text

import java.nio.charset.StandardCharsets

/** Text as lines that keep their terminators, and the test of whether a file merges as text */
object TextLines:
  /** Files larger than this merge as binary */
  val MaxTextBytes: Long = 16L * 1024 * 1024

  /**
    * The lines of `s`, each with its terminator (`\n`, which includes a preceding `\r`); the last
    * line has none when `s` doesn't end with `\n`. Joining them gives `s` back
    */
  def split(s: String): IndexedSeq[String] =
    val out   = IndexedSeq.newBuilder[String]
    var start = 0
    var i     = s.indexOf('\n')
    while i >= 0 do
      out += s.substring(start, i + 1)
      start = i + 1
      i = s.indexOf('\n', start)
    if start < s.length then
      out += s.substring(start)
    out.result()

  /** The UTF-8 text of `bytes`, None unless they are valid UTF-8 without NUL */
  def decode(bytes: Array[Byte]): Option[String] =
    Option.when(isUtf8WithoutNul(bytes))(String(bytes, StandardCharsets.UTF_8))

  /**
    * Whether a file merges and diffs as text: a `text/` content type, JSON, YAML, CSV, or markdown,
    * or none, and at most [[MaxTextBytes]] of valid UTF-8 without NUL
    */
  def isText(contentType: Option[String], bytes: Array[Byte]): Boolean =
    textType(contentType) && bytes.length <= MaxTextBytes && isUtf8WithoutNul(bytes)

  /** Whether a content type, if any, is one that text merges apply to */
  def textType(contentType: Option[String]): Boolean = contentType.forall { t =>
    val base = t.takeWhile(_ != ';').trim.toLowerCase
    base.startsWith("text/") || base.endsWith("+json") || base.endsWith("+xml") ||
    Set(
      "application/json",
      "application/jsonl",
      "application/x-ndjson",
      "application/yaml",
      "application/x-yaml",
      "application/xml",
      "application/javascript",
      "application/toml",
      "image/svg+xml"
    ).contains(base)
  }

  /**
    * Whether `bytes` are well-formed UTF-8 (no overlong forms, surrogates, or code points past
    * U+10FFFF) without a NUL byte
    */
  def isUtf8WithoutNul(bytes: Array[Byte]): Boolean =
    var i  = 0
    var ok = true
    while ok && i < bytes.length do
      val b = bytes(i) & 0xff
      if b == 0 then
        ok = false
      else if b < 0x80 then
        i += 1
      else
        def cont(k: Int, lo: Int = 0x80, hi: Int = 0xbf): Boolean =
          i + k < bytes.length && {
            val c = bytes(i + k) & 0xff
            c >= lo && c <= hi
          }
        val n =
          if b >= 0xc2 && b <= 0xdf && cont(1) then
            2
          else if b == 0xe0 && cont(1, 0xa0) && cont(2) then
            3
          else if ((b >= 0xe1 && b <= 0xec) || b == 0xee || b == 0xef) && cont(1) && cont(2) then
            3
          else if b == 0xed && cont(1, 0x80, 0x9f) && cont(2) then
            3
          else if b == 0xf0 && cont(1, 0x90) && cont(2) && cont(3) then
            4
          else if b >= 0xf1 && b <= 0xf3 && cont(1) && cont(2) && cont(3) then
            4
          else if b == 0xf4 && cont(1, 0x80, 0x8f) && cont(2) && cont(3) then
            4
          else
            0
        if n == 0 then
          ok = false
        else
          i += n
      end if
    end while
    ok

  end isUtf8WithoutNul

end TextLines
