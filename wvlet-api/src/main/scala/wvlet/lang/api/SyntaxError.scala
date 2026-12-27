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
package wvlet.lang.api

/**
  * A mistake in the text of a query, in the words of its author
  *
  * @param location
  *   where the marked text starts
  * @param length
  *   the number of marked characters
  * @param label
  *   a few words about the marked place, shown beside the mark. Empty if there is nothing to say
  * @param hint
  *   what to write instead, or empty
  */
case class SyntaxError(
    message: String,
    location: SourceLocation,
    length: Int = 1,
    label: String = "",
    hint: String = ""
):
  import SyntaxError.*

  /** The message and the hint without the source text, for editors that show the text themselves */
  def summary: String =
    if hint.isEmpty then
      message
    else
      s"${message}\nhint: ${hint}"

  /**
    * The error with its source line:
    * {{{
    *   Missing ')' to close the arguments of count
    *     --> query.wv:1:20
    *      |
    *    1 | from t select count(a
    *      |                    ^ opened here
    *      = hint: add ')' after a
    * }}}
    */
  def format: String =
    val out  = StringBuilder(message)
    val at   = location.locationString
    val code = UrlRedaction.redact(location.codeLineAt)
    if at.nonEmpty then
      out.append(s"\n  --> ${at}")
    if code.nonEmpty && location.position.nonEmpty then
      val line              = location.position.line.toString
      val margin            = " " * line.length
      val (shown, pos, len) = excerpt(code, location.position.column - 1, length)
      out.append(s"\n ${margin} |\n ${line} | ${shown}\n ${margin} | ${" " * pos}${"^" * len}")
      if label.nonEmpty then
        out.append(s" ${label}")
      if hint.nonEmpty then
        out.append(s"\n ${margin} = hint: ${hint}")
    else if hint.nonEmpty then
      out.append(s"\n  = hint: ${hint}")
    out.result()

end SyntaxError

object SyntaxError:
  private val maxWidth = 120
  // The part of a long line that is kept before the mark
  private val before = 60

  /** The part of a line to show, with the position and length of the mark in it */
  private def excerpt(line: String, column: Int, length: Int): (String, Int, Int) =
    val from  = column.max(0).min(line.length)
    val until = (from + length.max(1)).min(line.length).max(from)
    val start =
      if line.length <= maxWidth then
        0
      else
        (from - before).max(0)
    val end                       = (start + maxWidth).min(line.length)
    def expand(s: String): String = s.replace("\t", "    ")
    val head                      =
      if start > 0 then
        "..."
      else
        ""
    val tail =
      if end < line.length then
        "..."
      else
        ""
    val lead = head + expand(line.substring(start, from))
    val mark = expand(line.substring(from, until.min(end)))
    val rest = expand(line.substring(until.min(end), end))
    (lead + mark + rest + tail, lead.length, mark.length.max(1))

end SyntaxError
