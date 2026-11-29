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
  * Hides the secrets that a URL may carry, before text that quotes one is printed: the query string
  * and fragment of an http(s) URL (a presigned URL keeps its signature there) and the user info of
  * any URL (`https://user:password@host/`).
  */
object UrlRedaction:
  private val Hidden = "***"

  private def isSchemeChar(c: Char): Boolean =
    c.isLetterOrDigit && c < 128 || c == '+' || c == '-' || c == '.'

  // What ends a URL quoted in a statement, a plan, or a message
  private def endsUrl(c: Char): Boolean =
    c.isWhitespace || c == '\'' || c == '"' || c == '`' || c == '<' || c == '>'

  /** `text` without the query strings and user info of the URLs in it */
  def redact(text: String): String =
    if text == null || !text.contains("://") then
      text
    else
      val out = StringBuilder()
      var pos = 0
      var i   = text.indexOf("://")
      while i >= 0 do
        var start = i
        while start > pos && isSchemeChar(text.charAt(start - 1)) do
          start -= 1
        val scheme = text.substring(start, i).toLowerCase
        var end    = i + 3
        while end < text.length && !endsUrl(text.charAt(end)) do
          end += 1
        // Punctuation that a message puts after a URL, so that redacting twice changes nothing
        if end > i + 3 && ":,;".indexOf(text.charAt(end - 1)) >= 0 then
          end -= 1
        out.append(text.substring(pos, i + 3))
        out.append(redactRest(text.substring(i + 3, end), scheme == "http" || scheme == "https"))
        pos = end
        i = text.indexOf("://", pos)
      out.append(text.substring(pos))
      out.toString

  // `rest` follows the `://` of a URL
  private def redactRest(rest: String, isHttp: Boolean): String =
    // A password may hold any character, so all up to the last @ before the path is hidden
    val authorityEnd =
      rest.indexWhere(c => c == '/' || c == '?' || c == '#') match
        case -1 =>
          rest.length
        case n =>
          n
    val at     = rest.lastIndexOf('@', authorityEnd - 1)
    val noUser =
      if at >= 0 && authorityEnd > 0 then
        s"${Hidden}${rest.substring(at)}"
      else
        rest
    val queryPos = noUser.indexWhere(c => c == '?' || c == '#')
    if isHttp && queryPos >= 0 then
      s"${noUser.substring(0, queryPos)}${noUser.charAt(queryPos)}${Hidden}"
    else
      noUser

end UrlRedaction
