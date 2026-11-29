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
  * and fragment (a presigned URL keeps its signature there) and the user info
  * (`https://user:password@host/`).
  */
object UrlRedaction:
  private val Hidden = "***"

  private def isSchemeChar(c: Char): Boolean =
    c.isLetterOrDigit && c < 128 || c == '+' || c == '-' || c == '.'

  private def isQuote(c: Char): Boolean = c == '\'' || c == '"' || c == '`'

  /**
    * `text` without the query strings and user info of the URLs in it. A URL in quotes ends at the
    * closing quote, whatever it holds; another one ends at white space or a quote
    */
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
        val end = urlEnd(text, start, i + 3)
        out.append(text.substring(pos, i + 3))
        out.append(redactRest(text.substring(i + 3, end), isHttp(text.substring(start, i))))
        pos = end
        i = text.indexOf("://", pos)
      out.append(text.substring(pos))
      out.toString

  /** A single URL without its query string and user info, whatever characters it holds */
  def redactUrl(url: String): String =
    url.indexOf("://") match
      case -1 =>
        url.takeWhile(c => c != '?' && c != '#' && c != '@')
      case i =>
        val rest    = url.substring(i + 3)
        val noQuery = rest.takeWhile(c => c != '?' && c != '#')
        val hidden  =
          if noQuery.length < rest.length then
            s"?${Hidden}"
          else
            ""
        s"${url.substring(0, i + 3)}${noUserInfo(noQuery)}${hidden}"

  /** Whether the message of `e` or of one of its causes quotes what [[redact]] hides */
  def quotesSecret(e: Throwable): Boolean = Iterator
    .iterate(e)(_.getCause)
    .takeWhile(_ != null)
    .take(20)
    .exists { t =>
      val line =
        t match
          case w: WvletLangException =>
            w.sourceLocation.codeLineAt
          case _ =>
            null
      val m = t.getMessage
      redact(m) != m || redact(line) != line
    }

  private def isHttp(scheme: String): Boolean =
    scheme.equalsIgnoreCase("http") || scheme.equalsIgnoreCase("https")

  // `start` is where the scheme begins, and `from` follows its `://`
  private def urlEnd(text: String, start: Int, from: Int): Int =
    val quote =
      if start > 0 && isQuote(text.charAt(start - 1)) then
        text.charAt(start - 1)
      else
        0.toChar
    val closing =
      if quote == 0 then
        -1
      else
        closingQuote(text, quote, from)
    if closing >= 0 then
      closing
    else
      var end = from
      while end < text.length && {
          val c = text.charAt(end)
          !c.isWhitespace && !isQuote(c) && c != '<' && c != '>'
        }
      do
        end += 1
      // Punctuation that a message puts after a URL, so that redacting twice changes nothing
      if end > from && ":,;".indexOf(text.charAt(end - 1)) >= 0 then
        end - 1
      else
        end

  // A doubled quote or one after a backslash is part of the text
  private def closingQuote(text: String, quote: Char, from: Int): Int =
    var i = from
    while i < text.length do
      val c = text.charAt(i)
      if c == '\n' then
        return -1
      else if c == '\\' then
        i += 2
      else if c != quote then
        i += 1
      else if i + 1 < text.length && text.charAt(i + 1) == quote then
        i += 2
      else
        return i
    -1

  // Up to the last @ when the part before the path has user info: a password may hold a slash
  private def noUserInfo(rest: String): String =
    val authority = rest.takeWhile(_ != '/')
    val at        =
      if authority.contains(':') then
        rest.lastIndexOf('@')
      else
        authority.lastIndexOf('@')
    if at >= 0 then
      s"${Hidden}${rest.substring(at)}"
    else
      rest

  // `rest` follows the `://` of a URL
  private def redactRest(rest: String, isHttp: Boolean): String =
    val queryPos = rest.indexWhere(c => c == '?' || c == '#')
    // `?` is also a glob character of object store paths
    val hasQuery =
      queryPos >= 0 && (isHttp || rest.indexOf('=', queryPos) >= 0 || rest.contains("://"))
    if hasQuery then
      s"${noUserInfo(rest.substring(0, queryPos))}${rest.charAt(queryPos)}${Hidden}"
    else
      noUserInfo(rest)

end UrlRedaction
