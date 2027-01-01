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
  * (`https://user:password@host/`). Hiding too much is fine, so it doesn't parse the text around a
  * URL: statements, plans, and messages quote it in different ways. [[redact]] also hides the
  * secrets of statements ([[StatementSecrets]]), so that one call is enough for any text.
  */
object UrlRedaction:
  private val Hidden = "***"
  private val Mark   = "://"

  private def isSchemeChar(c: Char): Boolean =
    c.isLetterOrDigit && c < 128 || c == '+' || c == '-' || c == '.'

  /** Whether `c` ends a URL in a text */
  private[lang] def endsToken(c: Char): Boolean =
    c.isWhitespace || c == '\'' || c == '"' || c == '`' || c == '<' || c == '>'

  private def isQueryStart(c: Char): Boolean = c == '?' || c == '#'

  /**
    * `text` without the query strings and user info of the URLs in it, and without the secrets of
    * statements
    */
  def redact(text: String): String = StatementSecrets.redact(redactUrls(text))

  private def redactUrls(text: String): String =
    if text == null || !text.contains(Mark) then
      text
    else
      val out = StringBuilder()
      var pos = 0
      var i   = text.indexOf(Mark)
      while i >= 0 do
        val from     = i + Mark.length
        var tokenEnd = from
        var inQuery  = false
        // Another URL right after this one (`s3://a,https://b`), unless it is in the query string
        def atNext = !inQuery && text.startsWith(Mark, tokenEnd)
        while tokenEnd < text.length && !endsToken(text.charAt(tokenEnd)) && !atNext do
          inQuery ||= isQueryStart(text.charAt(tokenEnd))
          tokenEnd += 1
        if tokenEnd < text.length && atNext then
          tokenEnd = schemeStart(text, tokenEnd, from)
        // Punctuation that a message puts after a URL, so that redacting twice changes nothing
        if tokenEnd > from && ":,;".indexOf(text.charAt(tokenEnd - 1)) >= 0 then
          tokenEnd -= 1
        val scheme   = text.substring(schemeStart(text, i, pos), i)
        val token    = text.substring(from, tokenEnd)
        val redacted = redactRest(token, scheme)
        // A query string goes on after a space or a quote in it, up to its last parameter
        val end =
          if redacted.endsWith(Hidden) then
            lastParameterEnd(text, tokenEnd)
          else
            tokenEnd
        out.append(text.substring(pos, from)).append(redacted)
        pos = end
        i = text.indexOf(Mark, pos)
      out.append(text.substring(pos))
      out.toString

  /** A single URL without its query string and user info, whatever characters it holds */
  def redactUrl(url: String): String =
    val i = url.indexOf(Mark)
    if i < 0 && !url.exists(c => isQueryStart(c) || c == '@') then
      url
    else if i <= 0 || !url.substring(0, i).forall(isSchemeChar) then
      Hidden
    else
      val rest = url.substring(i + Mark.length)
      s"${url.substring(0, i + Mark.length)}${redactRest(rest, "http")}"

  /**
    * Whether the message of `e`, of one of its causes, or of a suppressed exception quotes what
    * `hide` hides, by default [[redact]]
    */
  def quotesSecret(e: Throwable, hide: String => String = redact): Boolean =
    def quotes(t: Throwable, depth: Int): Boolean =
      t != null && depth < 20 && {
        val line =
          t match
            case w: WvletLangException =>
              w.sourceLocation.codeLineAt
            case _ =>
              null
        val m = t.getMessage
        hide(m) != m || hide(line) != line || quotes(t.getCause, depth + 1) ||
        t.getSuppressed.exists(quotes(_, depth + 1))
      }
    quotes(e, 0)

  private def schemeStart(text: String, mark: Int, limit: Int): Int =
    var start = mark
    while start > limit && isSchemeChar(text.charAt(start - 1)) do
      start -= 1
    start

  // The end of the last `&name=value` between `from` and the next URL
  private def lastParameterEnd(text: String, from: Int): Int =
    val next  = text.indexOf(Mark, from)
    val limit =
      if next < 0 then
        text.length
      else
        schemeStart(text, next, from)
    // Not with `lastIndexOf`, which reads on to the start of the text
    var end = limit - 1
    while end >= from && text.charAt(end) != '&' do
      end -= 1
    if end < from then
      from
    else
      while end < limit && !endsToken(text.charAt(end)) do
        end += 1
      end

  // `rest` follows the `://` of a URL
  private def redactRest(rest: String, scheme: String): String =
    val isHttp    = scheme.equalsIgnoreCase("http") || scheme.equalsIgnoreCase("https")
    val authority = rest.takeWhile(_ != '/')
    val colon     = authority.indexOf(':')
    // A port is a number; anything else after a colon may be a password, which may hold a slash
    val mayBePassword =
      colon >= 0 && !authority.startsWith("[") &&
        !authority.substring(colon + 1).takeWhile(c => !isQueryStart(c)).forall(_.isDigit)
    val at =
      if authority.contains('@') || mayBePassword then
        rest.lastIndexOf('@')
      else
        -1
    val queryStart = rest.indexWhere(isQueryStart)
    if at >= 0 && queryStart >= 0 then
      // The @ is in the query string, or the ? is in the password
      Hidden
    else if at >= 0 then
      s"${Hidden}${rest.substring(at)}"
    else if queryStart >= 0 && (isHttp || isQuery(rest.substring(queryStart + 1))) then
      s"${rest.substring(0, queryStart)}${rest.charAt(queryStart)}${Hidden}"
    else
      rest

  // `?` is also a glob character of object store paths
  private def isQuery(s: String): Boolean = s.takeWhile(_ != '/').contains('=')

end UrlRedaction
