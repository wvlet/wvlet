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
  * Finds the secrets that a statement holds as text, such as the password of
  * `alter user u set password = '...'`, so that they are neither shown nor logged:
  *
  *   - the value after a name like `password`, `secret`, or `s3_secret_access_key`, also in a
  *     connection string (`'host=h password=...'`)
  *   - every option of `create secret` and `create catalog`, whose names each connector chooses
  *
  * The text may be any dialect, a plan, or a message that quotes a part of a statement, so this
  * doesn't parse it. Hiding too much is fine. It takes time linear in the text, which users write.
  */
object StatementSecrets:
  private val Hidden = "***"

  // Endings of names, in lower case and without punctuation or a number at the end
  private val Names = Seq(
    "password",
    "passwd",
    "passphrase",
    "passcode",
    "pwd",
    "secret",
    "secretstring",
    "token",
    "credential",
    "credentials",
    "authorization",
    "accesssignature",
    "connectionstring",
    "apikey",
    "accesskey",
    "secretkey",
    "privatekey",
    "accountkey",
    "encryptionkey",
    "masterkey",
    "sharedkey",
    "signingkey"
  )

  private val LongestName = 100
  // How far to look for the end of a comment, or for a string in a function call
  private val MaxGap = 1000
  // Of a value that a message may quote in part
  private val PartLength = 8
  // Shorter values are in too many texts to look for them
  private val MinLength = 4

  /** `text` without the secrets in it */
  def redact(text: String): String =
    if text == null then
      text
    else
      val found = Scanner(text).secrets()
      if found.isEmpty then
        text
      else
        val out = StringBuilder()
        var pos = 0
        found.foreach { (from, until) =>
          out.append(text.substring(pos, from)).append(Hidden)
          pos = until
        }
        out.append(text.substring(pos)).toString

  /** The secrets that [[redact]] hides in `text`, to [[hide]] them in what is said about it */
  def valuesIn(text: String): Seq[String] =
    if text == null then
      Nil
    else
      Scanner(text)
        .secrets()
        .flatMap { (from, until) =>
          val value    = text.substring(from, until)
          val literals = Scanner(value).literals()
          if literals.isEmpty then
            Seq(value)
          else
            literals
        }
        .flatMap(v => Seq(v, v.replace("''", "'"), v.replace("\\", "")))
        .filter(_.length >= MinLength)
        .distinct

  /** `message` without `values`, also where it quotes only a part of one */
  def hide(message: String, values: Seq[String]): String =
    if message == null then
      message
    else
      val (short, long) = values.partition(_.length < PartLength)
      val text          = hideParts(message, long.flatMap(_.sliding(PartLength)).toSet)
      short.foldLeft(text)(_.replace(_, Hidden))

  private def hideParts(text: String, parts: Set[String]): String =
    def isPart(from: Int): Boolean =
      from + PartLength <= text.length && parts.contains(text.substring(from, from + PartLength))
    val out = StringBuilder()
    var pos = 0
    var i   = 0
    while i + PartLength <= text.length do
      if isPart(i) then
        out.append(text.substring(pos, i)).append(Hidden)
        while isPart(i + 1) do
          i += 1
        i += PartLength
        pos = i
      else
        i += 1
    out.append(text.substring(pos)).toString

  private def isSecretName(word: String): Boolean =
    word.length <= LongestName && {
      val name = word.filter(_.isLetterOrDigit).reverse.dropWhile(_.isDigit).reverse
      Names.exists(name.endsWith)
    }

  private def isQuote(c: Char): Boolean     = c == '\'' || c == '"' || c == '`'
  private def isWordStart(c: Char): Boolean = c.isLetter || c == '_'
  private def isWordChar(c: Char): Boolean  = c.isLetterOrDigit || c == '_' || c == '.' || c == '-'

  /** The content of a string literal, and where the text goes on after it */
  private case class Literal(from: Int, until: Int, end: Int)

  private final class Scanner(text: String):
    private val n     = text.length
    private val found = Vector.newBuilder[(Int, Int)]
    // The quote of the string that the position is in, or 0
    private var quote: Char = 0
    // Only words that may come between `create` and `secret` came since a `create`
    private var inCreate = false
    // How many words may still come before the `by` of `identified by`
    private var byWithin = 0

    /** The ranges to hide, in order */
    def secrets(): Seq[(Int, Int)] =
      var i          = 0
      var commentEnd = 0
      while i < n do
        val c = text.charAt(i)
        if isWordStart(c) then
          val end  = wordEnd(i)
          val next = hideAfter(i, end)
          i =
            if next < 0 then
              end
            else
              next
        else if text.startsWith("\"\"\"", i) then
          // The strings of the SQL text in it count, not this one
          i += 3
        else
          if i >= commentEnd then
            if quote == c then
              quote = 0
            else if quote == 0 && isQuote(c) then
              quote = c
            else if quote == 0 then
              commentEnd = afterComment(i)
          i += 1
      found.result()

    /** The contents of the string literals */
    def literals(): Seq[String] =
      val out = Seq.newBuilder[String]
      var i   = 0
      while i < n do
        literalAt(i) match
          case Some(l) =>
            out += text.substring(l.from, l.until)
            i = l.end
          case None =>
            i += 1
      out.result()

    // Hide the secret that the word at `start` announces. Returns where to go on, or -1 if there is none
    private def hideAfter(start: Int, end: Int): Int =
      val word    = text.substring(start, end).toLowerCase
      val creates = inCreate && (word == "secret" || word == "catalog")
      inCreate =
        word match
          case "create" =>
            true
          case "or" | "replace" | "persistent" | "temporary" | "temp" =>
            inCreate
          case _ =>
            false
      val identifies = byWithin > 0 && word == "by"
      byWithin =
        if word == "identified" then
          3
        else
          byWithin - 1
      val options =
        if creates then
          optionsAfter(end)
        else
          -1
      if options >= 0 then
        val close = closing(options)
        hide(options + 1, close)
        quote = 0
        close
      else if identifies || isSecretName(word) then
        hideValue(start, end)
      else
        -1

    end hideAfter

    // The parenthesis of the options in `create secret name (...)`
    private def optionsAfter(from: Int): Int =
      var i    = from
      var open = -1
      while open < 0 && i < n && i < from + MaxGap do
        val c = text.charAt(i)
        if c == '(' then
          open = i
        else if isQuote(c) && c != quote then
          i = literalAt(i).fold(n)(_.end)
        else if isWordChar(c) || c.isWhitespace then
          i += 1
        else
          val next = afterComment(i)
          i =
            if next > i then
              next
            else
              n
      open

    private def hideValue(start: Int, from: Int): Int =
      // The name may be quoted, also within a string (\"password\": \"...\")
      var i = from
      if text.startsWith("\\", i) && i + 1 < n && isQuote(text.charAt(i + 1)) then
        i += 2
      else if i < n && quote != 0 && text.charAt(i) == quote then
        i += 1
        quote = 0
      else if i < n && start > 0 && isQuote(text.charAt(i)) &&
        text.charAt(start - 1) == text.charAt(i)
      then
        i += 1
      val nameEnd = i
      i = afterSpace(i)
      val op = Seq(":=", "=>", "==", "=", ":").find(text.startsWith(_, i))
      op match
        case Some(o) =>
          i = afterSpace(i + o.length)
        case None =>
          if text.regionMatches(true, i, "to", 0, 2) && i + 2 < n && !isWordChar(text.charAt(i + 2))
          then
            i = afterSpace(i + 2)
      if i >= n then
        -1
      else if op.isEmpty && (text.charAt(i) == '"' || text.charAt(i) == '`') then
        // `select token "alias"`
        -1
      else if op.isEmpty && i == nameEnd && text.charAt(i) == quote && !isDoubled(i) then
        // The end of a string that ends in the name
        -1
      else if quote != 0 && isDoubled(i) then
        hideDoubled(i)
      else
        literalAfterPrefix(i) match
          case Some(l) =>
            hideLiterals(l)
          case None if op.isDefined =>
            hideExpression(i, op.get)
          case None =>
            -1

    end hideValue

    // A string in a string: 'password=''...'''
    private def isDoubled(i: Int): Boolean =
      i + 1 < n && text.charAt(i) == quote && text.charAt(i + 1) == quote

    private def hideDoubled(i: Int): Int =
      val close = text.indexOf(s"${quote}${quote}", i + 2)
      val until =
        if close < 0 then
          n
        else
          close
      hide(i + 2, until)
      math.min(n, until + 2)

    // `first`, and the literals that are joined to it
    private def hideLiterals(first: Literal): Int =
      var l    = first
      var next = Option(first)
      while next.isDefined do
        l = next.get
        hide(l.from, l.until)
        val after = afterSpace(l.end)
        next =
          if text.startsWith("||", after) then
            literalAfterPrefix(afterSpace(after + 2))
          else if text.startsWith("+", after) then
            literalAfterPrefix(afterSpace(after + 1))
          else if after < n && text.charAt(after) == '\'' then
            literalAt(after)
          else
            None
      if text.charAt(l.from - 1) == quote then
        quote = 0
      l.end

    // `password = f('...')`, or password=... in a connection string
    private def hideExpression(i: Int, op: String): Int =
      val open = wordEnd(i)
      if open < n && text.charAt(open) == '(' && hasString(open) then
        val close = closing(open)
        hide(open + 1, close)
        quote = 0
        close
      else if quote != 0 && op == "=" then
        var until = i
        while until < n && !text.charAt(until).isWhitespace &&
          "'\"`;,&)".indexOf(text.charAt(until)) < 0
        do
          until += 1
        hide(i, until)
        until
      else
        -1

    // Whether a string starts before the parenthesis at `open` closes
    private def hasString(open: Int): Boolean =
      var depth = 0
      var i     = open
      var ended = false
      var has   = false
      while !ended && i < n && i < open + MaxGap do
        val c = text.charAt(i)
        if c == '(' then
          depth += 1
        else if c == ')' then
          depth -= 1
        has = isQuote(c) || c == '$'
        ended = has || depth == 0
        i += 1
      has

    // The parenthesis that closes the one at `open`, or the end of the text
    private def closing(open: Int): Int =
      var depth = 0
      var i     = open
      var close = -1
      while close < 0 && i < n do
        val c = text.charAt(i)
        literalAt(i) match
          case Some(l) =>
            i = l.end
          case None =>
            if c == '(' then
              depth += 1
            else if c == ')' then
              depth -= 1
            if depth == 0 then
              close = i
            i = math.max(i + 1, afterComment(i))
      if close < 0 then
        n
      else
        close

    private def hide(from: Int, until: Int): Unit =
      if until > from && text.substring(from, until) != Hidden then
        found += ((from, until))

    // E'...', N'...', U&'...'
    private def literalAfterPrefix(i: Int): Option[Literal] =
      val at =
        if i + 1 < n && text.charAt(i).isLetter && isQuote(text.charAt(i + 1)) then
          i + 1
        else if text.regionMatches(true, i, "u&", 0, 2) then
          i + 2
        else
          i
      literalAt(at)

    private def literalAt(i: Int): Option[Literal] =
      if i >= n then
        None
      else
        text.charAt(i) match
          case '\\' if i + 1 < n && isQuote(text.charAt(i + 1)) =>
            Some(until(i + 2, text.substring(i, i + 2)))
          case '"' if text.startsWith("\"\"\"", i) =>
            Some(until(i + 3, "\"\"\""))
          case c if isQuote(c) =>
            Some(quoted(i))
          case '$' =>
            var end = i + 1
            while end < n && end < i + LongestName &&
              (text.charAt(end).isLetterOrDigit || text.charAt(end) == '_')
            do
              end += 1
            Option.when(end < n && text.charAt(end) == '$')(
              until(end + 1, text.substring(i, end + 1))
            )
          case _ =>
            None

    private def until(from: Int, close: String): Literal =
      val end = text.indexOf(close, from)
      if end < 0 then
        Literal(from, n, n)
      else
        Literal(from, end, end + close.length)

    private def quoted(open: Int): Literal =
      val q     = text.charAt(open)
      var i     = open + 1
      var close = -1
      while close < 0 && i < n do
        val c        = text.charAt(i)
        val isBefore = i + 1 < n && text.charAt(i + 1) == q
        if c == '\\' && isBefore then
          // Dialects differ in whether the string ends here
          i = n
        else if c == q && isBefore then
          i += 2
        else if c == q then
          close = i
        else
          i += 1
      if close < 0 then
        Literal(open + 1, n, n)
      else
        Literal(open + 1, close, close + 1)

    private def wordEnd(from: Int): Int =
      var i = from
      while i < n && isWordChar(text.charAt(i)) && !text.startsWith("--", i) do
        i += 1
      i

    // After the comment at `i`, or `i`
    private def afterComment(i: Int): Int =
      val close =
        if text.startsWith("--", i) then
          "\n"
        else if text.startsWith("/*", i) then
          "*/"
        else
          ""
      if close.isEmpty then
        i
      else
        val end = text.substring(i + 2, math.min(n, i + 2 + MaxGap)).indexOf(close)
        if end < 0 then
          i
        else
          i + 2 + end + close.length

    private def afterSpace(from: Int): Int =
      var i    = from
      var last = -1
      while i != last do
        last = i
        while i < n && text.charAt(i).isWhitespace do
          i += 1
        i = afterComment(i)
      i

  end Scanner

end StatementSecrets
