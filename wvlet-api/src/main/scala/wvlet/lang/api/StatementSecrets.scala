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

  // What may come before the secret of an `Authorization:` header
  private val AuthSchemes = Set("bearer", "basic", "token", "apikey", "digest", "negotiate", "td1")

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
        found.foreach { r =>
          if r.from >= pos then
            out.append(text.substring(pos, r.from)).append(Hidden)
          pos = math.max(pos, r.until)
        }
        out.append(text.substring(pos)).toString

  /** The secrets that [[redact]] hides in `text`, to hide them in what is said about it */
  def valuesIn(text: String): Values =
    if text == null then
      Values(Nil)
    else
      Values(
        Scanner(text)
          .secrets()
          .flatMap { r =>
            val value = text.substring(r.from, r.until)
            r.kind match
              case RangeKind.Literal =>
                Seq(value)
              case RangeKind.Unquoted =>
                // Others may end the value earlier
                Seq(value, value.takeWhile(!";,&)".contains(_)))
              case RangeKind.Code =>
                val literals = Scanner(value).literals()
                if literals.isEmpty then
                  Seq(value)
                else
                  literals
          }
          .flatMap(unescaped)
          .distinct
      )

  /**
    * The arguments of a flow, literals by name, as others may see them. One with a secret becomes a
    * bare `***`, which is no literal, so that a call copied from an answer fails instead of running
    * with it
    */
  def redactArgs(args: Map[String, String]): Map[String, String] = args.map { (name, value) =>
    name -> (
      if isSecretArg(name, value) || UrlRedaction.redact(value) != value then
        Hidden
      else
        value
    )
  }

  /** The secrets in the arguments of a flow, to hide them in what is said about the run */
  def valuesInArgs(args: Map[String, String]): Values = Values(
    args
      .toSeq
      .flatMap { (name, value) =>
        if isSecretArg(name, value) then
          val literals = Scanner(value).literals()
          if literals.isEmpty then
            // A number
            Seq(value)
          else
            literals.flatMap(unescaped)
        else
          valuesIn(value).all
      }
  )

  // A string as an engine may quote it
  private def unescaped(v: String): Seq[String] = Seq(v, v.replace("''", "'"), v.replace("\\", ""))

  private def isSecretArg(name: String, value: String): Boolean =
    isSecretName(name.toLowerCase) && !Set("true", "false", "null").contains(value.toLowerCase)

  /**
    * The values of a query's parameters, whose forms in messages are `texts`, to hide them all. A
    * long one is also hidden where only a part of it is quoted
    */
  def valuesOfParameters(texts: Seq[String]): Values =
    // A short line, such as a brace of JSON, tells nothing
    val lines = texts
      .filter(_.contains('\n'))
      .flatMap(_.linesIterator.map(_.trim))
      .filter(l => l.length >= MinLength && l.exists(_.isLetterOrDigit))
    // An asterisk would match what hides another value
    val words = (texts ++ lines).filterNot(_.forall(_ == '*'))
    Values(texts.filter(_.length >= PartLength), words.distinct.sortBy(-_.length))

  // Not inside a longer word or number, so that a value such as 1 leaves the rest readable
  private def hideWord(message: String, value: String): String =
    val out            = StringBuilder()
    var pos            = 0
    var at             = message.indexOf(value)
    def inWord(i: Int) = i >= 0 && i < message.length && message(i).isLetterOrDigit
    while at >= 0 do
      val end = at + value.length
      if (inWord(at - 1) && value.head.isLetterOrDigit) ||
        (inWord(end) && value.last.isLetterOrDigit)
      then
        at = message.indexOf(value, at + 1)
      else
        out.append(message.substring(pos, at)).append(Hidden)
        pos = end
        at = message.indexOf(value, end)
    out.append(message.substring(pos)).toString

  /**
    * Secrets of a query. Those in `values` that are too short to look for are left out. Those in
    * `words` are hidden at any length, but only as whole words
    */
  final class Values(values: Seq[String], words: Seq[String] = Nil):
    private[StatementSecrets] def all: Seq[String] = values

    private val kept = values.filter(_.length >= MinLength)

    // The sorted hashes of what to hide, by length. A user may write very many values
    private lazy val parts: Array[Array[Int]] =
      val hashes = Array.fill(PartLength + 1)(Array.newBuilder[Int])
      kept.foreach { v =>
        val length = math.min(v.length, PartLength)
        (0 to v.length - length).foreach(i => hashes(length) += hashOf(v, i, length))
      }
      hashes.map(_.result().distinct.sorted)

    /** Whether the query has no secret to look for */
    def isEmpty: Boolean = kept.isEmpty && words.isEmpty

    /** These and `other` */
    def ++(other: Values): Values =
      if other.isEmpty then
        this
      else
        Values(values ++ other.all, (words ++ other.allWords).distinct.sortBy(-_.length))

    private[StatementSecrets] def allWords: Seq[String] = words

    /** Whether `text` has one of the secrets as a whole */
    def isIn(text: String): Boolean = kept.exists(text.contains(_))

    /** `message` without the secrets, also where it quotes only a part of one */
    def hide(message: String): String =
      if message == null then
        message
      else
        hideParts(words.foldLeft(message)(hideWord))

    private def hideParts(message: String): String =
      if kept.isEmpty then
        message
      else
        val out = StringBuilder()
        var pos = 0
        var i   = 0
        while i < message.length do
          var end = i + lengthAt(message, i)
          if end == i then
            i += 1
          else
            out.append(message.substring(pos, i)).append(Hidden)
            while i < end do
              i += 1
              end = math.max(end, i + lengthAt(message, i))
            pos = end
        out.append(message.substring(pos)).toString

    // How much of a secret is at `from`, or 0
    private def lengthAt(text: String, from: Int): Int =
      var length = PartLength
      while length >= MinLength && (
          parts(length).isEmpty || from + length > text.length ||
            java.util.Arrays.binarySearch(parts(length), hashOf(text, from, length)) < 0
        )
      do
        length -= 1
      if length < MinLength then
        0
      else
        length

    private def hashOf(text: String, from: Int, length: Int): Int =
      var h = 0
      var i = from
      while i < from + length do
        h = h * 31 + text.charAt(i)
        i += 1
      h

  end Values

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

  private enum RangeKind:
    // The content of a string
    case Literal
    // A value in a connection string
    case Unquoted
    // Options or arguments, which hold strings
    case Code

  /** A range of the text to hide */
  private case class SecretRange(from: Int, until: Int, kind: RangeKind)

  private final class Scanner(text: String):
    private val n     = text.length
    private val found = Vector.newBuilder[SecretRange]
    // Found besides, without moving the scan, so that they never keep it from finding others
    private val also = Vector.newBuilder[SecretRange]
    // Up to where `also` was searched, so that no text is read again and again
    private var alsoUntil = 0
    // The quote of the string that the position is in, or 0
    private var quote: Char = 0
    // Only words that may come between `create` and `secret` came since a `create`
    private var inCreate = false
    // How many words may still come before the `by` of `identified by`
    private var byWithin = 0
    // Up to where only words follow a `create secret`, so that many of them don't read the same words
    private var wordsUntil = 0

    /** The ranges to hide, in order. They may overlap */
    def secrets(): Seq[SecretRange] =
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
      (found.result() ++ also.result()).sortBy(_.from)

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
        hide(options + 1, close, RangeKind.Code)
        quote = 0
        close
      else if identifies || isSecretName(word) then
        hideValue(start, end)
      else
        -1

    end hideAfter

    // The parenthesis of the options in `create secret name (...)`
    private def optionsAfter(from: Int): Int =
      var i         = math.max(from, wordsUntil)
      var open      = -1
      var onlyWords = true
      while open < 0 && i < n && i < from + MaxGap do
        val c = text.charAt(i)
        if c == '(' then
          open = i
        else if isQuote(c) && c != quote then
          onlyWords = false
          i = literalAt(i).fold(n)(_.end)
        else if isWordChar(c) || c.isWhitespace then
          i += 1
          if onlyWords then
            wordsUntil = i
        else
          onlyWords = false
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
      else if text.charAt(i) == quote && joinedLiteral(i + 1).isDefined then
        // 'password=' || '...'
        val joined = joinedLiteral(i + 1).get
        quote = 0
        hideLiterals(joined)
      else
        literalAfterPrefix(i) match
          case Some(l) =>
            hideLiterals(l)
          case None if op.isDefined =>
            if op.contains(":") then
              if nameEnd == from then
                findHeader(start, from, i)
              if alsoUntil <= i then
                findTypedValue(i)
            hideExpression(i, op.get)
          case None =>
            -1
      end if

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
      hide(i + 2, until, RangeKind.Literal)
      math.min(n, until + 2)

    // The literal that an operator or the next argument adds to the string that ends at `end`
    private def joinedLiteral(end: Int): Option[Literal] =
      val i = afterSpace(end)
      Seq("||", "+", ",")
        .find(text.startsWith(_, i))
        .flatMap(o => literalAfterPrefix(afterSpace(i + o.length)))

    // `first`, and the literals that are joined to it
    private def hideLiterals(first: Literal): Int =
      var l    = first
      var next = Option(first)
      while next.isDefined do
        l = next.get
        hide(l.from, l.until, RangeKind.Literal)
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

    // `token: array[string] = '...'`, given the position of the type
    private def findTypedValue(i: Int): Unit =
      var end   = wordEnd(i)
      var depth = 0
      if end > i && end < n && "([".contains(text.charAt(end)) then
        while
          val c = text.charAt(end)
          if "([".contains(c) then
            depth += 1
          else if ")]".contains(c) then
            depth -= 1
          end += 1
          depth > 0 && end < n && end < i + MaxGap &&
          (isWordChar(text.charAt(end)) || "([)], ".contains(text.charAt(end)))
        do
          (
        )
      val at = afterSpace(end)
      if end > i && depth == 0 && text.startsWith("=", at) && !text.startsWith("==", at) then
        val value = afterSpace(at + 1)
        if value >= alsoUntil then
          val open = wordEnd(value)
          literalAfterPrefix(value) match
            case Some(l) =>
              alsoHide(l.from, l.until, RangeKind.Literal)
            case None if open < n && text.charAt(open) == '(' && hasString(open) =>
              alsoHide(open + 1, closing(open), RangeKind.Code)
            case None =>

    // The value of a header such as `Authorization: Bearer ...`, which has no quotes of its own and
    // ends with the string or line that it is in
    private def findHeader(start: Int, nameEnd: Int, i: Int): Unit =
      val name      = text.substring(start, nameEnd).toLowerCase
      val word      = wordEnd(i)
      val hasScheme =
        AuthSchemes.contains(text.substring(i, word).toLowerCase) && afterSpace(word) > word
      val from =
        if hasScheme then
          afterSpace(word)
        else
          i
      val opening  = Option.when(start > 0)(text.charAt(start - 1)).filter(isQuote)
      val isHeader =
        name.contains("-") || (name.contains("authorization") && (hasScheme || opening.isDefined))
      if isHeader && from >= alsoUntil &&
        !(word < n && text.charAt(word) == '(') && !"{[(".contains(text.charAt(i))
      then
        def isEnd(c: Char) = c == '\n' || c == '\\' || opening.fold(isQuote(c))(_ == c)
        var until          = from
        while until < n && !isEnd(text.charAt(until)) do
          until += 1
        alsoHide(from, until, RangeKind.Unquoted)

    // `password = f('...')`, or password=... in a connection string
    private def hideExpression(i: Int, op: String): Int =
      val open = wordEnd(i)
      if open < n && text.charAt(open) == '(' && hasString(open) then
        val close = closing(open)
        hide(open + 1, close, RangeKind.Code)
        quote = 0
        close
      else if quote != 0 && op == "=" then
        var until = i
        while until < n && !text.charAt(until).isWhitespace &&
          (text.charAt(until) != quote || isDoubled(until))
        do
          until += (
            if isDoubled(until) then
              2
            else
              1
          )
        hide(i, until, RangeKind.Unquoted)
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

    private def alsoHide(from: Int, until: Int, kind: RangeKind): Unit =
      alsoUntil = until
      if until > from && text.substring(from, until) != Hidden then
        also += SecretRange(from, until, kind)

    private def hide(from: Int, until: Int, kind: RangeKind): Unit =
      if until > from && text.substring(from, until) != Hidden then
        found += SecretRange(from, until, kind)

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
        // Each name in a comment looks from there
        if i < from + MaxGap then
          i = afterComment(i)
      i

  end Scanner

end StatementSecrets
