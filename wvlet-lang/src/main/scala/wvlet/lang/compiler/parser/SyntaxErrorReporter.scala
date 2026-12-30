package wvlet.lang.compiler.parser

import wvlet.lang.api.StatusCode
import wvlet.lang.api.Span
import wvlet.lang.api.SyntaxError
import wvlet.lang.compiler.StackOverflow
import wvlet.lang.compiler.SourceFile
import wvlet.uni.log.LogSupport
import wvlet.uni.util.SourceCode

import scala.util.control.NonFatal

/**
  * What a parser is reading, and the errors that say so in the words of the query's author. The
  * success path only pushes and pops the names of constructs. Everything else, such as which
  * brackets are open, is found by scanning the text again after an error
  */
trait SyntaxErrorReporter[Token] extends LogSupport:
  protected def sourceFile: SourceFile
  protected def isEndOfFile(token: Token): Boolean

  /** The tokens of the text before `offset`, without comments */
  protected def tokensBefore(offset: Int): IndexedSeq[TokenData[Token]]

  /** `(`, `[`, `{`, or a closing one of them if the token is a bracket */
  protected def bracketOf(token: Token): Option[Char]

  /** How a user writes the token: `')'`, or `a name` */
  protected def describe(token: Token): String

  /** Whether a value may end with `token`: a name, a literal, or a closing bracket */
  protected def endsValue(token: Token): Boolean

  /**
    * Whether the token starts a clause or a statement, so that a bracket before it was not closed
    */
  protected def startsClause(token: Token): Boolean

  protected def isReservedWord(token: Token): Boolean

  /** `word` as a quoted name */
  protected def quotedName(word: String): String

  /** What to write instead of `symbol`, an operator of another language */
  protected def operatorHint(symbol: String): Option[String]

  /** The keyword that `word` is probably a misspelling of */
  protected def keywordLike(word: String, startsStatement: Boolean): Option[String]

  /** The fix of a mistake that only this language has */
  protected def languageHint(
      before: IndexedSeq[TokenData[Token]],
      t: TokenData[Token],
      expectation: String
  ): Option[Fix] = None

  /** What to write instead of the text `at` */
  protected case class Fix(message: String, at: Span, hint: String)

  // The names of the constructs being read, outermost first
  private var constructs = new Array[String](32)
  private var depth      = 0

  /** Read a part of the text that error messages call `name`, such as `the columns of 'select'` */
  protected inline def reading[A](name: String)(inline body: A): A =
    val outer = enterConstruct(name)
    val a     = body
    exitConstruct(outer)
    a

  protected def enterConstruct(name: String): Int =
    if depth == constructs.length then
      constructs = java.util.Arrays.copyOf(constructs, depth * 2)
    constructs(depth) = name
    depth += 1
    depth - 1

  protected def exitConstruct(outer: Int): Unit = depth = outer

  private var nestingLevel = 0

  /**
    * Read a part that may hold another of its kind, such as an expression in parentheses. Rejects
    * what is nested deeper than DuckDB's parser allows, before recursion overflows the stack: Scala
    * Native can't recover from that
    */
  protected inline def nested[A](inline body: A): A =
    enterNesting()
    try body
    finally exitNesting()

  protected def enterNesting(): Unit =
    nestingLevel += 1
    if nestingLevel > SyntaxErrorReporter.maxNesting then
      // The caller's finally doesn't cover this call
      nestingLevel -= 1
      failTooDeep(s"Max expression depth limit of ${SyntaxErrorReporter.maxNesting} exceeded")

  protected def exitNesting(): Unit = nestingLevel -= 1

  private def failTooDeep(message: String): Nothing = syntaxError(
    message,
    Span.at(lastTokenOffset.max(0))
  )

  private def innermost: String =
    if depth == 0 then
      ""
    else
      s"in ${constructs(depth - 1)}"

  private case class OpenBracket(bracket: Char, at: TokenData[Token], owner: Option[String]):
    def closing: Char = closingOf(bracket)

    def name: String =
      owner match
        case Some(o) if bracket == '(' =>
          s"the arguments of ${o}"
        case _ =>
          s"'${bracket}'"

  private def closingOf(bracket: Char): Char =
    bracket match
      case '(' =>
        ')'
      case '[' =>
        ']'
      case _ =>
        '}'

  protected def isClosing(bracket: Char): Boolean =
    bracket == ')' || bracket == ']' || bracket == '}'

  private def openBrackets(tokens: IndexedSeq[TokenData[Token]]): List[OpenBracket] =
    var open = List.empty[OpenBracket]
    for i <- tokens.indices do
      val t = tokens(i)
      bracketOf(t.token) match
        case Some(b) if isClosing(b) =>
          if open.headOption.exists(_.closing == b) then
            open = open.tail
        case Some(b) =>
          val owner = tokens
            .lift(i - 1)
            .filter(p => p.span.end == t.offset && textOf(p.span).lastOption.exists(isNameEnd))
          open = OpenBracket(b, t, owner.map(p => quoted(p.span, quote = false))) :: open
        case None =>
    open

  private def isNameEnd(c: Char): Boolean = c.isLetterOrDigit || c == '_' || c == '`'

  private def textOf(span: Span): String =
    sourceFile.getContent.slice(span.start, span.end).mkString

  /** The text of the query at `span`, shortened to a few words */
  protected def quoted(span: Span, quote: Boolean = true): String =
    val text = textOf(span)
    // Redact before cutting, as the rest of a cut URL doesn't look like a secret
    val line  = sourceFile.hideSecrets(text.linesIterator.nextOption().getOrElse(""))
    val short =
      if line.length > 40 || text.exists(c => c == '\n' || c == '\r') then
        s"${line.take(40)}..."
      else
        line
    if !quote || short.startsWith("'") || short.startsWith("\"") || short.startsWith("`") then
      short
    else
      s"'${short}'"

  protected def syntaxError(message: String, at: Span, label: String = "", hint: String = "")(using
      code: SourceCode
  ): Nothing =
    // For the developers of the parser
    debug(s"${message} (${code.fileName}:${code.line})")
    // The mark stays on the first line of the text
    val length = textOf(at).takeWhile(c => c != '\n' && c != '\r').length.max(1)
    throw StatusCode.newException(
      SyntaxError(message, sourceFile.sourceLocationAt(at.start), length, label, hint)
    )

  /** Where to mark an error at `t`: the end of the last token, not an empty line, for the end */
  protected def placeOf(t: TokenData[Token]): Span =
    if isEndOfFile(t.token) then
      Span.at(tokensBefore(t.offset).lastOption.map(_.span.end).getOrElse(0))
    else
      t.span

  /** Fail at `t`, where `what` should be, such as `a value` or `')'` */
  protected def expected(what: String, t: TokenData[Token])(using SourceCode): Nothing = failAt(
    t,
    s"Expected ${what}"
  )

  /** The value of the integer at `t`, which may have digit separators and the suffix `L` */
  protected def longValue(t: TokenData[Token])(using SourceCode): Long = digitsOf(t)
    .toLongOption
    .getOrElse(syntaxError("The number is too large", t.span))

  protected def intValue(t: TokenData[Token])(using SourceCode): Int = digitsOf(t)
    .toIntOption
    .getOrElse(syntaxError("The number is too large", t.span))

  private def digitsOf(t: TokenData[Token]): String = Tokens
    .removeUnderscore(t.str)
    .stripSuffix("L")
    .stripSuffix("l")

  /** The value of the number at `t`. The scanner takes `1e`, `1ed`, and `1e+` for numbers */
  protected def doubleValue(t: TokenData[Token])(using SourceCode): Double = Tokens
    .removeUnderscore(t.str)
    .toDoubleOption
    .getOrElse(noExponent(t))

  /** The value of the number at `t`, rounded to a 32-bit float */
  protected def floatValue(t: TokenData[Token])(using SourceCode): Double =
    Tokens.removeUnderscore(t.str).toFloatOption.getOrElse(noExponent(t)).toDouble

  private def noExponent(t: TokenData[Token])(using SourceCode): Nothing = syntaxError(
    "The exponent of a number has no digits",
    t.span
  )

  /** Fail at `t`, which doesn't fit here */
  protected def unexpectedToken(t: TokenData[Token])(using SourceCode): Nothing = failAt(t, "")

  /** Fail at `t`, where the token `token` should be */
  protected def expectedToken(token: Token, t: TokenData[Token])(using SourceCode): Nothing =
    val closing = bracketOf(token).filter(isClosing)
    if closing.nonEmpty && startsClause(t.token) then
      val before = tokensBefore(t.offset)
      openBrackets(before)
        .headOption
        .filter(b => closing.contains(b.closing) && !isClosedLater(b))
        .foreach(b => unclosed(b, before.last))
    failAt(t, s"Expected ${describe(token)}")

  /** Fail at `t`, which follows an item of a list that ends with `closing` */
  protected def missingComma(closing: Token, t: TokenData[Token])(using SourceCode): Nothing =
    if isEndOfFile(t.token) || startsClause(t.token) || bracketOf(t.token).exists(isClosing) then
      expectedToken(closing, t)
    else
      val close = bracketOf(closing).map(b => s" or '${b}'").getOrElse("")
      failAt(t, s"${missingCommaPrefix}${close}")

  private def missingCommaPrefix = "Expected ','"

  private def isClosedLater(b: OpenBracket): Boolean =
    !openBrackets(tokensBefore(Int.MaxValue)).exists(_.at.offset == b.at.offset)

  private def unclosed(b: OpenBracket, last: TokenData[Token])(using SourceCode): Nothing =
    syntaxError(
      s"Missing '${b.closing}' to close ${b.name}",
      b.at.span,
      "opened here",
      s"add '${b.closing}' after ${quoted(last.span, quote = false)}"
    )

  // Where reading went on after the last error
  private var resumedAt: Int = -1

  /** The tokens after the last semicolon, without those of a statement that failed before */
  private def sinceStatementStart(before: IndexedSeq[TokenData[Token]]) =
    val read = before.dropWhile(_.offset < resumedAt)
    read.drop(read.lastIndexWhere(b => textOf(b.span) == ";") + 1)

  private def isName(t: TokenData[Token]): Boolean =
    endsValue(t.token) && textOf(t.span).forall(c => c.isLetterOrDigit || c == '_')

  /** A mistake around `t` with a known fix, which may start a few tokens before it */
  private def fixOf(
      before: IndexedSeq[TokenData[Token]],
      t: TokenData[Token],
      expectation: String
  ): Option[Fix] =
    val near = (before.takeRight(3) :+ t).filterNot(x => isEndOfFile(x.token))

    def foreignOperator = near
      .iterator
      .flatMap { x =>
        val symbol = textOf(x.span)
        operatorHint(symbol).map(hint => Fix(s"There is no operator '${symbol}'", x.span, hint))
      }
      .nextOption()

    // `slect` in `from t slect a, b`: a name after a value, where only an operator fits
    // Only names may be between the word and the error, as it is not the cause of others
    def misspelled = near
      .reverse
      .iterator
      .takeWhile(x => x.offset == t.offset || endsValue(x.token))
      .filter(isName)
      .flatMap { x =>
        val word     = textOf(x.span)
        val previous =
          before.lastIndexWhere(_.offset < x.offset) match
            case -1 =>
              None
            case i =>
              Some(before(i))
        val startsStatement = previous.forall(p => Set(";", "{").contains(textOf(p.span)))
        def followsQuery    = previous.exists { p =>
          val s = textOf(p.span)
          // `*` for all columns, and not a multiplication
          def isWildcard = before
            .takeWhile(_.offset < p.offset)
            .lastOption
            .forall(b => !endsValue(b.token))
          endsValue(p.token) || s == "|" || (s == "*" && isWildcard)
        }
        if startsStatement || followsQuery then
          keywordLike(word, startsStatement).map(k =>
            Fix(s"Unexpected '${word}'", x.span, s"did you mean '${k}'?")
          )
        else
          None
      }
      .nextOption()

    foreignOperator.orElse(languageHint(before, t, expectation)).orElse(misspelled)

  end fixOf

  private def nextOf(t: TokenData[Token]): Option[TokenData[Token]] = tokensBefore(Int.MaxValue)
    .find(_.offset > t.offset)

  private def lineOf(offset: Int): Int = sourceFile.offsetToLine(offset)

  /** A hint to quote `t` if it is a reserved word that seems to be meant as a name */
  protected def reservedWordHint(t: TokenData[Token], previous: Option[TokenData[Token]]): String =
    // `limit` starts an operator in `limit 10` and on a line of its own, but not in `limit, a`
    def isMeantAsName =
      previous.exists(p => lineOf(p.offset) == lineOf(t.offset)) &&
        nextOf(t).forall { n =>
          Set(",", ")", "]", "}", ".", "=", "!=", "<", ">", "as", ";").contains(textOf(n.span)) ||
          startsClause(n.token) || lineOf(n.offset) != lineOf(t.offset)
        }
    if !isEndOfFile(t.token) && isReservedWord(t.token) && isMeantAsName &&
      !KnownMistakes.isConnective(textOf(t.span))
    then
      val word = textOf(t.span)
      s"'${word}' is a reserved word. To use it as a name, write ${quotedName(word)}"
    else
      ""

  private def hintOf(
      before: IndexedSeq[TokenData[Token]],
      t: TokenData[Token],
      expectation: String
  ): String =
    val previous = before.lastOption
    if expectation.equalsIgnoreCase("Expected 'by'") then
      if endsValue(t.token) && bracketOf(t.token).isEmpty then
        previous
          .map(p => s"write '${textOf(p.span)} by ${quoted(t.span, quote = false)}'")
          .getOrElse("")
      else
        // After a value, as in `from t order`, only the operator fits
        val beforeWord = before.dropRight(1).lastOption
        previous
          .filterNot(_ => beforeWord.exists(b => endsValue(b.token)))
          .map(reservedWordHint(_, beforeWord))
          .getOrElse("")
    else if expectation.startsWith(s"${missingCommaPrefix} or") &&
      (endsValue(t.token) || bracketOf(t.token).nonEmpty)
    then
      previous.map(p => s"add ',' after ${quoted(p.span, quote = false)}").getOrElse("")
    else if expectation.startsWith("Expected a ") then
      reservedWordHint(t, previous)
    else
      ""

  private def failAt(t: TokenData[Token], expectation: String)(using SourceCode): Nothing =
    val before = tokensBefore(t.offset)
    fixOf(sinceStatementStart(before), t, expectation).foreach(f =>
      syntaxError(f.message, f.at, hint = f.hint)
    )
    val open  = openBrackets(before)
    val after = before.lastOption.map(p => s" after ${quoted(p.span)}").getOrElse("")
    if isEndOfFile(t.token) then
      // After `(a =`, a value is missing before the bracket is
      open
        .headOption
        .filter(b =>
          expectation.isEmpty || expectation.contains(s"'${b.closing}'") ||
            endsValue(before.last.token)
        )
        .foreach(unclosed(_, before.last))
      val msg =
        if expectation.isEmpty then
          s"The query ends too early${after}"
        else
          s"${expectation}${after}, but the query ends here"
      syntaxError(msg, placeOf(t), innermost, hintOf(before, t, expectation))
    else
      bracketOf(t.token)
        .filter(b => isClosing(b) && open.isEmpty)
        .foreach(b => syntaxError(s"'${b}' closes nothing: no bracket is open here", t.span))
      val msg =
        if expectation.isEmpty then
          s"Unexpected ${quoted(t.span)}${after}"
        else
          s"${expectation}${after}, but found ${quoted(t.span)}"
      syntaxError(msg, t.span, innermost, hintOf(before, t, expectation))
  end failAt

  /** The offset of the last token read, or -1 */
  protected def lastTokenOffset: Int

  /** The tokens at which reading can go on after an error in a statement before them */
  protected def statementStarts: IndexedSeq[TokenData[Token]]

  /** Read on from `t`, forgetting the statement that failed */
  protected def resumeAt(t: TokenData[Token]): Unit

  // Found once, after the first error
  private lazy val safePoints: IndexedSeq[TokenData[Token]] = statementStarts

  /**
    * Read statements with `readNext` until it returns false. After an error, go on at the next safe
    * point behind the text read so far
    *
    * @param maxErrors
    *   stop after this many errors
    * @return
    *   the errors in the order of the text
    */
  protected def readStatements(maxErrors: Int)(readNext: => Boolean): List[Throwable] =
    val errors    = List.newBuilder[Throwable]
    var numErrors = 0
    var continues = true
    while continues do
      continues =
        try
          try
            readNext
          catch
            case StackOverflow() =>
              // The thread's stack can run out before maxNesting
              failTooDeep(
                "Max expression depth limit exceeded: the expression is nested too deeply to parse"
              )
        catch
          case NonFatal(e) =>
            errors += e
            numErrors += 1
            // Never go on at the same place, or a statement that fails at its first token would be
            // read forever
            val from = lastTokenOffset.max(resumedAt)
            safePoints.find(_.offset > from).filter(_ => numErrors < maxErrors) match
              case Some(t) =>
                resumedAt = t.offset
                depth = 0
                nestingLevel = 0
                resumeAt(t)
                true
              case None =>
                false
    errors.result()
  end readStatements

end SyntaxErrorReporter

object SyntaxErrorReporter:
  /**
    * The deepest nesting of expressions, queries, statement blocks, and types: DuckDB's default
    * `max_expression_depth`
    */
  val maxNesting: Int = 1000
