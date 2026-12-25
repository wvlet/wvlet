package wvlet.lang.compiler.parser

import wvlet.lang.api.StatusCode
import wvlet.lang.api.Span
import wvlet.lang.api.SyntaxError
import wvlet.lang.api.UrlRedaction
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

  private def isClosing(bracket: Char): Boolean = bracket == ')' || bracket == ']' || bracket == '}'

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
    val line  = UrlRedaction.redact(text.linesIterator.nextOption().getOrElse(""))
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

  private def isClosedLater(b: OpenBracket): Boolean =
    !openBrackets(tokensBefore(Int.MaxValue)).exists(_.at.offset == b.at.offset)

  private def unclosed(b: OpenBracket, last: TokenData[Token])(using SourceCode): Nothing =
    syntaxError(
      s"Missing '${b.closing}' to close ${b.name}",
      b.at.span,
      "opened here",
      s"add '${b.closing}' after ${quoted(last.span, quote = false)}"
    )

  private def failAt(t: TokenData[Token], expectation: String)(using SourceCode): Nothing =
    val before = tokensBefore(t.offset)
    val open   = openBrackets(before)
    val after  = before.lastOption.map(p => s" after ${quoted(p.span)}").getOrElse("")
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
      syntaxError(msg, placeOf(t), innermost)
    else
      bracketOf(t.token)
        .filter(b => isClosing(b) && open.isEmpty)
        .foreach(b => syntaxError(s"'${b}' closes nothing: no bracket is open here", t.span))
      val msg =
        if expectation.isEmpty then
          s"Unexpected ${quoted(t.span)}${after}"
        else
          s"${expectation}${after}, but found ${quoted(t.span)}"
      syntaxError(msg, t.span, innermost)
  end failAt

  /** Whether reading can go on at `t` after an error in a statement before it */
  protected def startsStatement(t: TokenData[Token]): Boolean

  /** Read on from `t`, forgetting the statement that failed */
  protected def resumeAt(t: TokenData[Token]): Unit

  /** The tokens to look for the start of a statement in */
  protected def tokensToResumeAt: IndexedSeq[TokenData[Token]] = tokensBefore(Int.MaxValue)

  // Where a statement may start. Found once, after the first error
  private lazy val safePoints: IndexedSeq[TokenData[Token]] = tokensToResumeAt.filter(
    startsStatement
  )

  /**
    * Read statements with `readNext` until it returns false. After an error, go on at the next safe
    * point behind the text read so far
    *
    * @param maxErrors
    *   stop after this many errors
    * @param lastOffset
    *   the offset of the last token read
    * @return
    *   the errors in the order of the text
    */
  protected def readStatements(maxErrors: Int, lastOffset: => Int)(
      readNext: => Boolean
  ): List[Throwable] =
    val errors    = List.newBuilder[Throwable]
    var numErrors = 0
    var resumed   = -1
    var continues = true
    while continues do
      continues =
        try
          readNext
        catch
          case NonFatal(e) =>
            errors += e
            numErrors += 1
            // Never go on at the same place, or a statement that fails at its first token would be
            // read forever
            val from = lastOffset.max(resumed)
            safePoints.find(_.offset > from).filter(_ => numErrors < maxErrors) match
              case Some(t) =>
                resumed = t.offset
                depth = 0
                resumeAt(t)
                true
              case None =>
                false
    errors.result()
  end readStatements

end SyntaxErrorReporter
