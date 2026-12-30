package wvlet.lang.compiler.parser

import wvlet.lang.api.LinePosition
import wvlet.lang.api.SourceLocation
import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.api.SyntaxError
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.ContextUtil.*
import wvlet.lang.compiler.parser.Scanner.Indented
import wvlet.lang.compiler.parser.Scanner.Region
import wvlet.uni.log.LogSupport

import scala.annotation.switch
import scala.annotation.tailrec

case class TokenData[Token](token: Token, str: String, offset: Int, length: Int):
  override def toString: String = f"[${offset}%3d:${length}%2d] ${token}%10s: ${str}"

  def sourceLocation(using unit: CompilationUnit): SourceLocation = unit.sourceLocationAt(
    nodeLocation(using unit.sourceFile)
  )

  def span: Span = Span(offset, offset + length, 0)

  def nodeLocation(using src: SourceFile): LinePosition =
    val line = src.offsetToLine(offset)
    val col  = src.offsetToColumn(offset)
    LinePosition(line + 1, col)

end TokenData

class ScanState[Token](var token: Token, startFrom: Int = 0):
  override def toString: String = s"'${str}' <${token}> (${lastOffset}-${offset})"

  // The string value of the token
  var str: String = ""

  // The 1-character ahead offset of the last read character
  var offset: Int = startFrom
  // The offset of the character immediately before the current token
  var lastOffset: Int = startFrom
  // the offset of the newline immediately before the current token, or -1 if the current token is not the first one after a newline
  var lineOffset: Int = -1

  def copyFrom(s: ScanState[Token]): Unit =
    token = s.token
    str = s.str
    offset = s.offset
    lastOffset = s.lastOffset
    lineOffset = s.lineOffset

  def toTokenData(lastCharOffset: Int): TokenData[Token] = TokenData(
    token,
    str,
    offset,
    lastCharOffset - offset
  )

  def isAfterLineEnd: Boolean = lineOffset >= 0
end ScanState

/**
  * @param reportErrorToken
  *   Return an ERROR token for text that is not a valid token, and go on after it, instead of
  *   throwing. For text being typed, as in the REPL and editors
  */
case class ScannerConfig(
    startFrom: Int = 0,
    skipComments: Boolean = false,
    skipWhiteSpace: Boolean = true,
    reportErrorToken: Boolean = false,
    debugScanner: Boolean = false
)

/**
  * A common scanner implementation for reading tokens from the source file
  * @param sourceFile
  * @param config
  * @param tokenTypeInfo
  * @tparam Token
  */
abstract class ScannerBase[Token](sourceFile: SourceFile, config: ScannerConfig)(using
    tokenTypeInfo: TokenTypeInfo[Token]
) extends LogSupport:
  import Tokens.*

  protected val buf: IArray[Char]         = sourceFile.getContent
  protected var current: ScanState[Token] = ScanState(tokenTypeInfo.empty, config.startFrom)

  // Preserve token history
  protected var prev: ScanState[Token] = ScanState(
    tokenTypeInfo.empty,
    startFrom = config.startFrom
  )

  protected var next: ScanState[Token] = ScanState(
    tokenTypeInfo.empty,
    startFrom = config.startFrom
  )

  // Is the current token the first one after a newline?

  protected val tokenBuffer           = TokenBuffer()
  protected var currentRegion: Region = Indented(0, null)
  // The region that the last fetched token was read in, for scanning it again
  protected var tokenRegion: Region = currentRegion

  /** Whether the last token is in `${...}` of an interpolated string or name */
  def isInterpolating: Boolean =
    tokenRegion match
      case _: Scanner.InBraces | _: Scanner.BeforeHole =>
        true
      case _ =>
        false

  // The token in `next`, or null when there is none
  private var nextData: TokenData[Token]              = null
  protected var commentBuffer: List[TokenData[Token]] = Nil

  // The last read character
  protected var ch: Char = scala.compiletime.uninitialized
  // The offset +1 of the last read character
  protected var charOffset: Int = config.startFrom
  // The offset before the last read character
  protected var lastCharOffset: Int = config.startFrom
  // The start offset of the current line
  protected var lineStartOffset: Int = config.startFrom

  inline protected def offset: Int = current.offset
  inline private def length: Int   = buf.length

  // Initialization for populating the first character
  nextChar()

  /**
    * Push the current token into the comment list
    */
  private def pushComment(): Unit =
    val commentToken = current.toTokenData(lastCharOffset)
    commentBuffer = commentToken :: commentBuffer
    if config.skipComments then
      if config.debugScanner then
        debug(sourceFile.hideSecrets(s"skipped comment: ${commentToken}"))
      isCommentSkipped = true

  private var isCommentSkipped = false

  /** Fetch the next token after any comments to skip, in a loop, as a text may have thousands */
  protected def fetchTokenAfterComments(): Unit =
    isCommentSkipped = false
    fetchToken()
    while isCommentSkipped do
      isCommentSkipped = false
      fetchToken()

  /**
    * Get the list of comment tokens pushed before the current token
    * @return
    */
  def getCommentTokens(): List[TokenData[Token]] = commentBuffer

  def resetNextToken(): Unit =
    next.token = tokenTypeInfo.empty
    nextData = null

  /**
    * Consume and return the next token
    */
  def nextToken(): TokenData[Token] =
    val ahead = nextData
    readToken()
    val t =
      if ahead != null then
        ahead
      else
        current.toTokenData(lastCharOffset)
    if config.debugScanner then
      debug(sourceFile.hideSecrets(s"${currentRegion} ${t}"))
    t

  private def readToken(): Unit =
    try
      getNextToken(current.token)
    catch
      case e: WvletLangException if config.reportErrorToken =>
        current.token = tokenTypeInfo.errorToken
        current.str = ""
        tokenBuffer.clear()
        currentRegion = Indented(0, null)

  /**
    * Return the current token
    * @return
    */
  def currentToken: TokenData[Token] = current.toTokenData(lastCharOffset)

  /**
    * Peek the next token without consuming it
    * @return
    */
  def lookAhead(): TokenData[Token] =
    if nextData == null then
      // prev <- current, current <- newToken
      peekAhead()
      // current, next
      shiftTokenHistory()
      nextData = next.toTokenData(lastCharOffset)
    nextData

  protected def nextChar(): Unit =
    val index = charOffset
    lastCharOffset = index
    charOffset = index + 1
    if index >= length then
      // Set SU to represent the end of the file
      ch = SU
    else
      val c = buf(index)
      ch = c
      if c < ' ' then
        fetchLineEnd()

  /** Whether the scan passed the end of input; a SU character can also appear in quoted text */
  protected def isAtEnd: Boolean = charOffset > length

  /**
    * Fetch the next raw character including CR and LF
    */
  protected def nextRawChar(): Unit =
    val index = charOffset
    lastCharOffset = index
    charOffset = index + 1
    if index >= length then
      ch = SU
    else
      ch = buf(index)

  private def fetchLineEnd(): Unit =
    // Found a new line. Update the line start offset
    if ch == LF || ch == FF then
      lineStartOffset = charOffset

  /**
    * Look ahead the character at the given offset
    * @param offset
    *   0 for the next character (default)
    * @return
    */
  protected def lookAheadChar(offset: Int = 0): Char =
    val index = charOffset + offset
    if index >= length then
      SU
    else
      buf(index)

  protected def checkNoTrailingNumberSeparator(): Unit =
    if tokenBuffer.nonEmpty && isNumberSeparator(tokenBuffer.last) then
      fail("A number can't end with '_'", lastCharOffset - 1)

  /**
    * Report text that is not a valid token. At least one character must have been read since the
    * token's start, or be at the end, so that a scan that goes on after an ERROR token ends
    */
  protected def fail(msg: String, offset: Int): Nothing =
    throw StatusCode.SYNTAX_ERROR.newException(msg, sourceFile.sourceLocationAt(offset))

  protected def failUnclosed(what: String, start: Int): Nothing =
    throw StatusCode.newException(
      SyntaxError(s"Unclosed ${what}", sourceFile.sourceLocationAt(start), label = "opened here")
    )

  /** A comment being typed still is a comment */
  private def failUnclosedComment(what: String, start: Int): Unit =
    if !config.reportErrorToken then
      failUnclosed(what, start)

  /**
    * Read a character that starts no other token: a symbol, or a single letter outside of ASCII,
    * which is a name
    */
  protected def getSymbol(): Unit =
    val start = charOffset - 1
    val c     = ch
    putChar(c)
    nextChar()
    if !tokenTypeInfo.keywordsAndSymbols.contains(tokenBuffer.chars, 0, 1) then
      if !Character.isLetter(c) then
        val codePoint =
          if Character.isSurrogatePair(c, ch) then
            val pair = Character.toCodePoint(c, ch)
            nextChar()
            pair
          else
            c.toInt
        failUnexpectedCharacter(codePoint, start)
      else if isNameChar(ch) || start > 0 && isNameChar(buf(start - 1)) then
        fail(s"A name with '${c}' must be in backquotes", start)
    finishNamedToken()

  private def isNameChar(c: Char): Boolean = c == '_' || c == '$' || Character.isLetterOrDigit(c)

  private def failUnexpectedCharacter(codePoint: Int, start: Int): Nothing =
    val hex  = codePoint.toHexString.toUpperCase
    val code = s"U+${"0" * (4 - hex.length)}${hex}"
    // Spaces, controls, and invisible characters can only be told by their code
    val isVisible =
      Character.getType(codePoint) match
        case Character.CONTROL | Character.FORMAT | Character.SPACE_SEPARATOR | Character
              .LINE_SEPARATOR | Character.PARAGRAPH_SEPARATOR | Character.SURROGATE | Character
              .UNASSIGNED | Character.PRIVATE_USE | Character.NON_SPACING_MARK =>
          false
        case _ =>
          true
    val name =
      if isVisible then
        s"'${String(Character.toChars(codePoint))}' (${code})"
      else
        code
    fail(s"Unexpected character ${name}", start)

  /** Read the end of the input, or fail at a SU character within it */
  protected def getEndOfFile(eof: Token): Unit =
    if !isAtEnd then
      val start = charOffset - 1
      nextChar()
      failUnexpectedCharacter(SU, start)
    current.token = eof
    current.str = ""

  protected def shiftTokenHistory(): Unit =
    next.copyFrom(current)
    current.copyFrom(prev)

  protected def putChar(ch: Char): Unit = tokenBuffer.append(ch)

  /**
    * Read the next token and update the current token data. If the next token is already read,
    * update the current token data with the next token.
    * @param lastToken
    */
  protected def getNextToken(lastToken: Token): Unit

  protected def fetchToken(): Unit

  protected def initOffset(): Unit =
    current.offset = charOffset - 1
    current.lineOffset =
      if current.lastOffset < lineStartOffset then
        lineStartOffset
      else
        -1
    if config.debugScanner then
      trace(
        sourceFile.hideSecrets(
          s"fetchToken[${current}]: '${String.valueOf(
              ch
            )}' charOffset:${charOffset} lastCharOffset:${lastCharOffset}, lineStartOffset:${lineStartOffset}"
        )
      )

  protected def peekAhead(): Unit =
    prev.copyFrom(current)
    readToken()

  /**
    * Set the token string and clear the buffer
    */
  protected def flushTokenString(): String =
    val str = tokenBuffer.toString
    current.str = str
    tokenBuffer.clear()
    str

  /** Read the characters in the buffer as a keyword, a symbol, or a name */
  protected def finishNamedToken(): Unit =
    val other =
      if Character.isLetter(tokenBuffer.chars(0)) then
        tokenTypeInfo.identifier
      else
        tokenTypeInfo.unknownSymbol
    setNamedToken(tokenBuffer.chars, 0, tokenBuffer.length, other)
    tokenBuffer.clear()

  private def setNamedToken(chars: Array[Char], start: Int, length: Int, other: Token): Unit =
    val table = tokenTypeInfo.keywordsAndSymbols
    val index = table.indexOf(chars, start, length)
    if index >= 0 then
      current.token = table.tokenAt(index)
      current.str = table.textAt(index)
    else
      val mixedCase =
        if tokenTypeInfo.ignoresKeywordCase then
          table.indexOfMixedCase(chars, start, length)
        else
          -1
      current.token =
        if mixedCase >= 0 then
          table.tokenAt(mixedCase)
        else
          other
      // A keyword that is also a name keeps its case
      current.str = String(chars, start, length)

  protected def getWhiteSpaces(): Unit =
    def getWSRest(): Unit =
      if isWhiteSpaceChar(ch) then
        putChar(ch)
        nextChar()
        getWSRest()
      else
        current.token = tokenTypeInfo.whiteSpace
        flushTokenString()

    if config.skipWhiteSpace then
      // Skip white space characters without pushing them into the buffer
      while isWhiteSpaceChar(ch) || ch == LF || ch == FF do
        nextChar()
      fetchToken()
    else
      putChar(ch)
      nextChar()
      getWSRest()

  protected def getIdentifier(): Unit =
    val start = charOffset - 1
    var end   = charOffset
    while end < length && isIdentifierPart(buf(end)) do
      end += 1
    charOffset = end
    nextChar()
    setNamedToken(buf.unsafeArray, start, end - start, tokenTypeInfo.identifier)

  protected def getOperator(): Unit =
    putChar(ch)
    nextChar()
    getOperatorRest()

  protected def scanHyphen(): Unit =
    // first hyphen
    putChar(ch)
    nextChar()
    // second hyphen
    if ch == '-' then
      putChar(ch)
      nextChar()
      // third hyphen
      if ch == '-' then
        putChar(ch)
        nextRawChar()
        // triple hyphen -> Doc comment
        getDocComment()
      else
        getLineComment()
    else
      getOperatorRest()

  protected def scanDot(): Unit =
    val next = lookAheadChar()
    if '0' <= next && next <= '9' then
      // .01, .1, .123, etc.
      getNumber()
    else
      nextChar()
      putChar('.')
      getOperatorRest()

  protected def scanSlash(): Unit =
    putChar(ch)
    nextChar()
    ch match
      case '/' =>
        putChar(ch)
        nextChar()
        getOperatorRest()
      case '*' =>
        putChar(ch)
        nextChar()
        getBlockComment()
      case _ =>
        getOperatorRest()

  private def isIdentifierPart(c: Char): Boolean =
    (c: @switch) match
      case 'A' | 'B' | 'C' | 'D' | 'E' | 'F' | 'G' | 'H' | 'I' | 'J' | 'K' | 'L' | 'M' | 'N' | 'O' |
          'P' | 'Q' | 'R' | 'S' | 'T' | 'U' | 'V' | 'W' | 'X' | 'Y' | 'Z' | '$' | 'a' | 'b' | 'c' |
          'd' | 'e' | 'f' | 'g' | 'h' | 'i' | 'j' | 'k' | 'l' | 'm' | 'n' | 'o' | 'p' | 'q' | 'r' |
          's' | 't' | 'u' | 'v' | 'w' | 'x' | 'y' | 'z' | '0' | '1' | '2' | '3' | '4' | '5' | '6' |
          '7' | '8' | '9' | '_' =>
        true
      case _ =>
        false

  @tailrec
  final protected def getOperatorRest(): Unit =
    (ch: @switch) match
      case '>' =>
        // Special handling for '>>' to emit two GT tokens instead of one identifier
        if tokenBuffer.last == '>' then
          // We already have a '>' in the buffer, don't consume the next '>'
          // This will finish the current '>' token and let the next scan pick up the second '>'
          finishNamedToken()
        else
          putChar(ch)
          nextChar()
          getOperatorRest()
      case '~' | '!' | '@' | '#' | '$' | '%' | '^' | '+' | '-' | '<' | '?' | ':' | '=' | '&' | '|' |
          '\\' =>
        putChar(ch)
        nextChar()
        getOperatorRest()
      case SU =>
        finishNamedToken()
      case _ =>
        finishNamedToken()

  protected def getNumber(): Unit =
    while isNumberSeparator(ch) || ('0' <= ch && ch <= '9') do
      putChar(ch)
      nextChar()
    checkNoTrailingNumberSeparator()
    var tokenType = tokenTypeInfo.integerLiteral

    if ch == '.' then
      val nextCh = lookAheadChar()
      if '0' <= nextCh && nextCh <= '9' then
        putChar(ch)
        nextChar()
        tokenType = getFraction()
      else
        tokenType = tokenTypeInfo.integerLiteral
    else
      (ch: @switch) match
        case 'e' | 'E' | 'f' | 'F' | 'd' | 'D' =>
          tokenType = getFraction()
        case 'l' | 'L' =>
          nextChar()
          tokenType = tokenTypeInfo.longLiteral
        case _ =>

    checkNoTrailingNumberSeparator()

    flushTokenString()
    current.token = tokenType
  end getNumber

  protected def getFraction(): Token =
    var tokenType = tokenTypeInfo.decimalLiteral
    trace(s"getFraction ch[${offset}]: '${ch}'")
    while '0' <= ch && ch <= '9' || isNumberSeparator(ch) do
      putChar(ch)
      nextChar()
    checkNoTrailingNumberSeparator()
    if ch == 'e' || ch == 'E' then
      putChar(ch)
      nextChar()
      if ch == '+' || ch == '-' then
        putChar(ch)
        nextChar()
      while '0' <= ch && ch <= '9' || isNumberSeparator(ch) do
        putChar(ch)
        nextChar()
      checkNoTrailingNumberSeparator()
      tokenType = tokenTypeInfo.expLiteral
    if ch == 'd' || ch == 'D' then
      putChar(ch)
      nextChar()
      tokenType = tokenTypeInfo.doubleLiteral
    else if ch == 'f' || ch == 'F' then
      putChar(ch)
      nextChar()
      tokenType = tokenTypeInfo.floatLiteral
    // checkNoLetter()
    tokenType
  end getFraction

  protected def getLineComment(): Unit =
    @tailrec
    def readToLineEnd(): Unit =
      putChar(ch)
      nextChar()
      if (ch != CR) && (ch != LF) && (ch != SU) then
        readToLineEnd()

    if (ch != CR) && (ch != LF) && (ch != SU) then
      readToLineEnd()
    val commentLine = flushTokenString()
    current.token = tokenTypeInfo.commentToken
    current.str = commentLine
    pushComment()

  protected def getDocComment(): Unit =
    val start = offset
    @tailrec
    def readToTripleHyphen(): Unit =
      putChar(ch)
      nextRawChar()
      if ch == '-' then
        putChar(ch)
        nextRawChar()
        if ch == '-' then
          putChar(ch)
          nextRawChar()
          if ch == '-' then
            putChar(ch)
            nextRawChar()
          else
            readToTripleHyphen()
        else
          readToTripleHyphen()
      else if ch == SU && isAtEnd then
        failUnclosedComment("doc comment", start)
      else
        readToTripleHyphen()

    readToTripleHyphen()
    val commentDoc = flushTokenString()
    current.token = tokenTypeInfo.docCommentToken
    current.str = commentDoc
    pushComment()

  protected def getSingleQuoteString(): Unit =
    val start = offset
    nextChar()

    @scala.annotation.tailrec
    def readStringContent(): Unit =
      ch match
        case '\'' =>
          nextChar()
          ch match
            case '\'' => // An escaped single quote
              putChar('\'')
              nextChar()
              readStringContent()
            case _ => // End of the string
              current.token = tokenTypeInfo.singleQuoteString
              current.str = flushTokenString()
        case SU if isAtEnd =>
          failUnclosed("string literal", start)
        case _ =>
          putChar(ch)
          nextChar()
          readStringContent()

    readStringContent()

  protected def getDoubleQuoteString(resultingToken: Token): Unit =
    // Regular double quoted string
    // TODO Support unicode and escape characters
    nextChar()
    if ch == '\"' then
      nextChar()
      if ch == '\"' then
        nextRawChar()
        // Enter the triple-quote string
        getRawStringLiteral(resultingToken)
      else
        current.token = resultingToken
        current.str = ""
    else
      getStringLiteral()

  protected def getBackQuoteString(): Unit =
    // Regular backquote string
    val start = offset
    nextChar()
    while ch != '`' do
      if ch == SU && isAtEnd then
        failUnclosed("quoted name", start)
      putChar(ch)
      nextChar()
    nextChar()
    current.token = tokenTypeInfo.backQuotedIdentifier
    current.str = flushTokenString()

  protected def getStringLiteral(): Unit =
    while ch != '"' do
      if ch == SU && isAtEnd then
        failUnclosed("string literal", offset)
      putChar(ch)
      nextChar()
    nextChar()
    current.token = tokenTypeInfo.doubleQuoteString
    current.str = flushTokenString()

  private def getRawStringLiteral(resultingToken: Token): Unit =
    if ch == '\"' then
      nextRawChar()
      if isTripleQuote() then
        flushTokenString()
        current.token = tokenTypeInfo.tripleQuoteString
      else
        getRawStringLiteral(resultingToken)
    else if ch == SU && isAtEnd then
      failUnclosed("multi-line string literal", offset)
    else
      putChar(ch)
      nextRawChar()
      getRawStringLiteral(resultingToken)

  protected def isTripleQuote(): Boolean =
    if ch == '"' then
      nextRawChar()
      if ch == '"' then
        nextRawChar()
        while ch == '"' do
          putChar('"')
          nextChar()
        true
      else
        putChar('"')
        putChar('"')
        false
    else
      putChar('"')
      false

  /** Reads the rest of a comment after its opening `/` and `*` */
  protected def getBlockComment(): Unit =
    val start = offset
    @tailrec
    def readToCommentEnd(afterStar: Boolean): Unit =
      if ch == SU && isAtEnd then
        failUnclosedComment("comment", start)
      else
        val c = ch
        putChar(c)
        nextChar()
        if !(afterStar && c == '/') then
          readToCommentEnd(c == '*')

    readToCommentEnd(afterStar = false)
    current.token = tokenTypeInfo.commentToken
    current.str = flushTokenString()
    pushComment()

end ScannerBase

object Scanner:
  sealed trait Region:
    def outer: Region

  // Inside an interpolated string that opens at `start`. With `keepsDollarEscape`, only \${ is an
  // escape of a dollar, and \$ stays as it is
  case class InString(multiline: Boolean, keepsDollarEscape: Boolean, start: Int, outer: Region)
      extends Region

  // Inside an interpolated name that opens at `start`
  case class InBackquoteString(start: Int, outer: Region) extends Region
  case class InBraces(outer: Region)                      extends Region
  // Between a string part and the ${ of the hole after it
  case class BeforeHole(outer: Region) extends Region

  // Inside an indented region
  case class Indented(level: Int, outer: Region | Null) extends Region
