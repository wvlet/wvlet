package wvlet.lang.compiler.parser

import wvlet.lang.api.LinePosition
import wvlet.lang.api.SourceLocation
import wvlet.lang.api.Span
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.parser.Tokens.*

import scala.annotation.switch
import java.nio.charset.StandardCharsets
import wvlet.lang.api.StatusCode

class SqlScanner(sourceFile: SourceFile, config: ScannerConfig = ScannerConfig())
    extends ScannerBase[SqlToken](sourceFile, config):

  /** A scanner to look ahead with. An error ahead is reported when the parser reads that far */
  private def scannerFrom(start: Int): SqlScanner = SqlScanner(
    sourceFile,
    config.copy(startFrom = start, skipComments = true, reportErrorToken = true)
  )

  /**
    * Peek the next `n` tokens without consuming them, skipping comments. Call this after
    * `lookAhead()`, whose token is the first one returned
    */
  def peekTokens(n: Int): List[SqlToken] =
    val start = lookAhead().span.start
    val s     = scannerFrom(start)
    List.fill(n)(s.nextToken().token)

  /**
    * True if the next token is `(` and its parenthesized group has a comma at its top level, as in
    * `(a, b)` but not `(a + b)` or `(f(a, b))`. Call this after `lookAhead()`
    */
  def parenHasTopLevelComma(): Boolean =
    val start = lookAhead().span.start
    val s     = scannerFrom(start)
    if s.nextToken().token != SqlToken.L_PAREN then
      false
    else
      @annotation.tailrec
      def loop(depth: Int): Boolean =
        s.nextToken().token match
          case SqlToken.EOF | SqlToken.ERROR =>
            false
          case SqlToken.L_PAREN | SqlToken.L_BRACKET | SqlToken.L_BRACE =>
            loop(depth + 1)
          case SqlToken.R_PAREN | SqlToken.R_BRACKET | SqlToken.R_BRACE =>
            if depth == 0 then
              false
            else
              loop(depth - 1)
          case SqlToken.COMMA if depth == 0 =>
            true
          case _ =>
            loop(depth)
      loop(0)

  override protected def getNextToken(lastToken: SqlToken): Unit =
    if next.token eq SqlToken.EMPTY then
      current.lastOffset = lastCharOffset
      fetchTokenAfterComments()
    else
      current.copyFrom(next)
      resetNextToken()

  override protected def fetchToken(): Unit =
    initOffset()

    (ch: @switch) match
      case ' ' | '\t' | CR | LF | FF =>
        getWhiteSpaces()
      case 'E' | 'e' =>
        if lookAheadChar() == '\'' then
          nextChar()
          getEscapeString()
        else
          getIdentifier()
      case 'A' | 'B' | 'C' | 'D' | 'F' | 'G' | 'H' | 'I' | 'J' | 'K' | 'L' | 'M' | 'N' | 'O' | 'P' |
          'Q' | 'R' | 'S' | 'T' | 'U' | 'V' | 'W' | 'X' | 'Y' | 'Z' | '_' | 'a' | 'b' | 'c' | 'd' |
          'f' | 'g' | 'h' | 'i' | 'j' | 'k' | 'l' | 'm' | 'n' | 'o' | 'p' | 'q' | 'r' | 's' | 't' |
          'u' | 'v' | 'w' | 'x' | 'y' | 'z' =>
        getIdentifier()
      case '~' | '!' | '@' | '#' | '$' | '%' | '^' | '*' | '+' | '<' | '>' | ':' | '=' | '&' | '|' |
          '\\' =>
        getOperator()
      case '?' =>
        // A parameter, which no operator starts with: `?::int`
        putChar(ch)
        nextChar()
        finishNamedToken()
      case '-' =>
        scanHyphen()
      case '0' | '1' | '2' | '3' | '4' | '5' | '6' | '7' | '8' | '9' =>
        getNumber()
      case '.' =>
        scanDot()
      case '\'' =>
        getSingleQuoteString()
      case '\"' =>
        getQuotedName('"', SqlToken.DOUBLE_QUOTE_STRING)
      case '`' =>
        getQuotedName('`', SqlToken.BACK_QUOTED_IDENTIFIER)
      case '/' =>
        scanSlash()
      case SU =>
        getEndOfFile(SqlToken.EOF)
      case _ =>
        getSymbol()
    end match

  end fetchToken

  /** No operator of SQL has a sign or the start of a parameter after its first character */
  override protected def signEndsOperator: Boolean = true

  /** SQL has no doc comments: `---` starts a line comment */
  override protected def getDocComment(): Unit = getLineComment()

  /**
    * A name in quotes, where a doubled quote stands for one: `"my""col"` is `my"col`
    */
  private def getQuotedName(quote: Char, token: SqlToken): Unit =
    val start = offset
    nextChar()
    var done = false
    while !done do
      if ch == quote then
        nextChar()
        if ch == quote then
          putChar(quote)
          nextChar()
        else
          done = true
      else if ch == SU && isAtEnd then
        failUnclosed("quoted name", start)
      else
        putChar(ch)
        nextChar()
    current.token = token
    current.str = flushTokenString()

  /**
    * An escape string `E'...'` as DuckDB and PostgreSQL read it: backslash escapes `\n`, `\t`,
    * `\b`, `\f`, `\r`, octal (`\101`) and hex (`\x41`) bytes, and any other escaped character as
    * itself. The bytes must be UTF-8 without a NUL
    */
  private def getEscapeString(): Unit =
    val bytes              = scala.collection.mutable.ArrayBuffer.empty[Byte]
    val chars              = StringBuilder()
    def flushChars(): Unit =
      bytes ++= chars.toString.getBytes(StandardCharsets.UTF_8)
      chars.clear()
    def addByte(b: Int): Unit =
      flushChars()
      bytes += b.toByte
    def addChar(c: Char): Unit                                      = chars += c
    def digits(isDigit: Char => Boolean, max: Int, radix: Int): Int =
      var n     = 0
      var value = 0
      while n < max && isDigit(ch) do
        value = value * radix + Character.digit(ch, radix)
        nextChar()
        n += 1
      if n == 0 then
        -1
      else
        value

    nextChar()
    var done = false
    while !done do
      ch match
        case '\'' =>
          nextChar()
          if ch == '\'' then
            addChar('\'')
            nextChar()
          else
            done = true
        case '\\' =>
          nextChar()
          ch match
            case SU if isAtEnd =>
              failUnclosed("string literal", offset)
            case 'b' =>
              addByte(8)
              nextChar()
            case 'f' =>
              addByte(12)
              nextChar()
            case 'n' =>
              addByte(10)
              nextChar()
            case 'r' =>
              addByte(13)
              nextChar()
            case 't' =>
              addByte(9)
              nextChar()
            case 'x' =>
              nextChar()
              val v = digits(
                c =>
                  (c >= '0' && c <= '9') ||
                    (c >= 'a' && c <= 'f') ||
                    (c >= 'A' && c <= 'F'),
                2,
                16
              )
              if v < 0 then
                addChar('x')
              else
                addByte(v)
            case c if c >= '0' && c <= '7' =>
              addByte(digits(c => c >= '0' && c <= '7', 3, 8))
            case c =>
              addChar(c)
              nextChar()
          end match
        case SU if isAtEnd =>
          failUnclosed("string literal", offset)
        case c =>
          addChar(c)
          nextChar()
    end while
    flushChars()
    if bytes.contains(0.toByte) then
      fail("Null character not permitted in escape string literal", offset)
    val text = String(bytes.toArray, StandardCharsets.UTF_8)
    if !java.util.Arrays.equals(text.getBytes(StandardCharsets.UTF_8), bytes.toArray) then
      fail("Invalid UTF-8 in escape string literal", offset)
    current.token = SqlToken.SINGLE_QUOTE_STRING
    current.str = text

  end getEscapeString

end SqlScanner
