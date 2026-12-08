package wvlet.lang.compiler.parser

import wvlet.lang.api.LinePosition
import wvlet.lang.api.SourceLocation
import wvlet.lang.api.Span
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.parser.Tokens.*

import scala.annotation.switch

class SqlScanner(sourceFile: SourceFile, config: ScannerConfig = ScannerConfig())
    extends ScannerBase[SqlToken](sourceFile, config):

  /**
    * Peek the next `n` tokens without consuming them, skipping comments. Call this after
    * `lookAhead()`, whose token is the first one returned
    */
  def peekTokens(n: Int): List[SqlToken] =
    val start = lookAhead().span.start
    val s     = SqlScanner(sourceFile, config.copy(startFrom = start, skipComments = true))
    List.fill(n)(s.nextToken().token)

  /**
    * True if the next token is `(` and its parenthesized group has a comma at its top level, as in
    * `(a, b)` but not `(a + b)` or `(f(a, b))`. Call this after `lookAhead()`
    */
  def parenHasTopLevelComma(): Boolean =
    val start = lookAhead().span.start
    val s     = SqlScanner(sourceFile, config.copy(startFrom = start, skipComments = true))
    if s.nextToken().token != SqlToken.L_PAREN then
      false
    else
      @annotation.tailrec
      def loop(depth: Int): Boolean =
        s.nextToken().token match
          case SqlToken.EOF =>
            false
          case SqlToken.L_PAREN | SqlToken.L_BRACKET =>
            loop(depth + 1)
          case SqlToken.R_PAREN | SqlToken.R_BRACKET =>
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
    if next.token == SqlToken.EMPTY then
      current.lastOffset = lastCharOffset
      fetchToken()
    else
      current.copyFrom(next)
      resetNextToken()

  override protected def fetchToken(): Unit =
    initOffset()

    (ch: @switch) match
      case ' ' | '\t' | CR | LF | FF =>
        getWhiteSpaces()
      case 'A' | 'B' | 'C' | 'D' | 'E' | 'F' | 'G' | 'H' | 'I' | 'J' | 'K' | 'L' | 'M' | 'N' | 'O' |
          'P' | 'Q' | 'R' | 'S' | 'T' | 'U' | 'V' | 'W' | 'X' | 'Y' | 'Z' | '_' | 'a' | 'b' | 'c' |
          'd' | 'e' | 'f' | 'g' | 'h' | 'i' | 'j' | 'k' | 'l' | 'm' | 'n' | 'o' | 'p' | 'q' | 'r' |
          's' | 't' | 'u' | 'v' | 'w' | 'x' | 'y' | 'z' =>
        getIdentifier()
      case '~' | '!' | '@' | '#' | '$' | '%' | '^' | '*' | '+' | '<' | '>' | '?' | ':' | '=' | '&' |
          '|' | '\\' =>
        getOperator()
      case '-' =>
        scanHyphen()
      case '0' =>
        scanZero()
      case '1' | '2' | '3' | '4' | '5' | '6' | '7' | '8' | '9' =>
        getNumber(base = 10)
      case '.' =>
        scanDot()
      case '\'' =>
        getSingleQuoteString()
      case '\"' =>
        getDoubleQuoteString(resultingToken = SqlToken.DOUBLE_QUOTED_IDENTIFIER)
      case '`' =>
        getBackQuoteString()
      case '/' =>
        scanSlash()
      case SU =>
        current.token = SqlToken.EOF
        current.str = ""
      case _ =>
        putChar(ch)
        nextChar()
        finishNamedToken()
    end match

  end fetchToken

end SqlScanner
