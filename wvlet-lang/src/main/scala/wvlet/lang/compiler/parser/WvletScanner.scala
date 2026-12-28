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
package wvlet.lang.compiler.parser

import wvlet.lang.api.LinePosition
import wvlet.lang.api.SourceLocation
import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.parser.Scanner.BeforeHole
import wvlet.lang.compiler.parser.Scanner.InBackquoteString
import wvlet.lang.compiler.parser.Scanner.InBraces
import wvlet.lang.compiler.parser.Scanner.InString
import wvlet.lang.compiler.parser.Scanner.Indented
import wvlet.lang.compiler.parser.Scanner.Region
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.ContextUtil.*
import wvlet.lang.model.plan.FlowShell
import wvlet.uni.log.LogSupport

import java.io.ObjectInputFilter.Status
import scala.annotation.switch
import scala.annotation.tailrec
import Tokens.*

/**
  * Scan *.wv files
  */
class WvletScanner(sourceFile: SourceFile, config: ScannerConfig = ScannerConfig())
    extends ScannerBase[WvletToken](sourceFile, config):
  import WvletToken.*

  def inStringInterpolation: Boolean =
    currentRegion match
      case _: InString =>
        true
      case _ =>
        false

  // The last result of peekAhead, the offset it starts from, and the region there
  private var peeked: Array[TokenData[WvletToken]] = Array.empty
  private var peekedFrom: Int                      = -1
  private var peekedRegion: Region                 = currentRegion

  /**
    * Peek ahead multiple tokens without consuming them. Returns an array of the next n tokens for
    * lookahead purposes. This creates a temporary scanner starting from the next token position.
    */
  def peekAhead(maxTokens: Int = 20): Array[TokenData[WvletToken]] =
    // Use next.offset if available (after lookAhead was called), otherwise use current.offset
    val startPos =
      if next.token ne WvletToken.EMPTY then
        next.offset
      else
        current.offset
    if peekedFrom != startPos || (peekedRegion ne tokenRegion) || peeked.length < maxTokens then
      peeked = scanAhead(startPos, maxTokens)
      peekedFrom = startPos
      peekedRegion = tokenRegion
    if peeked.length <= maxTokens then
      peeked
    else
      peeked.take(maxTokens)

  private def scanAhead(startPos: Int, maxTokens: Int): Array[TokenData[WvletToken]] =
    val tempScanner = WvletScanner(
      sourceFile,
      // An error ahead is reported when the parser reads that far
      config.copy(startFrom = startPos, skipComments = true, reportErrorToken = true)
    )
    tempScanner.currentRegion = tokenRegion
    val tokens = Array.newBuilder[TokenData[WvletToken]]
    var count  = 0
    while count < maxTokens && (tempScanner.current.token ne WvletToken.EOF) do
      tokens += tempScanner.nextToken()
      count += 1
    tokens.result()

  private def inMultiLineStringInterpolation: Boolean =
    currentRegion match
      case InBraces(s: InString) if s.multiline =>
        true
      case _ =>
        false

  override protected def getNextToken(lastToken: WvletToken): Unit =
    // If the next token is already set, use it, otherwise fetch the next token
    if next.token eq WvletToken.EMPTY then
      current.lastOffset = lastCharOffset
      tokenRegion = currentRegion
      currentRegion match
        case s: InString =>
          startStringPart(s.multiline)
        case _: InBackquoteString =>
          getBackquotePart()
        case _ =>
          fetchTokenAfterComments()
    else
      current.copyFrom(next)
      resetNextToken()

  /**
    * Fetch the next token and set it to the current ScannerState
    */
  override protected def fetchToken(): Unit =
    initOffset()

    (ch: @switch) match
      case ' ' | '\t' | CR | LF | FF =>
        getWhiteSpaces()
      case 'A' | 'B' | 'C' | 'D' | 'E' | 'F' | 'G' | 'H' | 'I' | 'J' | 'K' | 'L' | 'M' | 'N' | 'O' |
          'P' | 'Q' | 'R' | 'S' | 'T' | 'U' | 'V' | 'W' | 'X' | 'Y' | 'Z' | '$' | '_' | 'a' | 'b' |
          'c' | 'd' | 'e' | 'f' | 'g' | 'h' | 'i' | 'j' | 'k' | 'l' | 'm' | 'n' | 'o' | 'p' | 'q' |
          'r' | 's' | 't' | 'u' | 'v' | 'w' | 'x' | 'y' | 'z' =>
        getIdentifier()
        if (ch == '"' || ch == '`') && current.token == WvletToken.IDENTIFIER then
          if ch == '`' then
            current.token = WvletToken.BACKQUOTE_INTERPOLATION_PREFIX
          else if lookAheadChar() == '"' && lookAheadChar(1) == '"' then
            current.token = WvletToken.TRIPLE_QUOTE_INTERPOLATION_PREFIX
          else
            current.token = WvletToken.STRING_INTERPOLATION_PREFIX
      case '~' | '!' | '@' | '#' | '%' | '^' | '*' | '+' | '<' | '>' | '?' | ':' | '=' | '&' | '|' |
          '\\' =>
        getOperator()
      case '-' =>
        scanHyphen()
      case '0' | '1' | '2' | '3' | '4' | '5' | '6' | '7' | '8' | '9' =>
        getNumber()
      case '.' =>
        scanDot()
      case '{' =>
        putChar(ch)
        nextChar()
        currentRegion match
          case BeforeHole(outer) =>
            currentRegion = InBraces(outer)
          case _: InBraces =>
            // Braces inside ${...}, whose end must not be taken for the end of the hole
            currentRegion = InBraces(currentRegion)
          case _ =>
        finishNamedToken()
      case '}' =>
        putChar(ch)
        if inMultiLineStringInterpolation then
          nextRawChar()
        else
          nextChar()
        currentRegion match
          case InBraces(outer) =>
            currentRegion = outer
          case _ =>
        finishNamedToken()
      case '\'' =>
        getSingleQuoteString()
      case '\"' =>
        getDoubleQuoteString()
      case '`' =>
        getBackQuoteString()
      case '/' =>
        scanSlash()
      case SU =>
        getEndOfFile(WvletToken.EOF)
      case _ =>
        getSymbol()

    end match

  end fetchToken

  private def getDoubleQuoteString(): Unit =
    // A shell command writes \$ itself
    val isShell = current.str == FlowShell.Prefix
    if current.token == WvletToken.STRING_INTERPOLATION_PREFIX then
      nextRawChar()
      if ch == '"' then
        nextChar()
        // Empty string interpolation
        current.token = WvletToken.DOUBLE_QUOTE_STRING
        current.str = flushTokenString()
      else
        // Single-line string interpolation
        currentRegion = InString(false, isShell, current.offset, currentRegion)
        startStringPart(multiline = false)
    else if current.token == WvletToken.TRIPLE_QUOTE_INTERPOLATION_PREFIX then
      currentRegion = InString(true, true, current.offset, currentRegion)
      // Skip the three opening quotes
      nextRawChar()
      nextRawChar()
      nextRawChar()
      startStringPart(multiline = true)
    else
      super.getDoubleQuoteString(WvletToken.DOUBLE_QUOTE_STRING)
  end getDoubleQuoteString

  private def startStringPart(multiline: Boolean): Unit =
    current.offset = charOffset - 1
    tokenRegion = currentRegion
    getStringPart(multiline)

  private def keepsDollarEscape: Boolean =
    currentRegion match
      case s: InString =>
        s.keepsDollarEscape
      case _ =>
        false

  @tailrec
  private def getStringPart(multiline: Boolean): Unit =
    (ch: @switch) match
      case '"' => // end of string
        if multiline then
          nextRawChar()
          if isTripleQuote() then
            flushTokenString()
            current.token = WvletToken.STRING_PART
            // Exit the string interpolation scope
            currentRegion = currentRegion.outer
          else
            getStringPart(multiline)
        else
          // Last part of the interpolated string
          nextChar()
          flushTokenString()
          current.token = STRING_PART
          currentRegion = currentRegion.outer
      case '\\' =>
        // escape character
        lookAheadChar() match
          case '$' if lookAheadChar(1) == '{' || !keepsDollarEscape =>
            nextRawChar() // skip '\'
            putChar(ch)
            nextRawChar()
          case '"' if !multiline =>
            nextRawChar() // skip '\'
            putChar(ch)
            nextRawChar()
          case _ =>
            putChar(ch)
            nextRawChar()
        getStringPart(multiline)
      case '$' =>
        lookAheadChar() match
          case '{' =>
            // Enter the in-string expression state
            flushTokenString()
            current.token = WvletToken.STRING_PART
            currentRegion = BeforeHole(currentRegion)
          case _ =>
            putChar(ch)
            nextChar()
            getStringPart(multiline)
      case SU if !isAtEnd =>
        putChar(ch)
        nextRawChar()
        getStringPart(multiline)
      case SU =>
        val start =
          currentRegion match
            case s: InString =>
              s.start
            case _ =>
              offset
        failUnclosed("string", start)
      case _ =>
        putChar(ch)
        nextRawChar()
        getStringPart(multiline)

  /**
    * Skip the comment and return true if the comment is skipped
    */
  private def skipComment(): Boolean =
    @tailrec
    def skipLine(): Unit =
      nextChar()
      if (ch != CR) && (ch != LF) && (ch != SU) then
        skipLine()

    // Skip `-- line comment`
    if ch == '-' then
      skipLine()
      true
    else
      false

  override protected def getBackQuoteString(): Unit =
    if current.token == BACKQUOTE_INTERPOLATION_PREFIX then
      currentRegion = InBackquoteString(offset, currentRegion)
      nextRawChar()
      if ch == '`' then
        nextChar()
        // Empty string interpolation
        current.token = WvletToken.BACKQUOTED_IDENTIFIER
        current.str = flushTokenString()
      else
        // Single-line string interpolation
        getBackquotePart()
    else
      // Regular backquote string
      super.getBackQuoteString()

  @tailrec
  private def getBackquotePart(): Unit =
    (ch: @switch) match
      case '`' => // end of string
        // Last part of the interpolated string
        nextChar()
        // Proceed a cursor
        current.offset += 1
        flushTokenString()
        current.token = STRING_PART
        currentRegion = currentRegion.outer
      case '\\' =>
        // escape character
        lookAheadChar() match
          case '$' | '`' =>
            nextRawChar() // skip '\'
            putChar(ch)
            nextRawChar()
          case _ =>
            putChar(ch)
            nextRawChar()
        getBackquotePart()
      case '$' =>
        lookAheadChar() match
          case '{' =>
            // Enter the in-string expression state
            flushTokenString()
            current.token = WvletToken.STRING_PART
            currentRegion = BeforeHole(currentRegion)
          case _ =>
            putChar(ch)
            nextChar()
            getBackquotePart()
      case SU if isAtEnd =>
        val start =
          currentRegion match
            case b: InBackquoteString =>
              b.start
            case _ =>
              offset
        failUnclosed("quoted name", start)
      case _ =>
        putChar(ch)
        nextRawChar()
        getBackquotePart()

end WvletScanner
