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
package wvlet.lang.compiler.lsp

import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.parser.ScannerConfig
import wvlet.lang.compiler.parser.TokenData
import wvlet.lang.compiler.parser.TokenType
import wvlet.lang.compiler.parser.WvletScanner
import wvlet.lang.compiler.parser.WvletToken

/**
  * The receiver of a member access being typed, e.g. `name.upper` in `from t select name.upper.`
  *
  * @param expr
  *   the text of the receiver expression
  * @param input
  *   the text of the query that the receiver reads, without the operator being typed. Empty when
  *   there is no input, as in `select 1.`
  * @param operator
  *   the query operator the receiver is in (e.g. `select`, `agg`, `where`)
  */
private[lsp] case class MemberReceiver(expr: String, input: String, operator: WvletToken):
  /** True in a `select`, `add`, or `agg`, whose expressions can aggregate a column */
  def canAggregate: Boolean =
    operator == WvletToken.SELECT || operator == WvletToken.ADD || operator == WvletToken.AGG

  /** True for a single name such as `price`, rather than a literal or a computed value */
  def isName: Boolean =
    val name = expr.trim
    name.matches("[A-Za-z_][A-Za-z0-9_]*") && !Set("true", "false", "null").contains(name)

  /**
    * A query that computes this receiver as its only output column. It leaves out the text after
    * the cursor and the rest of the operator, which are usually incomplete while being typed
    */
  def probeQuery(columnName: String): String = s"${queryWith(s"(${expr}\n) as ${columnName}")}\n"

  /** The same access in a query that has nothing after it, up to the receiver */
  def queryWith(item: String): String =
    val op =
      if operator == WvletToken.AGG then
        "agg"
      else
        "select"
    s"${input}\n${op} ${item}"

  /** The receiver of the last member access of this receiver: `x.sum` gives `x` */
  def parent: Option[MemberReceiver] = MemberReceiver.splitLastMember(expr).map(p => copy(expr = p))

end MemberReceiver

/**
  * Finds the receiver of a member access from the tokens before the dot. It does not parse, as the
  * text around the cursor is usually not a valid query
  */
private[lsp] object MemberReceiver:
  import WvletToken.*

  private type Token = TokenData[WvletToken]

  // `count(`, `concat(`, ... are keywords that also name functions, so any word can be a callee
  private def isWord(t: Token): Boolean = t.token.isIdentifier || t.token.isKeyword

  private def isOpener(t: WvletToken): Boolean = t == L_PAREN || t == L_BRACKET || t == L_BRACE

  private def isCloser(t: WvletToken): Boolean = t == R_PAREN || t == R_BRACKET || t == R_BRACE

  /** Operators whose expressions read the rows of the query before them */
  private val expressionOperators: Set[WvletToken] = Set(
    SELECT,
    AGG,
    ADD,
    WHERE,
    GROUP,
    ORDER,
    HAVING,
    PIVOT
  )

  /** Tokens that start a top-level statement */
  private val statementHeads: Set[WvletToken] = Set(FROM, MODEL, TYPE, DEF, VAL, FOR, SELECT)

  private def scan(text: String): IndexedSeq[Token] =
    val scanner = WvletScanner(SourceFile.fromWvletString(text), ScannerConfig(skipComments = true))
    val tokens  = IndexedSeq.newBuilder[Token]
    var t       = scanner.nextToken()
    while t.token != EOF && t.token != ERROR do
      tokens += t
      t = scanner.nextToken()
    tokens.result()

  /** The index of the bracket that the closing bracket at `i` closes, or -1 */
  private def openerOf(tokens: IndexedSeq[Token], i: Int): Int =
    var depth = 0
    var k     = i
    while k >= 0 do
      if isCloser(tokens(k).token) then
        depth += 1
      else if isOpener(tokens(k).token) then
        depth -= 1
        if depth == 0 then
          return k
      k -= 1
    -1

  private def adjacent(a: Token, b: Token): Boolean = a.offset + a.length == b.offset

  /**
    * The index of the first token of the postfix expression that ends at `end` (a literal, a name,
    * a call, a parenthesized expression, or a chain or cast of them), or -1
    */
  private def receiverStart(tokens: IndexedSeq[Token], end: Int): Int =
    if end < 0 then
      -1
    else
      val t     = tokens(end)
      val start =
        if isCloser(t.token) then
          val open = openerOf(tokens, end)
          if open > 0 && t.token != R_BRACE then
            val prev = tokens(open - 1)
            // A call f(x) or a subscript x[1]: the brackets directly follow what they apply to
            if adjacent(prev, tokens(open)) && (isWord(prev) || isCloser(prev.token)) then
              receiverStart(tokens, open - 1)
            else
              open
          else
            open
        else if isWord(t) || t.token.tokenType == TokenType.Literal || t.token == UNDERSCORE then
          end
        else
          -1
      if start > 0 then
        tokens(start - 1).token match
          case DOT | DOUBLE_COLON =>
            receiverStart(tokens, start - 2)
          case _ =>
            start
      else
        start

  /**
    * The receiver of the member access whose dot is at `dotOffset`, or None when what precedes the
    * dot is not an expression inside a query operator
    */
  def at(content: String, dotOffset: Int): Option[MemberReceiver] =
    val text   = content.substring(0, dotOffset)
    val tokens = scan(text)
    val start  = receiverStart(tokens, tokens.size - 1)
    if start < 0 then
      None
    else
      val expr = text.substring(tokens(start).offset)
      // Walk back to the operator, then to the start of the query enclosing it
      var operator: Option[Token] = None
      var i                       = start - 1
      // Start of the query when it is inside brackets
      var bodyStart = -1
      while i >= 0 && bodyStart < 0 do
        val t = tokens(i)
        if isCloser(t.token) then
          i = openerOf(tokens, i)
        else if isOpener(t.token) then
          val startsQuery =
            t.token == L_BRACE ||
              (t.token == L_PAREN && (tokens(i + 1).token == FROM || tokens(i + 1).token == SELECT))
          if startsQuery then
            bodyStart = t.offset + t.length
          else
            // Call arguments or a window: the operator is further out
            operator = None
        else if operator.isEmpty then
          if expressionOperators.contains(t.token) then
            operator = Some(t)
          else if t.token == FROM || t.token == ON then
            return None
        if i < 0 then
          return None
        i -= 1
      operator.map { op =>
        val input =
          if bodyStart < 0 then
            text.substring(0, op.offset)
          else
            // Keep the statements before the one with the brackets, such as models it reads
            definitionsBefore(text, tokens, i) + text.substring(bodyStart, op.offset)
        MemberReceiver(expr, input, op.token)
      }
    end if

  end at

  /** The text before the top-level statement that contains the token at `end` */
  private def definitionsBefore(text: String, tokens: IndexedSeq[Token], end: Int): String =
    var depth = 0
    var i     = end
    // Outside every bracket opened before the cursor
    val unclosed =
      tokens
        .take(end + 1)
        .foldLeft(0) { (d, t) =>
          if isOpener(t.token) then
            d + 1
          else if isCloser(t.token) then
            d - 1
          else
            d
        }
    while i >= 0 do
      val t = tokens(i)
      if isCloser(t.token) then
        depth += 1
      else if isOpener(t.token) then
        depth -= 1
      else if depth == -unclosed && statementHeads.contains(t.token) then
        return text.substring(0, t.offset)
      i -= 1
    ""

  private def splitLastMember(expr: String): Option[String] =
    val tokens = scan(expr)
    val last   = tokens.size - 1
    val name   =
      if last >= 0 && tokens(last).token == R_PAREN then
        openerOf(tokens, last) - 1
      else
        last
    if name >= 2 && isWord(tokens(name)) && tokens(name - 1).token == DOT then
      Some(expr.substring(0, tokens(name - 1).offset))
    else
      None

end MemberReceiver
