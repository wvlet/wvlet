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
  * @param inWindow
  *   true inside `over (...)`, which orders or partitions rows
  * @param isDefinition
  *   true in the body of a val or def, which has no columns to read
  */
private[lsp] case class MemberReceiver(
    expr: String,
    input: String,
    operator: WvletToken,
    inWindow: Boolean = false,
    isDefinition: Boolean = false
):
  /** True in a `select`, `add`, or `agg`, whose expressions can aggregate a column */
  def canAggregate: Boolean =
    !inWindow &&
      (operator == WvletToken.SELECT || operator == WvletToken.ADD || operator == WvletToken.AGG)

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

  /** The member accessed last and its receiver: `x.sum` gives `sum` and `x` */
  def lastMember: Option[(String, MemberReceiver)] = MemberReceiver
    .splitLastMember(expr)
    .map((name, parent) => name -> copy(expr = parent))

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

  def isOpener(t: WvletToken): Boolean = t == L_PAREN || t == L_BRACKET || t == L_BRACE

  def isCloser(t: WvletToken): Boolean = t == R_PAREN || t == R_BRACKET || t == R_BRACE

  /** Operators whose expressions read the rows of the query before them */
  private val expressionOperators: Set[WvletToken] = Set(
    SELECT,
    AGG,
    ADD,
    WHERE,
    GROUP,
    ORDER,
    HAVING,
    PIVOT,
    TEST
  )

  /** Tokens that start a top-level statement */
  private val statementHeads: Set[WvletToken] = Set(FROM, MODEL, TYPE, DEF, VAL, FOR, SELECT)

  /** The tokens of the text, or Nil when it ends inside a string or has another broken token */
  private def scan(text: String): IndexedSeq[Token] = tryScan(text).getOrElse(IndexedSeq.empty)

  /** The tokens of the text, or None when it has a broken token */
  def tryScan(text: String): Option[IndexedSeq[Token]] =
    // Without error tokens, the scanner never reaches the end of an unclosed interpolated string
    val scanner = WvletScanner(
      SourceFile.fromWvletString(text),
      ScannerConfig(skipComments = true, reportErrorToken = true)
    )
    val tokens     = IndexedSeq.newBuilder[Token]
    var lastOffset = -1
    var t          = scanner.nextToken()
    while t.token != EOF do
      if t.token == ERROR || t.offset < lastOffset || t.length == 0 && t.offset == lastOffset then
        return None
      lastOffset = t.offset
      tokens += t
      t = scanner.nextToken()
    Some(tokens.result())

  /** The index of the bracket that the closing bracket at `i` closes, or -1 */
  def openerOf(tokens: IndexedSeq[Token], i: Int): Int =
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
    * dot is not an expression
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
      // The val or def being written, when the expression is its body
      var definition = -1
      var inWindow   = false
      while i >= 0 && bodyStart < 0 && definition < 0 do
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
            inWindow ||= i > 0 && tokens(i - 1).token == OVER
        else if operator.isEmpty then
          if expressionOperators.contains(t.token) then
            operator = Some(t)
          else if t.token == VAL || t.token == DEF then
            definition = i
          else if t.token == FROM || (t.token == ON && !(i > 0 && tokens(i - 1).token == PIVOT))
          then
            // No columns to read yet, as in `from [[1.`
            definition = i
        i -= 1
      if definition >= 0 || operator.isEmpty then
        val head   = math.max(definition, 0)
        val before =
          if definition < 0 then
            ""
          else if tokens(head).token == VAL || tokens(head).token == DEF then
            asStatements(text.substring(0, tokens(head).offset))
          else
            asStatements(definitionsBefore(text, tokens, head - 1))
        val arguments =
          if tokens(head).token == DEF then
            argumentColumns(text, tokens, head)
          else
            Nil
        val input =
          if arguments.isEmpty then
            before
          else
            s"${before}select ${arguments.mkString(", ")}"
        Some(
          MemberReceiver(
            expr,
            input,
            VAL,
            isDefinition =
              definition >= 0 && (tokens(head).token == VAL || tokens(head).token == DEF)
          )
        )
      else
        operator.map { op =>
          val input =
            if bodyStart < 0 then
              text.substring(0, op.offset)
            else
              // Keep the statements before the one with the brackets, such as models it reads
              definitionsBefore(text, tokens, i) + text.substring(bodyStart, op.offset)
          MemberReceiver(expr, input, op.token, inWindow)
        }
      end if
    end if

  end at

  /** End the text with a separator, so that a query in it does not continue into the next one */
  private def asStatements(text: String): String =
    if scan(text).isEmpty then
      ""
    else
      s"${text}\n;\n"

  /** The typed arguments of the def at `head`, as select items of their names and types */
  private def argumentColumns(text: String, tokens: IndexedSeq[Token], head: Int): List[String] =
    val open = head + 2
    if tokens.isDefinedAt(open) && tokens(open).token == L_PAREN then
      var depth = 0
      val close = tokens.indexWhere(
        t =>
          if isOpener(t.token) then
            depth += 1
          else if isCloser(t.token) then
            depth -= 1
          depth == 0
        ,
        open
      )
      // Split the arguments at the commas outside brackets, such as the one of decimal(10,2)
      val items = List.newBuilder[(Int, Int)]
      var from  = open + 1
      for k <- open + 1 to close do
        if isCloser(tokens(k).token) then
          depth -= 1
        if (tokens(k).token == COMMA && depth == 0) || k == close then
          items += (from -> k)
          from = k + 1
        if isOpener(tokens(k).token) then
          depth += 1
      items
        .result()
        .collect {
          case (from, until) if until - from >= 3 && tokens(from + 1).token == COLON =>
            val dataType = text.substring(tokens(from + 2).offset, tokens(until).offset).trim
            // A cast takes no type arguments, as in decimal(10,2). Leave out a default value, too
            s"null::${dataType
                .takeWhile(c => c != '=' && c != '(' && c != '[' && c != '*')
                .trim} as ${tokens(from).str}"
        }
    else
      Nil
    end if

  end argumentColumns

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

  private def splitLastMember(expr: String): Option[(String, String)] =
    val tokens = scan(expr)
    val last   = tokens.size - 1
    val name   =
      if last >= 0 && tokens(last).token == R_PAREN then
        openerOf(tokens, last) - 1
      else
        last
    if name >= 2 && isWord(tokens(name)) && tokens(name - 1).token == DOT then
      Some(tokens(name).str -> expr.substring(0, tokens(name - 1).offset))
    else
      None

end MemberReceiver
