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

import wvlet.uni.util.SourceCode
import wvlet.lang.compiler.parser.Tokens.removeUnderscore
import wvlet.lang.access.Grantee
import wvlet.lang.access.Privilege
import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.compiler.analyzer.GroupedRows
import wvlet.lang.compiler.ContextUtil.*
import wvlet.lang.compiler.parser.WvletToken.isQueryDelimiter
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.SourceIO
import wvlet.lang.model.DataType.*
import wvlet.lang.model.expr.*
import wvlet.lang.model.expr.NameExpr.EmptyName
import wvlet.lang.model.plan.*
import wvlet.lang.model.DataType
import wvlet.lang.model.SyntaxTreeNode
import wvlet.lang.model.plan

import scala.collection.mutable
import scala.collection.mutable.ListBuffer
import scala.util.Try

/**
  * Wvlet Language Parser. The grammar is described in `website/docs/development/grammar.md`.
  * @param unit
  */
object WvletParser:
  /**
    * Soft keywords that begin a statement (`table <name> = { ... }`, `reshape <name> { ... }`).
    * They are plain identifiers everywhere else, but a bare occurrence after a query terminates the
    * query block instead of being an error
    */
  val statementHeadSoftKeywords: Set[String] = Set(
    "table",
    "trait",
    "reshape",
    "restore",
    "advance",
    "grant",
    "revoke"
  )

  /**
    * Soft keyword that applies a partial query or a built-in operator to the rows so far (`apply
    * reachable(src, dst)`). It stays a plain identifier elsewhere, e.g., DuckDB's `apply` function
    */
  val applyKeyword: String = "apply"

  // The query operators that `startsClause` doesn't know
  private val otherOperators: Set[WvletToken] = Set(
    WvletToken.COUNT,
    WvletToken.DESCRIBE,
    WvletToken.SAMPLE,
    WvletToken.CONCAT,
    WvletToken.INTERSECT,
    WvletToken.EXCEPT,
    WvletToken.DEDUP,
    WvletToken.DEBUG,
    WvletToken.ROUTE,
    WvletToken.FORK,
    WvletToken.WAIT,
    WvletToken.ACTIVATE,
    WvletToken.ACTIVITY,
    WvletToken.R_ARROW
  )

  private val operatorsWithoutOperand: Set[String] = Set("count", "dedup", "describe")

  private val databaseFileExtensions = List(".duckdb", ".ddb", ".db", ".sqlite")

  /**
    * The alias a database path gives when `as` is omitted: its last segment, without a database
    * file extension, if that is a plain name. `'data/mydb'` and `'mydb.duckdb'` give `mydb`
    */
  def databaseAliasOf(path: String): Option[String] =
    val segment = path.split("[/\\\\]").filter(_.nonEmpty).lastOption.getOrElse("")
    val name    =
      databaseFileExtensions
        .find(e => segment.toLowerCase.endsWith(e))
        .fold(segment)(e => segment.dropRight(e.length))
    Option.when(
      name.matches("[A-Za-z_][A-Za-z0-9_]*") &&
        !WvletToken.keywords.exists(k => k.isReservedKeyword && k.str == name.toLowerCase)
    )(name)

end WvletParser

class WvletParser(unit: CompilationUnit, isContextUnit: Boolean = false)
    extends SyntaxErrorReporter[WvletToken]:

  given src: SourceFile                  = unit.sourceFile
  given compilationUnit: CompilationUnit = unit

  private var scanner = newScanner(0)

  private def newScanner(startFrom: Int): WvletScanner = WvletScanner(
    unit.sourceFile,
    ScannerConfig(
      startFrom = startFrom,
      skipComments = true,
      // enable debug only for the context unit
      debugScanner = isContextUnit
    )
  )

  override protected def sourceFile: SourceFile = unit.sourceFile

  override protected def isEndOfFile(token: WvletToken): Boolean = token == WvletToken.EOF

  override protected def tokensBefore(offset: Int): IndexedSeq[TokenData[WvletToken]] =
    val s = WvletScanner(
      unit.sourceFile,
      ScannerConfig(skipComments = true, reportErrorToken = true)
    )
    Iterator
      .continually(s.nextToken())
      .takeWhile(t => t.token != WvletToken.EOF && t.offset < offset)
      .toIndexedSeq

  override protected def bracketOf(token: WvletToken): Option[Char] =
    token match
      case WvletToken.L_PAREN | WvletToken.R_PAREN | WvletToken.L_BRACKET | WvletToken.R_BRACKET |
          WvletToken.L_BRACE | WvletToken.R_BRACE =>
        Some(token.str.head)
      case _ =>
        None

  override protected def describe(token: WvletToken): String =
    token match
      case WvletToken.EOF =>
        "the end of the query"
      case WvletToken.IDENTIFIER | WvletToken.BACKQUOTED_IDENTIFIER =>
        "a name"
      case WvletToken.INTEGER_LITERAL =>
        "an integer"
      case t if t.isStringLiteral =>
        "text in quotes"
      case t =>
        s"'${t.str}'"

  override protected def isReservedWord(token: WvletToken): Boolean = token.isReservedKeyword

  override protected def quotedName(word: String): String = s"`${word}`"

  override protected def operatorHint(symbol: String): Option[String] = KnownMistakes
    .wvletOperatorHint(symbol)

  override protected def keywordLike(word: String, startsStatement: Boolean): Option[String] =
    KnownMistakes.wvletWordFor(word, startsStatement)

  override protected def languageHint(
      before: IndexedSeq[TokenData[WvletToken]],
      t: TokenData[WvletToken],
      expectation: String
  ): Option[Fix] =
    if t.str.equalsIgnoreCase("having") && !t.token.isStringLiteral then
      Some(Fix("Wvlet has no 'having'", t.span, "use 'where' after 'group by'"))
    else if expectation == "Expected 'else'" &&
      (startsClause(t.token) || t.token == WvletToken.COMMA || bracketOf(t.token).exists(isClosing))
    then
      Some(Fix("'if' needs an 'else'", placeOf(t), "add 'else null' if there is no other value"))
    else if t.token == WvletToken.FROM && selectsBefore(before) then
      Some(Fix("'from' comes before 'select' in Wvlet", t.span, "write 'from t select a'"))
    else
      None

  /** Whether an open brace is before the text, and `select` comes first in the innermost one */
  private def selectsBefore(before: IndexedSeq[TokenData[WvletToken]]): Boolean =
    var depth = 0
    val open  = before.lastIndexWhere { t =>
      bracketOf(t.token) match
        case Some(')' | ']' | '}') =>
          depth += 1
          false
        case Some(_) =>
          depth -= 1
          depth < 0
        case None =>
          false
    }
    open >= 0 && before.lift(open + 1).exists(_.token == WvletToken.SELECT)

  override protected def endsValue(token: WvletToken): Boolean =
    token.isIdentifier || token.tokenType == TokenType.Literal ||
      Set(WvletToken.R_PAREN, WvletToken.R_BRACKET, WvletToken.R_BRACE).contains(token)

  override protected def startsClause(token: WvletToken): Boolean =
    token.isPartialQueryOperator || token.isQueryDelimiter ||
      WvletToken.queryBlockKeywords.contains(token) || WvletToken.statementHeads.contains(token)

  /** Read the whole text, or fail with its syntax errors */
  def parse(): LogicalPlan = parse(ParsedText.maxErrorsInMessage).planOrThrow

  /**
    * PackageDef := ('package' qualifiedId)? statement*
    *
    * Statements with an error are left out of the plan
    */
  def parse(maxErrors: Int): ParsedText =
    var start: TokenData[WvletToken] = null
    var packageName: QualifiedName   = EmptyName
    val stmts                        = List.newBuilder[LogicalPlan]
    val errors                       =
      readStatements(maxErrors) {
        if start == null then
          start = scanner.lookAhead()
          if start.token == WvletToken.PACKAGE then
            consume(WvletToken.PACKAGE)
            packageName = reading("the package name")(qualifiedId())
        readStatement(stmts)
      }
    val span =
      if start == null then
        Span.at(0)
      else
        spanFrom(start)
    val plan = PackageDef(packageName, stmts.result(), unit.sourceFile, span)
    CommentAttachment.attach(plan, scanner.getCommentTokens() ::: skippedComments)
    ParsedText(plan, errors)

  end parse

  override protected def lastTokenOffset: Int =
    if lastToken == null then
      -1
    else
      lastToken.offset

  // A keyword that starts a statement, on a line that is not indented more than the first line of
  // the text, or a semicolon outside of braces. Others may belong to the statement with the error
  override protected def statementStarts: IndexedSeq[TokenData[WvletToken]] =
    val tokens     = tokensPastOpenQuotes
    val textIndent = tokens.headOption.map(t => src.offsetToColumn(t.offset) - 1).getOrElse(0)
    var braces     = 0

    def startsLine(t: TokenData[WvletToken]): Boolean =
      val indent = src.offsetToColumn(t.offset) - 1
      indent <= textIndent &&
      src.getContent.slice(t.offset - indent, t.offset).forall(_.isWhitespace)

    tokens.filter { t =>
      t.token match
        case WvletToken.L_BRACE =>
          braces += 1
          false
        case WvletToken.R_BRACE =>
          braces = (braces - 1).max(0)
          false
        case WvletToken.SEMICOLON =>
          braces == 0
        case token =>
          val isStart = (
            WvletToken.statementStarts.contains(token) ||
              (token.isIdentifier && WvletParser.statementHeadSoftKeywords.contains(t.str))
          ) && startsLine(t)
          if isStart then
            // A brace before it was not closed
            braces = 0
          isStart
    }

  end statementStarts

  // An unclosed quote takes the rest of the text. The lines after it are probably not in quotes
  private def tokensPastOpenQuotes: IndexedSeq[TokenData[WvletToken]] =
    val text                                                    = src.getContent
    def tokensFrom(start: Int): Iterator[TokenData[WvletToken]] =
      val s = WvletScanner(
        src,
        ScannerConfig(startFrom = start, skipComments = true, reportErrorToken = true)
      )
      Iterator
        .continually(s.nextToken())
        .takeWhile(_.token != WvletToken.EOF)
        .flatMap { t =>
          val isOpenQuote =
            t.token == WvletToken.ERROR && text.lift(t.offset).exists("'\"`".contains(_)) &&
              !text.startsWith("\"\"\"", t.offset)
          // Only for an open quote: a long line would be searched again for each token
          lazy val nextLine = text.indexOf('\n', t.offset) + 1
          if isOpenQuote && nextLine > 0 && nextLine < t.span.end then
            Iterator(t) ++ tokensFrom(nextLine)
          else
            Iterator(t)
        }
    tokensFrom(0).toIndexedSeq

  override protected def resumeAt(t: TokenData[WvletToken]): Unit =
    skippedComments = scanner.getCommentTokens() ::: skippedComments
    scanner = newScanner(t.offset)
    pendingStatements = Vector.empty
    statementBlockDepth = 0
    bracketDepth = 0
    stageDepth = -1
    stageCommands = None
    inTransactionBlock = false
    rowBagAllowed = false

  // The comments before the text that `scanner` reads, last one first
  private var skippedComments: List[TokenData[WvletToken]] = Nil

  private var lastToken: TokenData[WvletToken] = null

  // private def sourceLocation: SourceLocation = SourceLocation(unit.sourceFile, nodeLocation())
  def consume(expected: WvletToken)(using code: SourceCode): TokenData[WvletToken] =
    val t = scanner.nextToken()
    if t.token == expected then
      if expected == WvletToken.COMMA && lastToken != null && lastToken.token == WvletToken.COMMA
      then
        syntaxError("Nothing between two commas", t.span, hint = "remove one of them")
      expected match
        case WvletToken.L_BRACE | WvletToken.L_PAREN =>
          bracketDepth += 1
        case WvletToken.R_BRACE | WvletToken.R_PAREN =>
          bracketDepth -= 1
        case _ =>
      lastToken = t
      t
    else
      expectedToken(expected, t)

  def consumeToken(): TokenData[WvletToken] =
    val t = scanner.nextToken()
    lastToken = t
    t

  /**
    * Compute a span from the given token to the last read token
    * @param startToken
    * @return
    */
  private def spanFrom(startToken: TokenData[WvletToken]): Span =
    if lastToken != null then
      startToken.span.extendTo(lastToken.span)
    else
      startToken.span

  private def spanFrom(startSpan: Span): Span = startSpan.extendTo(lastToken.span)

  private def unexpected(t: TokenData[WvletToken])(using SourceCode): Nothing = unexpectedToken(t)

  private inline def node[A <: SyntaxTreeNode](inline x: A): A = x

  /** Parse a construct that error messages call `name`, as in `in <name>` */
  private inline def node[A](name: String)(inline x: A): A = reading(name)(x)

  def identifier(): QualifiedName = node {
    val t = scanner.lookAhead()
    t.token match
      case WvletToken.IDENTIFIER =>
        consume(WvletToken.IDENTIFIER)
        UnquotedIdentifier(t.str, spanFrom(t))
      case WvletToken.BACKQUOTED_IDENTIFIER =>
        consume(WvletToken.BACKQUOTED_IDENTIFIER)
        BackQuotedIdentifier(t.str, DataType.UnknownType, spanFrom(t))
      case WvletToken.BACKQUOTE_INTERPOLATION_PREFIX if t.str == "s" =>
        interpolatedBackquoteString()
      case WvletToken.UNDERSCORE =>
        consume(WvletToken.UNDERSCORE)
        ContextInputRef(DataType.UnknownType, spanFrom(t))
      case WvletToken.STAR =>
        consume(WvletToken.STAR)
        Wildcard(spanFrom(t))
      case WvletToken.INTEGER_LITERAL =>
        consume(WvletToken.INTEGER_LITERAL)
        DigitIdentifier(t.str, spanFrom(t))
      case WvletToken.DOUBLE_QUOTE_STRING =>
        consume(WvletToken.DOUBLE_QUOTE_STRING)
        DoubleQuotedIdentifier(t.str, spanFrom(t))
      case kw if kw.isNonReservedKeyword =>
        // Non-reserved keywords can be used as identifiers
        consume(t.token)
        UnquotedIdentifier(t.str, spanFrom(t))
      case _ =>
        // TODO Define what is reserved (e.g., select, add, true, etc.) or not (e.g., count, table, user)
        reserved()
  }

  end identifier

  def identifierSingle(): Identifier = node {
    val t = scanner.lookAhead()
    t.token match
      case WvletToken.IDENTIFIER =>
        consume(WvletToken.IDENTIFIER)
        UnquotedIdentifier(t.str, spanFrom(t))
      case WvletToken.BACKQUOTED_IDENTIFIER =>
        consume(WvletToken.BACKQUOTED_IDENTIFIER)
        BackQuotedIdentifier(t.str, DataType.UnknownType, spanFrom(t))
      case kw if kw.isNonReservedKeyword =>
        // Non-reserved keywords can be used as identifiers
        consume(t.token)
        UnquotedIdentifier(t.str, spanFrom(t))
      case _ =>
        reserved()
  }

  def reserved(): Identifier = node {
    val t = consumeToken()
    t.token match
      case token if token.isKeyword =>
        UnquotedIdentifier(t.str, spanFrom(t))
      case _ =>
        expected("a name", t)
  }

  /**
    * statements := statement+
    * @return
    */
  // Statements parsed while a query block was being read (e.g. `rename table ... to ...`
  // directly following a query). statements() drains them right after the enclosing statement
  private var pendingStatements: Vector[LogicalPlan] = Vector.empty

  // The nesting depth of statement blocks (e.g. `for` loop bodies). Inside a block, a closing
  // brace at statement head ends the statement list
  private var statementBlockDepth: Int = 0

  // The open braces and parentheses, and those around the statement being read
  private var bracketDepth: Int   = 0
  private var statementDepth: Int = 0
  // Those around the body of the stage being read, or -1 outside of a stage
  private var stageDepth: Int = -1

  /** Fail at `t`, which starts the statement `name`, if a query is being read inside brackets */
  private def noStatementInQuery(name: String, t: TokenData[WvletToken], hint: String): Unit =
    if bracketDepth > statementDepth then
      syntaxError(
        s"${name} is a statement, and can't be inside of a query, a model, or a stage",
        t.span,
        hint = hint
      )

  def statements(): List[LogicalPlan] =
    val stmts = List.newBuilder[LogicalPlan]
    while readStatement(stmts) do
      (
    )
    stmts.result()

  /** Read the next statement or semicolon, or return false at the end of the list */
  private def readStatement(stmts: mutable.Builder[LogicalPlan, List[LogicalPlan]]): Boolean =
    scanner.lookAhead().token match
      case WvletToken.EOF =>
        false
      case WvletToken.R_BRACE if statementBlockDepth > 0 =>
        false
      case WvletToken.SEMICOLON =>
        consume(WvletToken.SEMICOLON)
        true
      case _ =>
        statementDepth = bracketDepth
        stmts += statement()
        stmts ++= pendingStatements
        pendingStatements = Vector.empty
        true

  /**
    * Parse a def statement, which can be either a regular function def or a partial query def. If
    * the body starts with a partial query operator (where, select, etc.), it's parsed as a
    * PartialQueryDef. Otherwise, it's parsed as a TopLevelFunctionDef.
    */
  def defStatement(): LogicalPlan =
    node("the 'def' definition") {
      val t                      = consume(WvletToken.DEF)
      val (name, args, defScope) = defHead()

      val retType: Option[DataType] =
        scanner.lookAhead().token match
          case WvletToken.COLON =>
            consume(WvletToken.COLON)
            scanner.lookAhead().token match
              case WvletToken.L_PAREN =>
                Some(rowType(name.leafName))
              case _ =>
                val id = nameOfType()
                val tp = typeArgs(id.fullName)
                Some(DataTypeParser.parse(id.fullName, tp))
          case _ =>
            None

      scanner.lookAhead().token match
        case WvletToken.EQ =>
          consume(WvletToken.EQ)
          val bodyToken = scanner.lookAhead()
          if bodyToken.token.isPartialQueryOperator then
            // Parse as partial query def
            val body = partialQueryBody()
            PartialQueryDef(Name.termName(name.leafName), args, body, spanFrom(t), defScope)
          else
            // Parse as regular function def
            val body: Option[Expression] =
              bodyToken.token match
                case WvletToken.NATIVE =>
                  consume(WvletToken.NATIVE)
                  val script =
                    if scanner.lookAhead().token.isStringLiteral then
                      Some(scriptPath(stringLiteral().unquotedValue))
                    else
                      None
                  Some(
                    NativeExpression(
                      name.fullName,
                      retType,
                      spanFrom(bodyToken),
                      hostFunction = unit.isHostFunctions,
                      script = script
                    )
                  )
                case _ =>
                  Some(expression())
            TopLevelFunctionDef(
              FunctionDef(Name.termName(name.leafName), args, defScope, retType, body, spanFrom(t)),
              spanFrom(t)
            )
          end if
        case _ =>
          // No body - regular function def
          TopLevelFunctionDef(
            FunctionDef(Name.termName(name.leafName), args, defScope, retType, None, spanFrom(t)),
            spanFrom(t)
          )
      end match
    }

  /**
    * The path of a script user-defined function (`= native '<path>'`), relative to the folder of
    * the file declaring it unless absolute
    */
  private def scriptPath(path: String): String =
    val folder =
      unit.relativeFilePath.lastIndexOf('/') match
        case -1 =>
          ""
        case i =>
          unit.relativeFilePath.substring(0, i + 1)
    if SourceIO.isAbsolutePath(path) || unit.sourceFile.isEmpty then
      path
    else
      s"${folder}${path}"

  /**
    * Parse a run-flow statement: `run flow Name` or `run flow Name(param = value, ...)`
    *
    * The statement produces a flow-run summary relation (one row per stage), so it can be followed
    * by query operators or test statements like a regular query
    */
  def runFlowStatement(): LogicalPlan = node {
    val t = consume(WvletToken.RUN)
    consume(WvletToken.FLOW)
    val name                    = identifier()
    val args: List[FunctionArg] =
      scanner.lookAhead().token match
        case WvletToken.L_PAREN =>
          consume(WvletToken.L_PAREN)
          val a = functionArgs(isNamed = true)
          consume(WvletToken.R_PAREN)
          a
        case _ =>
          Nil
    val r = RunFlow(name, args, spanFrom(t))
    val q = queryBlock(r)
    Query(q, spanFrom(t))
  }

  /**
    * Parse a tool-call statement: `call [<connector or database>.]<tool>(name: value, ...)`
    *
    * The statement produces a single-row invocation summary relation (connector, tool, status,
    * content), so it can be followed by query operators or test statements like a regular query
    */
  def callToolStatement(): LogicalPlan = node {
    val t                     = consume(WvletToken.CALL)
    val first                 = identifier()
    val (qualifier, toolName) =
      scanner.lookAhead().token match
        case WvletToken.DOT =>
          consume(WvletToken.DOT)
          (Some(first), identifier())
        case _ =>
          (None, first)
    consume(WvletToken.L_PAREN)
    val args =
      scanner.lookAhead().token match
        case WvletToken.R_PAREN =>
          Nil
        case _ =>
          activateParams()
    consume(WvletToken.R_PAREN)
    val c = CallTool(qualifier, toolName, args, spanFrom(t))
    val q = queryBlock(c)
    Query(q, spanFrom(t))
  }

  /**
    * Parse a flow definition: `flow Name(params) = { stage ... }`
    *
    * Supports:
    *   - Flow dependency: `flow Name depends on OtherFlow = { ... }`
    *   - Flow trigger: `flow Name if OtherFlow.failed = { ... }`
    *   - Flow config: `flow Name with { schedule: cron(...) } = { ... }`
    */
  def flowDef(): FlowDef =
    node("the flow definition") {
      val t    = consume(WvletToken.FLOW)
      val name = identifier()

      // Parse optional flow dependency or trigger
      val dependency: Option[FlowDependency] =
        scanner.lookAhead().token match
          case WvletToken.DEPENDS =>
            consume(WvletToken.DEPENDS)
            consume(WvletToken.ON)
            val flowName = identifier()
            Some(DependsOnFlow(flowName, spanFrom(t)))
          case WvletToken.IF =>
            consume(WvletToken.IF)
            val flowName = identifier()
            consume(WvletToken.DOT)
            val stateToken = consumeToken()
            val stateName  = stateToken.str
            if stateName != "failed" && stateName != "done" then
              throw StatusCode
                .SYNTAX_ERROR
                .newException(
                  s"Expected 'failed' or 'done', but found '${stateName}'",
                  stateToken.sourceLocation
                )
            Some(FlowStatePredicate(flowName, stateName, spanFrom(t)))
          case _ =>
            None

      // Parse optional parameters
      val params: List[DefArg] =
        scanner.lookAhead().token match
          case WvletToken.L_PAREN =>
            consume(WvletToken.L_PAREN)
            val args = defArgs()
            consume(WvletToken.R_PAREN)
            args
          case _ =>
            Nil

      // Parse optional config block
      val config = parseConfigBlock()

      consume(WvletToken.EQ)
      consume(WvletToken.L_BRACE)

      // Parse stage definitions inside the flow
      val stages = ListBuffer.empty[StageDef]
      while scanner.lookAhead().token == WvletToken.STAGE do
        stages += stageDef()
        // Skip optional semicolons or newlines between stages
        while scanner.lookAhead().token == WvletToken.SEMICOLON do
          consume(WvletToken.SEMICOLON)

      consume(WvletToken.R_BRACE)
      FlowDef(Name.termName(name.leafName), dependency, params, config, stages.toList, spanFrom(t))
    }

  /**
    * Parse a stage definition: `stage name = from ... | ...`
    *
    * Supports:
    *   - Stage trigger: `stage name if primary.failed = ...`
    *   - Stage config: `stage name with { retries: 3 } = ...`
    */
  def stageDef(): StageDef =
    node("the stage definition") {
      val t    = consume(WvletToken.STAGE)
      val name = identifier()

      // Parse optional trigger
      val trigger = parseStageTrigger()

      // Parse optional config block
      val config = parseConfigBlock()

      // Parse optional engine selection: stage <name> in <connector> = ...
      val engine: Option[NameExpr] =
        scanner.lookAhead().token match
          case WvletToken.IN =>
            consume(WvletToken.IN)
            Some(identifier())
          case WvletToken.ON =>
            val on = scanner.lookAhead()
            throw StatusCode
              .SYNTAX_ERROR
              .newException(
                s"Use `stage ${name.leafName} in <connector>` to run a stage on a connector",
                on.sourceLocation
              )
          case _ =>
            None

      consume(WvletToken.EQ)

      // Parse input references (from or merge)
      val outerCommands = stageCommands
      stageCommands = Some(Nil)
      val outerDepth = stageDepth
      stageDepth = bracketDepth
      val (inputRefs, body) = parseStageInput()
      stageDepth = outerDepth
      stageCommands
        .toList
        .flatten
        .filterNot(c => body.exists(_ eq c))
        .foreach { c =>
          throw StatusCode
            .SYNTAX_ERROR
            .newException(
              s"""A ${FlowShell
                  .Prefix}"..." command must be the last step of its stage. Read its result in another stage""",
              unit.sourceLocationAt(c.command.span)
            )
        }
      stageCommands = outerCommands

      // Parse optional depends on clause
      val dependsOn: List[NameExpr] =
        if scanner.lookAhead().token == WvletToken.DEPENDS then
          consume(WvletToken.DEPENDS)
          consume(WvletToken.ON)
          parseNameList()
        else
          Nil

      StageDef(
        Name.termName(name.leafName),
        inputRefs,
        dependsOn,
        trigger,
        config,
        body,
        spanFrom(t),
        engine = engine
      )
    }

  /**
    * Parse stage input (from, merge, or depends on only)
    */
  private def parseStageInput(): (List[NameExpr], Option[Relation]) =
    val t = scanner.lookAhead()
    t.token match
      case WvletToken.FROM =>
        // Parse a standard from-query so that stage inputs support any source: other stages,
        // tables, files, or inline values. Stage data dependencies are derived from the table
        // references found in the parsed body
        val body      = stageWrite(querySingle())
        val inputRefs = ListBuffer.empty[NameExpr]
        FlowFork
          .removeFrom(body)
          .traverse { case tr: TableRef =>
            inputRefs += tr.name
          }
        (inputRefs.toList, Some(body))
      case WvletToken.MERGE =>
        consume(WvletToken.MERGE)
        val refs = parseNameList()
        // Check for optional join condition
        val joinCond =
          if scanner.lookAhead().token == WvletToken.ON then
            consume(WvletToken.ON)
            Some(expression())
          else
            None
        val body = FlowMerge(refs, joinCond, spanFrom(t))
        // Check for pipeline operators
        val finalBody =
          if scanner.lookAhead().token == WvletToken.PIPE then
            Some(queryBlock(body))
          else
            Some(body)
        // inputRefs should be empty for merge, as sources are in FlowMerge node
        (Nil, finalBody)
      case WvletToken.DEPENDS =>
        // depends on only, no data input
        (Nil, None)
      case i if i.isInterpolatedStringPrefix && t.str == FlowShell.Prefix =>
        (Nil, Some(shellCommand(EmptyRelation(t.span), None, t)))
      case _ =>
        // Direct relation/expression
        val body = relation()
        (Nil, Some(body))
    end match

  end parseStageInput

  /**
    * A stage body may end with `save to <target>` or `append to <target>`: the stage then writes
    * its rows to that table, as the stages `wvlet build` plans for models do
    */
  private def stageWrite(body: Relation): Relation =
    scanner.lookAhead().token match
      case WvletToken.SAVE | WvletToken.APPEND =>
        updateOpsIfExists(body)
      case _ =>
        body

  /**
    * Parse a comma-separated list of names
    */
  private def parseNameList(): List[NameExpr] =
    val names = ListBuffer.empty[NameExpr]
    names += identifier()
    while scanner.lookAhead().token == WvletToken.COMMA do
      consume(WvletToken.COMMA)
      names += identifier()
    names.toList

  /**
    * Parse a config block: `with { key: value; ... }`
    *
    * Returns empty list if no `with` keyword is present.
    */
  private def parseConfigBlock(): List[ConfigItem] =
    scanner.lookAhead().token match
      case WvletToken.WITH =>
        consume(WvletToken.WITH)
        consume(WvletToken.L_BRACE)
        val items = ListBuffer.empty[ConfigItem]

        while scanner.lookAhead().token != WvletToken.R_BRACE do
          val startOffset = scanner.lookAhead().offset
          val la          = scanner.lookAhead()
          // Check if token can start a config item (identifier or non-reserved keyword)
          if la.token == WvletToken.IDENTIFIER || la.token.isNonReservedKeyword then
            val key = identifierSingle()
            consume(WvletToken.COLON)
            val value = configValue()
            items += ConfigItem(key, value, key.span.extendTo(value.span))
          // Skip optional separators (semicolons or commas)
          while scanner.lookAhead().token == WvletToken.SEMICOLON ||
            scanner.lookAhead().token == WvletToken.COMMA
          do
            consumeToken()

          // Ensure progress is made to prevent infinite loop
          if startOffset == scanner.lookAhead().offset &&
            scanner.lookAhead().token != WvletToken.R_BRACE
          then
            expected("an option, such as 'retries: 3'", scanner.lookAhead())

        consume(WvletToken.R_BRACE)
        items.toList
      case _ =>
        Nil

  /**
    * Parse a config value or the delay of `wait`, which can be a duration literal (e.g., 5m, 30s)
    * or a regular expression.
    *
    * Duration literals are recognized when an integer is immediately followed by a duration suffix
    * (ms, s, m, h, d). For other expressions, use the general expression parser.
    *
    * Note: Numeric expressions like `1 + 2` starting with an integer literal are not directly
    * supported in config values. Use computed values or parentheses for complex expressions.
    */
  private def configValue(): Expression =
    val t = scanner.lookAhead()
    t.token match
      case WvletToken.ACTIVATE =>
        // An activation hook value, e.g. `on_failure: activate('webhook', url = '...')`,
        // represented as a regular function-apply expression on the `activate` name
        val at = consume(WvletToken.ACTIVATE)
        consume(WvletToken.L_PAREN)
        val target = FunctionArg(None, expression(), false, Nil, spanFrom(at))
        val params =
          if scanner.lookAhead().token == WvletToken.COMMA then
            consume(WvletToken.COMMA)
            activateParams()
          else
            Nil
        consume(WvletToken.R_PAREN)
        FunctionApply(
          UnquotedIdentifier("activate", at.span),
          target :: params,
          None,
          None,
          None,
          spanFrom(at)
        )
      case WvletToken.INTEGER_LITERAL =>
        val numToken = consumeToken()
        val numValue = longValue(numToken)
        // Check if followed by a duration suffix
        val next = scanner.lookAhead()
        next.token match
          case WvletToken.IDENTIFIER =>
            DurationUnit.fromSuffix(next.str) match
              case Some(unit) =>
                consumeToken() // consume the unit identifier
                DurationLiteral(numValue, unit, spanFrom(numToken))
              case None =>
                // Not a duration suffix, return as integer literal
                LongLiteral(numValue, numToken.str, spanFrom(numToken))
          case _ =>
            LongLiteral(numValue, numToken.str, spanFrom(numToken))
      case WvletToken.DOUBLE_LITERAL if t.str.matches("[0-9][0-9_]*d") =>
        // The scanner reads a number followed by `d`, such as `1d`, as a double literal
        val numToken = consumeToken()
        val numValue = longValue(numToken.copy(str = numToken.str.stripSuffix("d")))
        DurationLiteral(numValue, DurationUnit.Days, spanFrom(numToken))
      case _ =>
        expression()
    end match

  end configValue

  /**
    * Parse a stage trigger: `if stage.failed` or `if stage.done`
    *
    * Returns None if no `if` keyword is present.
    */
  private def parseStageTrigger(): Option[StageTrigger] =
    scanner.lookAhead().token match
      case WvletToken.IF =>
        consume(WvletToken.IF)
        Some(parseTriggerOr())
      case _ =>
        None

  /**
    * Parse OR-level trigger expression (lowest precedence).
    */
  private def parseTriggerOr(): StageTrigger =
    var left = parseTriggerAnd()
    while scanner.lookAhead().token == WvletToken.OR do
      consume(WvletToken.OR)
      val right = parseTriggerAnd()
      left = TriggerOr(left, right, left.span.extendTo(right.span))
    left

  /**
    * Parse AND-level trigger expression.
    */
  private def parseTriggerAnd(): StageTrigger =
    var left = parseTriggerPrimary()
    while scanner.lookAhead().token == WvletToken.AND do
      consume(WvletToken.AND)
      val right = parseTriggerPrimary()
      left = TriggerAnd(left, right, left.span.extendTo(right.span))
    left

  /**
    * Parse primary trigger expression: `stage.state` or `(expr)`.
    */
  private def parseTriggerPrimary(): StageTrigger =
    val t = scanner.lookAhead()
    t.token match
      case WvletToken.L_PAREN =>
        consume(WvletToken.L_PAREN)
        val inner = nested(parseTriggerOr())
        consume(WvletToken.R_PAREN)
        inner
      case _ =>
        val stageName = identifier()
        consume(WvletToken.DOT)
        val stateToken = consumeToken()
        val stateName  = stateToken.str
        if stateName != "failed" && stateName != "done" then
          throw StatusCode
            .SYNTAX_ERROR
            .newException(
              s"Expected 'failed' or 'done', but found '${stateName}'",
              stateToken.sourceLocation
            )
        StatePredicate(stageName, stateName, spanFrom(t))

  private var inRouteCondition = false

  /** Whether the next `->` ends the condition of a route case, as in `case _.id > n -> target` */
  private def isRouteArrow: Boolean =
    inRouteCondition &&
      scanner
        .peekAhead(3)
        .lift(2)
        .exists { t =>
          t.token match
            case WvletToken.CASE | WvletToken.ELSE | WvletToken.R_BRACE | WvletToken.SEMICOLON =>
              true
            case _ =>
              false
        }

  /** Fail at the `->` of `where active -> Onboarding`, which ends a stage but has no pipe */
  private def noJumpWithoutPipe(): Unit =
    if bracketDepth == stageDepth then
      val next  = scanner.peekAhead(3)
      def isEnd = next
        .lift(2)
        .forall { t =>
          t.token match
            case WvletToken.STAGE | WvletToken.R_BRACE | WvletToken.SEMICOLON | WvletToken.DEPENDS |
                WvletToken.PIPE | WvletToken.EOF =>
              true
            case _ =>
              false
        }
      next
        .lift(1)
        .filter(_.token.isIdentifier && isEnd)
        .foreach { target =>
          syntaxError(
            "A jump to another flow needs '|' before '->'",
            scanner.lookAhead().span,
            hint = s"write '| -> ${target.str}'"
          )
        }

  /**
    * Parse flow route expression: `route { case cond -> target; ... }` or `route by hash(key) {
    * case 50 -> target; ... }`
    *
    * Supports both conditional routing (case expr -> target) and percentage-based routing (case N
    * -> target).
    */
  def flowRouteExpr(input: Relation): FlowRoute = node {
    val t = consume(WvletToken.ROUTE)

    // Parse optional 'by' clause for deterministic partitioning
    val byExpr: Option[Expression] =
      if scanner.lookAhead().token == WvletToken.BY then
        consume(WvletToken.BY)
        Some(expression())
      else
        None

    consume(WvletToken.L_BRACE)

    val cases      = ListBuffer.empty[FlowRouteCase]
    var elseTarget = Option.empty[NameExpr]

    while scanner.lookAhead().token == WvletToken.CASE ||
      scanner.lookAhead().token == WvletToken.ELSE
    do
      val caseT = scanner.lookAhead()
      caseT.token match
        case WvletToken.CASE =>
          consume(WvletToken.CASE)
          inRouteCondition = true
          val caseExpr =
            try expression()
            finally inRouteCondition = false
          consume(WvletToken.R_ARROW)
          val target = identifier()

          // When 'by' clause is present, integer cases are treated as percentages
          // Otherwise, all cases are treated as conditions
          val routeCase =
            caseExpr match
              case LongLiteral(value, _, _) if byExpr.isDefined =>
                // Pattern: route by hash(key) { case 50 -> target }
                if value < 0 || value > 100 then
                  throw StatusCode
                    .SYNTAX_ERROR
                    .newException(
                      s"Expected percentage in [0, 100], but got: ${value}",
                      caseT.sourceLocation
                    )
                FlowRouteCase(None, Some(value.toInt), target, spanFrom(caseT))
              case d: DecimalLiteral if byExpr.isDefined && d.value.forall(_.isDigit) =>
                throw StatusCode
                  .SYNTAX_ERROR
                  .newException(
                    s"Expected an integer percentage in [0, 100], but got: ${d.value}",
                    caseT.sourceLocation
                  )
              case _ =>
                // Conditional routing: route { case expr -> target }
                FlowRouteCase(Some(caseExpr), None, target, spanFrom(caseT))
          cases += routeCase
        case WvletToken.ELSE =>
          consume(WvletToken.ELSE)
          consume(WvletToken.R_ARROW)
          elseTarget = Some(identifier())
        case _ =>
          ()
      end match
      // Skip optional semicolons
      while scanner.lookAhead().token == WvletToken.SEMICOLON do
        consume(WvletToken.SEMICOLON)
    end while

    consume(WvletToken.R_BRACE)
    FlowRoute(input, byExpr, cases.toList, elseTarget, spanFrom(t))
  }

  /**
    * Parse flow fork expression: `fork { stage a = ...; stage b = ...; }`
    */
  def flowForkExpr(input: Relation): FlowFork = node {
    val t = consume(WvletToken.FORK)
    consume(WvletToken.L_BRACE)

    val stages = ListBuffer.empty[StageDef]
    while scanner.lookAhead().token == WvletToken.STAGE do
      stages += stageDef()
      // Skip optional semicolons
      while scanner.lookAhead().token == WvletToken.SEMICOLON do
        consume(WvletToken.SEMICOLON)

    consume(WvletToken.R_BRACE)
    FlowFork(input, stages.toList, spanFrom(t))
  }

  /**
    * Parse a flow wait expression: a time-based delay `wait(7d)` or an event sensor `wait until
    * <condition>` (`until` is a soft keyword)
    */
  def flowWaitExpr(input: Relation): UnaryFlowOp = node {
    val t = consume(WvletToken.WAIT)
    scanner.lookAhead().token match
      case WvletToken.L_PAREN =>
        consume(WvletToken.L_PAREN)
        val duration = configValue()
        consume(WvletToken.R_PAREN)
        FlowWait(input, duration, spanFrom(t))
      case _ =>
        val id = identifier()
        if id.leafName != "until" then
          throw StatusCode
            .SYNTAX_ERROR
            .newException(
              s"Expected wait(<duration>) or wait until <condition>, but found: ${id.leafName}",
              id.sourceLocationOfCompilationUnit
            )
        val condition = expression()
        FlowWaitUntil(input, condition, spanFrom(t))
  }

  /**
    * Parse flow activate expression: `activate('email', template: 'promo_v1')`
    */
  def flowActivateExpr(input: Relation): FlowActivate = node {
    val t = consume(WvletToken.ACTIVATE)
    consume(WvletToken.L_PAREN)
    val target = expression()
    val params =
      if scanner.lookAhead().token == WvletToken.COMMA then
        consume(WvletToken.COMMA)
        activateParams()
      else
        Nil
    consume(WvletToken.R_PAREN)
    FlowActivate(input, target, params, spanFrom(t))
  }

  /** Parse activate parameters: `name: value` (config style), `name = value`, or positional */
  private def activateParams(): List[FunctionArg] = oneOrMore(activateParam())

  private def activateParam(): FunctionArg = node {
    val t = scanner.lookAhead()
    t.token match
      case name if name.isName && isNextToken(WvletToken.EQ) =>
        val (n, value) = assignment()
        FunctionArg(Some(Name.termName(n.leafName)), value, false, Nil, spanFrom(t))
      case name
          if (name == WvletToken.FROM || name == WvletToken.TO) && isNextToken(WvletToken.COLON) =>
        configParam(t, reserved())
      case _ =>
        expression() match
          case i: Identifier if scanner.lookAhead().token == WvletToken.COLON =>
            configParam(t, i)
          case other =>
            FunctionArg(None, other, false, Nil, spanFrom(t))
  }

  /** The rest of `name: value` */
  private def configParam(t: TokenData[WvletToken], name: Identifier): FunctionArg =
    consume(WvletToken.COLON)
    val value = expression()
    FunctionArg(Some(Name.termName(name.leafName)), value, false, Nil, spanFrom(t))

  /**
    * Parse flow end expression: `end()`
    */
  def flowEndExpr(input: Relation): FlowEnd = node {
    val t = consume(WvletToken.END)
    consume(WvletToken.L_PAREN)
    consume(WvletToken.R_PAREN)
    FlowEnd(input, spanFrom(t))
  }

  /**
    * Parse flow jump expression: `-> FlowName`
    */
  def flowJumpExpr(input: Relation): FlowJump = node {
    val t      = consume(WvletToken.R_ARROW)
    val target = identifier()
    FlowJump(input, target, spanFrom(t))
  }

  /**
    * Parse a flow activity expression: `activity '<type>'`
    *
    * An activity stage declares a non-SQL executor invocation. The type string is resolved at
    * runtime from registered ActivityExecutor instances.
    */
  def flowActivityExpr(input: Relation): FlowActivity = node {
    val t            = consume(WvletToken.ACTIVITY)
    val activityType = expression()
    FlowActivity(input, activityType, spanFrom(t))
  }

  /**
    * Parse a for-each fan-out with activity: `for each <key_expr> activity '<type>'`
    *
    * The key expression produces the fan-out value for each input row. One activity invocation runs
    * per distinct key value, with bounded concurrency and queued admission.
    */
  def forEachFanOutExpr(input: Relation): UnaryFlowOp = node {
    val t = consume(WvletToken.FOR)
    consume(WvletToken.EACH)
    val keyExpr = expression()
    val next    = scanner.lookAhead()
    if next.token.isInterpolatedStringPrefix && next.str == FlowShell.Prefix then
      shellCommand(input, Some(keyExpr), t)
    else
      val act = flowActivityExpr(input)
      ForEachFanOut(input, keyExpr, act, spanFrom(t))
  }

  // The commands of the stage being parsed. None outside of a stage, where nothing may run one
  private var stageCommands: Option[List[FlowShell]] = None

  private def shellCommand(
      input: Relation,
      key: Option[Expression],
      start: TokenData[WvletToken]
  ): FlowShell = node {
    if stageCommands.isEmpty then
      shellOutsideStage(scanner.lookAhead())
    val c = FlowShell(input, key, interpolatedString(), spanFrom(start))
    stageCommands = stageCommands.map(c :: _)
    c
  }

  private def shellOutsideStage(t: TokenData[WvletToken]): Nothing =
    throw StatusCode
      .SYNTAX_ERROR
      .newException(
        s"""A ${FlowShell.Prefix}"..." command runs only as a stage of a flow: stage x = ${FlowShell
            .Prefix}"..." or from ... | for each _.key ${FlowShell.Prefix}"..."""",
        t.sourceLocation
      )

  def statement(): LogicalPlan = nested(statementBody())

  private def statementBody(): LogicalPlan = node {
    val t = scanner.lookAhead()
    t.token match
      case WvletToken.IMPORT if importsDatabase =>
        // import [database] '<path>' [as <alias>]: a database, not a module
        val t = consume(WvletToken.IMPORT)
        if !scanner.lookAhead().token.isStringLiteral then
          consume(WvletToken.IDENTIFIER)
        attachDatabase(t)
      case WvletToken.IMPORT =>
        importStatement()
      case WvletToken.FROM | WvletToken.SELECT | WvletToken.L_BRACE | WvletToken.WITH =>
        query()
      case WvletToken.TYPE =>
        typeDef()
      case WvletToken.MODEL =>
        modelDef()
      case WvletToken.DEF =>
        defStatement()
      case WvletToken.FLOW =>
        flowDef()
      case WvletToken.RUN =>
        runFlowStatement()
      case WvletToken.CALL =>
        callToolStatement()
      case WvletToken.VAL =>
        valDef()
      case WvletToken.FOR =>
        forLoop()
      case WvletToken.SHOW =>
        showExpr()
      case WvletToken.EXECUTE =>
        executeExpr()
      case WvletToken.DESCRIBE =>
        consume(WvletToken.DESCRIBE)
        val r = relationPrimary()
        Describe(r, spanFrom(t))
      case WvletToken.EXPLAIN =>
        consume(WvletToken.EXPLAIN)
        // Not a keyword: `analyze` stays usable as a name
        val analyze =
          scanner.lookAhead() match
            case a if a.token == WvletToken.IDENTIFIER && a.str == "analyze" =>
              consume(WvletToken.IDENTIFIER)
              true
            case _ =>
              false
        val t2 = scanner.lookAhead()
        val r  =
          t2.token match
            case i if i.isInterpolatedStringPrefix && t2.str == "sql" =>
              val rawSQL = interpolatedString()
              RawSQL(rawSQL, spanFrom(t))
            case _ =>
              query()
        ExplainPlan(r, analyze = analyze, span = spanFrom(t))
      case WvletToken.USE =>
        use()
      case WvletToken.CREATE =>
        createStatement()
      case WvletToken.DROP =>
        dropStatement()
      case WvletToken.TRUNCATE =>
        val tt     = consume(WvletToken.TRUNCATE)
        val target = qualifiedId()
        Truncate(target, spanFrom(tt))
      case WvletToken.SAVE | WvletToken.APPEND =>
        saveBlockStatement()
      case WvletToken.RENAME =>
        renameStatement()
      case WvletToken.IDENTIFIER if t.str == "table" =>
        tableShapeDef()
      case WvletToken.IDENTIFIER if t.str == "trait" =>
        traitDef()
      case WvletToken.IDENTIFIER if isExtendHead =>
        extendDef()
      case WvletToken.IDENTIFIER if t.str == "reshape" =>
        reshapeStatement()
      case WvletToken.IDENTIFIER if t.str == "grant" || t.str == "revoke" =>
        privilegeStatement()
      case WvletToken.IDENTIFIER
          if t.str == "restore" && scanner.peekAhead(2).lift(1).exists(n => n.str == "table") =>
        restoreStatement()
      case WvletToken.IDENTIFIER if isPutHead =>
        putStatement()
      case WvletToken.IDENTIFIER if isRemoveHead =>
        removeStatement()
      case WvletToken.MERGE =>
        mergeBranchStatement()
      case WvletToken.IDENTIFIER if isResolveHead =>
        resolveStatement()
      case WvletToken.IDENTIFIER if isAbortHead =>
        abortStatement()
      case WvletToken.IDENTIFIER if isPickHead =>
        pickStatement()
      case WvletToken.IDENTIFIER if isRebaseHead =>
        rebaseStatement()
      case WvletToken.IDENTIFIER
          if t.str == "advance" &&
            scanner.peekAhead(2).lift(1).exists(n => n.str == "subscription") =>
        advanceStatement()
      case WvletToken.IDENTIFIER if isTransactionHead =>
        transactionBlock()
      case _ =>
        if lastToken == null then
          expected("a statement, such as 'from t'", t)
        else
          unexpected(t)
    end match
  }
  end statementBody

  /**
    * `advance subscription <name> to version N`: `advance` and `subscription` stay plain
    * identifiers elsewhere
    */
  def advanceStatement(): AdvanceSubscription = node {
    val t    = consume(WvletToken.IDENTIFIER)
    val _    = consume(WvletToken.IDENTIFIER)
    val name = identifierSingle()
    consume(WvletToken.TO)
    val v = consume(WvletToken.IDENTIFIER)
    if v.str != "version" then
      throw StatusCode
        .SYNTAX_ERROR
        .newException("Expected: advance subscription <name> to version <n>", v.sourceLocation)
    val n = scanner.lookAhead()
    n.token match
      case WvletToken.INTEGER_LITERAL | WvletToken.LONG_LITERAL =>
        consume(n.token)
      case _ =>
        throw StatusCode
          .SYNTAX_ERROR
          .newException(s"Expected a version number, but found '${n.str}'", n.sourceLocation)
    AdvanceSubscription(name, longValue(n), spanFrom(t))
  }

  /**
    * `restore table <name> [at version N | at snapshot s] [as <new name>]`: `restore` and `table`
    * stay plain identifiers elsewhere
    */
  def restoreStatement(): RestoreTable = node {
    val t    = consume(WvletToken.IDENTIFIER)
    val _    = consume(WvletToken.IDENTIFIER)
    val name = qualifiedId()
    val pin  = tablePin()
    val as   =
      scanner.lookAhead().token match
        case WvletToken.AS =>
          consume(WvletToken.AS)
          Some(qualifiedId())
        case _ =>
          None
    RestoreTable(name, pin, as, spanFrom(t))
  }

  // `put '<file>'`, which no query or expression starts with
  private def isPutHead: Boolean =
    val ts = scanner.peekAhead(2)
    ts.headOption.exists(_.str == "put") && ts.lift(1).exists(_.token.isStringLiteral)

  // `remove [<db>.<schema>.]<workspace>/'<path>'`
  private def isRemoveHead: Boolean = isWorkspacePathHead("remove")

  // `resolve [<db>.<schema>.]<workspace>/'<path>'`
  private def isResolveHead: Boolean = isWorkspacePathHead("resolve")

  private def isAbortHead: Boolean =
    val ts = scanner.peekAhead(2)
    ts.headOption.exists(_.str == "abort") && ts.lift(1).exists(_.token == WvletToken.MERGE)

  private def isRebaseHead: Boolean =
    scanner.peekAhead(2).map(_.str).toList == List("rebase", "branch")

  // `revert changeset` or `cherry-pick changeset`
  private def isPickHead: Boolean =
    val ts = scanner.peekAhead(4).map(_.str).toList
    ts.take(2) == List("revert", "changeset") || ts == List("cherry", "-", "pick", "changeset")

  private def isWorkspacePathHead(verb: String): Boolean =
    val ts = scanner.peekAhead(8)
    var i  = 2
    while ts.lift(i).exists(_.token == WvletToken.DOT) &&
      ts.lift(i + 1).exists(_.token.isIdentifier)
    do
      i += 2
    ts.headOption.exists(_.str == verb) && ts.lift(1).exists(_.token.isIdentifier) &&
    ts.lift(i).exists(_.token == WvletToken.DIV)

  /**
    * A workspace path, `docs/'notes/a.md'`, or the workspace itself, `docs`: the workspace name and
    * the path after it
    */
  private def workspacePath(): (NameExpr, Option[StringLiteral]) =
    val ws = qualifiedId()
    scanner.lookAhead().token match
      case WvletToken.DIV =>
        consume(WvletToken.DIV)
        (ws, Some(stringLiteral()))
      case _ =>
        (ws, None)

  /** `put '<local file, folder, or glob>' to docs[/'<path>'] [with message: '...']` */
  def putStatement(): PutWorkspaceFiles = node {
    val t      = consume(WvletToken.IDENTIFIER)
    val source = stringLiteral()
    consume(WvletToken.TO)
    val (ws, path) = workspacePath()
    PutWorkspaceFiles(source, ws, path, commaOptions(), spanFrom(t))
  }

  /** `remove docs/'<path or folder/>'[, docs/'...'] [with message: '...']` */
  def removeStatement(): RemoveWorkspaceFiles = node {
    val t        = consume(WvletToken.IDENTIFIER)
    def target() = consumePath("remove takes workspace paths: remove <workspace>/'<path>'")
    val first    = target()
    val rest     = List.newBuilder[(NameExpr, StringLiteral)]
    while scanner.lookAhead().token == WvletToken.COMMA do
      consume(WvletToken.COMMA)
      val n    = scanner.lookAhead()
      val next = target()
      if next._1.fullName != first._1.fullName then
        throw StatusCode
          .SYNTAX_ERROR
          .newException("remove takes paths of one workspace", n.sourceLocation)
      rest += next
    RemoveWorkspaceFiles(first._1, (first :: rest.result()).map(_._2), commaOptions(), spanFrom(t))
  }

  // Consumes soft keyword `word`
  private def softKeyword(word: String, usage: String): Unit =
    val t = scanner.lookAhead()
    if t.str != word then
      throw StatusCode
        .SYNTAX_ERROR
        .newException(s"Expected ${word}, found ${t.str}: ${usage}", t.sourceLocation)
    consumeToken()

  /** `merge branch dev [into main] [with message: '...']` */
  def mergeBranchStatement(): MergeBranch = node {
    val t = consume(WvletToken.MERGE)
    softKeyword("branch", "merge branch <name> [into <branch>]")
    val source = identifierSingle()
    val into   =
      if scanner.lookAhead().str == "into" then
        consumeToken()
        Some(identifierSingle())
      else
        None
    MergeBranch(source, into, commaOptions(), spanFrom(t))
  }

  /** `resolve docs/'<path>' using ours|theirs|base|'<local file>' [with merge_id: '<id>']` */
  def resolveStatement(): ResolveConflict = node {
    val t     = consume(WvletToken.IDENTIFIER)
    val usage = "resolve <workspace>/'<path>' using ours, theirs, base, or '<local file>'"
    consumePath(usage) match
      case (ws, path) =>
        softKeyword("using", usage)
        val n     = scanner.lookAhead()
        val using =
          if n.token.isStringLiteral then
            stringLiteral()
          else if ResolveConflict.Sides(n.str) then
            identifierSingle()
          else
            throw StatusCode
              .SYNTAX_ERROR
              .newException(s"Unknown side ${n.str}: ${usage}", n.sourceLocation)
        ResolveConflict(ws, path, using, commaOptions(), spanFrom(t))
  }

  private def consumePath(usage: String): (NameExpr, StringLiteral) =
    val n = scanner.lookAhead()
    workspacePath() match
      case (ws, Some(p)) =>
        (ws, p)
      case (ws, None) =>
        throw StatusCode.SYNTAX_ERROR.newException(usage, n.sourceLocation)

  /**
    * `revert changeset <version>[.<tx ordinal>] [with message: '...']`, or `cherry-pick changeset
    * <version>[.<tx ordinal>] [from branch <name>] [with message: '...']`
    */
  def pickStatement(): PickChangeset = node {
    val t  = consume(WvletToken.IDENTIFIER)
    val op =
      if t.str == "revert" then
        PickChangeset.Revert
      else
        consume(WvletToken.MINUS)
        consume(WvletToken.IDENTIFIER)
        PickChangeset.CherryPick
    val usage = s"${op} changeset <version>[.<transaction>]"
    consume(WvletToken.IDENTIFIER)
    val n                  = scanner.lookAhead()
    val number             = """(\d{1,18})(?:\.(\d{1,9}))?[lL]?""".r
    val (version, ordinal) =
      n.token match
        case WvletToken.INTEGER_LITERAL | WvletToken.LONG_LITERAL | WvletToken.DECIMAL_LITERAL |
            WvletToken.DOUBLE_LITERAL | WvletToken.FLOAT_LITERAL =>
          n.str.replace("_", "") match
            case number(v, o) =>
              consumeToken()
              (v.toLong, Option(o).map(_.toInt))
            case _ =>
              throw StatusCode.SYNTAX_ERROR.newException(usage, n.sourceLocation)
        case _ =>
          throw StatusCode.SYNTAX_ERROR.newException(usage, n.sourceLocation)
    val from =
      if op == PickChangeset.CherryPick && {
          // peekAhead starts at the looked-ahead token once there is one
          scanner.lookAhead()
          val ts = scanner.peekAhead(2)
          ts.headOption.exists(_.token == WvletToken.FROM) && ts.lift(1).exists(_.str == "branch")
        }
      then
        consume(WvletToken.FROM)
        consumeToken()
        Some(identifierSingle())
      else
        None
    PickChangeset(op, version, ordinal, from, commaOptions(), spanFrom(t))
  }

  /** `rebase branch <name> onto <branch> [as <new branch>]` */
  def rebaseStatement(): RebaseBranch = node {
    val t     = consume(WvletToken.IDENTIFIER)
    val usage = "rebase branch <name> onto <branch> [as <new branch>]"
    softKeyword("branch", usage)
    val source = identifierSingle()
    softKeyword("onto", usage)
    val onto = identifierSingle()
    val as   =
      if scanner.lookAhead().token == WvletToken.AS then
        consume(WvletToken.AS)
        Some(identifierSingle())
      else
        None
    RebaseBranch(source, onto, as, spanFrom(t))
  }

  /** `abort merge ['<id>']` */
  def abortStatement(): AbortMerge = node {
    val t = consume(WvletToken.IDENTIFIER)
    consume(WvletToken.MERGE)
    val id = Option.when(scanner.lookAhead().token.isStringLiteral)(stringLiteral())
    AbortMerge(id, spanFrom(t))
  }

  /**
    * Schema evolution with the query column operators, enclosed in a block:
    * {{{
    *   reshape <table> {
    *     add <column>: <type>
    *     rename <column> as <new name>
    *     exclude <column>
    *     cast <column> as <type>
    *     set <column> not null
    *     set <column> = <default>
    *     drop <column> not null
    *     drop <column> default
    *   }
    * }}}
    * Each operation lowers to one AlterTableOps case; SQL generation emits one ALTER TABLE
    * statement per operation. `reshape` is a soft keyword, matched only at statement head.
    */
  def reshapeStatement(): LogicalPlan = node {
    val t      = consume(WvletToken.IDENTIFIER) // the `reshape` soft keyword
    val target = qualifiedId()
    consume(WvletToken.L_BRACE)
    val ops = List.newBuilder[AlterTableOps]

    def nextOp(): Unit =
      val tk = scanner.lookAhead()
      tk.token match
        case WvletToken.ADD =>
          consume(WvletToken.ADD)
          val colName = identifier()
          consume(WvletToken.COLON)
          val tpe = dataType()
          ops += AddColumnOp(ColumnDef(colName, tpe, spanFrom(tk)), span = spanFrom(tk))
          nextOp()
        case WvletToken.RENAME =>
          consume(WvletToken.RENAME)
          val oldName = identifier()
          consume(WvletToken.AS)
          val newName = identifier()
          ops += RenameColumnOp(oldName, newName, span = spanFrom(tk))
          nextOp()
        case WvletToken.EXCLUDE =>
          consume(WvletToken.EXCLUDE)
          val colName = identifier()
          ops += DropColumnOp(colName, span = spanFrom(tk))
          nextOp()
        case WvletToken.IDENTIFIER if tk.str == "cast" =>
          // `cast <column> as <type>` (#1996): change a column's type in place. Casting to the
          // type a column already has is a no-op on the engine side, so the operation is
          // retry-safe like the other reshape ops
          consume(WvletToken.IDENTIFIER)
          val colName = identifier()
          consume(WvletToken.AS)
          val tpe = dataType()
          ops += AlterColumnSetDataTypeOp(colName, tpe, span = spanFrom(tk))
          nextOp()
        case WvletToken.IDENTIFIER if tk.str == "set" =>
          // `set <column> not null` or `set <column> = <default>`
          consume(WvletToken.IDENTIFIER)
          val colName = identifier()
          scanner.lookAhead().token match
            case WvletToken.NOT =>
              consume(WvletToken.NOT)
              consume(WvletToken.NULL)
              ops += AlterColumnSetNotNullOp(colName, spanFrom(tk))
            case _ =>
              consume(WvletToken.EQ)
              val defaultValue = expression()
              ops += AlterColumnSetDefaultOp(colName, defaultValue, spanFrom(tk))
          nextOp()
        case WvletToken.DROP =>
          // `drop <column> not null` or `drop <column> default`
          consume(WvletToken.DROP)
          val colName = identifier()
          val next    = scanner.lookAhead()
          next.token match
            case WvletToken.NOT =>
              consume(WvletToken.NOT)
              consume(WvletToken.NULL)
              ops += AlterColumnDropNotNullOp(colName, spanFrom(tk))
            case WvletToken.IDENTIFIER if next.str == "default" =>
              consume(WvletToken.IDENTIFIER)
              ops += AlterColumnDropDefaultOp(colName, spanFrom(tk))
            case _ =>
              throw StatusCode
                .SYNTAX_ERROR
                .newException(
                  s"Expected 'not null' or 'default' after 'drop ${colName.leafName}'",
                  next.sourceLocation
                )
          nextOp()
        case WvletToken.R_BRACE =>
        // end of block
        case _ =>
          throw StatusCode
            .SYNTAX_ERROR
            .newException(
              s"Invalid reshape operation. Expected 'add <column>: <type>', " +
                s"'rename <column> as <name>', 'exclude <column>', 'cast <column> as <type>', " +
                s"'set <column> not null', 'set <column> = <default>', " +
                s"'drop <column> not null', or 'drop <column> default'",
              tk.sourceLocation
            )
      end match
    end nextOp

    nextOp()
    consume(WvletToken.R_BRACE)
    AlterTable(target, false, ops.result(), spanFrom(t))
  }

  /**
    * renameStatement := 'rename' ('table' | 'schema') qualifiedId 'to' qualifiedId
    *
    * Renaming changes an object's identity, not its shape, so it is a direct statement rather than
    * a reshape operation.
    */
  def renameStatement(): LogicalPlan = node {
    val t    = consume(WvletToken.RENAME)
    val kind = identifierSingle()
    kind.leafName match
      case "table" =>
        val name = qualifiedId()
        consume(WvletToken.TO)
        val newName = qualifiedId()
        AlterTable(name, false, List(RenameTableOp(newName, spanFrom(t))), spanFrom(t))
      case "schema" =>
        val name = qualifiedId()
        consume(WvletToken.TO)
        val newName = qualifiedId()
        RenameDatabase(name, newName, spanFrom(t))
      case other =>
        throw StatusCode
          .SYNTAX_ERROR
          .newException(
            s"Unknown rename target '${other}'. Expected 'table' or 'schema'",
            t.sourceLocation
          )
  }

  /**
    * Parse a side-effect-free table shape declaration:
    * {{{
    *   table <name> [in <catalog>.<schema>] [extends <type>, ...] = { <fields and def members> }
    * }}}
    * The declaration shares the TypeDef machinery (isTableDef = true): the relation type registers
    * in the same namespace as `type` definitions, and `create table <name>` actions read the shape
    * from it. `table` is a soft keyword, matched only at statement head.
    */
  def tableShapeDef(): TypeDef = node {
    val t       = consume(WvletToken.IDENTIFIER) // the `table` soft keyword
    val name    = Name.typeName(identifier().leafName)
    val scopes  = context()
    val parents = typeExtends()
    scanner.lookAhead().token match
      case WvletToken.LIKE =>
        // `table <name> like <source>` (#1995): declaration-side shape reuse, so a shape is
        // written exactly once. The columns resolve from the referenced declaration lazily.
        // `like` is the exact-copy form; composing partial shapes is what `extends` is for,
        // so the two cannot combine on one declaration
        if parents.nonEmpty then
          throw StatusCode
            .SYNTAX_ERROR
            .newException(
              s"'table ${name.name}' cannot combine 'extends' with 'like': 'like' copies one " +
                s"declaration exactly; use 'extends' with a body to compose shapes",
              t.sourceLocation
            )
        consume(WvletToken.LIKE)
        val source = identifier()
        TypeDef(
          name,
          Nil,
          scopes,
          Nil,
          Nil,
          spanFrom(t),
          isTableDef = true,
          likeSource = Some(source)
        )
      case _ =>
        consume(WvletToken.EQ)
        consume(WvletToken.L_BRACE)
        val elems = typeElems()
        consume(WvletToken.R_BRACE)
        TypeDef(name, Nil, scopes, parents, elems, spanFrom(t), isTableDef = true)
    end match
  }

  /** `extend <name> as ...`: `extend` is a soft keyword, a plain identifier elsewhere */
  private def isExtendHead: Boolean =
    val la = scanner.peekAhead(10)
    // The name may be qualified: extend s.jobs as ...
    var i = 1
    while la.lift(i).exists(_.token.isIdentifier) &&
      la.lift(i + 1).exists(_.token == WvletToken.DOT)
    do
      i += 2
    la.headOption.exists(_.str == "extend") && la.lift(i).exists(_.token.isIdentifier) &&
    la.lift(i + 1).exists(_.token == WvletToken.AS)

  /**
    * {{{
    * extendDef := 'extend' qualifiedId 'as' identifier '[' type ']' '=' '{' funDef* '}'
    * }}}
    */
  def extendDef(): ExtendDef =
    node("'extend'") {
      val t         = consume(WvletToken.IDENTIFIER) // the `extend` soft keyword
      val name      = qualifiedId()
      val _         = consume(WvletToken.AS)
      val traitName = identifier()
      val typeArg   =
        scanner.lookAhead().token match
          case WvletToken.L_BRACKET =>
            consume(WvletToken.L_BRACKET)
            val id = nameOfType()
            val tp = typeArgs(id.fullName)
            consume(WvletToken.R_BRACKET)
            DataTypeParser.parse(id.fullName, tp)
          case _ =>
            throw StatusCode
              .SYNTAX_ERROR
              .newException(
                s"extend ${name.fullName} as ${traitName.fullName} needs a type argument, " +
                  s"e.g., ${traitName.fullName}[long]",
                t.sourceLocation
              )
      consume(WvletToken.EQ)
      consume(WvletToken.L_BRACE)
      val elems = typeElems()
      consume(WvletToken.R_BRACE)
      val defs = elems.map {
        case f: FunctionDef =>
          f
        case other =>
          throw StatusCode
            .SYNTAX_ERROR
            .newException(
              s"An extend body has def members only, e.g., def ${traitName
                  .fullName}_... = <column>",
              t.sourceLocation
            )
      }
      ExtendDef(name, traitName, typeArg, defs, spanFrom(t))
    }

  /**
    * Parse a trait definition — a method interface attached to a type (#2001):
    * {{{
    *   trait <name> [in <dialect>] [extends <type>] = { <def members> }
    * }}}
    * Traits share the TypeDef machinery (isTrait = true), so same-name definitions merge per
    * dialect exactly like `type` definitions do. A trait never describes storage: column fields are
    * rejected, and `in` accepts only single-part dialect scopes, never `<catalog>.<schema>` table
    * bindings. `trait` is a soft keyword, matched only at statement head.
    */
  def traitDef(): TypeDef =
    node("the trait definition") {
      val t       = consume(WvletToken.IDENTIFIER) // the `trait` soft keyword
      val name    = Name.typeName(identifier().leafName)
      val tp      = typeParams()
      val scopes  = context()
      val parents = typeExtends()
      scopes
        .find(_.contextType.nameParts.sizeIs > 1)
        .foreach { c =>
          throw StatusCode
            .SYNTAX_ERROR
            .newException(
              s"A trait cannot bind to a table location 'in ${c.contextType.fullName}': `in` on " +
                s"a trait names an engine dialect. Declare stored relations with " +
                s"'table ${name.name} in ${c.contextType.fullName} = {...}'",
              t.sourceLocation
            )
        }
      var elems: List[TypeElem] = Nil
      scanner.lookAhead().token match
        case WvletToken.EQ =>
          consume(WvletToken.EQ)
          consume(WvletToken.L_BRACE)
          elems = typeElems()
          consume(WvletToken.R_BRACE)
        case _ =>
        // no body
      elems
        .collectFirst { case f: FieldDef =>
          f
        }
        .foreach { f =>
          throw StatusCode
            .SYNTAX_ERROR
            .newException(
              s"A trait body cannot declare columns ('${f.name.name}'): traits carry def members " +
                s"only. Declare stored relations with 'table ${name.name} = {...}'",
              t.sourceLocation
            )
        }
      TypeDef(name, tp, scopes, parents, elems, spanFrom(t), isTrait = true)
    }

  /** Parse a trailing `if not exists` modifier */
  private def ifNotExistsModifier(): Boolean =
    scanner.lookAhead().token match
      case WvletToken.IF =>
        consume(WvletToken.IF)
        consume(WvletToken.NOT)
        consume(WvletToken.EXISTS)
        true
      case _ =>
        false

  /** Parse a trailing `if exists` modifier */
  private def ifExistsModifier(): Boolean =
    scanner.lookAhead().token match
      case WvletToken.IF =>
        consume(WvletToken.IF)
        consume(WvletToken.EXISTS)
        true
      case _ =>
        false

  /**
    * createStatement := 'create' 'schema' qualifiedId ('if' 'not' 'exists')? | 'create' 'table'
    * qualifiedId
    *
    * `create table` takes nothing after the name: the shape comes from a `table` declaration in
    * scope, and the action is create-if-missing (idempotent), so no modifier is accepted.
    */
  def createStatement(): LogicalPlan =
    node("'create'") {
      val t = consume(WvletToken.CREATE)
      // `create or replace table t` follows SQL's own spelling and semantics (drop-and-recreate)
      val replace =
        if scanner.lookAhead().token == WvletToken.OR then
          consume(WvletToken.OR)
          val r = identifierSingle()
          if r.leafName != "replace" then
            throw StatusCode
              .SYNTAX_ERROR
              .newException(
                s"Expected 'replace' after 'create or', but found '${r.leafName}'",
                t.sourceLocation
              )
          true
        else
          false
      val kind = identifierSingle()
      kind.leafName match
        case "schema" =>
          if replace then
            throw StatusCode
              .SYNTAX_ERROR
              .newException("create or replace is not supported for schemas", t.sourceLocation)
          val name = qualifiedId()
          // `in '<uri>'` (#1995): a storage location needs no label — schemas bind to places
          // the same way `use '<path>' as <alias>` and `table ... in ...` do
          val location =
            scanner.lookAhead().token match
              case WvletToken.IN =>
                consume(WvletToken.IN)
                Some(stringLiteral())
              case _ =>
                None
          CreateSchema(
            name,
            ifNotExistsModifier(),
            spanFrom(t),
            location = location,
            options = saveOptions()
          )
        case "database" if !replace =>
          // create database '<path>' [as <alias>] [if not exists] [with ...]
          val path        = stringLiteral()
          val alias       = databaseAlias(path)
          val ifNotExists = ifNotExistsModifier()
          val options     = saveOptions()
          CreateDatabase(path, alias, ifNotExists, spanFrom(t), options)
        case "workspace" if !replace =>
          val name = qualifiedId()
          CreateWorkspace(name, ifNotExistsModifier(), commaOptions(), spanFrom(t))
        case "snapshot" if !replace =>
          CreateSnapshot(identifierSingle(), spanFrom(t))
        case "branch" if !replace =>
          // create branch <name> [at version N]
          val name = identifierSingle()
          val pin  = tablePin()
          pin.foreach {
            case _: TablePin.AtVersion =>
            case p                     =>
              throw StatusCode
                .SYNTAX_ERROR
                .newException(s"A branch starts at a version: ${p.wvlet}", t.sourceLocation)
          }
          CreateBranch(name, pin, spanFrom(t))
        case "subscription" if !replace =>
          // create subscription <name> [on t1, t2] [with max_lag: '3 days']
          val name   = identifierSingle()
          val tables =
            if scanner.lookAhead().token == WvletToken.ON then
              consume(WvletToken.ON)
              oneOrMore(qualifiedId())
            else
              Nil
          CreateSubscription(name, tables, saveOptions(), spanFrom(t))
        case "table" =>
          val name = qualifiedId()
          val next = scanner.lookAhead()
          if !replace && next.token == WvletToken.IDENTIFIER && next.str == "clone" then
            // create table <name> clone <source> [at version N | at snapshot S]
            consume(WvletToken.IDENTIFIER)
            val source = qualifiedId()
            CloneTable(name, source, tablePin(), spanFrom(t))
          else
            // tableElems are filled from the `table` declaration in scope at typing time.
            // SQL semantics: the bare form fails if the table exists; `if not exists` skips silently
            val ifNotExists = !replace && ifNotExistsModifier()
            CreateTable(
              name,
              ifNotExists = ifNotExists,
              tableElems = Nil,
              span = spanFrom(t),
              replace = replace
            )
        case other =>
          throw StatusCode
            .SYNTAX_ERROR
            .newException(
              s"Unknown create target '${other}'. Expected 'schema', 'table', 'database', " +
                "'snapshot', 'branch', 'workspace', or 'subscription'",
              t.sourceLocation
            )
      end match
    }

  /**
    * dropStatement := 'drop' ('schema' | 'table') qualifiedId ('if' 'exists')?
    */
  def dropStatement(): LogicalPlan =
    node("'drop'") {
      val t    = consume(WvletToken.DROP)
      val kind = identifierSingle()
      kind.leafName match
        case "schema" =>
          val name     = qualifiedId()
          val ifExists = ifExistsModifier()
          // `with cascade: true` (#1995): the engine modifier rides in an option so the keyword
          // budget stays flat. Only `cascade` with a boolean value is meaningful here
          val cascade = saveOptions()
            .map { opt =>
              (opt.key.leafName.toLowerCase, opt.value) match
                case ("cascade", _: TrueLiteral) =>
                  true
                case ("cascade", _: FalseLiteral) =>
                  false
                case ("cascade", _) =>
                  throw StatusCode
                    .SYNTAX_ERROR
                    .newException(
                      "cascade expects a boolean value: cascade: true",
                      t.sourceLocation
                    )
                case (other, _) =>
                  throw StatusCode
                    .SYNTAX_ERROR
                    .newException(
                      s"Unknown drop schema option '${other}'. Supported: cascade: true|false",
                      t.sourceLocation
                    )
            }
            .contains(true)
          DropSchema(name, ifExists, spanFrom(t), cascade = cascade)
        case "table" =>
          val name = qualifiedId()
          DropTable(name, ifExistsModifier(), spanFrom(t))
        case "view" =>
          val name = qualifiedId()
          DropView(name, ifExistsModifier(), spanFrom(t))
        case "branch" =>
          DropBranch(identifierSingle(), spanFrom(t))
        case "workspace" =>
          val name = qualifiedId()
          DropWorkspace(name, ifExistsModifier(), spanFrom(t))
        case "subscription" =>
          DropSubscription(identifierSingle(), spanFrom(t))
        case other =>
          throw StatusCode
            .SYNTAX_ERROR
            .newException(
              s"Unknown drop target '${other}'. Expected 'schema', 'table', 'view', 'branch', " +
                "'workspace', or 'subscription'",
              t.sourceLocation
            )
      end match
    }

  /** Parse `{ <query> }` used as the body of a block-form save/append statement */
  private def blockQuery(): Relation =
    val bt = consume(WvletToken.L_BRACE)
    val q  = queryBody()
    consume(WvletToken.R_BRACE)
    Query(q, spanFrom(bt))

  /**
    * Explicit top-level block forms of the save-family flow suffixes, leading with the effect:
    * {{{
    *   save to <target> [if not exists] [with k: v, ...] { <query> }
    *   append to <target> [(columns)] { <query> }
    * }}}
    * These lower to the same plan nodes as the flow-suffix forms.
    */
  def saveBlockStatement(): Relation = node {
    val t = scanner.lookAhead()
    t.token match
      case WvletToken.SAVE =>
        consume(WvletToken.SAVE)
        scanner.lookAhead().token match
          case WvletToken.AS =>
            // save as view <name> { <query> }
            consume(WvletToken.AS)
            consumeViewKeyword()
            val viewName = qualifiedId()
            CreateView(viewName, replace = true, child = blockQuery(), spanFrom(t))
          case _ =>
            consume(WvletToken.TO)
            val target      = literalOrQualifiedName()
            val ifNotExists = ifNotExistsModifier()
            val opts        = saveOptions()
            SaveTo(blockQuery(), target, opts, spanFrom(t), ifNotExists = ifNotExists)
      case WvletToken.APPEND =>
        consume(WvletToken.APPEND)
        consume(WvletToken.TO)
        val target  = literalOrQualifiedName()
        val columns = appendColumnList()
        val keys    = appendKeyColumns()
        val clauses = mergeClauses(keys, columns)
        AppendTo(blockQuery(), target, columns, spanFrom(t), keyColumns = keys, clauses)
      case _ =>
        unexpected(t)
  }

  /** Consume the soft keyword `view` after `save as` */
  private def consumeViewKeyword(): Unit =
    val v = scanner.lookAhead()
    if v.token == WvletToken.IDENTIFIER && v.str == "view" then
      consume(WvletToken.IDENTIFIER)
    else
      throw StatusCode
        .SYNTAX_ERROR
        .newException(s"Expected 'view' after 'save as', but found '${v.str}'", v.sourceLocation)

  def use(): TopLevelStatement = node {
    val t = consume(WvletToken.USE)
    // Support:
    // - use <name>                  (shorthand: a device, an imported database, a connector name
    //                               from the profile, or a schema)
    // - use schema <schema_name>    (explicit schema form)
    // - use connector <name>        (explicit connector form)
    // - use database <name>         (explicit form for an imported database)
    // - use device gpu|cpu|auto|local|cluster (explicit device form)
    // - use branch name             (work on a branch of the database)
    // - use 'file.duckdb' [as name] (the old spelling of import 'file.duckdb' [as name])
    // Bare names are resolved at execution time, and fail when they name more than one kind.
    val nextToken = scanner.lookAhead()
    // A soft keyword followed by a name; `use branch` (or database, device) alone uses a schema
    // of that name, and `use branch at version 1` is such a schema with a version, rejected below
    def isKind(kind: String): Boolean =
      nextToken.token == WvletToken.IDENTIFIER && nextToken.str == kind && {
        val ahead                        = scanner.peekAhead(3)
        def word(i: Int): Option[String] = ahead
          .lift(i)
          .filter(_.token == WvletToken.IDENTIFIER)
          .map(_.str)
        word(1).nonEmpty && !(word(1).contains("at") && word(2).exists(Set("version", "snapshot")))
      }
    if nextToken.token.isStringLiteral then
      attachDatabase(t)
    else if isKind("branch") then
      consume(WvletToken.IDENTIFIER)
      UseBranch(identifierSingle(), spanFrom(t))
    else if isKind("database") then
      consume(WvletToken.IDENTIFIER)
      val name = identifierSingle()
      rejectPin(s"use database ${name.leafName}")
      UseDatabase(name, spanFrom(t))
    else if isKind("device") then
      consume(WvletToken.IDENTIFIER)
      UseDevice(identifierSingle(), spanFrom(t))
    else if nextToken.token == WvletToken.IDENTIFIER && nextToken.str == "connector" then
      consume(WvletToken.IDENTIFIER) // consume the "connector" soft keyword
      val connector = qualifiedId()
      UseConnector(connector, spanFrom(t))
    else
      val explicit = nextToken.token == WvletToken.IDENTIFIER && nextToken.str == "schema"
      if explicit then
        consume(WvletToken.IDENTIFIER) // consume optional "schema" keyword
      val schema = qualifiedId()
      rejectPin(s"use ${schema.fullName}")
      UseSchema(schema, spanFrom(t), explicit)
  }

  private def importsDatabase: Boolean =
    val ahead                                     = scanner.peekAhead(3)
    def at(i: Int): Option[TokenData[WvletToken]] = ahead.lift(i)
    at(1).exists(_.token.isStringLiteral) ||
    at(1).exists(t => t.token == WvletToken.IDENTIFIER && t.str == "database") &&
    at(2).exists(_.token.isStringLiteral)

  /** `'<path>' [as <alias>] [with ...]` after `import [database]` or `use`: a database */
  private def attachDatabase(t: TokenData[WvletToken]): AttachDatabase =
    val path  = stringLiteral()
    val alias = databaseAlias(path)
    rejectPin(s"import database '${path.unquotedValue}' as ${alias.leafName}")
    AttachDatabase(path, alias, saveOptions(), spanFrom(t))

  private def databaseAlias(path: StringLiteral): Identifier =
    if scanner.lookAhead().token == WvletToken.AS then
      consume(WvletToken.AS)
      identifierSingle()
    else
      WvletParser
        .databaseAliasOf(path.unquotedValue)
        .map(UnquotedIdentifier(_, path.span))
        .getOrElse {
          throw StatusCode
            .SYNTAX_ERROR
            .newException(
              s"'${path.unquotedValue}' gives no plain name to use as the database alias: add " +
                "as <alias>",
              path.sourceLocationOfCompilationUnit
            )
        }

  // A database never pins a version: reads do, with `from t at version <n>`
  private def rejectPin(statement: String): Unit =
    val at = scanner.lookAhead()
    tablePin().foreach { p =>
      throw StatusCode
        .SYNTAX_ERROR
        .newException(
          s"${statement} takes no version: read a table at a version with from <table> ${p.wvlet}",
          at.sourceLocation
        )
    }

  /**
    * The soft keywords `at version <n>` or `at snapshot <name>` after a table reference or a `use`,
    * and `at branch <name>` after a table reference (`branches`). `at` alone stays a name
    */
  private def tablePin(branches: Boolean = false): Option[TablePin] =
    if scanner.lookAhead().str != "at" then
      return None
    val next                                    = scanner.peekAhead(2)
    def isWord(i: Int, words: String*): Boolean = next
      .lift(i)
      .exists(t => t.token == WvletToken.IDENTIFIER && words.contains(t.str))
    if isWord(0, "at") && branches && isWord(1, "branch") then
      consume(WvletToken.IDENTIFIER)
      consume(WvletToken.IDENTIFIER)
      Some(TablePin.AtBranch(identifierSingle().leafName))
    else if isWord(0, "at") && isWord(1, "version", "snapshot") then
      consume(WvletToken.IDENTIFIER)
      val kind = consume(WvletToken.IDENTIFIER)
      if kind.str == "version" then
        val v = scanner.lookAhead()
        v.token match
          case WvletToken.INTEGER_LITERAL | WvletToken.LONG_LITERAL =>
            consume(v.token)
            Some(TablePin.AtVersion(longValue(v)))
          case _ =>
            throw StatusCode
              .SYNTAX_ERROR
              .newException(
                s"Expected a version number after 'at version', but found '${v.str}'",
                v.sourceLocation
              )
      else
        Some(TablePin.AtSnapshot(identifierSingle().leafName))
    else
      None

  end tablePin

  /**
    * `grant <privileges> on <kind> <name> to (user|group|org) <name>`, or `revoke ... from ...`.
    * `grant` and `revoke` are soft keywords at the head of a statement
    */
  def privilegeStatement(): PrivilegeCommand =
    node("the privileges") {
      val t                      = consume(WvletToken.IDENTIFIER)
      val isGrant                = t.str == "grant"
      def privilege(): Privilege =
        val w = consumeToken()
        if w.str.equalsIgnoreCase("all") then
          if scanner.lookAhead().str.equalsIgnoreCase("privileges") then
            consumeToken()
          Privilege.ownership
        else
          PrivilegeSyntax.privilege(w.str, w.sourceLocation)
      val privs = oneOrMore(privilege())
      consumeWord("on")
      val (kind, name) = securableName()
      consumeWord(
        if isGrant then
          "to"
        else
          "from"
      )
      val grantee = granteeName()
      if isGrant then
        GrantPrivileges(privs, kind, name, grantee, spanFrom(t))
      else
        RevokePrivileges(privs, kind, name, grantee, spanFrom(t))
    }

  private def consumeWord(word: String): TokenData[WvletToken] =
    val t = consumeToken()
    if !t.str.equalsIgnoreCase(word) then
      expected(s"'${word}'", t)
    t

  // <kind> <name>, e.g. schema sales.analytics
  private def securableName(): (String, QualifiedName) =
    val k = consumeToken()
    if !PrivilegeSyntax.isObjectKind(k.str) then
      throw StatusCode
        .SYNTAX_ERROR
        .newException(
          s"Expected catalog, database, schema, table, connection, org, or project, but found '${k
              .str}'",
          k.sourceLocation
        )
    (PrivilegeSyntax.objectKind(k.str), qualifiedId())

  // (user|group|org) <name>, where a name like an email address can be quoted
  private def granteeName(): Grantee =
    val k = consumeToken()
    if !PrivilegeSyntax.isGranteeKind(k.str) then
      throw StatusCode
        .SYNTAX_ERROR
        .newException(s"Expected user, group, or org, but found '${k.str}'", k.sourceLocation)
    val name =
      if scanner.lookAhead().token.isStringLiteral then
        stringLiteral().unquotedValue
      else
        identifierSingle().leafName
    PrivilegeSyntax.grantee(k.str, name)

  def showExpr(): LogicalPlan =
    node("'show'") {
      val t    = consume(WvletToken.SHOW)
      val name = identifier()
      if name.leafName == "diff" then
        showDiff(t)
      else
        showOf(t, name)
    }

  private def showOf(t: TokenData[WvletToken], name: QualifiedName): LogicalPlan =
    try
      ShowType.valueOf(name.leafName) match
        case ShowType.grants =>
          val s =
            scanner.lookAhead().token match
              case WvletToken.ON =>
                consume(WvletToken.ON)
                val (kind, obj) = securableName()
                ShowGrants(Some(kind), obj, None, spanFrom(t))
              case WvletToken.TO =>
                consume(WvletToken.TO)
                ShowGrants(None, NameExpr.EmptyName, Some(granteeName()), spanFrom(t))
              case _ =>
                ShowGrants(None, NameExpr.EmptyName, None, spanFrom(t))
          Query(queryBlock(s), spanFrom(t))
        case ShowType.models | ShowType.tables | ShowType.schemas | ShowType.databases | ShowType
              .columns | ShowType.versions | ShowType.log =>
          val inExpr: NameExpr =
            scanner.lookAhead().token match
              case WvletToken.IN =>
                consume(WvletToken.IN)
                qualifiedId()
              case _ if name.leafName == "versions" =>
                throw StatusCode
                  .SYNTAX_ERROR
                  .newException(
                    "show versions needs a table: show versions in <table>",
                    t.sourceLocation
                  )
              case _ if name.leafName == "log" =>
                throw StatusCode
                  .SYNTAX_ERROR
                  .newException(
                    "show log needs a workspace: show log in <workspace>",
                    t.sourceLocation
                  )
              case _ =>
                EmptyName

          val s = Show(ShowType.valueOf(name.leafName), inExpr, None, spanFrom(t))
          val q = queryBlock(s)
          Query(q, spanFrom(t))
        case ShowType.catalogs | ShowType.functions | ShowType.createTable | ShowType.createSchema |
            ShowType.createMaterializedView | ShowType.createFunction | ShowType.stats | ShowType
              .branches | ShowType.subscriptions | ShowType.currentRoles | ShowType.roleGrants |
            ShowType.session =>
          val s = Show(ShowType.valueOf(name.leafName), NameExpr.EmptyName, None, spanFrom(t))
          val q = queryBlock(s)
          Query(q, spanFrom(t))
        case ShowType.createView =>
          // For Wvlet parser, we'll handle this as a simple show with the view name
          val viewName = nameExpression()
          val s        = Show(ShowType.createView, viewName, None, spanFrom(t))
          val q        = queryBlock(s)
          Query(q, spanFrom(t))
        case ShowType.query =>
          val ref = nameExpression()
          ShowQuery(ref, spanFrom(t))
    catch
      case e: IllegalArgumentException =>
        throw StatusCode
          .SYNTAX_ERROR
          .newException(
            s"Unknown argument for 'show': ${name.leafName}",
            name.sourceLocationOfCompilationUnit
          )
    end try

  end showOf

  def executeExpr(): ExecuteExpr = node {
    val t    = consume(WvletToken.EXECUTE)
    val expr = expression()
    ExecuteExpr(expr, spanFrom(t))
  }

  def modelDef(): ModelDef =
    node("the model definition") {
      val t      = consume(WvletToken.MODEL)
      val name   = identifierSingle()
      val params =
        scanner.lookAhead().token match
          case WvletToken.L_PAREN =>
            consume(WvletToken.L_PAREN)
            val args = defArgs()
            consume(WvletToken.R_PAREN)
            args
          case _ =>
            Nil
      val tpe: Option[NameExpr] =
        scanner.lookAhead().token match
          case WvletToken.COLON =>
            // model type
            consume(WvletToken.COLON)
            Some(identifier())
          case _ =>
            None
      // Declarations the model's rows conform to: model m extends a, b = { ... }
      val parents = typeExtends()
      // Optional connector the model runs on: model m in <connector> = { ... }
      val connector: Option[NameExpr] =
        scanner.lookAhead().token match
          case WvletToken.IN =>
            consume(WvletToken.IN)
            Some(identifier())
          case _ =>
            None
      // Optional materialization config: model m with { materialized: 'table' } = { ... }
      val config = parseConfigBlock()
      consume(WvletToken.EQ)
      consume(WvletToken.L_BRACE)
      val q: Query =
        query() match
          case q: Query =>
            q
          case other =>
            throw StatusCode
              .SYNTAX_ERROR
              .newException(
                s"Expected a query block, but found ${other}",
                other.sourceLocationOfCompilationUnit
              )
      consume(WvletToken.R_BRACE)
      ModelDef(
        TableName(name.fullName),
        params,
        // resolve the model type from the query if no type is given
        tpe.map(x => UnresolvedRelationType(x.fullName, Name.typeName(x.leafName))),
        q,
        spanFrom(t),
        config,
        connector,
        parents
      )
    }

  end modelDef

  def importStatement(): Import =
    node("'import'") {
      val d: Import = importRef()
      val t         = scanner.lookAhead()
      // Remote module sources were removed (adr/2026-11-25-no-remote-imports.md). Reject a
      // `from` on the import's own line; a `from` on a later line starts the next query
      if t.token == WvletToken.FROM &&
        src.offsetToLine(t.offset) == src.offsetToLine(lastToken.offset)
      then
        throw StatusCode
          .SYNTAX_ERROR
          .newException(
            "import ... from \"...\" is not supported. Modules resolve from the local project folder",
            t.sourceLocation
          )
      d
    }

  def importRef(): Import = node {
    val i             = consume(WvletToken.IMPORT)
    val qid: NameExpr = qualifiedId()
    val t             = scanner.lookAhead()
    t.token match
      case WvletToken.DOT =>
        consume(WvletToken.DOT)
        val w = consume(WvletToken.STAR)
        Import(DotRef(qid, Wildcard(w.span), DataType.UnknownType, qid.span), None, spanFrom(i))
      case WvletToken.AS =>
        // alias
        consume(WvletToken.AS)
        val alias = identifier()
        Import(qid, Some(alias), spanFrom(i))
      case _ =>
        Import(qid, None, spanFrom(i))
  }

  def typeDef(): TypeDef =
    node("the type definition") {
      val t       = consume(WvletToken.TYPE)
      val name    = Name.typeName(identifier().leafName)
      val tp      = typeParams()
      val scopes  = context()
      val parents = typeExtends()

      var elems: List[TypeElem] = Nil
      scanner.lookAhead().token match
        case WvletToken.EQ =>
          consume(WvletToken.EQ)
          consume(WvletToken.L_BRACE)
          elems = typeElems()
          consume(WvletToken.R_BRACE)
        case _ =>
        // no body
      TypeDef(name, tp, scopes, parents, elems, spanFrom(t))
    }

  /**
    * The type arguments where the type `typeName` is used, which can be types with arguments, too:
    * `array[array[int]]`. Empty brackets (`int[]`) are an error
    */
  private def typeArgs(typeName: String): List[DataType] =
    val t = scanner.lookAhead()
    if t.token != WvletToken.L_BRACKET then
      Nil
    else
      consume(WvletToken.L_BRACKET)
      val args          = List.newBuilder[DataType]
      def nextArg: Unit =
        scanner.lookAhead().token match
          case WvletToken.COMMA =>
            consume(WvletToken.COMMA)
            nextArg
          case WvletToken.R_BRACKET       =>
          case WvletToken.INTEGER_LITERAL =>
            // e.g., decimal[15, 2]
            args += IntConstant(intValue(consume(WvletToken.INTEGER_LITERAL)))
            endOfItem(WvletToken.R_BRACKET)
            nextArg
          case _ =>
            val name = nameOfType().fullName
            args += {
              nested(typeArgs(name)) match
                case Nil =>
                  // A type name or a type parameter, such as `A` in `array[A]`
                  UnresolvedTypeParameter(name, None)
                case nested =>
                  DataTypeParser.parse(name, nested)
            }
            endOfItem(WvletToken.R_BRACKET)
            nextArg
      nextArg
      consume(WvletToken.R_BRACKET)
      val result = args.result()
      if result.isEmpty then
        emptyTypeArgs(typeName, t)
      result
    end if
  end typeArgs

  private def nameOfType(): NameExpr =
    val name = identifier()
    if name.fullName.isEmpty then
      syntaxError("Expected the name of a type, but found an empty name", name.span)
    if name.isInstanceOf[DigitIdentifier] then
      syntaxError(
        s"Expected the name of a type, but found ${quoted(name.span)}",
        name.span,
        hint = "call a function for a part of an array: list_slice(xs, 1, 2) instead of xs[1:2]"
      )
    name

  private def emptyTypeArgs(typeName: String, bracket: TokenData[WvletToken]): Nothing =
    val msg =
      if typeName.equalsIgnoreCase("array") then
        "array[] has no element type. Write it as in array[int]"
      else
        s"${typeName}[] is not a type. Write array[${typeName}] for a list of ${typeName} values"
    throw StatusCode.SYNTAX_ERROR.newException(msg, bracket.sourceLocation)

  /** After an item of a list, go to the next one or the end of the list */
  private def endOfItem(closing: WvletToken): Unit =
    val t = scanner.lookAhead()
    if t.token != WvletToken.COMMA && t.token != closing then
      missingComma(closing, t)

  def typeParams(): List[TypeParameter] = typeParamsOr[TypeParameter](_ => None)

  /** The arguments of a field's type, such as `array[int]` in `array[array[int]]` */
  private def fieldTypeArgs(): List[DataType] = typeParamsOr[DataType](name =>
    Option.when(scanner.lookAhead().token == WvletToken.L_BRACKET)(
      DataTypeParser.parse(name, nested(typeArgs(name)))
    )
  )

  /** Type parameters, or what `typeOf` reads after the name of one */
  private def typeParamsOr[A >: TypeParameter](typeOf: String => Option[A]): List[A] =
    scanner.lookAhead().token match
      case WvletToken.L_BRACKET =>
        consume(WvletToken.L_BRACKET)
        val params          = List.newBuilder[A]
        def nextParam: Unit =
          val t = scanner.lookAhead()
          t.token match
            case WvletToken.COMMA =>
              consume(WvletToken.COMMA)
              nextParam
            case WvletToken.R_BRACKET =>
            // ok
            case WvletToken.INTEGER_LITERAL =>
              // e.g., decimal[15, 2]
              val i = consume(WvletToken.INTEGER_LITERAL)
              params += IntConstant(intValue(i))
              endOfItem(WvletToken.R_BRACKET)
              nextParam
            case _ =>
              val name = identifier()
              params +=
                typeOf(name.fullName).getOrElse {
                  val tpe =
                    scanner.lookAhead().token match
                      case WvletToken.OF =>
                        consume(WvletToken.OF)
                        Some(identifier())
                      case _ =>
                        None
                  UnresolvedTypeParameter(name.fullName, tpe)
                }
              endOfItem(WvletToken.R_BRACKET)
              nextParam
        nextParam
        consume(WvletToken.R_BRACKET)
        params.result()
      case _ =>
        Nil

  def typeExtends(): List[NameExpr] =
    scanner.lookAhead().token match
      case WvletToken.EXTENDS =>
        consume(WvletToken.EXTENDS)
        // Parents are comma-separated (`extends a, b`). Without a comma the list ends, so a
        // body-less declaration such as `type duckdb extends db_context` does not swallow the
        // next statement's tokens as more parents
        val parents          = List.newBuilder[NameExpr]
        def nextParent: Unit =
          parents += identifier()
          scanner.lookAhead().token match
            case WvletToken.COMMA =>
              consume(WvletToken.COMMA)
              nextParent
            case _ =>
        nextParent
        parents.result()
      case _ =>
        Nil

  def typeElems(): List[TypeElem] =
    val elems     = List.newBuilder[TypeElem]
    def isAtEnd() =
      val t = scanner.lookAhead().token
      t == WvletToken.EOF || t == WvletToken.R_BRACE
    while !isAtEnd() do
      elems += typeElem()
    elems.result()

  /**
    * {{{
    * typeElem := 'def' identifier (':' identifier)? ('=' expression)?
    *          | identifier ':' identifier ('=' expression)?
    * }}}
    * @return
    */
  def typeElem(): TypeElem = node {
    val t = scanner.lookAhead()
    t.token match
      case WvletToken.DEF =>
        funDef()
      case id if id.isName =>
        val name = identifier()
        consume(WvletToken.COLON)
        val valType = identifier()
        val bracket = scanner.lookAhead()
        val tp      = fieldTypeArgs()
        if tp.isEmpty && bracket.token == WvletToken.L_BRACKET then
          emptyTypeArgs(valType.fullName, bracket)
        // Field constraints (#1997) and the `= expr` default trail the type as soft words, in
        // any order. A constraint word must sit on the same line as its type: type bodies
        // have no separators, so the line check tells a trailing `unique` constraint apart
        // from a next-line field named `unique`
        val fieldLine                        = src.offsetToLine(valType.span.start)
        var primaryKey                       = false
        var unique                           = false
        var notNull                          = false
        var defaultValue: Option[Expression] = None
        var continue                         = true
        while continue do
          val la                   = scanner.lookAhead()
          def onFieldLine: Boolean = src.offsetToLine(la.offset) == fieldLine
          la.token match
            case WvletToken.EQ =>
              consume(WvletToken.EQ)
              defaultValue = Some(expression())
            case WvletToken.NOT if onFieldLine =>
              consume(WvletToken.NOT)
              consume(WvletToken.NULL)
              notNull = true
            case w if w.isIdentifier && onFieldLine && la.str.equalsIgnoreCase("primary") =>
              identifier()
              val key = identifier()
              if !key.leafName.equalsIgnoreCase("key") then
                unexpected(la)
              primaryKey = true
            case w if w.isIdentifier && onFieldLine && la.str.equalsIgnoreCase("unique") =>
              identifier()
              unique = true
            case _ =>
              continue = false

        FieldDef(
          Name.termName(name.leafName),
          valType,
          tp,
          defaultValue,
          spanFrom(t),
          primaryKey = primaryKey,
          unique = unique,
          notNull = notNull
        )
      case _ =>
        expected("a field or 'def'", t)
    end match
  }

  def tableAlias(input: Relation): AliasedRelation = node {
    val alias                            = identifierSingle()
    val columns: Option[List[NamedType]] =
      scanner.lookAhead().token match
        case WvletToken.L_PAREN =>
          consume(WvletToken.L_PAREN)
          val cols = namedTypes()
          consume(WvletToken.R_PAREN)
          Some(cols)
        case _ =>
          None
    AliasedRelation(input, alias, columns, spanFrom(alias.span))
  }

  def namedTypes(): List[NamedType] =
    itemsInParentheses(Set(WvletToken.EOF, WvletToken.R_PAREN))(namedType())

  /** Items up to one of `ends`. More than one comma between them is read */
  private def itemsInParentheses[A](ends: Set[WvletToken])(item: => A): List[A] =
    val items = List.newBuilder[A]
    var t     = scanner.lookAhead().token
    while !ends.contains(t) do
      if t == WvletToken.COMMA then
        consume(WvletToken.COMMA)
      else
        items += item
        endOfItem(WvletToken.R_PAREN)
      t = scanner.lookAhead().token
    items.result()

  def namedType(): NamedType =
    val id   = identifierSingle()
    val name = id.toTermName
    // scan `: (type)`
    scanner.lookAhead().token match
      case WvletToken.COLON =>
        consume(WvletToken.COLON)
        val tpeName   = nameOfType().fullName
        val tpeParams = typeArgs(tpeName)
        NamedType(name, DataTypeParser.parse(tpeName, tpeParams))
      case _ =>
        NamedType(name, DataType.UnknownType)

  /** The name, arguments, and contexts after `def` */
  private def defHead(): (NameExpr, List[DefArg], List[DefContext]) =
    val t              = scanner.lookAhead()
    val name: NameExpr =
      t.token match
        case id if id.isIdentifier =>
          identifier()
        case s if WvletToken.functionNameSymbols.contains(s) =>
          consume(t.token)
          UnquotedIdentifier(t.str, spanFrom(t))
        case _ =>
          reserved()
    val args =
      scanner.lookAhead().token match
        case WvletToken.L_PAREN =>
          consume(WvletToken.L_PAREN)
          val args = defArgs()
          consume(WvletToken.R_PAREN)
          args
        case _ =>
          Nil
    (name, args, context())

  def funDef(): FunctionDef =
    node("the 'def' definition") {
      val t                      = consume(WvletToken.DEF)
      val (name, args, defScope) = defHead()

      val retType: Option[DataType] =
        scanner.lookAhead().token match
          case WvletToken.COLON =>
            consume(WvletToken.COLON)
            val id = nameOfType()
            val tp = typeArgs(id.fullName)
            Some(DataTypeParser.parse(id.fullName, tp))
          case _ =>
            None

      val body: Option[Expression] =
        scanner.lookAhead().token match
          case WvletToken.EQ =>
            consume(WvletToken.EQ)
            val t = scanner.lookAhead()
            t.token match
              case WvletToken.NATIVE =>
                val n = consume(WvletToken.NATIVE)
                Some(NativeExpression(name.fullName, retType, spanFrom(n)))
              case _ =>
                Some(expression())
          case _ =>
            None

      FunctionDef(Name.termName(name.leafName), args, defScope, retType, body, spanFrom(t))
    }

  /**
    * Parse a partial query body: a chain of query operators without a from clause. Uses
    * EmptyRelation as the implicit input that will be replaced by the rows that `apply` gets.
    */
  private def partialQueryBody(): Relation = node {
    val t = scanner.lookAhead()
    // Start with EmptyRelation as the implicit input
    val input = EmptyRelation(t.span)
    // Parse query operators chained with pipe
    queryBlock(input)
  }

  /**
    * The row type a table function returns, `(name: type, ...)`: the columns it adds to each input
    * row
    */
  private def rowType(functionName: String): DataType =
    val start = consume(WvletToken.L_PAREN)
    val cols  = defArgs()
    consume(WvletToken.R_PAREN)
    cols.foreach { c =>
      if c.defaultValue.isDefined || c.dataType.isInstanceOf[VarArgType] then
        throw StatusCode
          .SYNTAX_ERROR
          .newException(
            s"A column of a row type has a name and a type only: ${c.name}",
            start.sourceLocation
          )
    }
    if cols.isEmpty then
      throw StatusCode
        .SYNTAX_ERROR
        .newException("A row type has one or more columns", start.sourceLocation)
    DataType.SchemaType(
      None,
      Name.typeName(functionName),
      cols.map(c => NamedType(c.name, c.dataType))
    )

  def defArgs(): List[DefArg] =
    itemsInParentheses(Set(WvletToken.R_PAREN, WvletToken.COLON, WvletToken.EQ))(defArg())

  def defArg(): DefArg = node {
    val name = identifier()
    consume(WvletToken.COLON)
    val tpe      = nameOfType()
    val tpeArgs  = typeArgs(tpe.fullName)
    val isVarArg =
      scanner.lookAhead().token match
        case WvletToken.STAR =>
          consume(WvletToken.STAR)
          true
        case _ =>
          false

    val defaultValue =
      scanner.lookAhead().token match
        case WvletToken.EQ =>
          consume(WvletToken.EQ)
          Some(expression())
        case _ =>
          None
    var dt =
      if tpeArgs.nonEmpty then
        DataTypeParser.parse(tpe.fullName, tpeArgs)
      else if DataType.isPrimitiveTypeName(tpe.fullName) then
        DataType.getPrimitiveType(tpe.fullName)
      else
        UnresolvedType(tpe.fullName)
    dt =
      if isVarArg then
        VarArgType(dt)
      else
        dt
    // TODO check the name is a leaf name
    DefArg(Name.termName(name.leafName), dt, defaultValue, spanFrom(name.span))
  }
  end defArg

  def context(): List[DefContext] =
    scanner.lookAhead().token match
      case WvletToken.IN =>
        consume(WvletToken.IN)
        val scopes          = List.newBuilder[DefContext]
        def nextScope: Unit =
          val t = scanner.lookAhead()
          t.token match
            case WvletToken.COMMA =>
              consume(WvletToken.COMMA)
              nextScope
            case WvletToken.COLON | WvletToken.EQ | WvletToken.EXTENDS =>
            // ok
            case _ =>
              // A context is either a dialect name (in duckdb) or a catalog.schema table
              // location for schema-bound table types (in mydb.sales)
              var nameOrType: NameExpr = identifier()
              if scanner.lookAhead().token == WvletToken.DOT then
                consume(WvletToken.DOT)
                nameOrType = DotRef(
                  nameOrType,
                  identifierSingle(),
                  DataType.UnknownType,
                  spanFrom(t)
                )
                if scanner.lookAhead().token == WvletToken.DOT then
                  throw StatusCode
                    .SYNTAX_ERROR
                    .newException(
                      s"context must be a dialect name or <catalog>.<schema>: ${nameOrType
                          .fullName}",
                      t.sourceLocation
                    )
              scopes += DefContext(None, nameOrType, spanFrom(t))
              // Without a comma the list ends, as a declaration may have no body
              val next = scanner.lookAhead()
              if next.token == WvletToken.COMMA then
                nextScope
              else if next.token.isIdentifier then
                noNameWithoutComma(next)
          end match
        end nextScope
        nextScope
        scopes.result()
      case _ =>
        Nil

  /**
    * Statement repetition over an array value or the first column of a query result:
    * {{{
    *   for <identifier> in <array expression> { <statements> }
    *   for <identifier> in (<query>) { <statements> }
    *   for <identifier> in <iterable> until (<query>) { <statements> }
    * }}}
    * `until` is a soft keyword: after each iteration, the loop stops once the query returns a row.
    */
  def forLoop(): ForLoop =
    node("'for'") {
      val t    = consume(WvletToken.FOR)
      val name = identifierSingle()
      consume(WvletToken.IN)
      // `(<query>)` parses as a parenthesized sub-query expression: keep only the sub-query
      def unwrap(e: Expression): Expression =
        e match
          case ParenthesizedExpression(child, _) =>
            unwrap(child)
          case other =>
            other
      val iterable = unwrap(expression())
      val until    =
        scanner.lookAhead() match
          case t if t.token == WvletToken.IDENTIFIER && t.str == "until" =>
            consume(WvletToken.IDENTIFIER)
            unwrap(expression()) match
              case s: SubQueryExpression =>
                Some(s)
              case other =>
                throw StatusCode
                  .SYNTAX_ERROR
                  .newException(
                    s"Expected until (<query>) in a for-loop, but found: ${other.pp}",
                    other.sourceLocationOfCompilationUnit
                  )
          case _ =>
            None
      consume(WvletToken.L_BRACE)
      statementBlockDepth += 1
      val body =
        try statements()
        finally statementBlockDepth -= 1
      consume(WvletToken.R_BRACE)
      ForLoop(Name.termName(name.leafName), iterable, until, body, spanFrom(t))
    }

  // Whether the parser is inside a `transaction { … }` block, which doesn't nest
  private var inTransactionBlock = false

  /**
    * A multi-table commit, whose writes become visible together at the end of the block:
    * {{{
    *   transaction { <statements> }
    * }}}
    * `transaction` is a soft keyword, matched only at statement head before `{`.
    */
  def transactionBlock(): TransactionBlock =
    node("the transaction") {
      val t = consume(WvletToken.IDENTIFIER) // the `transaction` soft keyword
      if inTransactionBlock then
        throw StatusCode
          .SYNTAX_ERROR
          .newException("transaction blocks don't nest", t.sourceLocation)
      consume(WvletToken.L_BRACE)
      statementBlockDepth += 1
      inTransactionBlock = true
      val body =
        try
          statements()
        finally
          statementBlockDepth -= 1
          inTransactionBlock = false
      consume(WvletToken.R_BRACE)
      TransactionBlock(body, rollback = false, spanFrom(t))
    }

  def valDef(): ValDef =
    node("the 'val' definition") {
      val t    = consume(WvletToken.VAL)
      val name = identifier()

      // Check for table column syntax: val t1(id, val) = [...]
      val tableColumns: Option[List[NamedType]] =
        scanner.lookAhead().token match
          case WvletToken.L_PAREN =>
            consume(WvletToken.L_PAREN)
            val columns = namedTypes()
            consume(WvletToken.R_PAREN)
            Some(columns)
          case _ =>
            None

      val valType: Option[DataType] =
        if tableColumns.isEmpty then
          scanner.lookAhead().token match
            case WvletToken.COLON =>
              consume(WvletToken.COLON)
              Some(DataTypeParser.parseWvlet(nameOfType().fullName))
            case _ =>
              None
        else
          None

      consume(WvletToken.EQ)
      val expr     = expression()
      val exprType = expr.dataType

      // Create a SchemaType if table columns are specified
      val resolvedType =
        tableColumns match
          case Some(columns) =>
            DataType.SchemaType(
              parent = None,
              typeName = Name.typeName(name.leafName),
              columnTypes = columns
            )
          case None =>
            valType.getOrElse(exprType)

      ValDef(Name.termName(name.leafName), resolvedType, expr, spanFrom(t))
    }

  def orderExpr(input: Relation): Sort =
    node("'order by'") {
      val t = consume(WvletToken.ORDER)
      consume(WvletToken.BY)
      val items = sortItems()
      Sort(input, items, spanFrom(t))
    }

  def sortItems(): List[SortItem] =
    def sortOrder(): Option[SortOrdering] =
      scanner.lookAhead().token match
        case WvletToken.ASC =>
          consume(WvletToken.ASC)
          Some(SortOrdering.Ascending)
        case WvletToken.DESC =>
          consume(WvletToken.DESC)
          Some(SortOrdering.Descending)
        case _ =>
          None

    def nullOrder(): Option[NullOrdering] =
      scanner.lookAhead().token match
        case WvletToken.NULLS =>
          consume(WvletToken.NULLS)
          scanner.lookAhead().token match
            case WvletToken.FIRST =>
              consume(WvletToken.FIRST)
              Some(NullOrdering.NullIsFirst)
            case WvletToken.LAST =>
              consume(WvletToken.LAST)
              Some(NullOrdering.NullIsLast)
            case _ =>
              expected("'first' or 'last'", scanner.lookAhead())
        case _ =>
          None

    oneOrMore {
      val e      = expression()
      val order  = sortOrder()
      val nOrder = nullOrder()
      SortItem(e, order, nOrder, spanFrom(e.span))
    }
  end sortItems

  def query(): Relation = node {
    val t           = scanner.lookAhead()
    var r: Relation = queryBody()
    r =
      r match
        case i: RelationInspector =>
          i
        case _ =>
          Query(r, spanFrom(t))

    updateOpsIfExists(r)
  }
  end query

  /**
    * `with k: v, k2: v2` of a workspace statement. Options continue only after a comma, so the next
    * line's statement (`put 'a' to docs`) is never read as one
    */
  private def commaOptions(): List[SaveOption] =
    if scanner.lookAhead().token != WvletToken.WITH || isWithQuery then
      Nil
    else
      consume(WvletToken.WITH)
      def option(): SaveOption =
        val key = identifierSingle()
        consume(WvletToken.COLON)
        val value = expression()
        SaveOption(key, value, key.span.extendTo(value.span))
      val options = List.newBuilder[SaveOption]
      options += option()
      while scanner.lookAhead().token == WvletToken.COMMA do
        consume(WvletToken.COMMA)
        options += option()
      options.result()

  /**
    * Whether the next `with` defines a query, as in `with a as { ... }`, and doesn't start options
    */
  private def isWithQuery: Boolean =
    scanner.peekAhead(3).map(_.token) match
      case Array(_, name, next) =>
        (name.isIdentifier || name.isNonReservedKeyword) &&
        (next == WvletToken.AS || next == WvletToken.L_PAREN)
      case _ =>
        false

  private def isTransactionHead: Boolean =
    scanner.lookAhead().str == "transaction" && isNextToken(WvletToken.L_BRACE)

  /** Whether `token` comes after the next one */
  private def isNextToken(token: WvletToken): Boolean = scanner
    .peekAhead(2)
    .lift(1)
    .exists(_.token == token)

  private def saveOptions(): List[SaveOption] =
    val t = scanner.lookAhead()
    t.token match
      case WvletToken.WITH if !isWithQuery =>
        consume(WvletToken.WITH)
        val options = List.newBuilder[SaveOption]

        def nextOption(mayEnd: Boolean): Unit =
          val t = scanner.lookAhead()
          t.token match
            case WvletToken.COMMA =>
              consume(WvletToken.COMMA)
              nextOption(mayEnd = false)
            case WvletToken.IDENTIFIER if !mayEnd || isNextToken(WvletToken.COLON) =>
              val key = identifierSingle()
              consume(WvletToken.COLON)
              val value = expression()
              options += SaveOption(key, value, key.span.extendTo(value.span))
              nextOption(mayEnd = true)
            case _ =>
        // finish
        nextOption(mayEnd = false)
        options.result()
      case _ =>
        List.empty

  private def literalOrQualifiedName(): StringLiteral | QualifiedName =
    scanner.lookAhead().token match
      case s if s.isStringLiteral =>
        stringLiteral()
      case _ =>
        qualifiedId()

  /** Parse an optional column list like: append to users(id, email) */
  private def appendColumnList(): List[NameExpr] =
    if scanner.lookAhead().token == WvletToken.L_PAREN then
      consume(WvletToken.L_PAREN)
      def parseColumns(): List[NameExpr] =
        // Use tail-recursive loop to avoid StackOverflowError with many columns
        @annotation.tailrec
        def loop(acc: List[NameExpr]): List[NameExpr] =
          val id = identifier()
          scanner.lookAhead().token match
            case WvletToken.COMMA =>
              consume(WvletToken.COMMA)
              loop(id :: acc)
            case _ =>
              (id :: acc).reverse

        // Handle empty column list
        if scanner.lookAhead().token == WvletToken.R_PAREN then
          Nil
        else
          loop(Nil)

      val cols = parseColumns()
      consume(WvletToken.R_PAREN)
      cols
    else
      Nil

  def updateOpsIfExists(r: Relation): Relation = node {
    // A `{` after the save/append target means the block form: the statement carries its own
    // query, and the preceding query statement is already complete. The parsed block statement
    // is handed to statements() through pendingStatements
    val t                                                          = scanner.lookAhead()
    def flowOrBlock(makeStatement: Relation => Relation): Relation =
      if scanner.lookAhead().token == WvletToken.L_BRACE then
        noStatementInQuery(
          s"'${t.str} ... { }'",
          t,
          s"write '${t.str} to <table>' without { } to write the rows of the query before it"
        )
        pendingStatements :+= makeStatement(blockQuery())
        r
      else
        makeStatement(r)

    t.token match
      case WvletToken.SAVE =>
        consume(WvletToken.SAVE)
        scanner.lookAhead().token match
          case WvletToken.AS =>
            // from ... save as view <name>
            consume(WvletToken.AS)
            consumeViewKeyword()
            val viewName = qualifiedId()
            flowOrBlock(child => CreateView(viewName, replace = true, child, spanFrom(t)))
          case _ =>
            consume(WvletToken.TO)
            val target: StringLiteral | QualifiedName = literalOrQualifiedName()
            val ifNotExists                           = ifNotExistsModifier()
            val opts                                  = saveOptions()
            flowOrBlock(child =>
              SaveTo(child, target, opts, spanFrom(t), ifNotExists = ifNotExists)
            )
      case WvletToken.APPEND =>
        consume(WvletToken.APPEND)
        consume(WvletToken.TO)
        val target: StringLiteral | QualifiedName = literalOrQualifiedName()
        val columns                               = appendColumnList()
        val keys                                  = appendKeyColumns()
        val clauses                               = mergeClauses(keys, columns)
        flowOrBlock(child =>
          AppendTo(child, target, columns, spanFrom(t), keyColumns = keys, clauses)
        )
      case WvletToken.DELETE =>
        consume(WvletToken.DELETE)
        Delete(r, updateTargetOf(r, "delete", t), spanFrom(t))
      case WvletToken.UPDATE =>
        consume(WvletToken.UPDATE)
        val assignments = List.newBuilder[UpdateAssignment]

        def nextAssignment(): Unit =
          val it  = scanner.lookAhead()
          val col = identifier()
          consume(WvletToken.EQ)
          val value = expression()
          assignments += UpdateAssignment(col, value, spanFrom(it))
          if scanner.lookAhead().token == WvletToken.COMMA then
            consume(WvletToken.COMMA)
            nextAssignment()

        nextAssignment()
        UpdateColumns(r, updateTargetOf(r, "update", t), assignments.result(), spanFrom(t))
      case _ =>
        r
    end match
  }
  end updateOpsIfExists

  /** Parse the optional conflict keys of a keyed append: `on k1, k2` */
  private def appendKeyColumns(): List[NameExpr] =
    scanner.lookAhead().token match
      case WvletToken.ON =>
        consume(WvletToken.ON)
        val keys = List.newBuilder[NameExpr]

        def loop(): Unit =
          keys += identifier()
          if scanner.lookAhead().token == WvletToken.COMMA then
            consume(WvletToken.COMMA)
            loop()

        loop()
        keys.result()
      case _ =>
        Nil

  /**
    * The `when matched|unmatched|missing [and cond] then update ... | delete | insert [...]`
    * clauses after the keys of a keyed append
    */
  private def mergeClauses(keys: List[NameExpr], columns: List[NameExpr]): List[MergeClause] =
    val clauses = List.newBuilder[MergeClause]
    while keys.nonEmpty && scanner.lookAhead().token == WvletToken.WHEN do
      val t    = consume(WvletToken.WHEN)
      val kw   = identifier()
      val kind = MergeKind
        .values
        .find(_.keyword == kw.leafName.toLowerCase)
        .getOrElse(
          throw StatusCode
            .SYNTAX_ERROR
            .newException(
              s"Expected matched, unmatched, or missing after when, but found ${kw.leafName}",
              kw.sourceLocationOfCompilationUnit
            )
        )
      val cond =
        scanner.lookAhead().token match
          case WvletToken.AND =>
            consume(WvletToken.AND)
            Some(expression())
          case _ =>
            None
      consume(WvletToken.THEN)
      val at     = scanner.lookAhead()
      val action =
        at.token match
          case WvletToken.UPDATE =>
            consume(WvletToken.UPDATE)
            MergeAction.Update(mergeAssignments())
          case WvletToken.DELETE =>
            consume(WvletToken.DELETE)
            MergeAction.Delete
          case token if token.isIdentifier && at.str.equalsIgnoreCase("insert") =>
            identifier()
            val assignments =
              if scanner.lookAhead().token.isIdentifier && isNextToken(WvletToken.EQ) then
                mergeAssignments()
              else
                Nil
            MergeAction.Insert(assignments)
          case _ =>
            expected("'update', 'delete', or 'insert'", at)
      val clause = MergeClause(kind, cond, action, spanFrom(t))
      MergeClause.validate(clause)
      if columns.nonEmpty then
        throw StatusCode
          .SYNTAX_ERROR
          .newException(
            "A merge takes no column list: name the columns in update or insert",
            clause.sourceLocationOfCompilationUnit
          )
      clauses += clause
    end while
    clauses.result()

  end mergeClauses

  private def mergeAssignments(): List[UpdateAssignment] =
    val assignments = List.newBuilder[UpdateAssignment]

    def next(): Unit =
      val it  = scanner.lookAhead()
      val col = identifier()
      consume(WvletToken.EQ)
      val value = expression()
      assignments += UpdateAssignment(col, value, spanFrom(it))
      if scanner.lookAhead().token == WvletToken.COMMA then
        consume(WvletToken.COMMA)
        next()

    next()
    assignments.result()

  /**
    * Extract the target table of a flow-form delete/update: the input must be a chain of filtering
    * operators over a single table or file reference
    */
  private def updateTargetOf(x: Relation, op: String, t: TokenData[WvletToken]): TableOrFileName =
    x match
      case f: FilteringRelation =>
        updateTargetOf(f.child, op, t)
      case TableRef(qname: QualifiedName, _, None) =>
        qname
      case f: FileRef =>
        f.path
      case f: FileScan =>
        f.path
      case other =>
        throw StatusCode
          .SYNTAX_ERROR
          .newException(s"${op} statement can't have ${other.nodeName} operator", t.sourceLocation)

  def querySingle(): Relation = nested(querySingleBody())

  private def querySingleBody(): Relation = node {
    def readRest(input: Relation): Relation = node {
      scanner.lookAhead().token match
        case WvletToken.COMMA =>
          consume(WvletToken.COMMA)
          val rNext = relation()
          val rel   = Join(
            JoinType.ImplicitJoin,
            input,
            rNext,
            NoJoinCriteria,
            false,
            spanFrom(rNext.span)
          )
          readRest(rel)
        case _ =>
          input
    }

    var r: Relation = null
    val t           = scanner.lookAhead()
    t.token match
      case WvletToken.FROM =>
        r = fromRelation()
        r = readRest(r)
        r = queryBlock(r)
        r = readRest(r)
      case WvletToken.SELECT =>
        // select only query like select 1
        r = selectExpr(EmptyRelation(t.span))
        r = queryBlock(r)
      case WvletToken.L_BRACE =>
        // parenthesized query
        consume(WvletToken.L_BRACE)
        val q = queryBody()
        consume(WvletToken.R_BRACE)
        r = BracedRelation(q, spanFrom(t))
      case WvletToken.WITH =>
        r = withQuery()
      case _ =>
        expected("a query, such as 'from t'", t)
    r
  }

  def withQuery(): Relation =
    node("'with'") {
      def alias(): (NameExpr, Option[List[NamedType]]) =
        val name                             = identifierSingle()
        val columns: Option[List[NamedType]] =
          scanner.lookAhead().token match
            case WvletToken.L_PAREN =>
              consume(WvletToken.L_PAREN)
              val cols = namedTypes()
              consume(WvletToken.R_PAREN)
              Some(cols)
            case _ =>
              None
        (name, columns)
      end alias

      def withExpr(): AliasedRelation =
        val t = scanner.lookAhead()
        t.token match
          case WvletToken.WITH =>
            consume(WvletToken.WITH)
            val (name, columns) = alias()
            consume(WvletToken.AS)

            // with query
            val t2 = scanner.lookAhead()
            t2.token match
              case WvletToken.L_BRACE =>
                consume(WvletToken.L_BRACE)
                val q = queryBody()
                consume(WvletToken.R_BRACE)
                AliasedRelation(q, name, columns, spanFrom(t2))
                // Read next if exists
              case WvletToken.L_BRACKET =>
                val v = arrayValue()
                AliasedRelation(v, name, columns, spanFrom(t2))
              case other =>
                unexpected(t2)
          case _ =>
            unexpected(t)
      end withExpr

      val t    = scanner.lookAhead()
      val ctes = List.newBuilder[AliasedRelation]
      ctes += withExpr()
      while scanner.lookAhead().token == WvletToken.WITH do
        ctes += withExpr()
      val withStatements = ctes.result()
      val withSpan       = spanFrom(t)
      val child          = queryBody()

      def injectWithQuery(input: Relation): Relation =
        input match
          case t: TestRelation =>
            t.copy(child = injectWithQuery(t.child))
          case body =>
            val w = WithQuery(false, withStatements, body, withSpan)
            w
      end injectWithQuery

      injectWithQuery(child)
    }

  def queryBody(): Relation = node {
    queryBlock(querySingle())
  }

  def fromRelation(): Relation =
    node("'from'") {
      scanner.lookAhead().token match
        case WvletToken.FROM =>
          consume(WvletToken.FROM)
          relation()
        case _ =>
          relation()
    }

  def relation(): Relation = node {
    val r = pinnedRelation(relationPrimary())
    scanner.lookAhead().token match
      case WvletToken.AS =>
        consume(WvletToken.AS)
        tableAlias(r)
      case _ =>
        r
  }

  /**
    * `sql"..." in <connector>`: raw SQL sent to the named connector. Only raw SQL can be pinned: a
    * stored table already belongs to its connector, and a Wvlet query is pinned with `model <name>
    * in <connector>`
    */
  private def pinnedRelation(r: Relation): Relation =
    val t = scanner.lookAhead()
    if t.token != WvletToken.IN then
      r
    else
      r match
        case raw: RawSQL =>
          consume(WvletToken.IN)
          val connector = identifier()
          raw.copy(connector = Some(connector.fullName), span = raw.span.extendTo(connector.span))
        case _: TableRef | _: TableScan | _: TableFunctionCall =>
          throw StatusCode
            .SYNTAX_ERROR
            .newException(
              "A stored table runs on its own connector and can't be pinned with `in`. Qualify a " +
                "table with its connector (<connector>.<table>), pin a model where it's defined " +
                "(model <name> in <connector>), or pin raw SQL (sql\"...\" in <connector>)",
              t.sourceLocation
            )
        case _ =>
          throw StatusCode
            .SYNTAX_ERROR
            .newException(
              "Only raw SQL can be pinned inline (sql\"...\" in <connector>). To run a Wvlet " +
                "query on a connector, define it as `model <name> in <connector> = { ... }`",
              t.sourceLocation
            )

  private def partialQueryApply(input: Relation, t: TokenData[WvletToken]): Relation =
    val name = identifier()
    val args =
      scanner.lookAhead().token match
        case WvletToken.L_PAREN =>
          consume(WvletToken.L_PAREN)
          val argList = functionArgs()
          consume(WvletToken.R_PAREN)
          argList
        case _ =>
          Nil
    PartialQueryApply(input, name, args, spanFrom(t))

  /**
    * Fail at the name `t`, where only an operator fits. It may be a fragment without `apply`, an
    * alias without `as`, or an operator that is misspelled or of another language
    */
  private def failAtBareName(input: Relation, t: TokenData[WvletToken]): Nothing =
    val name                = quoted(t.span, quote = false)
    def lineOf(offset: Int) = src.offsetToLine(offset)
    val tokensAhead         = scanner.peekAhead(3)
    val next                = tokensAhead.lift(1)
    val isCall              = next.exists(_.token == WvletToken.L_PAREN)
    // Without an operand, as `x` in `from t x where a = 1`
    val isAlone = next.forall { n =>
      startsClause(n.token) || n.token == WvletToken.COMMA || n.token == WvletToken.ON ||
      // `count(` is a value, as in `selct count(*)`
      (
        WvletParser.otherOperators.contains(n.token) &&
          !tokensAhead.lift(2).exists(_.token == WvletToken.L_PAREN)
      ) || n.str == WvletParser.applyKeyword || lineOf(n.offset) != lineOf(t.offset)
    }
    val followsItem =
      lastToken.token != WvletToken.PIPE && lineOf(lastToken.offset) == lineOf(t.offset)
    val applyHint =
      if isCall then
        s"write '${WvletParser.applyKeyword} ${name}(...)' to apply a def"
      else
        s"write '${WvletParser.applyKeyword} ${name}' to apply a def"

    def fail(hint: String): Nothing = syntaxError(
      s"Expected an operator after ${quoted(lastToken.span)}, but found ${quoted(t.span)}",
      t.span,
      hint = hint
    )

    if t.str == WvletParser.applyKeyword && t.token == WvletToken.IDENTIFIER then
      syntaxError("'apply' needs the name of a def after it", t.span)

    KnownMistakes
      .wvletStepHint(t.str, hasOperand = !isAlone && !isCall)
      .foreach(hint => syntaxError(s"Wvlet has no '${name}'", t.span, hint = hint))

    if isAlone && followsItem then
      lastColumn(input).foreach { c =>
        val asHint =
          if isNamed(c) then
            ""
          else
            s"write 'as ${name}' to name the column, "
        fail(s"${asHint}add a comma before another column, or ${applyHint}")
      }
      if isTable(input) then
        val similar = keywordLike(t.str, startsStatement = false)
          .filter(WvletParser.operatorsWithoutOperand.contains)
          .map(k => s". Did you mean '${k}'?")
          .getOrElse("")
        fail(
          s"write 'as ${name}' to name the table, or ${applyHint.stripPrefix("write ")}${similar}"
        )

    val similar =
      if isCall then
        None
      else
        keywordLike(t.str, startsStatement = false).orElse(
          // A statement may start on the next line
          Option.when(!followsItem)(keywordLike(t.str, startsStatement = true)).flatten
        )
    similar match
      case Some(k) if isAlone =>
        fail(s"did you mean '${k}'? Or ${applyHint}")
      case Some(k) =>
        syntaxError(s"Unexpected '${name}'", t.span, hint = s"did you mean '${k}'?")
      case None if isAlone || isCall =>
        fail(applyHint)
      case None =>
        fail("")

  end failAtBareName

  /** The column that the text of `r` ends with, if its last operator lists columns */
  private def lastColumn(r: Relation): Option[Attribute] =
    r match
      case p: Project =>
        p.selectItems.lastOption
      case d: Distinct =>
        d.selectItems.lastOption
      case a: AddColumnsToRelation =>
        a.newColumns.lastOption
      case p: PrependColumnsToRelation =>
        p.newColumns.lastOption
      case a: Agg =>
        a.selectItems.lastOption
      case _ =>
        None

  /** Whether `as` can't name the column: it has a name already, or stands for all columns */
  private def isNamed(c: Attribute): Boolean =
    c match
      case SingleColumn(name, expr, _) =>
        expr.isInstanceOf[Wildcard] || (!name.isEmpty && name.ne(expr))
      case _ =>
        true

  /** Whether the text of `r` ends with a table that `as` could name */
  private def isTable(r: Relation): Boolean =
    r match
      case j: Join =>
        j.cond == NoJoinCriteria && isTable(j.right)
      case _: AliasedRelation =>
        false
      case _: UnaryRelation =>
        r.isInstanceOf[BracedRelation]
      case _ =>
        true

  def queryBlock(input: Relation): Relation = node {
    @scala.annotation.tailrec
    def loop(r: Relation): Relation =
      queryBlockSingle(r) match
        case next if next eq r =>
          r
        case next =>
          loop(next)
    loop(input)
  }

  // A new operator also goes into CompletionPosition: queryOperators, and operatorTokens or, without
  // operands, completeWords. If it reads columns, into MemberReceiver.expressionOperators too
  def queryBlockSingle(input: Relation): Relation = node {
    val t = scanner.lookAhead()
    t.token match
      case WvletToken.PIPE =>
        consume(WvletToken.PIPE)
        queryBlockSingle(input)
      case WvletToken.LEFT | WvletToken.RIGHT | WvletToken.INNER | WvletToken.FULL | WvletToken
            .CROSS | WvletToken.ASOF | WvletToken.JOIN =>
        join(input)
      case WvletToken.WHERE =>
        consume(WvletToken.WHERE)
        val cond = reading("'where'")(booleanExpression())
        Filter(input, cond, spanFrom(t))
      case WvletToken.ADD =>
        addColumnsExpr(input)
      case WvletToken.EXCLUDE =>
        excludeColumnExpr(input)
      case WvletToken.RENAME =>
        renameColumnOrStatement(input)
      case WvletToken.SHIFT =>
        shiftColumnsExpr(input)
      case WvletToken.GROUP =>
        groupByExpr(input)
      case WvletToken.AGG =>
        aggExpr(input)
      case WvletToken.COUNT =>
        countExpr(input)
      case WvletToken.PIVOT =>
        pivotExpr(input)
      case WvletToken.UNPIVOT =>
        unpivotExpr(input)
      case WvletToken.SELECT =>
        selectExpr(input)
      case WvletToken.LIMIT =>
        limitExpr(input)
      case WvletToken.ORDER =>
        orderExpr(input)
      case WvletToken.TEST =>
        testExpr(input)
      case WvletToken.DESCRIBE if !scanner.peekAhead(2).lift(1).exists(_.token.isIdentifier) =>
        consume(WvletToken.DESCRIBE)
        Describe(input, spanFrom(t))
      case WvletToken.SAMPLE =>
        sampleExpr(input)
      case WvletToken.CONCAT =>
        consume(WvletToken.CONCAT)
        val right =
          scanner.lookAhead().token match
            case WvletToken.L_BRACE =>
              val s = consume(WvletToken.L_BRACE)
              val r = queryBody()
              consume(WvletToken.R_BRACE)
              BracedRelation(r, spanFrom(s))
            case _ =>
              queryBody()
        Concat(input, right, spanFrom(t))
      case WvletToken.INTERSECT | WvletToken.EXCEPT =>
        consume(t.token)
        val isDistinct: Boolean =
          scanner.lookAhead().token match
            case WvletToken.ALL =>
              consume(WvletToken.ALL)
              false
            case _ =>
              true
        val right = fromRelation()
        val rel   =
          t.token match
            case WvletToken.INTERSECT =>
              Intersect(input, right, isDistinct, spanFrom(t))
            case WvletToken.EXCEPT =>
              Except(input, right, isDistinct, spanFrom(t))
            case _ =>
              unexpected(t)
        rel
      case WvletToken.DEDUP =>
        consume(WvletToken.DEDUP)
        Dedup(input, spanFrom(t))
      case WvletToken.DEBUG =>
        debugExpr(input)
      // Flow operators
      case WvletToken.ROUTE =>
        flowRouteExpr(input)
      case WvletToken.FORK =>
        flowForkExpr(input)
      case WvletToken.WAIT =>
        flowWaitExpr(input)
      case WvletToken.ACTIVATE =>
        flowActivateExpr(input)
      case WvletToken.ACTIVITY =>
        flowActivityExpr(input)
      case WvletToken.FOR if scanner.peekAhead(2).lift(1).exists(_.token == WvletToken.EACH) =>
        forEachFanOutExpr(input)
      case WvletToken.END =>
        flowEndExpr(input)
      case WvletToken.R_ARROW =>
        flowJumpExpr(input)
      case WvletToken.IDENTIFIER
          if t.str == "cast" && scanner.peekAhead(2).lift(1).exists(_.token == WvletToken.AS) =>
        consume(WvletToken.IDENTIFIER)
        consume(WvletToken.AS)
        val target = qualifiedId()
        CastAs(input, target, spanFrom(t))
      case WvletToken.IDENTIFIER if isExtendHead =>
        // A next `extend <name> as ...` statement ends the query
        input
      case WvletToken.IDENTIFIER
          if isPutHead || isRemoveHead || isResolveHead || isAbortHead || isPickHead ||
            isRebaseHead =>
        input
      case WvletToken.IDENTIFIER if isTransactionHead && lastToken.token != WvletToken.PIPE =>
        input
      case id if id.isIdentifier && WvletParser.statementHeadSoftKeywords.contains(t.str) =>
        // Soft statement heads (`table <name> = { ... }`, `reshape <name> { ... }`) terminate
        // the query: they start a new statement
        input
      case WvletToken.IDENTIFIER
          if t.str == WvletParser.applyKeyword &&
            scanner.peekAhead(2).lift(1).exists(_.token.isIdentifier) =>
        consume(WvletToken.IDENTIFIER)
        partialQueryApply(input, t)
      case id if id.isIdentifier =>
        failAtBareName(input, t)
      case _ =>
        input
    end match
  }

  def join(input: Relation): Relation = node {
    val isAsOfJoin =
      scanner.lookAhead().token match
        case WvletToken.ASOF =>
          consume(WvletToken.ASOF)
          true
        case _ =>
          false

    val t = scanner.lookAhead()
    t.token match
      case WvletToken.CROSS =>
        consume(WvletToken.CROSS)
        consume(WvletToken.JOIN)
        val right = relation()
        Join(JoinType.CrossJoin, input, right, NoJoinCriteria, isAsOfJoin, spanFrom(t))
      case WvletToken.JOIN =>
        consume(WvletToken.JOIN)
        val right  = relation()
        val joinOn = joinCriteria()
        Join(JoinType.InnerJoin, input, right, joinOn, isAsOfJoin, spanFrom(t))
      case WvletToken.LEFT | WvletToken.RIGHT | WvletToken.INNER | WvletToken.FULL =>
        val joinType =
          t.token match
            case WvletToken.LEFT =>
              JoinType.LeftOuterJoin
            case WvletToken.RIGHT =>
              JoinType.RightOuterJoin
            case WvletToken.INNER =>
              JoinType.InnerJoin
            case WvletToken.FULL =>
              JoinType.FullOuterJoin
            case _ =>
              unexpected(t)
        consume(t.token)
        consume(WvletToken.JOIN)
        val right  = relation()
        val joinOn = joinCriteria()
        Join(joinType, input, right, joinOn, isAsOfJoin, spanFrom(t))
      case _ =>
        expected("'join'", t)
    end match
  }

  def joinCriteria(): JoinCriteria =
    node("the join condition") {
      val t = scanner.lookAhead()
      t.token match
        case WvletToken.ON =>
          consume(WvletToken.ON)
          val cond = booleanExpression()
          cond match
            case i: Identifier =>
              val joinKeys = List.newBuilder[NameExpr]
              joinKeys += i

              def nextKey: Unit =
                val la = scanner.lookAhead()
                la.token match
                  case WvletToken.COMMA =>
                    consume(WvletToken.COMMA)
                    val k = identifier()
                    joinKeys += k
                    nextKey
                  case other =>
              // stop the search
              nextKey
              JoinUsing(joinKeys.result(), spanFrom(t))
            case _ =>
              JoinOn(cond, spanFrom(t))
        case _ =>
          NoJoinCriteria
    }

  /**
    * Parses an optional `to left` or `to right` direction, used by `add` and `shift`. Returns true
    * for left, and `defaultLeft` when no direction is given.
    */
  private def toLeftOrRight(defaultLeft: Boolean): Boolean =
    scanner.lookAhead().token match
      case WvletToken.TO =>
        consume(WvletToken.TO)
        val tt = scanner.lookAhead()
        tt.token match
          case WvletToken.LEFT =>
            consume(WvletToken.LEFT)
            true
          case WvletToken.RIGHT =>
            consume(WvletToken.RIGHT)
            false
          case _ =>
            expected("'left' or 'right'", tt)
      case _ =>
        defaultLeft

  /**
    * Parses `add exprs`, `add to right exprs`, and `add to left exprs`. Columns go to the right by
    * default; `add to left` places them before the input columns.
    */
  def addColumnsExpr(input: Relation): Relation =
    node("'add'") {
      val t      = consume(WvletToken.ADD)
      val toLeft = toLeftOrRight(defaultLeft = false)
      val items  = itemsOf(t)(selectItems())
      if toLeft then
        PrependColumnsToRelation(input, items, spanFrom(t))
      else
        AddColumnsToRelation(input, items, spanFrom(t))
    }

  def excludeColumnExpr(input: Relation): ExcludeColumnsFromRelation =
    node("'exclude'") {
      val t     = consume(WvletToken.EXCLUDE)
      val items = itemsOf(t)(columnList())
      ExcludeColumnsFromRelation(input, items, spanFrom(t))
    }

  private def consumeComma(): Boolean =
    val isComma = scanner.lookAhead().token == WvletToken.COMMA
    if isComma then
      consume(WvletToken.COMMA)
    isComma

  /** One or more items. Each comma needs an item after it */
  private def oneOrMore[A](item: => A): List[A] =
    val items = List.newBuilder[A]
    items += item
    while consumeComma() do
      items += item
    items.result()

  /**
    * Items separated by commas; a trailing comma is allowed. An item needs a comma before it, since
    * a name on the next line applies a query fragment
    */
  private def commaSeparated[A](canStart: WvletToken => Boolean)(item: () => A): List[A] =
    val items = List.newBuilder[A]
    var more  = true
    while more do
      val t = scanner.lookAhead().token
      if t == WvletToken.COMMA then
        consume(WvletToken.COMMA)
      else if t.isQueryDelimiter || !canStart(t) then
        more = false
      else
        items += item()
        more = scanner.lookAhead().token == WvletToken.COMMA
        if more then
          consume(WvletToken.COMMA)
    items.result()

  /** The items of the operator `op`, which needs at least one */
  private def itemsOf[A](op: TokenData[WvletToken])(items: List[A]): List[A] =
    if items.isEmpty then
      val end  = lastToken.offset + lastToken.length
      val name = src.getContent.slice(op.offset, end).mkString.stripSuffix(",").trim
      syntaxError(
        s"'${name}' needs at least one item after it",
        op.span,
        hint = reservedWordHint(scanner.lookAhead(), Some(lastToken))
      )
    items

  /** Fail at the name `t` if it is on the line of the item before it */
  private def noNameWithoutComma(t: TokenData[WvletToken], hint: String = ""): Unit =
    if src.offsetToLine(t.offset) == src.offsetToLine(lastToken.offset) then
      syntaxError(s"Expected ',' before ${quoted(t.span)}", t.span, hint = hint)

  /** Names separated by commas. A keyword that isn't reserved is a name after a comma, too */
  private def nameList[A](item: () => A): List[A] =
    commaSeparated(t => t.tokenType != TokenType.Keyword || t.isNonReservedKeyword)(item)

  private def columnList(): List[Identifier] = nameList(() => identifierSingle())

  /** The rest of a column name that starts with `name`: `id`, or `t.id` */
  private def qualifiedColumn(name: QualifiedName): QualifiedName =
    val t = scanner.lookAhead()
    t.token match
      case WvletToken.DOT =>
        consume(WvletToken.DOT)
        val column = identifierSingle()
        qualifiedColumn(DotRef(name, column, DataType.UnknownType, spanFrom(name.span)))
      case _ =>
        name

  /**
    * `rename` after a query is both the column-rename operator (`rename col as alias`) and the head
    * of the rename statements (`rename table t to u`, `rename schema s to u`). Disambiguate after
    * the first identifier: `as` continues the column operator; a further identifier after
    * `table`/`schema` is a rename statement. A query block cannot return a statement, so the parsed
    * statement is handed to statements() through pendingStatements and the query ends here.
    */
  def renameColumnOrStatement(input: Relation): Relation =
    val t     = consume(WvletToken.RENAME)
    val first = scanner.lookAhead()
    first.token match
      case id if id.isName =>
        val name              = identifierSingle()
        val next              = scanner.lookAhead()
        val isRenameStatement =
          (name.leafName == "table" || name.leafName == "schema") && next.token.isName
        if isRenameStatement then
          noStatementInQuery(s"'rename ${name.leafName}'", t, "write it after the query")
          val target = qualifiedId()
          consume(WvletToken.TO)
          val newName = qualifiedId()
          pendingStatements :+= (
            if name.leafName == "table" then
              AlterTable(target, false, List(RenameTableOp(newName, spanFrom(t))), spanFrom(t))
            else
              RenameDatabase(target, newName, spanFrom(t))
          )
          input
        else
          val column = qualifiedColumn(name)
          consume(WvletToken.AS)
          val alias = identifierSingle()
          val items = List.newBuilder[Alias]
          items += Alias(alias, column, spanFrom(first))

          def nextItem(): Unit =
            val tk = scanner.lookAhead()
            tk.token match
              case WvletToken.COMMA =>
                consume(WvletToken.COMMA)
                val it = scanner.lookAhead()
                val n  = qualifiedColumn(identifierSingle())
                consume(WvletToken.AS)
                val a = identifierSingle()
                items += Alias(a, n, spanFrom(it))
                nextItem()
              case _ =>
          // finish
          nextItem()
          RenameColumnsFromRelation(input, items.result(), spanFrom(t))
        end if
      case _ =>
        expected("a column name", first)
    end match
  end renameColumnOrStatement

  def shiftColumnsExpr(input: Relation): ShiftColumns =
    node("'shift'") {
      val t = consume(WvletToken.SHIFT)

      val isLeftShift = toLeftOrRight(defaultLeft = true)

      val items =
        itemsOf(t) {
          nameList(() => qualifiedColumn(identifierSingle()))
        }
      ShiftColumns(input, isLeftShift, items, spanFrom(t))
    }

  def groupByExpr(input: Relation): GroupBy =
    node("'group by'") {
      val t = consume(WvletToken.GROUP)
      consume(WvletToken.BY)
      // With no keys, all rows are one group. SQL's HAVING without GROUP BY is converted to this
      val items = groupByItemList()
      GroupBy(input, items, spanFrom(t))
    }

  def aggExpr(input: Relation): Agg =
    node("'agg'") {
      def findGroupingKeys(r: Relation): List[GroupingKey] =
        r match
          case g: GroupBy =>
            GroupedRows.keysOf(g.groupingKeys)
          case f: FilteringRelation =>
            findGroupingKeys(f.child)
          case _ =>
            Nil
      end findGroupingKeys

      val t            = consume(WvletToken.AGG)
      val groupingKeys = findGroupingKeys(input)
        .zipWithIndex
        .map { case (g, i) =>
          val key = UnquotedIdentifier(s"_${i + 1}", g.span)
          SingleColumn(key, key, g.span)
        }
      // report _1, _2, agg_expr...
      val items = itemsOf(t)(selectItems())
      Agg(input, groupingKeys, items, spanFrom(t))
    }

  def countExpr(input: Relation): Count = node {
    val t = consume(WvletToken.COUNT)
    Count(input, spanFrom(t))
  }

  def pivotExpr(input: Relation): Pivot =
    node("'pivot'") {
      def pivotValues: List[Literal] =
        val values = List.newBuilder[Literal]

        def nextValue: Unit =
          val t = scanner.lookAhead()
          t.token match
            case WvletToken.COMMA =>
              consume(WvletToken.COMMA)
              nextValue
            case WvletToken.R_PAREN =>
            // ok
            case _ =>
              val e = literal()
              values += e
              endOfItem(WvletToken.R_PAREN)
              nextValue
        end nextValue

        nextValue
        values.result()
      end pivotValues

      def pivotKey(): PivotKey =
        val t      = scanner.lookAhead()
        val name   = identifierSingle()
        val values =
          scanner.lookAhead().token match
            case WvletToken.IN =>
              consume(WvletToken.IN)
              consume(WvletToken.L_PAREN)
              val values = pivotValues
              consume(WvletToken.R_PAREN)
              values
            case _ =>
              Nil
        PivotKey(name, values, spanFrom(t))

      // A name on the next line, or after `apply`, is a query fragment
      def noNameAfterKeys(): Unit =
        val t = scanner.lookAhead()
        if t.token.isIdentifier && t.str != WvletParser.applyKeyword &&
          lastToken.token != WvletToken.COMMA
        then
          noNameWithoutComma(t, "add a comma between two keys, or 'apply' before a def")

      val t = consume(WvletToken.PIVOT)
      consume(WvletToken.ON)
      val keys = itemsOf(t)(nameList(() => pivotKey()))
      noNameAfterKeys()

      val groupByItems =
        scanner.lookAhead().token match
          case WvletToken.GROUP =>
            val g = consume(WvletToken.GROUP)
            consume(WvletToken.BY)
            itemsOf(g)(groupByItemList())
          case _ =>
            Nil
      Pivot(input, keys, groupByItems, spanFrom(t))
    }

  def unpivotExpr(input: Relation): Unpivot =
    node("'unpivot'") {
      def unpivotKey(): UnpivotKey =
        val startSpan = scanner.lookAhead().span
        // Check if FOR token appears first (optional value column syntax)
        val (valueColumn, unpivotColumn) =
          val valueCol =
            scanner.lookAhead().token match
              case WvletToken.FOR =>
                None
              case _ =>
                Some(identifierSingle())
          consume(WvletToken.FOR)
          val unpivotCol = identifierSingle()
          (valueCol, unpivotCol)

        consume(WvletToken.IN)
        consume(WvletToken.L_PAREN)
        val targetColumns = oneOrMore(identifierSingle())
        consume(WvletToken.R_PAREN)
//      val includeNulls =
//        scanner.lookAhead().token match
//          case WvletToken.WITH =>
//            consume(WvletToken.WITH)
//            consume(WvletToken.NULLS)
//            true
//          case _ =>
//            false
        UnpivotKey(
          valueColumn,
          unpivotColumn,
          targetColumns,
          // includeNulls,
          spanFrom(startSpan)
        )
      end unpivotKey

      val t   = consume(WvletToken.UNPIVOT)
      val key = unpivotKey()
      Unpivot(input, key, spanFrom(t))
    }

  def groupByItemList(): List[GroupingKey] =
    commaSeparated(_.canStartSelectItem) { () =>
      val t    = scanner.lookAhead()
      val item = selectItem()
      UnresolvedGroupingKey(item.nameExpr, item.expr, spanFrom(t))
    }

  def selectExpr(input: Relation): Relation =
    node("'select'") {
      val t             = consume(WvletToken.SELECT)
      def proj: Project =
        val items = itemsOf(t)(selectItems())
        Project(input, items, spanFrom(t))

      scanner.lookAhead().token match
        case WvletToken.DISTINCT =>
          val t1 = consume(WvletToken.DISTINCT)
          Distinct(proj, t1.span)
        case WvletToken.AS =>
          // select as
          consume(WvletToken.AS)
          val alias = identifier()
          val rel   = SelectAsAlias(input, alias, spanFrom(t))
          rel
        case _ =>
          proj
    }

  def selectItems(): List[Attribute] = commaSeparated(_.canStartSelectItem)(() => selectItem())

  /** `name = value`, where the value is the whole rest of the item: `is_long = a.length > 6` */
  private def assignment(): (Identifier, Expression) =
    val name = identifierSingle()
    consumeEquals()
    val value = expression()
    (name, value)

  private def consumeEquals(): Unit =
    val t = consume(WvletToken.EQ)
    if scanner.lookAhead().token == WvletToken.EQ then
      syntaxError("'= =' is not an operator", t.span, hint = "write '='")

  def selectItem(): SingleColumn = node {
    val t = scanner.lookAhead()

    def selectItemWithAlias(item: Expression): SingleColumn =
      scanner.lookAhead().token match
        case WvletToken.AS =>
          consume(WvletToken.AS)
          val alias = identifier()
          SingleColumn(alias, item, spanFrom(t))
        case _ =>
          item match
            case i: Identifier =>
              // Propagate the column name for a single column reference
              SingleColumn(i, i, spanFrom(t))
            case _ =>
              SingleColumn(EmptyName, item, spanFrom(t))

    t.token match
      case id if id.isName && isNextToken(WvletToken.EQ) =>
        val (name, value) = assignment()
        val next          = scanner.lookAhead()
        if next.token == WvletToken.AS then
          syntaxError(
            s"The column already has the name ${name.leafName}",
            next.span,
            hint = "write (a = b) as c to name a comparison"
          )
        SingleColumn(name, value, spanFrom(t))
      case _ =>
        selectItemWithAlias(expression())
  }

  def window(): Option[Window] =
    def partitionKeys(): List[Expression] =
      val keys = List.newBuilder[Expression]
      var more = true
      while more &&
        !Set(WvletToken.R_PAREN, WvletToken.ORDER, WvletToken.ROWS).contains(
          scanner.lookAhead().token
        )
      do
        keys += expression()
        more = consumeComma()
      keys.result()

    def partitionBy(): List[Expression] =
      scanner.lookAhead().token match
        case WvletToken.PARTITION =>
          consume(WvletToken.PARTITION)
          consume(WvletToken.BY)
          val first = scanner.lookAhead()
          val keys  = partitionKeys()
          if keys.isEmpty then
            expected("a partition key", first)
          keys
        case _ =>
          Nil

    def orderBy(): List[SortItem] =
      scanner.lookAhead().token match
        case WvletToken.ORDER =>
          consume(WvletToken.ORDER)
          consume(WvletToken.BY)
          sortItems()
        case _ =>
          Nil

    def integer(): Long =
      val t    = scanner.lookAhead()
      val expr = expression()
      expr match
        case l: LongLiteral =>
          l.value
        case ArithmeticUnaryExpr(sign, l: LongLiteral, _) =>
          sign match
            case Sign.Positive | Sign.NoSign =>
              l.value
            case Sign.Negative =>
              -l.value
        case _ =>
          expected("an integer", t)

    def frameBound(n: Long): FrameBound =
      if n == 0 then
        FrameBound.CurrentRow
      else if n < 0 then
        FrameBound.Preceding(-n)
      else
        FrameBound.Following(n)

    def windowFrame(): Option[WindowFrame] =
      val t = scanner.lookAhead()
      t.token match
        case WvletToken.ROWS =>
          consume(WvletToken.ROWS)
          consume(WvletToken.L_BRACKET)
          val frameStart: FrameBound =
            val t = scanner.lookAhead()
            t.token match
              case WvletToken.COMMA =>
                FrameBound.UnboundedPreceding
              case _ =>
                frameBound(integer())

          consume(WvletToken.COMMA)

          val frameEnd: FrameBound =
            val t = scanner.lookAhead()
            t.token match
              case WvletToken.R_BRACKET =>
                FrameBound.UnboundedFollowing
              case _ =>
                frameBound(integer())
          consume(WvletToken.R_BRACKET)
          Some(WindowFrame(FrameType.RowsFrame, frameStart, frameEnd, spanFrom(t)))
        case _ =>
          // TODO Support range frames, parsing `range` as a soft keyword (it is also a function name)
          None
      end match
    end windowFrame

    scanner.lookAhead().token match
      case WvletToken.OVER =>
        val t = consume(WvletToken.OVER)
        consume(WvletToken.L_PAREN)
        val partition = partitionBy()
        val order     = orderBy()
        val frame     = windowFrame()
        consume(WvletToken.R_PAREN)
        Some(Window(partition, order, frame, spanFrom(t)))
      case _ =>
        None

  end window

  def limitExpr(input: Relation): Relation =
    node("'limit'") {
      val t = consume(WvletToken.LIMIT)
      expression() match
        case n: LongLiteral =>
          Limit(input, n, spanFrom(t))
        case e =>
          // A val, model argument, or def parameter is bound later; GenSQL.expand folds it
          UnresolvedLimit(input, e, spanFrom(t))
    }

  def testExpr(input: Relation): Relation =
    node("'test'") {
      val t    = consume(WvletToken.TEST)
      val item = expression()
      TestRelation(input, item, spanFrom(t))
    }

  def sampleExpr(input: Relation): Sample =
    node("'sample'") {
      def samplingSize: SamplingSize =
        val t = scanner.lookAhead()
        t.token match
          case WvletToken.INTEGER_LITERAL =>
            val n  = consume(WvletToken.INTEGER_LITERAL)
            val t2 = scanner.lookAhead()
            t2.token match
              case WvletToken.MOD =>
                consume(WvletToken.MOD)
                SamplingSize.Percentage(doubleValue(n))
              case _ =>
                SamplingSize.Rows(intValue(n))
          case WvletToken.DOUBLE_LITERAL | WvletToken.FLOAT_LITERAL | WvletToken.DECIMAL_LITERAL =>
            val n = consume(t.token)
            consume(WvletToken.MOD)
            SamplingSize.Percentage(doubleValue(n))
          case _ =>
            expected("a number of rows, or a percentage", t)
      end samplingSize

      val t  = consume(WvletToken.SAMPLE)
      val st = scanner.lookAhead()
      st.token match
        case WvletToken.IDENTIFIER =>
          consume(WvletToken.IDENTIFIER)
          val method: Option[SamplingMethod] = Try(SamplingMethod.valueOf(st.str.toLowerCase))
            .toOption
            .orElse {
              throw StatusCode
                .SYNTAX_ERROR
                .newException(
                  s"Unknown sampling method '${st.str}'. Use one of ${SamplingMethod
                      .values
                      .mkString(", ")}",
                  st.sourceLocation
                )
            }
          consume(WvletToken.L_PAREN)
          val size = samplingSize
          if method.contains(SamplingMethod.rendezvous) then
            rendezvousSample(input, size, t)
          else
            consume(WvletToken.R_PAREN)
            Sample(input, method, size, spanFrom(t))
        case WvletToken.INTEGER_LITERAL =>
          val size = samplingSize
          Sample(input, None, size, spanFrom(t))
        case WvletToken.FLOAT_LITERAL | WvletToken.DOUBLE_LITERAL | WvletToken.DECIMAL_LITERAL =>
          val size = samplingSize
          // Use system sampling by default for percentage sampling
          Sample(input, Some(SamplingMethod.system), size, spanFrom(t))
        case _ =>
          expected("a number of rows, a percentage, or a sampling method", st)
      end match
    }

  /**
    * The rest of `sample rendezvous(p%[, seed = n]) by key, ...` or `sample rendezvous(k[, seed =
    * n]) by key, ...` after the sampling size: the optional seed, the closing parenthesis, and the
    * sampling keys
    */
  private def rendezvousSample(input: Relation, size: SamplingSize, t: TokenData[WvletToken]) =
    size match
      case _: SamplingSize.Percentage | _: SamplingSize.Rows =>
      case _                                                 =>
        throw StatusCode
          .SYNTAX_ERROR
          .newException(
            "rendezvous sampling takes a percentage or a row count, e.g., sample rendezvous(10%) by user_id",
            t.sourceLocation
          )
    val seed =
      scanner.lookAhead().token match
        case WvletToken.COMMA =>
          consume(WvletToken.COMMA)
          val name = consume(WvletToken.IDENTIFIER)
          if name.str != "seed" then
            expected("'seed'", name)
          consume(WvletToken.EQ)
          val negative =
            scanner.lookAhead().token match
              case WvletToken.MINUS =>
                consume(WvletToken.MINUS)
                true
              case _ =>
                false
          val lit = consume(WvletToken.INTEGER_LITERAL)
          val n   = lit
            .str
            .replace("_", "")
            .toLongOption
            .getOrElse {
              throw StatusCode
                .SYNTAX_ERROR
                .newException(s"Invalid seed: ${lit.str}", lit.sourceLocation)
            }
          if negative then
            -n
          else
            n
        case _ =>
          0L
    consume(WvletToken.R_PAREN)
    consume(WvletToken.BY)
    val keys = ListBuffer(expression())
    while scanner.lookAhead().token == WvletToken.COMMA do
      consume(WvletToken.COMMA)
      keys += expression()
    Sample(input, Some(SamplingMethod.rendezvous), size, spanFrom(t), keys.toList, seed)

  end rendezvousSample

  def debugExpr(input: Relation): Debug = nested(debugBlock(input))

  private def debugBlock(input: Relation): Debug = node {
    def loop(r: Relation): Relation =
      scanner.lookAhead().token match
        case WvletToken.R_BRACE =>
          r
        case WvletToken.PIPE =>
          consume(WvletToken.PIPE)
          loop(r)
        case t if isQueryDelimiter(t) =>
          r
        case _ =>
          val next =
            scanner.lookAhead().token match
              case WvletToken.SAVE | WvletToken.APPEND | WvletToken.DELETE =>
                updateOpsIfExists(r)
              case _ =>
                queryBlockSingle(r)
          if r eq next then
            r
          else
            loop(next)
    end loop

    val t = consume(WvletToken.DEBUG)
    consume(WvletToken.L_BRACE)
    val debugRel = loop(input)
    consume(WvletToken.R_BRACE)

    Debug(input, debugExpr = debugRel, spanFrom(t))
  }

  def relationPrimary(): Relation = node {
    val t = scanner.lookAhead()
    t.token match
      case id if id.isName =>
        val tableOrFunctionName = qualifiedId()
        scanner.lookAhead().token match
          case WvletToken.L_PAREN =>
            // table function
            consume(WvletToken.L_PAREN)
            val args = functionArgs(isNamed = true)
            consume(WvletToken.R_PAREN)
            changesOf(tableOrFunctionName, args, spanFrom(t.span))
              .orElse(workspaceReadOf(tableOrFunctionName, args, spanFrom(t.span)))
              .getOrElse(TableFunctionCall(tableOrFunctionName, args, spanFrom(t.span)))
          case _ =>
            val pin = tablePin(branches = true)
            TableRef(tableOrFunctionName, spanFrom(t.span), pin)
      case WvletToken.SELECT | WvletToken.FROM | WvletToken.L_BRACE =>
        querySingle()
      case s if s.isStringLiteral =>
        val path = stringLiteral()
        FileRef(path, spanFrom(t))
      case i if i.isInterpolatedStringPrefix && t.str == "sql" =>
        val rawSQL = interpolatedString()
        RawSQL(rawSQL, spanFrom(t))
      case i if i.isInterpolatedStringPrefix && t.str == FlowShell.Prefix =>
        shellOutsideStage(t)
      case i if i.isInterpolatedStringPrefix && t.str == "json" =>
        val rawJSON = interpolatedString()
        RawJSON(rawJSON, spanFrom(t))
      case WvletToken.BACKQUOTE_INTERPOLATION_PREFIX if t.str == "s" =>
        val tableRef = interpolatedBackquoteString()
        TableRef(tableRef, spanFrom(t))
      case WvletToken.L_BRACKET =>
        arrayValue()
      case _ =>
        expected("a table, a model, a file, or a query", t)
    end match
  }

  def expression(): Expression = node {
    booleanExpression()
  }

  // Boolean and arithmetic operators parse with standard precedence, each level
  // left-associative: OR < AND < NOT < comparison/IS/IN/LIKE/BETWEEN < +,- < *,/,% < unary +/-
  def booleanExpression(): Expression = node {
    var expr     = andExpression()
    var continue = true
    while continue do
      val t = scanner.lookAhead()
      t.token match
        case WvletToken.OR =>
          consume(WvletToken.OR)
          expr = Or(expr, andExpression(), spanFrom(t))
        case _ =>
          continue = false
    expr
  }

  private def andExpression(): Expression = node {
    var expr     = notExpression()
    var continue = true
    while continue do
      val t = scanner.lookAhead()
      t.token match
        case WvletToken.AND =>
          consume(WvletToken.AND)
          expr = And(expr, notExpression(), spanFrom(t))
        case _ =>
          continue = false
    expr
  }

  private def notExpression(): Expression = node {
    val t = scanner.lookAhead()
    t.token match
      case WvletToken.EXCLAMATION | WvletToken.NOT =>
        consume(t.token)
        Not(valueExpression(), spanFrom(t))
      case _ =>
        valueExpression()
  }

  def valueExpression(): Expression = node {
    valueExpressionRest(additiveExpression())
  }

  private def additiveExpression(): Expression = node {
    var expr     = multiplicativeExpression()
    var continue = true
    while continue do
      val t = scanner.lookAhead()
      t.token match
        case WvletToken.PLUS =>
          consume(WvletToken.PLUS)
          expr = ArithmeticBinaryExpr(
            BinaryExprType.Add,
            expr,
            multiplicativeExpression(),
            spanFrom(t)
          )
        case WvletToken.MINUS =>
          consume(WvletToken.MINUS)
          expr = ArithmeticBinaryExpr(
            BinaryExprType.Subtract,
            expr,
            multiplicativeExpression(),
            spanFrom(t)
          )
        case _ =>
          continue = false
    expr
  }

  private def multiplicativeExpression(): Expression = node {
    var expr     = unaryExpression()
    var continue = true
    while continue do
      val t = scanner.lookAhead()
      t.token match
        case WvletToken.STAR =>
          consume(WvletToken.STAR)
          expr = ArithmeticBinaryExpr(BinaryExprType.Multiply, expr, unaryExpression(), spanFrom(t))
        case WvletToken.DIV =>
          consume(WvletToken.DIV)
          expr = ArithmeticBinaryExpr(BinaryExprType.Divide, expr, unaryExpression(), spanFrom(t))
        case WvletToken.MOD =>
          consume(WvletToken.MOD)
          expr = ArithmeticBinaryExpr(BinaryExprType.Modulus, expr, unaryExpression(), spanFrom(t))
        case _ =>
          continue = false
    expr
  }

  private def unaryExpression(): Expression = node {
    val t = scanner.lookAhead()
    t.token match
      case WvletToken.PLUS =>
        consume(WvletToken.PLUS)
        ArithmeticUnaryExpr(Sign.Positive, nested(unaryExpression()), spanFrom(t))
      case WvletToken.MINUS =>
        consume(WvletToken.MINUS)
        ArithmeticUnaryExpr(Sign.Negative, nested(unaryExpression()), spanFrom(t))
      case _ =>
        primaryExpression()
  }

  @scala.annotation.tailrec
  final def valueExpressionRest(expr: Expression): Expression = node {
    val t = scanner.lookAhead()
    t.token match
      case WvletToken.EQ =>
        consumeEquals()
        val right = additiveExpression()
        valueExpressionRest(Eq(expr, right, spanFrom(t)))
      case WvletToken.NEQ =>
        consume(WvletToken.NEQ)
        val right = additiveExpression()
        valueExpressionRest(NotEq(expr, right, spanFrom(t)))
      case WvletToken.IS =>
        consume(WvletToken.IS)
        scanner.lookAhead().token match
          case WvletToken.NOT =>
            consume(WvletToken.NOT)
            val right = additiveExpression()
            valueExpressionRest(NotEq(expr, right, spanFrom(t)))
          case _ =>
            val right = additiveExpression()
            valueExpressionRest(Eq(expr, right, spanFrom(t)))
      case WvletToken.LT =>
        consume(WvletToken.LT)
        val right = additiveExpression()
        valueExpressionRest(LessThan(expr, right, spanFrom(t)))
      case WvletToken.GT =>
        consume(WvletToken.GT)
        val right = additiveExpression()
        valueExpressionRest(GreaterThan(expr, right, spanFrom(t)))
      case WvletToken.LTEQ =>
        consume(WvletToken.LTEQ)
        val right = additiveExpression()
        valueExpressionRest(LessThanOrEq(expr, right, spanFrom(t)))
      case WvletToken.GTEQ =>
        consume(WvletToken.GTEQ)
        val right = additiveExpression()
        valueExpressionRest(GreaterThanOrEq(expr, right, spanFrom(t)))
      case WvletToken.IN =>
        consume(WvletToken.IN)
        val valueList = inExprList()
        val in        =
          expr match
            case RowConstructor(_, _) =>
              TupleIn(expr, valueList, spanFrom(t))
            case _ =>
              In(expr, valueList, spanFrom(t))
        valueExpressionRest(in)
      case WvletToken.LIKE =>
        consume(WvletToken.LIKE)
        val right  = additiveExpression()
        val escape = parseEscapeClause()
        valueExpressionRest(Like(expr, right, escape, spanFrom(t)))
      case WvletToken.NOT =>
        consume(WvletToken.NOT)
        val t2 = scanner.lookAhead()
        t2.token match
          case WvletToken.LIKE =>
            consume(WvletToken.LIKE)
            val right  = additiveExpression()
            val escape = parseEscapeClause()
            valueExpressionRest(NotLike(expr, right, escape, spanFrom(t)))
          case WvletToken.IN =>
            consume(WvletToken.IN)
            val valueList = inExprList()
            val notIn     =
              expr match
                case RowConstructor(_, _) =>
                  TupleNotIn(expr, valueList, spanFrom(t))
                case _ =>
                  NotIn(expr, valueList, spanFrom(t))
            valueExpressionRest(notIn)
          case other =>
            expected("'like', 'in', or 'between'", t2)
      case WvletToken.BETWEEN =>
        consume(WvletToken.BETWEEN)
        val left = additiveExpression()
        consume(WvletToken.AND)
        val right = additiveExpression()
        valueExpressionRest(Between(expr, left, right, spanFrom(t)))
      case WvletToken.SHOULD =>
        consume(WvletToken.SHOULD)
        val not =
          scanner.lookAhead().token match
            case WvletToken.NOT =>
              consume(WvletToken.NOT)
              true
            case _ =>
              false
        val testType =
          scanner.lookAhead().token match
            case WvletToken.BE =>
              consume(WvletToken.BE)
              val next = scanner.lookAhead()
              // Not a keyword: columns may have this name
              if next.token == WvletToken.IDENTIFIER && next.str == "exactly" then
                consume(WvletToken.IDENTIFIER)
                if not then
                  TestType.ShouldNotBeExactly
                else
                  TestType.ShouldBeExactly
              else if not then
                TestType.ShouldNotBe
              else
                TestType.ShouldBe
            case WvletToken.CONTAIN =>
              consume(WvletToken.CONTAIN)
              if not then
                TestType.ShouldNotContain
              else
                TestType.ShouldContain
            case _ =>
              expected("'be' or 'contain'", t)
        val isContain = testType == TestType.ShouldContain || testType == TestType.ShouldNotContain
        rowBagAllowed = !isContain && scanner.lookAhead().token == WvletToken.L_BRACE
        val right = booleanExpression()
        ShouldExpr(testType, left = expr, right, spanFrom(t))
      case _ =>
        expr
    end match
  }

  def primaryExpression(): Expression = nested(primaryExpressionBody())

  private def primaryExpressionBody(): Expression = node {
    val t                = scanner.lookAhead()
    val expr: Expression =
      t.token match
        case WvletToken.THIS =>
          consume(WvletToken.THIS)
          This(DataType.UnknownType, spanFrom(t))
        case WvletToken.UNDERSCORE =>
          consume(WvletToken.UNDERSCORE)
          ContextInputRef(DataType.UnknownType, spanFrom(t))
        case WvletToken.NULL | WvletToken.TRUE | WvletToken.FALSE | WvletToken.INTEGER_LITERAL |
            WvletToken.DOUBLE_LITERAL | WvletToken.FLOAT_LITERAL | WvletToken.DECIMAL_LITERAL |
            WvletToken.EXP_LITERAL | WvletToken.SINGLE_QUOTE_STRING | WvletToken
              .DOUBLE_QUOTE_STRING | WvletToken.TRIPLE_QUOTE_STRING =>
          literal()
        case WvletToken.CASE =>
          val cases                          = List.newBuilder[WhenClause]
          var elseClause: Option[Expression] = None

          def nextCase: Unit =
            val t = scanner.lookAhead()
            t.token match
              case WvletToken.WHEN =>
                consume(WvletToken.WHEN)
                val cond = booleanExpression()
                consume(WvletToken.THEN)
                val thenExpr = expression()
                cases += WhenClause(cond, thenExpr, spanFrom(t))
                nextCase
              case WvletToken.ELSE =>
                consume(WvletToken.ELSE)
                val elseExpr = expression()
                elseClause = Some(elseExpr)
              case _ =>
          // done
          end nextCase

          consume(WvletToken.CASE)
          val target =
            scanner.lookAhead().token match
              case WvletToken.WHEN =>
                None
              case other =>
                Some(expression())
          if scanner.lookAhead().token != WvletToken.WHEN then
            expected("'when'", scanner.lookAhead())
          nextCase
          CaseExpr(target, cases.result(), elseClause, spanFrom(t))
        case WvletToken.EXISTS =>
          consume(WvletToken.EXISTS)
          consume(WvletToken.L_BRACE)
          val q = queryBody()
          consume(WvletToken.R_BRACE)
          Exists(SubQueryExpression(q, q.span), spanFrom(t))
        case WvletToken.IF =>
          consume(WvletToken.IF)
          val cond = reading("the 'if' expression")(booleanExpression())
          consume(WvletToken.THEN)
          val thenExpr = expression()
          consume(WvletToken.ELSE)
          val elseExpr = expression()
          IfExpr(cond, thenExpr, elseExpr, spanFrom(t))
        case i if i.isInterpolatedStringPrefix && t.str == FlowShell.Prefix =>
          shellOutsideStage(t)
        case i if i.isInterpolatedStringPrefix =>
          // Read the string first: `sql"... ${x"` is an unclosed string, not a prefix x
          val str = interpolatedString()
          if t.str != "sql" && t.str != "s" then
            syntaxError(
              s"Unknown string prefix '${t.str}'",
              t.span,
              hint = "write s\"...\" for a string with ${...} in it, or sql\"...\" for raw SQL"
            )
          str
        case WvletToken.FROM =>
          val q: Relation = querySingle()
          SubQueryExpression(q, spanFrom(t))
        case WvletToken.L_BRACE =>
          val lt      = consume(WvletToken.L_BRACE)
          val mayRows = rowBagAllowed
          rowBagAllowed = false
          val t2 = scanner.lookAhead()
          t2.token match
            case WvletToken.L_BRACKET if mayRows =>
              rowBag(lt)
            case WvletToken.FROM =>
              val q = queryBody()
              consume(WvletToken.R_BRACE)
              SubQueryExpression(q, t2.span)
            case _ =>
              val value = struct(lt)
              // Also `{,}`
              if mayRows && value.fields.isEmpty then
                throw StatusCode.SYNTAX_ERROR.newException("Use [] for no rows", lt.sourceLocation)
              value
        case WvletToken.L_PAREN =>
          consume(WvletToken.L_PAREN)
          val exprs = List.newBuilder[Expression]

          // Parse first expression
          val firstExpr = expression()
          exprs += firstExpr

          // Check if there are more expressions (comma-separated)
          def nextExpression: Boolean =
            scanner.lookAhead().token match
              case WvletToken.COMMA =>
                consume(WvletToken.COMMA)
                val expr = expression()
                exprs += expr
                nextExpression
              case WvletToken.R_PAREN =>
                true
              case _ =>
                false

          if !nextExpression then
            // If nextExpression returned false, we encountered an unexpected token
            val t2 = scanner.lookAhead()
            expectedToken(WvletToken.R_PAREN, t2)
          consume(WvletToken.R_PAREN)
          val args = exprs.result()

          val t3 = scanner.lookAhead()
          t3.token match
            case WvletToken.R_ARROW if args.forall(_.isInstanceOf[Identifier]) && !isRouteArrow =>
              // Lambda - only if all expressions are identifiers
              consume(WvletToken.R_ARROW)
              val body = expression()
              LambdaExpr(args.map(_.asInstanceOf[Identifier]), body, spanFrom(t))
            case _ if args.size == 1 =>
              ParenthesizedExpression(args.head, spanFrom(t))
            case _ =>
              RowConstructor(args, spanFrom(t))
        case WvletToken.L_BRACKET =>
          array()
        case WvletToken.MAP =>
          map()
        case id if id.isIdentifier =>
          identifier()
        case WvletToken.STAR =>
          identifier()
        case t if t.isNonReservedKeyword =>
          // For count(*), concat(...) expressions
          identifier()
        case WvletToken.BACKQUOTE_INTERPOLATION_PREFIX if t.str == "s" =>
          syntaxError(
            "An interpolated name can't be used as a column",
            t.span,
            hint = "write it after the name of its table, as in t.s`col_${i}`"
          )
        case _ =>
          expected("a value", t)
    primaryExpressionRest(expr)

  }

  private def parseEscapeClause(): Option[Expression] =
    if scanner.lookAhead().token == WvletToken.ESCAPE then
      consume(WvletToken.ESCAPE)
      Some(valueExpression())
    else
      None

  def inExprList(): List[Expression] =
    val exprs = List.newBuilder[Expression]
    consume(WvletToken.L_PAREN)
    while scanner.lookAhead().token != WvletToken.R_PAREN do
      if scanner.lookAhead().token == WvletToken.COMMA then
        consume(WvletToken.COMMA)
      else
        exprs += valueExpression()
        endOfItem(WvletToken.R_PAREN)
    consume(WvletToken.R_PAREN)
    exprs.result()

  def arrayValue(): Values = node {
    val t      = consume(WvletToken.L_BRACKET)
    val values = List.newBuilder[ArrayConstructor]

    def nextValue: Unit =
      val t = scanner.lookAhead()
      t.token match
        case WvletToken.COMMA =>
          consume(WvletToken.COMMA)
          nextValue
        case WvletToken.R_BRACKET =>
        // ok
        case WvletToken.L_BRACKET =>
          values += array()
          endOfItem(WvletToken.R_BRACKET)
          nextValue
        case _ =>
          expected("',' or ']'", t)

    nextValue
    consume(WvletToken.R_BRACKET)
    Values(values.result(), EmptyRelationType, spanFrom(t))
  }

  def array(): ArrayConstructor =
    node("the list") {
      val t        = consume(WvletToken.L_BRACKET)
      val elements = List.newBuilder[Expression]

      def nextElement: Unit =
        val t = scanner.lookAhead()
        t.token match
          case WvletToken.COMMA =>
            consume(WvletToken.COMMA)
            nextElement
          case WvletToken.R_BRACKET =>
          // ok
          case _ =>
            elements += expression()
            endOfItem(WvletToken.R_BRACKET)
            nextElement

      nextElement
      consume(WvletToken.R_BRACKET)
      ArrayConstructor(elements.result(), spanFrom(t))
    }

  // Whether the next brace may start the rows of a test in any order
  private var rowBagAllowed = false

  /** The rest of rows in any order `{[1], [2]}` */
  private def rowBag(lBraceToken: TokenData[WvletToken]): RowBag = node {
    val rows          = List.newBuilder[ArrayConstructor]
    def nextRow: Unit =
      val t = scanner.lookAhead()
      t.token match
        case WvletToken.L_BRACKET =>
          rows += array()
          if scanner.lookAhead().token == WvletToken.COMMA then
            consume(WvletToken.COMMA)
            nextRow
        case WvletToken.R_BRACE =>
        // A trailing comma
        case _ =>
          throw StatusCode
            .SYNTAX_ERROR
            .newException("Rows in any order must be lists: {[1, 'a'], [2, 'b']}", t.sourceLocation)
    nextRow
    consume(WvletToken.R_BRACE)
    RowBag(rows.result(), spanFrom(lBraceToken))
  }

  def struct(lBraceToken: TokenData[WvletToken]): StructValue =
    node("the struct value") {
      val fields = List.newBuilder[StructField]

      def nextField: Unit =
        val t = scanner.lookAhead()
        t.token match
          case WvletToken.COMMA =>
            consume(WvletToken.COMMA)
            nextField
          case WvletToken.R_BRACE =>
          // ok
          case s if s.isStringLiteral =>
            val name = consumeToken().str
            consume(WvletToken.COLON)
            val value = expression()
            fields += StructField(name, value, spanFrom(t))
            endOfItem(WvletToken.R_BRACE)
            nextField
          case s if s.isStringStart || s.isNonReservedKeyword =>
            val name = identifier()
            consume(WvletToken.COLON)
            val value = expression()
            fields += StructField(name.fullName, value, spanFrom(t))
            endOfItem(WvletToken.R_BRACE)
            nextField
          case _ =>
            expected("a field name", t)

      nextField
      consume(WvletToken.R_BRACE)
      StructValue(fields.result(), spanFrom(lBraceToken))
    }

  /** A name in double quotes is a string, and a number, true, false, or null is that value */
  private def mapKey(): Expression =
    val t = scanner.lookAhead()
    t.token match
      // literal() would take the colon after the key for that of a type
      case WvletToken.INTEGER_LITERAL =>
        consumeToken()
        Literal.ofInteger(removeUnderscore(t.str), t.str, spanFrom(t))
      case WvletToken.TRUE =>
        consumeToken()
        TrueLiteral(spanFrom(t))
      case WvletToken.FALSE =>
        consumeToken()
        FalseLiteral(spanFrom(t))
      case WvletToken.NULL =>
        consumeToken()
        NullLiteral(spanFrom(t))
      case _ =>
        identifier()

  def map(): MapValue =
    node("the map value") {
      val entries = List.newBuilder[MapEntry]

      def nextEntry: Unit =
        val t = scanner.lookAhead()
        t.token match
          case WvletToken.COMMA =>
            consume(WvletToken.COMMA)
            nextEntry
          case WvletToken.R_BRACE =>
          // ok
          case _ =>
            val key = mapKey()
            consume(WvletToken.COLON)
            val value = expression()
            entries += MapEntry(key, value, spanFrom(t))
            endOfItem(WvletToken.R_BRACE)
            nextEntry

      val t = consume(WvletToken.MAP)
      consume(WvletToken.L_BRACE)
      nextEntry
      consume(WvletToken.R_BRACE)
      MapValue(entries.result(), spanFrom(t))
    }

  def dataType(): DataType =
    val tpe    = nameOfType().fullName
    val params = typeArgs(tpe)
    DataTypeParser.parse(tpe, params)

  def literal(): Literal = node {

    def literalRest(l: Literal): Literal =
      scanner.lookAhead().token match
        case WvletToken.COLON =>
          consume(WvletToken.COLON)
          val tpe = dataType()
          GenericLiteral(tpe, l, l.span)
        case _ =>
          l

    val t = consumeToken()
    val l =
      t.token match
        case WvletToken.NULL =>
          NullLiteral(spanFrom(t))
        case WvletToken.TRUE =>
          TrueLiteral(spanFrom(t))
        case WvletToken.FALSE =>
          FalseLiteral(spanFrom(t))
        case WvletToken.INTEGER_LITERAL =>
          Literal.ofInteger(removeUnderscore(t.str), t.str, spanFrom(t))
        case WvletToken.DOUBLE_LITERAL =>
          DoubleLiteral(doubleValue(t), t.str, spanFrom(t))
        case WvletToken.FLOAT_LITERAL =>
          DoubleLiteral(floatValue(t), t.str, spanFrom(t))
        case WvletToken.DECIMAL_LITERAL =>
          DecimalLiteral(removeUnderscore(t.str), t.str, spanFrom(t))
        case WvletToken.EXP_LITERAL =>
          DoubleLiteral(doubleValue(t), t.str, spanFrom(t))
        case WvletToken.SINGLE_QUOTE_STRING =>
          SingleQuoteString(t.str, spanFrom(t))
        case WvletToken.DOUBLE_QUOTE_STRING =>
          DoubleQuoteString(t.str, spanFrom(t))
        case WvletToken.TRIPLE_QUOTE_STRING =>
          TripleQuoteString(t.str, spanFrom(t))
        case _ =>
          expected("a literal value", t)

    literalRest(l)
  }

  def interpolatedString(): InterpolatedString =
    node("the string") {
      val prefix        = consumeToken()
      val isTripleQuote =
        prefix.token match
          case WvletToken.TRIPLE_QUOTE_INTERPOLATION_PREFIX =>
            true
          case WvletToken.STRING_INTERPOLATION_PREFIX =>
            false
          case _ =>
            unexpected(prefix)
      val prefixNode = ResolvedIdentifier(prefix.str, NoType, prefix.span)
      val parts      = List.newBuilder[Expression]

      def nextPart(): Unit =
        val t = scanner.lookAhead()
        t.token match
          case WvletToken.STRING_PART =>
            val part = consume(WvletToken.STRING_PART)
            parts += StringPart(part.str, part.span)
            nextPart()
          case WvletToken.DOLLAR =>
            consume(WvletToken.DOLLAR)
            consume(WvletToken.L_BRACE)
            val expr = expression()
            consume(WvletToken.R_BRACE)
            parts += expr
            nextPart()
          case _ =>

      if scanner.lookAhead().token == WvletToken.STRING_PART then
        nextPart()
      else if scanner.lookAhead().token.isStringLiteral then
        val part = consumeToken()
        parts += StringPart(part.str, part.span)

      InterpolatedString(
        prefixNode,
        parts.result(),
        // The others are SQL, JSON, and commands
        if prefix.str == "s" then
          DataType.StringType
        else
          DataType.UnknownType
        ,
        isTripleQuote = isTripleQuote,
        spanFrom(prefix),
        isFromStdLib = unit.isPreset
      )
    }

  def interpolatedBackquoteString(): BackquoteInterpolatedIdentifier = node {
    val prefix     = consume(WvletToken.BACKQUOTE_INTERPOLATION_PREFIX)
    val prefixNode = ResolvedIdentifier(prefix.str, NoType, prefix.span)
    val parts      = List.newBuilder[Expression]

    def nextPart(): Unit =
      val t = scanner.lookAhead()
      t.token match
        case WvletToken.STRING_PART =>
          val part = consume(WvletToken.STRING_PART)
          parts += StringPart(part.str, part.span)
          nextPart()
        case WvletToken.DOLLAR =>
          consume(WvletToken.DOLLAR)
          consume(WvletToken.L_BRACE)
          val expr = expression()
          consume(WvletToken.R_BRACE)
          parts += expr
          nextPart()
        case _ =>

    while scanner.lookAhead().token == WvletToken.STRING_PART do
      nextPart()
    BackquoteInterpolatedIdentifier(
      prefixNode,
      parts.result(),
      DataType.UnknownType,
      spanFrom(prefix)
    )
  }

  def nameExpression(): NameExpr = node {
    primaryExpression() match
      case n: NameExpr =>
        n
      case other =>
        syntaxError(s"Expected a name, but found ${quoted(other.span)}", other.span)
  }

  @scala.annotation.tailrec
  final def primaryExpressionRest(expr: Expression): Expression = node {
    val t = scanner.lookAhead()
    t.token match
      case WvletToken.DOT =>
        consume(WvletToken.DOT)
        val next = identifier()
        scanner.lookAhead().token match
          case WvletToken.L_PAREN =>
            val sel  = DotRef(expr, next, DataType.UnknownType, spanFrom(t))
            val p    = consume(WvletToken.L_PAREN)
            val args = functionArgs()
            consume(WvletToken.R_PAREN)
            val w = window()
            val f = FunctionApply(sel, args, w, None, None, p.span)
            primaryExpressionRest(f)
          case _ =>
            primaryExpressionRest(DotRef(expr, next, DataType.UnknownType, spanFrom(t)))
      case WvletToken.L_PAREN =>
        expr match
          case n: NameExpr
              if n.nameParts.size == 1 && !n.isInstanceOf[BackQuotedIdentifier] &&
                (n.leafName.equalsIgnoreCase("cast") || n.leafName.equalsIgnoreCase("try_cast")) =>
            // SQL-style cast(x as type), the same as x::type
            consume(WvletToken.L_PAREN)
            val e = expression()
            consume(WvletToken.AS)
            val tpe = dataType()
            consume(WvletToken.R_PAREN)
            primaryExpressionRest(
              Cast(e, tpe, tryCast = n.leafName.equalsIgnoreCase("try_cast"), spanFrom(n.span))
            )
          case n: NameExpr =>
            consume(WvletToken.L_PAREN)
            val args = functionArgs()
            consume(WvletToken.R_PAREN)
            // Global function call
            val w = window()
            val f = FunctionApply(n, args, w, None, None, spanFrom(t))
            primaryExpressionRest(f)
          case _ =>
            syntaxError(s"${quoted(expr.span)} is not the name of a function", expr.span)
      case WvletToken.L_BRACKET =>
        consume(WvletToken.L_BRACKET)
        val index = expression()
        consume(WvletToken.R_BRACKET)
        primaryExpressionRest(ArrayAccess(expr, index, spanFrom(t)))
      case WvletToken.R_ARROW if expr.isIdentifier && !isRouteArrow =>
        noJumpWithoutPipe()
        consume(WvletToken.R_ARROW)
        val body = expression()
        primaryExpressionRest(
          LambdaExpr(args = List(expr.asInstanceOf[Identifier]), body, spanFrom(t))
        )
      case WvletToken.OVER =>
        window() match
          case Some(w) =>
            primaryExpressionRest(WindowApply(expr, w, None, spanFrom(t)))
          case None =>
            expr
      case WvletToken.DOUBLE_COLON =>
        consume(WvletToken.DOUBLE_COLON)
        val tpe = dataType()
        primaryExpressionRest(Cast(expr, tpe, tryCast = false, spanFrom(t)))
      case _ =>
        expr
    end match
  }

  /**
    * `show diff in docs from version a [to version b]`: the net path changes of a workspace, read
    * as `changes(docs, from: a, to: b, net: true)`
    */
  private def showDiff(t: TokenData[WvletToken]): LogicalPlan =
    def expected(): Nothing =
      throw StatusCode
        .SYNTAX_ERROR
        .newException(
          "Expected show diff in <workspace> from version <a> [to version <b>]",
          t.sourceLocation
        )
    def versionAfter(word: WvletToken): Option[Long] =
      if scanner.lookAhead().token != word then
        None
      else
        consume(word)
        val v = scanner.lookAhead()
        if !(v.token == WvletToken.IDENTIFIER && v.str == "version") then
          expected()
        consume(WvletToken.IDENTIFIER)
        expression() match
          case l: LongLiteral =>
            Some(l.value)
          case _ =>
            expected()
    if scanner.lookAhead().token != WvletToken.IN then
      expected()
    consume(WvletToken.IN)
    val ws   = qualifiedId()
    val from = versionAfter(WvletToken.FROM).getOrElse(expected())
    val to   = versionAfter(WvletToken.TO)
    val ref  = TableRef(ws, spanFrom(t), Some(TablePin.Changes(from, to, net = true)))
    Query(queryBlock(ref), spanFrom(t))

  end showDiff

  /**
    * `files(docs[, '<glob>'])`, `read_text(docs[, '<glob>'])`, `read_bytes(...)`, or `blame(...)`:
    * the entries of a workspace, or its text files' lines, a read of it pinned to
    * [[TablePin.Files]]. None for another call
    */
  private def workspaceReadOf(
      name: QualifiedName,
      args: List[FunctionArg],
      span: Span
  ): Option[TableRef] =
    val content =
      name.fullName.toLowerCase match
        case "files" =>
          Some(None)
        case "read_text" =>
          Some(Some("text"))
        case "read_bytes" =>
          Some(Some("base64"))
        case "blame" =>
          Some(Some("blame"))
        case _ =>
          None
    (content, args) match
      case (Some(c), FunctionArg(None, ws: QualifiedName, _, _, _, _) :: rest) =>
        val glob =
          rest match
            case Nil =>
              None
            case FunctionArg(None, g: StringLiteral, _, _, _, _) :: Nil =>
              Some(g.unquotedValue)
            case other =>
              throw StatusCode
                .SYNTAX_ERROR
                .newException(
                  s"${name.fullName}() takes a workspace and a glob: " +
                    s"${name.fullName}(docs, '**/*.md')",
                  other.head.sourceLocationOfCompilationUnit
                )
        Some(TableRef(ws, span, Some(TablePin.Files(glob, c))))
      case _ =>
        None

  end workspaceReadOf

  /**
    * `changes(t, from: 120[, to: 130][, net: true][, key: [c1, c2]])`: the row changes of table
    * `t`, a read of `t` pinned to [[TablePin.Changes]]. None when the call isn't one, such as a
    * model or function named `changes` called without a table and `from:`
    */
  private def changesOf(
      name: QualifiedName,
      args: List[FunctionArg],
      span: Span
  ): Option[TableRef] =
    def named(n: String) = args.find(_.name.exists(_.name.equalsIgnoreCase(n)))
    (
      name.fullName.equalsIgnoreCase("changes"),
      args.headOption,
      named("from").orElse(named("since"))
    ) match
      case (true, Some(FunctionArg(None, table: QualifiedName, _, _, _, _)), Some(_)) =>
        def version(a: FunctionArg): Long =
          a.value match
            case l: LongLiteral =>
              l.value
            case other =>
              throw StatusCode
                .SYNTAX_ERROR
                .newException(
                  s"changes() takes a version number for ${a.name.get.name}, not ${other}",
                  other.sourceLocationOfCompilationUnit
                )
        val known = Set("from", "since", "to", "net", "key")
        args
          .tail
          .find(a => a.name.forall(n => !known(n.name.toLowerCase)))
          .foreach { a =>
            throw StatusCode
              .SYNTAX_ERROR
              .newException(
                "changes() takes a table, then from: or since:, to:, net:, and key:",
                a.sourceLocationOfCompilationUnit
              )
          }
        val net = named("net").exists(
          _.value match
            case _: TrueLiteral =>
              true
            case _: FalseLiteral =>
              false
            case other =>
              throw StatusCode
                .SYNTAX_ERROR
                .newException(
                  s"changes() takes true or false for net, not ${other}",
                  other.sourceLocationOfCompilationUnit
                )
        )
        def column(e: Expression): String =
          e match
            // `:`, `,`, and `@` delimit the engine's key of the read
            case n: NameExpr if n.nameParts.size == 1 && !n.leafName.exists(":,@".contains(_)) =>
              n.leafName
            case other =>
              throw StatusCode
                .SYNTAX_ERROR
                .newException(
                  s"changes() takes column names for key, not ${other}",
                  other.sourceLocationOfCompilationUnit
                )
        val key = named("key")
          .toSeq
          .flatMap(
            _.value match
              case a: ArrayConstructor =>
                a.values.map(column)
              case other =>
                Seq(column(other))
          )
        val since = named("since").map { a =>
          a.value match
            case FunctionApply(
                  n: NameExpr,
                  List(FunctionArg(None, s: StringLiteral, _, _, _, _)),
                  _,
                  _,
                  _,
                  _
                ) if n.leafName == "subscription" =>
              s.unquotedValue
            case other =>
              throw StatusCode
                .SYNTAX_ERROR
                .newException(
                  s"changes() takes subscription '<name>' for since, not ${other}",
                  other.sourceLocationOfCompilationUnit
                )
        }
        if since.isDefined == named("from").isDefined then
          throw StatusCode
            .SYNTAX_ERROR
            .newException(
              "changes() takes either from: <version> or since: subscription '<name>'",
              args.head.sourceLocationOfCompilationUnit
            )
        val pin = TablePin.Changes(
          named("from").map(version).getOrElse(0L),
          named("to").map(version),
          net,
          key,
          since
        )
        Some(TableRef(table, span, Some(pin)))
      case _ =>
        None
    end match

  end changesOf

  /**
    * @param isNamed
    *   true where `x = v` always names an argument (table functions and flows). Otherwise it is a
    *   comparison, unless the called definition turns out to have a parameter x
    */
  def functionArgs(isNamed: Boolean = false): List[FunctionArg] =
    val args = List.newBuilder[FunctionArg]
    var more = scanner.lookAhead().token != WvletToken.R_PAREN
    while more do
      args += functionArg(isNamed)
      more = scanner.lookAhead().token == WvletToken.COMMA
      if more then
        consume(WvletToken.COMMA)
        more = scanner.lookAhead().token != WvletToken.R_PAREN
    args.result()

  def functionArg(isNamed: Boolean, isDistinct: Boolean = false): FunctionArg = node {
    val t = scanner.lookAhead()
    t.token match
      case WvletToken.DISTINCT =>
        consume(WvletToken.DISTINCT)
        functionArg(isNamed, isDistinct = true)
      case id
          if isNamed &&
            (id.isName || id == WvletToken.FROM || id == WvletToken.TO) &&
            isNextToken(WvletToken.COLON) =>
        // `x: v` names an argument of a table function call; `from` and `to` may be names here
        val name = consumeToken()
        consume(WvletToken.COLON)
        // peekAhead starts at the pending lookahead token, so read one first
        scanner.lookAhead()
        val next  = scanner.peekAhead(2)
        val value =
          if next
              .headOption
              .exists(n => n.token == WvletToken.IDENTIFIER && n.str == "subscription") &&
            next.lift(1).exists(_.token.isStringLiteral)
          then
            // `since: subscription 'etl'` of changes()
            val s = consumeToken()
            FunctionApply(
              NameExpr.fromString("subscription", s.span),
              List(FunctionArg(None, stringLiteral(), false, Nil, spanFrom(s))),
              None,
              None,
              None,
              spanFrom(s)
            )
          else
            expression()
        FunctionArg(Some(Name.termName(name.str)), value, isDistinct, Nil, spanFrom(t))
      case id if isNamed && id.isName && isNextToken(WvletToken.EQ) =>
        val (name, value) = assignment()
        FunctionArg(Some(Name.termName(name.leafName)), value, isDistinct, Nil, spanFrom(t))
      case id if id.isName =>
        // `x is null` is also parsed as Eq, but doesn't name an argument
        val hasName = isNextToken(WvletToken.EQ)
        expression() match
          case i: Identifier
              if scanner.lookAhead().token == WvletToken.R_DOUBLE_ARROW ||
                scanner.lookAhead().token == WvletToken.COLON_EQ =>
            // `x => v` and `x := v` always name an argument
            consumeToken()
            val v = expression()
            FunctionArg(Some(Name.termName(i.leafName)), v, isDistinct, Nil, spanFrom(t))
          case e @ Eq(i: Identifier, _, _) if hasName =>
            val paramName = Some(Name.termName(i.leafName))
            FunctionArg(None, e, isDistinct, Nil, spanFrom(t), paramName)
          case e =>
            FunctionArg(None, e, isDistinct, Nil, spanFrom(t))
      case _ =>
        FunctionArg(None, expression(), isDistinct, Nil, spanFrom(t))
    end match
  }

  /**
    * qualifiedId := identifier ('.' identifier)*
    */
  def qualifiedId(): QualifiedName = node {
    dotRef(identifier())
  }

  /**
    * dotRef := ('.' identifier)*
    * @param expr
    * @return
    */
  def dotRef(expr: QualifiedName): QualifiedName = node {
    val token = scanner.lookAhead()
    token.token match
      case WvletToken.DOT =>
        consume(WvletToken.DOT)
        scanner.lookAhead().token match
          case WvletToken.STAR =>
            val t = consume(WvletToken.STAR)
            DotRef(expr, Wildcard(spanFrom(t)), DataType.UnknownType, spanFrom(token))
          case _ =>
            val id = identifier()
            dotRef(DotRef(expr, id, DataType.UnknownType, spanFrom(token)))
      case _ =>
        expr
  }

  def stringLiteral(): StringLiteral = node {
    val t = consumeToken()
    t.token match
      case WvletToken.SINGLE_QUOTE_STRING =>
        SingleQuoteString(t.str, t.span)
      case WvletToken.DOUBLE_QUOTE_STRING =>
        DoubleQuoteString(t.str, t.span)
      case WvletToken.TRIPLE_QUOTE_STRING =>
        TripleQuoteString(t.str, t.span)
      case other =>
        expected("text in quotes", t)
  }

end WvletParser
