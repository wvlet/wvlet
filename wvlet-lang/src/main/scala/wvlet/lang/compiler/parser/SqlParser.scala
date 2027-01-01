package wvlet.lang.compiler.parser

import scala.collection.mutable
import scala.annotation.tailrec
import scala.collection.mutable.ListBuffer
import wvlet.uni.util.SourceCode
import wvlet.lang.compiler.parser.Tokens.removeUnderscore
import wvlet.lang.access.Grantee
import wvlet.lang.access.Privilege
import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.codegen.QualifyRewrite
import wvlet.lang.compiler.codegen.SqlGenerator
import wvlet.lang.compiler.parser.SqlToken.EOF
import wvlet.lang.compiler.parser.SqlToken.ROW
import wvlet.lang.compiler.parser.SqlToken.STAR
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.TermName
import wvlet.lang.model.DataType
import wvlet.lang.model.RelationType
import wvlet.lang.model.DataType.EmptyRelationType
import wvlet.lang.model.DataType.IntConstant
import wvlet.lang.model.DataType.IntType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.TimestampField
import wvlet.lang.model.DataType.TimestampType
import wvlet.lang.model.DataType.TypeParameter
import wvlet.lang.model.DataType.UnresolvedTypeParameter
import wvlet.lang.model.expr.*
import wvlet.lang.model.expr.JsonObjectModifier.ABSENT_ON_NULL
import wvlet.lang.model.expr.NameExpr.EmptyName
import wvlet.lang.model.plan.*
import wvlet.lang.compiler.transform.MergePlan
import wvlet.lang.model.plan.Lateral
import wvlet.lang.model.plan.ShowType
import wvlet.lang.model.plan.TableRef
import wvlet.lang.model.plan.Unnest
import wvlet.lang.model.plan.Values
import wvlet.uni.log.LogSupport

class SqlParser(unit: CompilationUnit, isContextUnit: Boolean = false)
    extends SyntaxErrorReporter[SqlToken]:
  import SqlParser.*

  given src: SourceFile                  = unit.sourceFile
  given compilationUnit: CompilationUnit = unit

  private var scanner = newScanner(0)

  private def newScanner(startFrom: Int): SqlScanner = SqlScanner(
    unit.sourceFile,
    ScannerConfig(
      startFrom = startFrom,
      skipComments = true,
      // enable debug only for the context unit
      debugScanner = isContextUnit
    )
  )

  override protected def sourceFile: SourceFile = unit.sourceFile

  override protected def isEndOfFile(token: SqlToken): Boolean = token == SqlToken.EOF

  override protected def tokensBefore(offset: Int): IndexedSeq[TokenData[SqlToken]] =
    val s = SqlScanner(unit.sourceFile, ScannerConfig(skipComments = true, reportErrorToken = true))
    Iterator
      .continually(s.nextToken())
      .takeWhile(t => t.token != SqlToken.EOF && t.offset < offset)
      .toIndexedSeq

  override protected def bracketOf(token: SqlToken): Option[Char] =
    token match
      case SqlToken.L_PAREN | SqlToken.R_PAREN | SqlToken.L_BRACKET | SqlToken.R_BRACKET | SqlToken
            .L_BRACE | SqlToken.R_BRACE =>
        Some(token.str.head)
      case _ =>
        None

  override protected def describe(token: SqlToken): String =
    token match
      case SqlToken.EOF =>
        "the end of the query"
      case SqlToken.IDENTIFIER | SqlToken.BACK_QUOTED_IDENTIFIER | SqlToken.DOUBLE_QUOTE_STRING =>
        "a name"
      case SqlToken.INTEGER_LITERAL =>
        "an integer"
      case SqlToken.SINGLE_QUOTE_STRING =>
        "text in single quotes"
      case t =>
        s"'${t.str.toUpperCase}'"

  override protected def isReservedWord(token: SqlToken): Boolean = token.isReservedKeyword

  override protected def quotedName(word: String): String = s"\"${word}\""

  override protected def operatorHint(symbol: String): Option[String] = KnownMistakes
    .sqlOperatorHint(symbol)

  override protected def keywordLike(word: String, startsStatement: Boolean): Option[String] =
    KnownMistakes.sqlWordFor(word, startsStatement)

  override protected def languageHint(
      before: IndexedSeq[TokenData[SqlToken]],
      t: TokenData[SqlToken],
      expectation: String
  ): Option[Fix] =
    if t.token == SqlToken.UNKNOWN_SYMBOL && t.str == "||" then
      Some(Fix("'||' is not supported", t.span, "write 'concat(a, b)' to join text"))
    else
      None

  override protected def endsValue(token: SqlToken): Boolean =
    token.isIdentifier || token.tokenType == TokenType.Literal ||
      Set(SqlToken.R_PAREN, SqlToken.R_BRACKET, SqlToken.R_BRACE).contains(token)

  override protected def startsClause(token: SqlToken): Boolean =
    token match
      case SqlToken.SELECT | SqlToken.FROM | SqlToken.WHERE | SqlToken.GROUP | SqlToken.HAVING |
          SqlToken.ORDER | SqlToken.LIMIT | SqlToken.UNION | SqlToken.INTERSECT | SqlToken.EXCEPT |
          SqlToken.JOIN | SqlToken.SEMICOLON | SqlToken.EOF =>
        true
      case _ =>
        false

  private var lastToken: TokenData[SqlToken]            = null
  private var lastNode: wvlet.lang.model.SyntaxTreeNode = null

  /** Read the whole text, or fail with its syntax errors */
  def parse(): LogicalPlan = parse(ParsedText.maxErrorsInMessage).planOrThrow

  /** Statements with an error are left out of the plan */
  def parse(maxErrors: Int): ParsedText =
    var start: TokenData[SqlToken] = null
    val stmts                      = List.newBuilder[LogicalPlan]
    val errors                     =
      readStatements(maxErrors) {
        val t = scanner.lookAhead()
        if start == null then
          start = t
        readStatement(stmts)
      }
    val span =
      if start == null then
        Span.at(0)
      else
        spanFrom(start)
    val plan = PackageDef(EmptyName, stmts.result(), unit.sourceFile, span)
    CommentAttachment.attach(plan, scanner.getCommentTokens() ::: skippedComments)
    ParsedText(plan, errors)

  end parse

  override protected def lastTokenOffset: Int =
    if lastToken == null then
      -1
    else
      lastToken.offset

  // The semicolons, except for those within a transaction, which is one statement
  override protected def statementStarts: IndexedSeq[TokenData[SqlToken]] =
    var inTransaction = false
    var isFirst       = true
    tokensBefore(Int.MaxValue).filter { t =>
      if isFirst then
        if isWord(t, "begin") then
          inTransaction = true
        else if isWord(t, "commit") || isWord(t, "rollback") then
          inTransaction = false
      isFirst = t.token == SqlToken.SEMICOLON
      isFirst && !inTransaction
    }

  // After the semicolon, which ends the statement with the error
  override protected def resumeAt(t: TokenData[SqlToken]): Unit =
    skippedComments = scanner.getCommentTokens() ::: skippedComments
    scanner = newScanner(t.offset + 1)
    windowReferences = None
    queryArgumentAllowed = false

  // The comments before the text that `scanner` reads, last one first
  private var skippedComments: List[TokenData[SqlToken]] = Nil

  /**
    * Consume the expected token if it exists and return true, otherwise return false
    * @param expected
    * @return
    */
  def consumeIfExist(expected: SqlToken): Boolean =
    val t = scanner.lookAhead()
    if t.token == expected then
      consumeToken()
      true
    else
      false

  def consume(expected: SqlToken)(using code: SourceCode): TokenData[SqlToken] =
    val t = scanner.nextToken()
    if t.token == expected then
      lastToken = t
      t
    else
      expectedToken(expected, t)

  def consumeToken(): TokenData[SqlToken] =
    val t = scanner.nextToken()
    lastToken = t
    t

  /**
    * Compute a span from the given token to the last read token
    *
    * @param startToken
    * @return
    */
  private def spanFrom(startToken: TokenData[SqlToken]): Span =
    if lastToken == null then
      Span.NoSpan
    else
      startToken.span.extendTo(lastToken.span)

  private def spanFrom(startSpan: Span): Span = startSpan.extendTo(lastToken.span)

  private def unexpected(t: TokenData[SqlToken])(using SourceCode): Nothing = unexpectedToken(t)

  private def unexpected(t: TokenData[SqlToken], message: String)(using SourceCode): Nothing =
    syntaxError(message, placeOf(t))

  private def unexpected(expr: Expression)(using SourceCode): Nothing = unexpected(
    expr,
    s"Unexpected ${quoted(expr.span)}"
  )

  private def unexpected(expr: Expression, message: String)(using SourceCode): Nothing =
    syntaxError(message, expr.span)

  private def canStartExpression(token: SqlToken): Boolean =
    token match
      case SqlToken.CAST | SqlToken.TRY_CAST | SqlToken.CASE | SqlToken.EXISTS | SqlToken.TRIM |
          SqlToken.EXTRACT | SqlToken.MAP | SqlToken.ARRAY | SqlToken.DATE | SqlToken.TIME |
          SqlToken.TIMESTAMP | SqlToken.DECIMAL | SqlToken.JSON | SqlToken.INTERVAL | SqlToken.NOT |
          SqlToken.NULL | SqlToken.TRUE | SqlToken.FALSE =>
        true
      case _ =>
        keywordFunctionCall

  /** `left(s, n)`, `right(s, n)`, and `unnest(list)`: functions named by a reserved keyword */
  private def keywordFunctionCall: Boolean =
    scanner.peekTokens(2) match
      case List(SqlToken.LEFT | SqlToken.RIGHT | SqlToken.UNNEST, SqlToken.L_PAREN) =>
        true
      case _ =>
        false

  /** Read the next statement and its semicolon, or return false at the end */
  private def readStatement(stmts: mutable.Builder[LogicalPlan, List[LogicalPlan]]): Boolean =
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.EOF =>
        false
      case _ =>
        val stmt =
          if isWord(t, "begin") then
            transactionBlock()
          else
            statement()
        val end = scanner.lookAhead()
        end.token match
          case SqlToken.SEMICOLON =>
            stmts += stmt
            consume(SqlToken.SEMICOLON)
            true
          case SqlToken.EOF =>
            stmts += stmt
            false
          case _ =>
            // Ignoring the rest would run a different query, e.g., without a misspelled WHERE
            unexpected(end)

  private def isWord(t: TokenData[SqlToken], word: String): Boolean =
    t.token.isIdentifier && t.str.equalsIgnoreCase(word)

  // An optional TRANSACTION or WORK after BEGIN, COMMIT, or ROLLBACK
  private def transactionNoise(): Unit =
    val t = scanner.lookAhead()
    if isWord(t, "transaction") || isWord(t, "work") then
      consume(t.token)

  /**
    * `BEGIN [TRANSACTION]; <statements>; COMMIT | ROLLBACK [TRANSACTION]`: the statements run as
    * one transaction, committed or rolled back at the end
    */
  def transactionBlock(): TransactionBlock =
    val t = scanner.lookAhead()
    consume(t.token)
    transactionNoise()
    consume(SqlToken.SEMICOLON)
    val body            = List.newBuilder[LogicalPlan]
    def loop(): Boolean =
      val n = scanner.lookAhead()
      n.token match
        case _ if isWord(n, "commit") || isWord(n, "rollback") =>
          consume(n.token)
          transactionNoise()
          isWord(n, "rollback")
        case SqlToken.EOF =>
          throw StatusCode
            .SYNTAX_ERROR
            .newException("BEGIN without COMMIT or ROLLBACK", t.sourceLocation)
        case SqlToken.SEMICOLON =>
          consume(SqlToken.SEMICOLON)
          loop()
        case _ if isWord(n, "begin") =>
          throw StatusCode.SYNTAX_ERROR.newException("Transactions don't nest", n.sourceLocation)
        case _ =>
          body += statement()
          val end = scanner.lookAhead()
          if end.token != SqlToken.SEMICOLON then
            expected("';'", end)
          loop()
    val rollback = loop()
    TransactionBlock(body.result(), rollback, spanFrom(t))

  end transactionBlock

  def statement(): LogicalPlan =
    // Reset parameter counter for each statement
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.ALTER | SqlToken.SET | SqlToken.RESET =>
        alterStatement()
      case SqlToken.EXPLAIN =>
        explain()
      case SqlToken.DESCRIBE =>
        describe()
      case u if u.isUpdateStart =>
        update()
      case SqlToken.WITH =>
        // Handle WITH ... SELECT or WITH ... INSERT
        withClause() match
          case q: Relation =>
            Query(q, spanFrom(t))
          case u: Update =>
            u
          case other =>
            // This should not happen with current withClause() implementation
            unexpected(t, s"Unexpected logical plan from withClause: ${other.nodeName}")
      case q if q.isQueryStart || q == SqlToken.L_PAREN =>
        // A query can start with SELECT, VALUES, or a parenthesis
        Query(query(), spanFrom(t))
      case SqlToken.SHOW =>
        show()
      case SqlToken.USE =>
        use()
      case _ if isWord(t, "grant") || isWord(t, "revoke") =>
        privilegeStatement()
      case _ =>
        if lastToken == null then
          expected("a statement, such as 'SELECT'", t)
        else
          unexpected(t)

    end match

  end statement

  /**
    * `GRANT <privileges> ON [<kind>] <name> TO [user|group|org] <name>`, or `REVOKE ... FROM ...`.
    * The object kind defaults to `table` and the grantee kind to `user`, as in Trino
    */
  def privilegeStatement(): PrivilegeCommand =
    val t                             = consumeToken()
    val isGrant                       = t.str.equalsIgnoreCase("grant")
    def privileges(): List[Privilege] =
      val w = consumeToken()
      val p =
        if w.str.equalsIgnoreCase("all") then
          consumeWordIf("privileges")
          Privilege.ownership
        else
          PrivilegeSyntax.privilege(w.str, w.sourceLocation(using compilationUnit))
      if consumeIfExist(SqlToken.COMMA) then
        p :: privileges()
      else
        List(p)
    val privs = privileges()
    consume(SqlToken.ON)
    val (kind, name) = securableName()
    consume(
      if isGrant then
        SqlToken.TO
      else
        SqlToken.FROM
    )
    val grantee = granteeName()
    if isGrant then
      GrantPrivileges(privs, kind, name, grantee, spanFrom(t))
    else
      RevokePrivileges(privs, kind, name, grantee, spanFrom(t))

  end privilegeStatement

  // [<kind>] <name>: a kind word followed by a name, or a table name
  private def securableName(): (String, QualifiedName) =
    val k = scanner.lookAhead()
    if PrivilegeSyntax.isObjectKind(k.str) && !nextIsNameEnd(1) then
      consumeToken()
      (PrivilegeSyntax.objectKind(k.str), qualifiedName())
    else
      ("table", qualifiedName())

  // Whether the token after the next `n` ends a name, so the next token is a name, not a kind
  private def nextIsNameEnd(n: Int): Boolean =
    scanner.peekTokens(n + 1).last match
      case SqlToken.DOT | SqlToken.TO | SqlToken.FROM | SqlToken.EOF | SqlToken.SEMICOLON =>
        true
      case _ =>
        false

  // [user|group|org] <name>, where a name like an email address can be quoted
  private def granteeName(): Grantee =
    val k    = scanner.lookAhead()
    val kind =
      if PrivilegeSyntax.isGranteeKind(k.str) && !nextIsNameEnd(1) then
        consumeToken()
        k.str
      else
        "user"
    val n    = scanner.lookAhead()
    val name =
      if n.token.isStringLiteral then
        consumeToken()
        n.str
      else
        identifier().leafName
    PrivilegeSyntax.grantee(kind, name)

  def alterStatement(): LogicalPlan =
    val t                    = scanner.lookAhead()
    val alterType: AlterType =
      t.token match
        case SqlToken.ALTER =>
          consume(SqlToken.ALTER)
          scanner.lookAhead().token match
            case SqlToken.SYSTEM =>
              consume(SqlToken.SYSTEM)
              AlterType.SYSTEM
            case SqlToken.SESSION =>
              consume(SqlToken.SESSION)
              AlterType.SESSION
            case SqlToken.TABLE =>
              // Handle ALTER TABLE operations
              return alterTable(spanFrom(t))
            case _ =>
              AlterType.DEFAULT
        case _ =>
          AlterType.DEFAULT

    val t2 = scanner.lookAhead()
    t2.token match
      case SqlToken.SET =>
        consume(SqlToken.SET)
        val effectiveAlterType =
          if scanner.lookAhead().token == SqlToken.SESSION && alterType == AlterType.DEFAULT then
            // Handle SET SESSION case for Trino
            consume(SqlToken.SESSION)
            AlterType.SESSION
          else
            alterType
        val id = qualifiedName()
        consume(SqlToken.EQ)
        val value = expression()
        AlterVariable(effectiveAlterType, false, id, Some(value), spanFrom(t))
      case SqlToken.RESET =>
        consume(SqlToken.RESET)
        scanner.lookAhead().token match
          case SqlToken.ALL =>
            consume(SqlToken.ALL)
            AlterVariable(alterType, true, EmptyName, None, spanFrom(t))
          case SqlToken.SESSION
              if alterType == AlterType.DEFAULT && scanner.peekTokens(2).last.isIdentifier =>
            // RESET SESSION of DuckDB and Trino
            consume(SqlToken.SESSION)
            AlterVariable(AlterType.SESSION, false, qualifiedName(), None, spanFrom(t))
          case _ =>
            val id = qualifiedName()
            AlterVariable(alterType, false, id, None, spanFrom(t))
      case other =>
        unexpected(t2)
    end match

  end alterStatement

  def alterTable(span: Span): LogicalPlan =
    consume(SqlToken.TABLE)

    // Check for IF EXISTS
    val ifExists  = parseIfExists()
    val tableName = qualifiedName()

    val nextToken = scanner.lookAhead()
    nextToken.token match
      case SqlToken.RENAME =>
        alterTableRename(tableName, ifExists, span)
      case SqlToken.ADD =>
        alterTableAdd(tableName, ifExists, span)
      case SqlToken.DROP =>
        alterTableDrop(tableName, ifExists, span)
      case SqlToken.ALTER =>
        alterTableAlterColumn(tableName, ifExists, span)
      case SqlToken.SET =>
        alterTableSet(tableName, ifExists, span)
      case SqlToken.EXECUTE =>
        alterTableExecute(tableName, ifExists, span)
      case _ =>
        expected("'ADD', 'ALTER', 'DROP', 'RENAME', or 'SET'", nextToken)

  end alterTable

  def alterTableRename(tableName: NameExpr, tableIfExists: Boolean, span: Span): LogicalPlan =
    consume(SqlToken.RENAME)
    scanner.lookAhead().token match
      case SqlToken.TO =>
        // ALTER TABLE table RENAME TO new_name
        val toToken = consume(SqlToken.TO)
        val newName = qualifiedName()
        AlterTable(tableName, tableIfExists, RenameTableOp(newName, spanFrom(toToken)), span)
      case SqlToken.COLUMN =>
        // ALTER TABLE table RENAME COLUMN [IF EXISTS] old_name TO new_name
        val columnToken   = consume(SqlToken.COLUMN)
        val ifExists      = parseIfExists()
        val oldColumnName = identifier()
        consume(SqlToken.TO)
        val newColumnName = identifier()
        AlterTable(
          tableName,
          tableIfExists,
          RenameColumnOp(oldColumnName, newColumnName, ifExists, spanFrom(columnToken)),
          span
        )
      case _ =>
        unexpected(scanner.lookAhead())

  def alterTableAdd(tableName: NameExpr, tableIfExists: Boolean, span: Span): LogicalPlan =
    consume(SqlToken.ADD)
    scanner.lookAhead().token match
      case SqlToken.COLUMN =>
        val columnToken = consume(SqlToken.COLUMN)
        val ifNotExists = parseIfNotExists()
        val columnName  = identifier()
        val dataType    = typeName()

        val columnDef = withColumnAttributes(ColumnDef(columnName, dataType, span))
        if columnDef.primaryKey || columnDef.unique then
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              "ADD COLUMN with a PRIMARY KEY or UNIQUE constraint is not yet supported",
              columnToken.sourceLocation(using compilationUnit)
            )
        AlterTable(
          tableName,
          tableIfExists,
          AddColumnOp(columnDef, ifNotExists, spanFrom(columnToken)),
          span
        )
      case SqlToken.PRIMARY =>
        consume(SqlToken.PRIMARY)
        consume(SqlToken.KEY)
        consume(SqlToken.L_PAREN)
        val columns = parseIdentifierList()
        consume(SqlToken.R_PAREN)
        // For now, we'll just return a dummy DDL as this is not in our DDL case classes
        // This would need a new case class like AddPrimaryKey
        throw StatusCode.NOT_IMPLEMENTED.newException("ADD PRIMARY KEY is not yet supported")
      case _ =>
        unexpected(scanner.lookAhead())

    end match

  end alterTableAdd

  def alterTableDrop(tableName: NameExpr, tableIfExists: Boolean, span: Span): LogicalPlan =
    consume(SqlToken.DROP)
    scanner.lookAhead().token match
      case SqlToken.COLUMN =>
        val columnToken = consume(SqlToken.COLUMN)
        val ifExists    = parseIfExists()
        val columnName  = identifier()
        AlterTable(
          tableName,
          tableIfExists,
          DropColumnOp(columnName, ifExists, spanFrom(columnToken)),
          span
        )
      case _ =>
        unexpected(scanner.lookAhead())

  def alterTableAlterColumn(tableName: NameExpr, tableIfExists: Boolean, span: Span): LogicalPlan =
    val alterToken = consume(SqlToken.ALTER)

    // Check if COLUMN keyword is present (standard SQL) or if it's DuckDB syntax
    val columnName =
      if scanner.lookAhead().token == SqlToken.COLUMN then
        consume(SqlToken.COLUMN)
        identifier()
      else
        // DuckDB syntax: ALTER TABLE table ALTER column_name TYPE ...
        identifier()

    scanner.lookAhead().token match
      case SqlToken.SET =>
        consume(SqlToken.SET)
        scanner.lookAhead().token match
          case SqlToken.DATA =>
            consume(SqlToken.DATA)
            consume(SqlToken.TYPE)
            val newType = typeName()
            val using   =
              if scanner.lookAhead().token == SqlToken.USING then
                consume(SqlToken.USING)
                Some(expression())
              else
                None
            AlterTable(
              tableName,
              tableIfExists,
              AlterColumnSetDataTypeOp(columnName, newType, using, spanFrom(alterToken)),
              span
            )
          case SqlToken.DEFAULT =>
            consume(SqlToken.DEFAULT)
            val defaultValue = expression()
            AlterTable(
              tableName,
              tableIfExists,
              AlterColumnSetDefaultOp(columnName, defaultValue, spanFrom(alterToken)),
              span
            )
          case SqlToken.NOT =>
            consume(SqlToken.NOT)
            consume(SqlToken.NULL)
            AlterTable(
              tableName,
              tableIfExists,
              AlterColumnSetNotNullOp(columnName, spanFrom(alterToken)),
              span
            )
          case _ =>
            unexpected(scanner.lookAhead())
        end match
      case SqlToken.DROP =>
        consume(SqlToken.DROP)
        scanner.lookAhead().token match
          case SqlToken.NOT =>
            consume(SqlToken.NOT)
            consume(SqlToken.NULL)
            AlterTable(
              tableName,
              tableIfExists,
              AlterColumnDropNotNullOp(columnName, spanFrom(alterToken)),
              span
            )
          case SqlToken.DEFAULT =>
            consume(SqlToken.DEFAULT)
            AlterTable(
              tableName,
              tableIfExists,
              AlterColumnDropDefaultOp(columnName, spanFrom(alterToken)),
              span
            )
          case _ =>
            unexpected(scanner.lookAhead())
      case SqlToken.TYPE =>
        // DuckDB syntax: ALTER TABLE table ALTER column TYPE new_type [USING expression]
        consume(SqlToken.TYPE)
        val newType = typeName()
        val using   =
          if scanner.lookAhead().token == SqlToken.USING then
            consume(SqlToken.USING)
            Some(expression())
          else
            None
        AlterTable(
          tableName,
          tableIfExists,
          AlterColumnSetDataTypeOp(columnName, newType, using, spanFrom(alterToken)),
          span
        )
      case _ =>
        expected("'SET', 'DROP', or 'TYPE'", scanner.lookAhead())

    end match

  end alterTableAlterColumn

  def alterTableSet(tableName: NameExpr, tableIfExists: Boolean, span: Span): LogicalPlan =
    val setToken = consume(SqlToken.SET)
    scanner.lookAhead().token match
      case SqlToken.AUTHORIZATION =>
        consume(SqlToken.AUTHORIZATION)
        consume(SqlToken.L_PAREN)

        val (principal, principalType) =
          scanner.lookAhead().token match
            case SqlToken.USER =>
              consume(SqlToken.USER)
              val user = identifier()
              (user, Some("USER"))
            case SqlToken.ROLE =>
              consume(SqlToken.ROLE)
              val role = identifier()
              (role, Some("ROLE"))
            case _ =>
              val principal = identifier()
              (principal, None)

        consume(SqlToken.R_PAREN)
        AlterTable(
          tableName,
          tableIfExists,
          SetAuthorizationOp(principal, principalType, spanFrom(setToken)),
          span
        )
      case SqlToken.PROPERTIES =>
        consume(SqlToken.PROPERTIES)
        val properties = parsePropertyList()
        AlterTable(tableName, tableIfExists, SetPropertiesOp(properties, spanFrom(setToken)), span)
      case _ =>
        unexpected(scanner.lookAhead())

    end match

  end alterTableSet

  def alterTableExecute(tableName: NameExpr, tableIfExists: Boolean, span: Span): LogicalPlan =
    val executeToken = consume(SqlToken.EXECUTE)
    val command      = identifier()

    val parameters =
      if scanner.lookAhead().token == SqlToken.L_PAREN then
        consume(SqlToken.L_PAREN)
        val params = parseParameterList()
        consume(SqlToken.R_PAREN)
        params
      else
        Nil

    val where =
      if scanner.lookAhead().token == SqlToken.WHERE then
        consume(SqlToken.WHERE)
        Some(expression())
      else
        None

    AlterTable(
      tableName,
      tableIfExists,
      ExecuteOp(command, parameters, where, spanFrom(executeToken)),
      span
    )

  private def parseEscapeClause(): Option[Expression] =
    if scanner.lookAhead().token == SqlToken.ESCAPE then
      consume(SqlToken.ESCAPE)
      Some(additiveExpression())
    else
      None

  private def parseCommaSeparatedList[T](parseElement: () => T): List[T] =
    val elements = List.newBuilder[T]
    elements += parseElement()
    while scanner.lookAhead().token == SqlToken.COMMA do
      consume(SqlToken.COMMA)
      elements += parseElement()
    elements.result()

  /** `column` with the attributes that follow its type */
  @scala.annotation.tailrec
  private def withColumnAttributes(column: ColumnDef): ColumnDef =
    scanner.lookAhead().token match
      case SqlToken.NOT =>
        consume(SqlToken.NOT)
        consume(SqlToken.NULL)
        withColumnAttributes(column.copy(notNull = true))
      case SqlToken.PRIMARY =>
        consume(SqlToken.PRIMARY)
        consume(SqlToken.KEY)
        withColumnAttributes(column.copy(primaryKey = true))
      case SqlToken.UNIQUE =>
        consume(SqlToken.UNIQUE)
        withColumnAttributes(column.copy(unique = true))
      case SqlToken.COMMENT =>
        consume(SqlToken.COMMENT)
        literal() match
          case s: StringLiteral =>
            withColumnAttributes(column.copy(comment = Some(s.unquotedValue)))
          case other =>
            unexpected(other, "COMMENT must be followed by a string literal")
      case SqlToken.DEFAULT =>
        consume(SqlToken.DEFAULT)
        withColumnAttributes(column.copy(defaultValue = Some(columnDefault())))
      case SqlToken.WITH =>
        consume(SqlToken.WITH)
        consume(SqlToken.L_PAREN)
        val properties = parsePropertyList()
        consume(SqlToken.R_PAREN)
        withColumnAttributes(column.copy(properties = properties))
      case SqlToken.FIRST =>
        consume(SqlToken.FIRST)
        withColumnAttributes(column.copy(position = Some(ColumnPosition.First)))
      case SqlToken.LAST =>
        consume(SqlToken.LAST)
        withColumnAttributes(column.copy(position = Some(ColumnPosition.Last)))
      case SqlToken.AFTER =>
        consume(SqlToken.AFTER)
        withColumnAttributes(column.copy(position = Some(ColumnPosition.After(identifier()))))
      case _ =>
        column

  /** True in the DEFAULT of a column, which ends before the column's own NOT NULL */
  private var inColumnDefault = false

  private def columnDefault(): Expression =
    val enclosing = inColumnDefault
    inColumnDefault = true
    try expression()
    finally inColumnDefault = enclosing

  def parsePropertyList(): List[(NameExpr, Expression)] = parseCommaSeparatedList(() =>
    parseProperty()
  )

  def parseProperty(): (NameExpr, Expression) =
    val name = identifier()
    consume(SqlToken.EQ)
    val value = expression()
    (name, value)

  def parseParameterList(): List[(NameExpr, Expression)] = parseCommaSeparatedList(() =>
    parseParameter()
  )

  def parseParameter(): (NameExpr, Expression) =
    val name = identifier()
    consume(SqlToken.EQ) // Using = for parameter assignment
    val value = expression()
    (name, value)

  def parseIdentifierList(): List[NameExpr] = parseCommaSeparatedList(() => identifier())

  def explain(): ExplainPlan =
    val t = consume(SqlToken.EXPLAIN)

    scanner.lookAhead().token match
      case SqlToken.ANALYZE =>
        // Trino syntax: EXPLAIN ANALYZE [VERBOSE] statement
        consume(SqlToken.ANALYZE)
        val verbose = consumeIfExist(SqlToken.VERBOSE)
        val body    = queryOrUpdate()
        ExplainPlan(body, analyze = true, verbose = verbose, span = spanFrom(t))
      case _ =>
        // Parse parenthesized options (Trino syntax: EXPLAIN (option [, ...]) statement)
        val options =
          scanner.lookAhead().token match
            case SqlToken.L_PAREN =>
              parseExplainOptions()
            case _ =>
              Nil

        // Calcite require PLAN keyword after EXPLAIN (backward compatibility)
        consumeIfExist(SqlToken.PLAN)

        // Calcite requires FOR keyword before the query (backward compatibility)
        consumeIfExist(SqlToken.FOR)

        val body = queryOrUpdate()
        ExplainPlan(body, options = options, span = spanFrom(t))

  end explain

  private def parseExplainOptions(): List[ExplainOption] =
    consume(SqlToken.L_PAREN)
    val options = parseCommaSeparatedList(() => parseExplainOption())
    consume(SqlToken.R_PAREN)
    options

  private def parseExplainOption(): ExplainOption =
    scanner.lookAhead().token match
      case SqlToken.FORMAT =>
        consume(SqlToken.FORMAT)
        scanner.lookAhead().token match
          case SqlToken.TEXT =>
            consume(SqlToken.TEXT)
            ExplainFormat("TEXT")
          case SqlToken.GRAPHVIZ =>
            consume(SqlToken.GRAPHVIZ)
            ExplainFormat("GRAPHVIZ")
          case SqlToken.JSON =>
            consume(SqlToken.JSON)
            ExplainFormat("JSON")
          case _ =>
            unexpected(scanner.lookAhead(), "Expected TEXT, GRAPHVIZ, or JSON for FORMAT option")
      case SqlToken.TYPE =>
        consume(SqlToken.TYPE)
        scanner.lookAhead().token match
          case SqlToken.LOGICAL =>
            consume(SqlToken.LOGICAL)
            ExplainType("LOGICAL")
          case SqlToken.DISTRIBUTED =>
            consume(SqlToken.DISTRIBUTED)
            ExplainType("DISTRIBUTED")
          case SqlToken.VALIDATE =>
            consume(SqlToken.VALIDATE)
            ExplainType("VALIDATE")
          case SqlToken.IO =>
            consume(SqlToken.IO)
            ExplainType("IO")
          case _ =>
            unexpected(
              scanner.lookAhead(),
              "Expected LOGICAL, DISTRIBUTED, VALIDATE, or IO for TYPE option"
            )
      case _ =>
        unexpected(scanner.lookAhead(), "Expected FORMAT or TYPE for EXPLAIN option")

  def describe(): LogicalPlan =
    val t                  = consume(SqlToken.DESCRIBE)
    val lookaheadTokenData = scanner.lookAhead()
    lookaheadTokenData.token match
      case token @ (SqlToken.INPUT | SqlToken.OUTPUT) =>
        consume(token)
        val name     = identifier()
        val tokenStr = token.str.toUpperCase
        name match
          case _: Wildcard =>
            unexpected(name, s"Statement name for DESCRIBE ${tokenStr} cannot be a wildcard (*).")
          case _: DigitIdentifier =>
            unexpected(
              name,
              s"Statement name for DESCRIBE ${tokenStr} cannot be a numeric literal."
            )
          case _ =>
            if token == SqlToken.INPUT then
              DescribeInput(name, spanFrom(t))
            else
              DescribeOutput(name, spanFrom(t))
      case _ =>
        unexpected(
          lookaheadTokenData,
          s"DESCRIBE takes INPUT or OUTPUT, but found ${quoted(lookaheadTokenData.span)}"
        )

  end describe

  def queryOrUpdate(): LogicalPlan =
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.WITH =>
        // Handle WITH ... INSERT (Hive syntax) or WITH ... SELECT
        withClause()
      case SqlToken.SELECT =>
        query()
      case SqlToken.VALUES =>
        values()
      case SqlToken.INSERT =>
        insert()
      case SqlToken.CREATE | SqlToken.UPDATE =>
        update()
      case SqlToken.MERGE =>
        merge()
      case SqlToken.DELETE =>
        delete()
      case SqlToken.SHOW =>
        show()
      case SqlToken.USE =>
        use()
      case _ =>
        unexpected(t)
  end queryOrUpdate

  private def parseWithCTEs(startToken: TokenData[SqlToken]): (Boolean, List[AliasedRelation]) =
    consume(SqlToken.WITH)
    val isRecursive = consumeIfExist(SqlToken.RECURSIVE)

    def withQuery(): List[AliasedRelation] =
      // Use tail-recursive loop to avoid StackOverflowError with many CTEs
      @annotation.tailrec
      def loop(acc: List[AliasedRelation]): List[AliasedRelation] =
        val t = scanner.lookAhead()
        if t.token == SqlToken.STAR then
          unexpected(t)
        val alias = identifier()
        if acc.exists(_.alias.fullName.equalsIgnoreCase(alias.fullName)) then
          unexpected(t, s"Duplicate CTE name ${alias.fullName}")
        val typeDefs =
          scanner.lookAhead().token match
            case SqlToken.L_PAREN =>
              consume(SqlToken.L_PAREN)
              val types = namedTypes()
              consume(SqlToken.R_PAREN)
              Some(types)
            case _ =>
              None

        consume(SqlToken.AS)
        consume(SqlToken.L_PAREN)
        val body = query()
        consume(SqlToken.R_PAREN)
        // Fix span calculation - use the CTE's own start token, not the WITH token
        val r = AliasedRelation(body, alias, typeDefs, spanFrom(t))

        scanner.lookAhead().token match
          case SqlToken.COMMA =>
            consume(SqlToken.COMMA)
            loop(r :: acc)
          case _ =>
            (r :: acc).reverse
      end loop

      loop(Nil)
    end withQuery

    (isRecursive, withQuery())

  end parseWithCTEs

  def withClause(): LogicalPlan =
    val t                        = scanner.lookAhead()
    val (isRecursive, withStmts) = parseWithCTEs(t)
    // Capture the span of just the WITH clause and CTEs
    val withClauseSpan = spanFrom(t)

    // Check what follows the WITH clause
    scanner.lookAhead().token match
      case SqlToken.INSERT =>
        // Handle WITH ... INSERT (Hive syntax)
        val insertStmt = insert()
        // Wrap the INSERT's query child with the WITH clause
        insertStmt match
          case InsertInto(target, columns, child, partitionOptions, _) =>
            // WithQuery span should be from WITH to end of CTEs only
            val withBody = WithQuery(isRecursive, withStmts, child, withClauseSpan)
            // INSERT span should include entire WITH ... INSERT
            InsertInto(target, columns, withBody, partitionOptions, spanFrom(t))
          case InsertOverwrite(target, child, partitionOptions, _) =>
            // WithQuery span should be from WITH to end of CTEs only
            val withBody = WithQuery(isRecursive, withStmts, child, withClauseSpan)
            // INSERT span should include entire WITH ... INSERT
            InsertOverwrite(target, withBody, partitionOptions, spanFrom(t))
          case Insert(target, columns, query, _) =>
            // WithQuery span should be from WITH to end of CTEs only
            val withBody = WithQuery(isRecursive, withStmts, query, withClauseSpan)
            // INSERT span should include entire WITH ... INSERT
            Insert(target, columns, withBody, spanFrom(t))
          case Upsert(target, columns, query, _) =>
            // WithQuery span should be from WITH to end of CTEs only
            val withBody = WithQuery(isRecursive, withStmts, query, withClauseSpan)
            // UPSERT span should include entire WITH ... INSERT
            Upsert(target, columns, withBody, spanFrom(t))
          case other =>
            // This should not happen with current insert() implementation
            unexpected(t, s"Unexpected update type from insert(): ${other.nodeName}")
      case _ =>
        // Standard WITH ... SELECT
        val body = query()
        WithQuery(isRecursive, withStmts, body, spanFrom(t))
    end match
  end withClause

  def insert(): Update =
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.INSERT =>
        consume(SqlToken.INSERT)
        scanner.lookAhead().token match
          case SqlToken.INTO =>
            consume(SqlToken.INTO)
            // Handle optional TABLE keyword after INSERT INTO (Hive syntax)
            consumeIfExist(SqlToken.TABLE)
            val target       = qualifiedName()
            val (columns, q) =
              if scanner.lookAhead().token == SqlToken.L_PAREN then
                consume(SqlToken.L_PAREN)
                scanner.lookAhead().token match
                  case SqlToken.SELECT | SqlToken.WITH | SqlToken.VALUES | SqlToken.L_PAREN =>
                    // A parenthesized query, which can be an operand of a set operation
                    val subQuery = query()
                    consume(SqlToken.R_PAREN)
                    (Nil, queryTail(queryRest(subQuery)))
                  case _ =>
                    // This is a column list
                    val cols = identifierList()
                    consume(SqlToken.R_PAREN)
                    (cols, query())
              else
                // No column list or parenthesized query
                (Nil, query())
            val (childRelation, allOptions) = extractAllPartitionOptions(q)
            InsertInto(target, columns, childRelation, allOptions, spanFrom(t))
          case SqlToken.OVERWRITE =>
            consume(SqlToken.OVERWRITE)
            consume(SqlToken.TABLE)
            val target = qualifiedName()
            // Note: OVERWRITE TABLE doesn't support column lists in standard Hive syntax
            val q                           = query()
            val (childRelation, allOptions) = extractAllPartitionOptions(q)
            InsertOverwrite(target, childRelation, allOptions, spanFrom(t))
          case _ =>
            val target  = qualifiedName()
            val columns =
              scanner.lookAhead().token match
                case SqlToken.L_PAREN =>
                  consume(SqlToken.L_PAREN)
                  val cols = identifierList()
                  consume(SqlToken.R_PAREN)
                  cols
                case _ =>
                  Nil
            consume(SqlToken.VALUES)
            val q = query()
            Insert(target, columns, q, spanFrom(t))
        end match
      case SqlToken.UPSERT =>
        consume(SqlToken.UPSERT)
        val target  = qualifiedName()
        val columns =
          scanner.lookAhead().token match
            case SqlToken.L_PAREN =>
              consume(SqlToken.L_PAREN)
              val cols = identifierList()
              consume(SqlToken.R_PAREN)
              cols
            case _ =>
              Nil
        consume(SqlToken.VALUES)
        val q = query()
        Upsert(target, columns, q, spanFrom(t))
      case _ =>
        unexpected(t)
    end match
  end insert

  def update(): LogicalPlan =

    def consumeEntityType(): SqlToken =
      val t = scanner.lookAhead()
      t.token match
        case SqlToken.TABLE =>
          consume(SqlToken.TABLE)
          SqlToken.TABLE
        case SqlToken.SCHEMA =>
          consume(SqlToken.SCHEMA)
          SqlToken.SCHEMA
        case SqlToken.VIEW =>
          consume(SqlToken.VIEW)
          SqlToken.VIEW
        case _ =>
          SqlToken.TABLE // default to table

    def likeTableDef(): LikeTableDef =
      val t         = consume(SqlToken.LIKE)
      val tableName = qualifiedName()
      // Default is EXCLUDING PROPERTIES
      val includeProperties = consumeIfExist(SqlToken.INCLUDING)
      if includeProperties || consumeIfExist(SqlToken.EXCLUDING) then
        consume(SqlToken.PROPERTIES)
      LikeTableDef(tableName, includeProperties, spanFrom(t))

    /** The elements between the parentheses of CREATE TABLE, with the keys in their columns */
    def tableElems(): List[TableElement] =
      val elems = List.newBuilder[TableElement]
      val keys  = List.newBuilder[TableKey]

      @tailrec
      def loop(): Unit =
        val t    = scanner.lookAhead()
        val read =
          t.token match
            case SqlToken.LIKE =>
              elems += likeTableDef()
              true
            case SqlToken.PRIMARY | SqlToken.UNIQUE | SqlToken.CONSTRAINT if startsTableKey() =>
              keys += tableKey()
              true
            case id if id.isIdentifier || id.isStringLiteral =>
              val col = identifier()
              elems += withColumnAttributes(ColumnDef(col, typeName(), spanFrom(col.span)))
              true
            case _ =>
              false
        if read && consumeIfExist(SqlToken.COMMA) then
          loop()

      loop()
      keys.result().foldLeft(elems.result())(withTableKey)

    end tableElems

    /** Whether `PRIMARY KEY (`, `UNIQUE (`, or one of them after `CONSTRAINT name` comes next */
    def startsTableKey(): Boolean =
      def isKey(tokens: List[SqlToken]): Boolean =
        tokens.startsWith(List(SqlToken.PRIMARY, SqlToken.KEY, SqlToken.L_PAREN)) ||
          tokens.startsWith(List(SqlToken.UNIQUE, SqlToken.L_PAREN))
      val next = scanner.peekTokens(5)
      isKey(next) || next.head == SqlToken.CONSTRAINT && isKey(next.drop(2))

    def tableKey(): TableKey =
      if consumeIfExist(SqlToken.CONSTRAINT) then
        identifier()
      val t         = consumeToken()
      val isPrimary = t.token == SqlToken.PRIMARY
      if isPrimary then
        consume(SqlToken.KEY)
      consume(SqlToken.L_PAREN)
      val columns = parseIdentifierList()
      consume(SqlToken.R_PAREN)
      columns match
        case List(column) =>
          TableKey(column, isPrimary)
        case _ =>
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              "A key of several columns is not yet supported",
              t.sourceLocation(using compilationUnit)
            )

    def withTableKey(elems: List[TableElement], key: TableKey): List[TableElement] =
      def isKeyColumn(c: ColumnDef) = c.columnName.leafName.equalsIgnoreCase(key.column.leafName)
      val isKnown                   = elems.exists {
        case c: ColumnDef =>
          isKeyColumn(c)
        case _ =>
          false
      }
      if !isKnown then
        throw StatusCode
          .COLUMN_NOT_FOUND
          .newException(
            s"The key column ${key.column.leafName} is not defined in the table",
            key.column.sourceLocationOfCompilationUnit(using compilationUnit)
          )
      elems.map {
        case c: ColumnDef if isKeyColumn(c) =>
          if key.isPrimary then
            c.copy(primaryKey = true)
          else
            c.copy(unique = true)
        case other =>
          other
      }

    def parseCreateStatement(): LogicalPlan =
      val t       = consume(SqlToken.CREATE)
      val replace =
        scanner.lookAhead().token match
          case SqlToken.OR =>
            consume(SqlToken.OR)
            consume(SqlToken.REPLACE)
            true
          case _ =>
            false

      val entityType = consumeEntityType()
      entityType match
        case SqlToken.SCHEMA =>
          val ifNotExists = parseIfNotExists()
          val schemaName  = qualifiedName()
          CreateSchema(schemaName, ifNotExists, None, spanFrom(t))
        case SqlToken.VIEW =>
          val viewName = qualifiedName()
          consume(SqlToken.AS)
          val queryPlan = query()
          CreateView(viewName, replace, queryPlan, spanFrom(t))
        case SqlToken.TABLE | _ =>
          val createMode =
            if replace then
              CreateMode.Replace
            else if parseIfNotExists() then
              CreateMode.IfNotExists
            else
              CreateMode.NoOverwrite
          val star = scanner.lookAhead()
          if star.token == SqlToken.STAR then
            unexpected(star, "Expected the name of a table")
          val tbl = qualifiedName()

          val next = scanner.lookAhead()
          if createMode == CreateMode.NoOverwrite && next.token.isIdentifier &&
            next.str.equalsIgnoreCase("clone")
          then
            // CREATE TABLE a CLONE b
            consume(next.token)
            return CloneTable(tbl, qualifiedName(), None, spanFrom(t))

          val columnAliases: Option[List[NamedType]] =
            if scanner.lookAhead().token == SqlToken.L_PAREN && (
                scanner.peekTokens(3) match
                  case List(_, id, SqlToken.COMMA | SqlToken.R_PAREN) =>
                    id.isIdentifier
                  case _ =>
                    false
              )
            then
              consume(SqlToken.L_PAREN)
              @tailrec
              def names(acc: List[NamedType]): List[NamedType] =
                val name = NamedType(identifier().toTermName, DataType.UnknownType)
                val next = scanner.lookAhead()
                next.token match
                  case SqlToken.COMMA =>
                    consume(SqlToken.COMMA)
                    names(name :: acc)
                  case SqlToken.R_PAREN =>
                    consume(SqlToken.R_PAREN)
                    (name :: acc).reverse
                  case _ =>
                    unexpected(
                      next,
                      "CREATE TABLE AS takes column names only, without types or other attributes"
                    )
              Some(names(Nil))
            else
              None

          // Parse optional column definitions: (col1 type1, col2 type2, ...)
          val columnDefs =
            if columnAliases.isEmpty && scanner.lookAhead().token == SqlToken.L_PAREN then
              consume(SqlToken.L_PAREN)
              val elems = tableElems()
              consume(SqlToken.R_PAREN)
              elems
            else
              Nil

          val comment =
            if scanner.lookAhead().token == SqlToken.COMMENT then
              consume(SqlToken.COMMENT)
              literal() match
                case s: StringLiteral =>
                  Some(s.unquotedValue)
                case other =>
                  unexpected(other, "COMMENT must be followed by a string literal")
            else
              None

          // Parse optional WITH properties: WITH (prop1 = val1, prop2 = val2, ...)
          val properties =
            if scanner.lookAhead().token == SqlToken.WITH then
              consume(SqlToken.WITH)
              consume(SqlToken.L_PAREN)
              val props = parsePropertyList()
              consume(SqlToken.R_PAREN)
              props
            else
              Nil

          // Parse optional AS SELECT clause
          scanner.lookAhead().token match
            case SqlToken.AS =>
              val asToken = consume(SqlToken.AS)
              if columnDefs.nonEmpty then
                unexpected(
                  asToken,
                  "CREATE TABLE AS takes column names only, without types or other attributes"
                )
              val q                           = withDataClause(query())
              val (childRelation, allOptions) = extractAllPartitionOptions(q)
              val child                       =
                columnAliases.fold(childRelation) { names =>
                  AliasedRelation(
                    childRelation,
                    UnquotedIdentifier(tbl.leafName, tbl.span),
                    Some(names),
                    spanFrom(t)
                  )
                }
              CreateTableAs(
                tbl,
                createMode,
                child,
                properties,
                allOptions,
                spanFrom(t),
                comment = comment
              )
            case _ if columnAliases.nonEmpty =>
              unexpected(scanner.lookAhead(), "Expected AS after the column names of CREATE TABLE")
            case _ =>
              // No AS SELECT clause - create table with columns and/or properties
              CreateTable(
                tbl,
                createMode == CreateMode.IfNotExists,
                columnDefs,
                properties,
                spanFrom(t),
                replace = createMode == CreateMode.Replace,
                comment = comment
              )
          end match
      end match
    end parseCreateStatement

    /** `WITH [NO] DATA` after the query of CREATE TABLE AS. NO DATA creates an empty table */
    def withDataClause(q: Relation): Relation =
      val t = scanner.lookAhead()
      if t.token == SqlToken.WITH then
        consume(SqlToken.WITH)
        val noData = consumeIfExist(SqlToken.NO)
        consume(SqlToken.DATA)
        if noData then
          Limit(q, LongLiteral(0, "0", Span.NoSpan), spanFrom(t))
        else
          q
      else
        q

    def parseDropStatement(): LogicalPlan =
      val t          = consume(SqlToken.DROP)
      val entityType = consumeEntityType()
      val ifExists   = parseIfExists()
      val name       = qualifiedName()

      entityType match
        case SqlToken.SCHEMA =>
          val next    = scanner.lookAhead()
          val cascade = next.token.isIdentifier && next.str.equalsIgnoreCase("cascade")
          if cascade || (next.token.isIdentifier && next.str.equalsIgnoreCase("restrict")) then
            consumeToken()
          DropSchema(name, ifExists, spanFrom(t), cascade = cascade)
        case SqlToken.VIEW =>
          DropView(name, ifExists, spanFrom(t))
        case SqlToken.TABLE | _ =>
          DropTable(name, ifExists, spanFrom(t))

    val t = scanner.lookAhead()
    t.token match
      case SqlToken.CREATE =>
        parseCreateStatement()
      case SqlToken.INSERT =>
        insert()
      case SqlToken.DROP =>
        parseDropStatement()
      case SqlToken.DELETE =>
        delete()
      case SqlToken.PREPARE =>
        prepareStatement()
      case SqlToken.EXECUTE =>
        executeStatement()
      case SqlToken.DEALLOCATE =>
        deallocateStatement()
      case SqlToken.UPDATE =>
        consume(SqlToken.UPDATE)
        val target = qualifiedName()
        consume(SqlToken.SET)

        val lst  = assignments()
        val cond =
          scanner.lookAhead().token match
            case SqlToken.WHERE =>
              consume(SqlToken.WHERE)
              Some(expression())
            case _ =>
              None
        UpdateRows(target, lst, cond, spanFrom(t))
      case SqlToken.MERGE =>
        merge()
      case _ =>
        unexpected(t)
    end match

  end update

  def parseIfNotExists(): Boolean =
    scanner.lookAhead().token match
      case SqlToken.IF =>
        consume(SqlToken.IF)
        consume(SqlToken.NOT)
        consume(SqlToken.EXISTS)
        true
      case _ =>
        false

  def parseIfExists(): Boolean =
    scanner.lookAhead().token match
      case SqlToken.IF =>
        consume(SqlToken.IF)
        consume(SqlToken.EXISTS)
        true
      case _ =>
        false

  def assignments(): List[UpdateAssignment] =
    val lst = List.newBuilder[UpdateAssignment]

    @tailrec
    def loop(): Unit =
      val t = scanner.lookAhead()
      if t.token.isIdentifier || t.token == SqlToken.DOUBLE_QUOTE_STRING then
        val target = identifier()
        consume(SqlToken.EQ)
        lst += UpdateAssignment(target, expression(), spanFrom(t))
        if consumeIfExist(SqlToken.COMMA) then
          loop()

    loop()
    val result = lst.result()
    if result.isEmpty then
      expected("an assignment", scanner.lookAhead())
    result

  def prepareStatement(): PrepareStatement =
    val t    = consume(SqlToken.PREPARE)
    val name = identifier()
    // Support both "FROM" (Trino) and "AS" (DuckDB) syntax
    val fromOrAs = scanner.lookAhead().token
    if fromOrAs == SqlToken.FROM || fromOrAs == SqlToken.AS then
      // TODO Preserve FROM or AS
      consumeToken()
    else
      unexpected(scanner.lookAhead(), "Expected FROM or AS after PREPARE statement name")
    val statement = queryOrUpdate()
    PrepareStatement(name, statement, spanFrom(t))

  def executeStatement(): ExecuteStatement =
    val t    = consume(SqlToken.EXECUTE)
    val name = identifier()

    // Parse parameters - support both DuckDB style EXECUTE stmt(args) and Trino style EXECUTE stmt USING args
    val parameters: List[Expression] =
      scanner.lookAhead().token match
        case SqlToken.L_PAREN =>
          // DuckDB style: EXECUTE stmt(arg1, arg2) or EXECUTE stmt()
          consume(SqlToken.L_PAREN)
          val params =
            if scanner.lookAhead().token == SqlToken.R_PAREN then
              Nil // Empty parentheses: EXECUTE stmt()
            else
              expressionList()
          consume(SqlToken.R_PAREN)
          params
        case SqlToken.USING =>
          // Trino style: EXECUTE stmt USING arg1, arg2
          consume(SqlToken.USING)
          expressionList()
        case _ =>
          // No parameters
          Nil

    ExecuteStatement(name, parameters, spanFrom(t))

  def deallocateStatement(): DeallocateStatement =
    val t = consume(SqlToken.DEALLOCATE)
    // Optional PREPARE keyword (common in many dialects)
    consumeIfExist(SqlToken.PREPARE)
    val name = identifier()
    DeallocateStatement(name, spanFrom(t))

  /**
    * `MERGE INTO t [AS a] USING src [AS s] ON a.k = s.k [AND ...] WHEN ...`, as the keyed append
    * with when clauses it means: the ON condition must compare same-named columns of the two sides,
    * which become the keys, and `s.<c>` becomes `new.<c>` in the clauses
    */
  def merge(): AppendTo =
    val t = consume(SqlToken.MERGE)
    consume(SqlToken.INTO)
    val target                              = qualifiedName()
    def optionalAlias(): Option[Identifier] =
      consumeIfExist(SqlToken.AS)
      scanner.lookAhead().token match
        case id if id.isIdentifier || id == SqlToken.DOUBLE_QUOTE_STRING =>
          Some(identifier())
        case _ =>
          None
    val targetAlias = optionalAlias().map(_.leafName).getOrElse(target.leafName)
    consume(SqlToken.USING)
    val source      = relationPrimary()
    val sourceAlias = optionalAlias()
      .map(_.leafName)
      .orElse(
        source match
          case r: TableRef =>
            Some(r.name.leafName)
          case _ =>
            None
      )
    consume(SqlToken.ON)
    val on                                = expression()
    def rename(e: Expression): Expression = e.transformUpExpression {
      case d @ DotRef(q: Identifier, n, tpe, sp) if q.leafName.equalsIgnoreCase(targetAlias) =>
        DotRef(UnquotedIdentifier(target.leafName, q.span), n, tpe, sp)
      case d @ DotRef(q: Identifier, n, tpe, sp)
          if sourceAlias.exists(q.leafName.equalsIgnoreCase) =>
        DotRef(UnquotedIdentifier(MergePlan.SourceAlias, q.span), n, tpe, sp)
    }
    def conjuncts(e: Expression): List[Expression] =
      e match
        case And(a, b, _) =>
          conjuncts(a) ++ conjuncts(b)
        case other =>
          List(other)
    val keys = conjuncts(rename(on)).map {
      case Eq(DotRef(a: Identifier, x, _, _), DotRef(b: Identifier, y, _, _), _)
          if x.leafName.equalsIgnoreCase(y.leafName) &&
            Set(a.leafName, b.leafName) == Set(target.leafName, MergePlan.SourceAlias) =>
        x
      case other =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            "MERGE ON supports only equality of same-named columns of the target and the source",
            other.sourceLocationOfCompilationUnit
          )
    }
    val clauses = List.newBuilder[MergeClause]
    while scanner.lookAhead().token == SqlToken.WHEN do
      val w   = consume(SqlToken.WHEN)
      val not = consumeIfExist(SqlToken.NOT)
      consume(SqlToken.MATCHED)
      val kind =
        if !not then
          MergeKind.Matched
        else if scanner.lookAhead().token == SqlToken.BY then
          consume(SqlToken.BY)
          val side = identifier().leafName.toLowerCase
          side match
            case "source" =>
              MergeKind.Missing
            case "target" =>
              MergeKind.Unmatched
            case other =>
              unexpected(
                scanner.lookAhead(),
                s"Expected source or target after by, but found ${other}"
              )
        else
          MergeKind.Unmatched
      val cond =
        scanner.lookAhead().token match
          case SqlToken.AND =>
            consume(SqlToken.AND)
            Some(rename(expression()))
          case _ =>
            None
      consume(SqlToken.THEN)
      val at     = scanner.lookAhead()
      val action =
        at.token match
          case SqlToken.UPDATE =>
            consume(SqlToken.UPDATE)
            consume(SqlToken.SET)
            MergeAction.Update(assignments().map(a => a.copy(expr = rename(a.expr))))
          case SqlToken.DELETE =>
            consume(SqlToken.DELETE)
            MergeAction.Delete
          case SqlToken.INSERT =>
            consume(SqlToken.INSERT)
            val columns =
              if scanner.lookAhead().token == SqlToken.L_PAREN then
                consume(SqlToken.L_PAREN)
                val cols = List.newBuilder[Identifier]
                cols += identifier()
                while consumeIfExist(SqlToken.COMMA) do
                  cols += identifier()
                consume(SqlToken.R_PAREN)
                cols.result()
              else
                Nil
            consume(SqlToken.VALUES)
            consume(SqlToken.L_PAREN)
            val values = expressionList().map(rename)
            consume(SqlToken.R_PAREN)
            if columns.isEmpty then
              throw StatusCode
                .NOT_IMPLEMENTED
                .newException(
                  "MERGE INSERT VALUES needs a column list: INSERT (c1, c2) VALUES (...)",
                  at.sourceLocation
                )
            if columns.size != values.size then
              throw StatusCode
                .SYNTAX_ERROR
                .newException(
                  s"MERGE INSERT names ${columns.size} columns but gives ${values.size} values",
                  at.sourceLocation
                )
            MergeAction.Insert(columns.zip(values).map((c, v) => UpdateAssignment(c, v, c.span)))
          case _ =>
            unexpected(at)
      val clause = MergeClause(kind, cond, action, spanFrom(w))
      MergeClause.validate(clause)
      clauses += clause
    end while
    AppendTo(source, target, span = spanFrom(t), keyColumns = keys, mergeClauses = clauses.result())

  end merge

  def delete(): Delete =
    val t = consume(SqlToken.DELETE)
    consume(SqlToken.FROM)
    val target = relationPrimary()

    val filteredRelation =
      scanner.lookAhead().token match
        case SqlToken.WHERE =>
          consume(SqlToken.WHERE)
          val cond = expression()
          Filter(target, cond, spanFrom(t))
        case _ =>
          // TODO Support delete form tbl using ...
          target

    def deleteExpr(x: Relation): Delete =
      x match
        case f: FilteringRelation =>
          deleteExpr(f.child)
        case r: TableRef =>
          Delete(filteredRelation, r.name, spanFrom(t))
        case f: FileScan =>
          Delete(filteredRelation, f.path, spanFrom(t))
        case other =>
          throw StatusCode
            .SYNTAX_ERROR
            .newException(
              s"delete statement can't have ${other.nodeName} operator",
              t.sourceLocation(using unit)
            )
    deleteExpr(filteredRelation)

  end delete

  def query(): Relation = nested(queryBody())

  private def queryBody(): Relation =
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.WITH =>
        // Handle WITH queries (CTEs)
        val (isRecursive, withStmts) = parseWithCTEs(t)
        val body                     = query()
        WithQuery(isRecursive, withStmts, body, spanFrom(t))
      case _ =>
        queryTail(queryRest(setOperand()))

  end queryBody

  /** An input of a set operation: a SELECT or VALUES without ORDER BY / LIMIT, or (query) */
  private def setOperand(): Relation =
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.VALUES =>
        values()
      case SqlToken.SELECT =>
        select()
      case SqlToken.L_PAREN =>
        consume(SqlToken.L_PAREN)
        val subQuery = query()
        consume(SqlToken.R_PAREN)
        subQuery match
          // Kept apart from the enclosing chain, which types its branches together
          case _: SetOperation =>
            BracedRelation(subQuery, spanFrom(t))
          case _ =>
            subQuery
      case _ =>
        unexpected(t)

  end setOperand

  def selectItems(): List[Attribute] =
    val items = List.newBuilder[Attribute]
    while canStartSelectItem && {
        items += selectItem()
        consumeIfExist(SqlToken.COMMA)
      }
    do
      (
    )
    items.result()

  private def canStartSelectItem: Boolean =
    val t = scanner.lookAhead()
    t.token match
      case token if token.isQueryDelimiter =>
        false
      case t
          if t.tokenType == TokenType.Keyword && !SqlToken.literalStartKeywords.contains(t) &&
            !SqlToken.expressionStartKeywords.contains(t) && !t.isNonReservedKeyword &&
            !keywordFunctionCall =>
        false
      case _ =>
        true
    end match

  end canStartSelectItem

  def selectItem(): SingleColumn =
    def selectItemWithAlias(item: Expression): SingleColumn =
      val t = scanner.lookAhead()
      t.token match
        case SqlToken.AS =>
          consume(SqlToken.AS)
          // Check if this is UDTF column aliases: function(...) AS (col1, col2, ...)
          val nextToken = scanner.lookAhead()
          if nextToken.token == SqlToken.L_PAREN && item.isInstanceOf[FunctionApply] then
            consume(SqlToken.L_PAREN)
            val aliases = List.newBuilder[Identifier]
            aliases += identifier()
            while scanner.lookAhead().token == SqlToken.COMMA do
              consume(SqlToken.COMMA)
              aliases += identifier()
            consume(SqlToken.R_PAREN)
            // Update the FunctionApply with column aliases
            val f        = item.asInstanceOf[FunctionApply]
            val udtfCall = f.copy(columnAliases = Some(aliases.result()))
            SingleColumn(EmptyName, udtfCall, spanFrom(t))
          else
            // Regular AS alias
            val alias = identifier()
            SingleColumn(alias, item, spanFrom(t))
        case SqlToken.IDENTIFIER if t.str.equalsIgnoreCase("export_state") =>
          // DuckDB's `agg(x) EXPORT_STATE` returns the aggregate's state, not an alias
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException("EXPORT_STATE is not supported", t.sourceLocation(using compilationUnit))
        case id
            if id.isIdentifier && id != SqlToken.BACK_QUOTED_IDENTIFIER &&
              SqlParser.notBareColumnAliases.contains(t.str.toLowerCase) =>
          unexpected(t, s"${t.str} can't be a column alias without AS")
        case id if id.isIdentifier && !startsClauseAfterRelation =>
          val alias = identifier()
          // Propagate the column name for a single column reference
          SingleColumn(alias, item, spanFrom(t))
        case SqlToken.DOUBLE_QUOTE_STRING =>
          val alias = identifier()
          SingleColumn(alias, item, spanFrom(t))
        case _ =>
          item match
            case i: Identifier =>
              // Propagate the column name for a single column reference
              SingleColumn(i, i, spanFrom(t))
            case _ =>
              SingleColumn(EmptyName, item, spanFrom(t))
      end match
    end selectItemWithAlias

    val expr = expression()
    selectItemWithAlias(expr)

  end selectItem

  /** A SELECT up to its QUALIFY clause */
  def select(): Relation =
    val outer = windowReferences
    windowReferences = Some(Nil)
    try selectBody()
    finally windowReferences = outer

  private def selectBody(): Relation =
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.SELECT =>
        consume(SqlToken.SELECT)
        val isDistinct = consumeIfExist(SqlToken.DISTINCT)
        // ALL is the default set quantifier, unless it is a column: `select all from t`
        if !isDistinct && scanner.lookAhead().token == SqlToken.ALL then
          val next     = scanner.peekTokens(2).last
          val isColumn =
            next.isQueryDelimiter ||
              Set(SqlToken.FROM, SqlToken.COMMA, SqlToken.AS, SqlToken.DOT, SqlToken.L_BRACKET)
                .contains(next)
          if !isColumn then
            consume(SqlToken.ALL)
        val items = reading("the select list")(selectItems())
        if items.isEmpty then
          expected("a column or '*'", scanner.lookAhead())
        var r = fromClause()
        r = whereClause(r)
        val g = groupBy(r)
        r = having(g)
        val windows = windowClause()

        val p = Project(r, items, spanFrom(t))
        qualify(p).map(q => resolveWindows(q, windows)) match
          case Some(q) if isDistinct =>
            val w = SingleColumn(NameExpr.EmptyName, Wildcard(q.span), q.span)
            r = Distinct(Project(q, List(w), spanFrom(t)), spanFrom(t))
          case Some(q) =>
            r = q
          case None if isDistinct =>
            r = Distinct(resolveWindows(p, windows), spanFrom(t))
          case None =>
            r = resolveWindows(p, windows)

//        g match
//            case g: GroupBy =>
//              val keyAttrs = g
//                .groupingKeys
//                .map { k =>
//                  SingleColumn(NameExpr.EmptyName, k.name, k.span)
//                }
//              Agg(r, keyAttrs ++ items, spanFrom(t))
//            case _ =>
//              Project(r, items, spanFrom(t))
        r
      case other =>
        expected("'SELECT', 'VALUES', or '('", t)
    end match

  end selectBody

  /**
    * The windows that the SELECT being parsed names, as in `over w`, until its WINDOW clause
    * defines them. None outside of a SELECT
    */
  private var windowReferences: Option[List[NameExpr]] = None

  private def windowName(): NameExpr =
    val t = scanner.lookAhead()
    if !t.token.isIdentifier && t.token != SqlToken.DOUBLE_QUOTE_STRING then
      expected("a window name", t)
    identifier()

  private def windowReference(): NameExpr =
    val name = windowName()
    windowReferences match
      case Some(names) =>
        windowReferences = Some(name :: names)
      case None =>
        undefinedWindow(name)
    name

  private def isMapCall(e: Expression): Boolean =
    e match
      case FunctionApply(name: NameExpr, _, _, _, _, _) =>
        name.fullName.equalsIgnoreCase("map")
      case _ =>
        false

  /** SQL prints map and trim in forms of their own, which can't be a table */
  private def refuseScalarFunction(name: NameExpr): Unit =
    if Set("map", "trim").contains(name.fullName.toLowerCase) then
      unexpected(name, s"${name.fullName} makes a value, not a table")

  private def refuseWildcard(e: Expression, holder: String): Unit =
    if e.isInstanceOf[Wildcard] then
      unexpected(e, s"${holder} takes no *")

  private def undefinedWindow(name: NameExpr): Nothing = unexpected(
    name,
    s"window ${name.leafName} is not defined in the WINDOW clause of this SELECT"
  )

  /** `WINDOW w AS (...), ...`: the windows by their names in lower case */
  private def windowClause(): Map[String, Window] =
    def define(windows: Map[String, Window]): Map[String, Window] =
      val name = windowName()
      val key  = name.leafName.toLowerCase
      if windows.contains(key) then
        unexpected(name, s"window ${name.leafName} is already defined")
      consume(SqlToken.AS)
      val start = scanner.lookAhead()
      if start.token != SqlToken.L_PAREN then
        expected("'('", start)
      val saved = windowReferences
      windowReferences = Some(Nil)
      val spec = windowSpec(start, isDefinition = true)
      // A window reads only those before it
      val window =
        spec.base match
          case Some(b) =>
            mergeWindow(spec, b, windows)
          case None =>
            spec
      windowReferences
        .getOrElse(Nil)
        .filterNot(n => spec.base.exists(_ eq n))
        .foreach(n => unexpected(n, "A window can't be defined over another window function"))
      windowReferences = saved
      val defined = windows + (key -> window)
      if consumeIfExist(SqlToken.COMMA) then
        define(defined)
      else
        defined
    end define

    if consumeIfExist(SqlToken.WINDOW) then
      define(Map.empty)
    else
      Map.empty

  end windowClause

  /** `w`, which refers to the window `base`, with the definition of that window in it */
  private def mergeWindow(w: Window, base: NameExpr, windows: Map[String, Window]): Window =
    val name = base.leafName
    val b    = windows.getOrElse(name.toLowerCase, undefinedWindow(base))
    if w.isReference then
      b.copy(span = w.span)
    else
      // As in DuckDB: a window adds the clauses that the one it extends doesn't have
      if b.frame.nonEmpty then
        unexpected(base, s"window ${name} can't be extended because it has a frame")
      if b.partitionBy.nonEmpty && w.partitionBy.nonEmpty then
        unexpected(base, s"PARTITION BY is given twice: window ${name} has its own")
      if b.orderBy.nonEmpty && w.orderBy.nonEmpty then
        unexpected(base, s"ORDER BY is given twice: window ${name} has its own")
      Window(b.partitionBy ++ w.partitionBy, b.orderBy ++ w.orderBy, w.frame, w.span)

  /** Replace the windows that the SELECT `r` refers to by name with their definitions */
  private def resolveWindows[R <: Relation](r: R, windows: Map[String, Window]): R =
    val references = windowReferences.getOrElse(Nil)
    if references.isEmpty then
      r
    else
      references.find(n => !windows.contains(n.leafName.toLowerCase)).foreach(undefinedWindow)
      r.transformUpExpressions {
          case w: Window if w.base.nonEmpty =>
            mergeWindow(w, w.base.get, windows)
        }
        .asInstanceOf[R]

  private def handleTableSample(r: Relation): Relation =
    def samplingSize(method: Option[SamplingMethod] = None): SamplingSize =
      val t = scanner.lookAhead()
      t.token match
        case SqlToken.INTEGER_LITERAL =>
          consumeToken()
          scanner.lookAhead().token match
            case SqlToken.ROWS =>
              consumeToken()
              SamplingSize.Rows(longValue(t))
            case SqlToken.MOD =>
              consumeToken()
              SamplingSize.Percentage(doubleValue(t))
            case _ =>
              method match
                case Some(SamplingMethod.bernoulli | SamplingMethod.system) =>
                  // A number without a unit is a percentage, as in Trino
                  SamplingSize.Percentage(doubleValue(t))
                case _ =>
                  SamplingSize.Rows(longValue(t))
        case SqlToken.DOUBLE_LITERAL =>
          consumeToken()
          // % is not required in Trino
          consumeIfExist(SqlToken.MOD)
          SamplingSize.Percentage(doubleValue(t))
        case SqlToken.FLOAT_LITERAL =>
          consumeToken()
          // % is not required in Trino
          consumeIfExist(SqlToken.MOD)
          SamplingSize.Percentage(floatValue(t))
        case SqlToken.DECIMAL_LITERAL =>
          consumeToken()
          consumeIfExist(SqlToken.MOD)
          SamplingSize.Percentage(doubleValue(t))
        case _ =>
          // For any other expression (parenthesized, arithmetic, etc.)
          val expr = expression()
          SamplingSize.PercentageExpr(expr)
      end match
    end samplingSize

    def samplingMethod(): SamplingMethod =
      val t          = scanner.lookAhead()
      val methodName =
        t.token match
          case SqlToken.SYSTEM =>
            consumeToken()
            t.str
          case id if id.isIdentifier =>
            consumeToken()
            t.str
          case _ =>
            expected("a sampling method", t)
      try
        SamplingMethod.valueOf(methodName.toLowerCase) match
          case SamplingMethod.rendezvous =>
            // Rendezvous sampling needs sampling keys, which SQL TABLESAMPLE has no place for
            unexpected(t, "RENDEZVOUS sampling is not supported in SQL")
          case m =>
            m
      catch
        case e: IllegalArgumentException =>
          unexpected(t, s"Unknown sampling method '${methodName}'")

    scanner.lookAhead().token match
      case SqlToken.TABLESAMPLE =>
        consume(SqlToken.TABLESAMPLE)
        val m = samplingMethod() // e.g., BERNOULLI, SYSTEM
        consume(SqlToken.L_PAREN)
        // Handle different expression types for sampling size
        val size = samplingSize(Some(m))
        consume(SqlToken.R_PAREN)
        Sample(r, Some(m), size, spanFrom(r.span))
      case SqlToken.USING =>
        // Handle DuckDB USING SAMPLE syntax
        consume(SqlToken.USING)
        consume(SqlToken.SAMPLE)

        val (method, size) =
          scanner.lookAhead().token match
            case t if t.isIdentifier =>
              // sampling-method sample-size
              val m = samplingMethod()
              consume(SqlToken.L_PAREN)
              val s = samplingSize()
              (m, s)
            case _ =>
              val s = samplingSize()
              consume(SqlToken.L_PAREN)
              val m = samplingMethod()
              (m, s)
        consume(SqlToken.R_PAREN)
        Sample(r, Some(method), size, spanFrom(r.span))
      case _ =>
        r

    end match

  end handleTableSample

  private def parseLateralViewRest(child: Relation, lateralToken: TokenData[SqlToken]): Relation =
    consume(SqlToken.VIEW)

    // Check for optional OUTER keyword
    val isOuter = consumeIfExist(SqlToken.OUTER)

    // Parse the generator function (e.g., explode(word2freq))
    val funcName = identifier()
    refuseScalarFunction(funcName)
    consume(SqlToken.L_PAREN)
    val args = expressionList()
    consume(SqlToken.R_PAREN)

    // Create the function expression
    val funcExpr = FunctionApply(
      funcName,
      args.map(expr => FunctionArg(None, expr, false, Nil, expr.span)),
      None,
      None,
      None,
      spanFrom(funcName.span)
    )

    // Parse table alias (e.g., t2)
    val tableAlias = identifier()

    // Parse AS keyword and column aliases (e.g., AS word, freq)
    val columnAliases =
      if consumeIfExist(SqlToken.AS) then
        parseIdentifierList()
      else
        Seq.empty

    LateralView(
      child = child,
      exprs = Seq(funcExpr),
      tableAlias = tableAlias,
      columnAliases = columnAliases,
      isOuter = isOuter,
      span = spanFrom(lateralToken)
    )

  end parseLateralViewRest

  /**
    * The comma join of `left` and `right` with the joins that follow, which bind tighter than the
    * comma. That decides the columns that NATURAL, USING, and names without a table read, and the
    * unmatched rows of a RIGHT or FULL join. Other joins give the same rows after the comma join,
    * which builds a left-deep plan
    */
  private def joinAfterComma(left: Relation, right: Relation): Relation =
    def comma(r: Relation): Relation = Join(
      JoinType.ImplicitJoin,
      left,
      r,
      NoJoinCriteria,
      asof = false,
      spanFrom(r.span)
    )

    // Whether the condition reads the same columns next to the tables before the comma
    def namesTables(e: Expression): Boolean =
      e match
        case _: DotRef =>
          true
        case _: Identifier | _: SubQueryExpression =>
          false
        case f: FunctionApply =>
          // In `k.lower()`, k is a column
          val ownsMethod =
            f.base match
              case DotRef(q, _, _, _) =>
                namesTables(q)
              case _ =>
                true
          ownsMethod && f.args.forall(namesTables)
        case other =>
          other.children.forall(namesTables)

    def semiJoinCondition(e: Expression): Option[Expression] =
      e match
        case Not(x, _) =>
          semiJoinCondition(x)
        case Exists(SubQueryExpression(Project(Filter(_, cond, _), _, _), _), _) =>
          Some(cond)
        case _ =>
          None

    @scala.annotation.tailrec
    def loop(joined: Relation, leftDeep: Option[Relation]): Relation =
      val next: Option[Relation] =
        scanner.lookAhead().token match
          case SqlToken.LEFT | SqlToken.RIGHT | SqlToken.INNER | SqlToken.FULL | SqlToken.CROSS |
              SqlToken.ASOF | SqlToken.JOIN | SqlToken.NATURAL =>
            Some(join(joined))
          case SqlToken.IDENTIFIER =>
            joinKindWord.filterNot(_ == "positional").map(kind => semiOrAntiJoin(joined, kind))
          case _ =>
            None
      next match
        case None =>
          leftDeep.getOrElse(comma(joined))
        case Some(j: Join) =>
          val sameRows =
            (j.joinType, j.cond) match
              case (JoinType.InnerJoin | JoinType.LeftOuterJoin, on: JoinOn) =>
                namesTables(on.expr)
              case (JoinType.CrossJoin, _) =>
                true
              case _ =>
                false
          loop(j, leftDeep.filter(_ => sameRows).map(l => j.copy(left = l)))
        case Some(f: Filter) =>
          val sameRows = semiJoinCondition(f.filterExpr).exists(namesTables)
          loop(f, leftDeep.filter(_ => sameRows).map(l => f.copy(child = l)))
        case Some(other) =>
          loop(other, None)

    loop(right, Some(comma(right)))

  end joinAfterComma

  private def relationRest(r: Relation): Relation =
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.TABLESAMPLE =>
        // After a join condition or a LATERAL VIEW. The one of a table belongs to relation()
        relationRest(sampled(r))
      case SqlToken.LATERAL =>
        // Save token position for span tracking
        val lateralToken = consume(SqlToken.LATERAL)
        val nextToken    = scanner.lookAhead()
        if nextToken.token == SqlToken.VIEW then
          // Handle LATERAL VIEW
          val lateralView = parseLateralViewRest(r, lateralToken)
          relationRest(lateralView)
        else
          // Support for standalone LATERAL (subquery)
          consume(SqlToken.L_PAREN)
          val subQuery = query()
          consume(SqlToken.R_PAREN)
          relationRest(Lateral(subQuery, spanFrom(lateralToken)))
      case SqlToken.COMMA =>
        consume(SqlToken.COMMA)
        relationRest(joinAfterComma(r, relation()))
      case SqlToken.LEFT | SqlToken.RIGHT | SqlToken.INNER | SqlToken.FULL | SqlToken.CROSS |
          SqlToken.ASOF | SqlToken.JOIN | SqlToken.NATURAL =>
        relationRest(join(r))
      case SqlToken.CLUSTER | SqlToken.DISTRIBUTE | SqlToken.SORT =>
        val hinted = hivePartitionClauses(r)
        relationRest(hinted)
      case SqlToken.IDENTIFIER if joinKindWord.nonEmpty =>
        joinKindWord.get match
          case "positional" =>
            throw StatusCode
              .NOT_IMPLEMENTED
              .newException(
                "POSITIONAL JOIN is not supported",
                t.sourceLocation(using compilationUnit)
              )
          case kind =>
            relationRest(semiOrAntiJoin(r, kind))
      case _ =>
        r
    end match
  end relationRest

  def fromClause(): Relation =

    val t = scanner.lookAhead()
    t.token match
      case SqlToken.FROM =>
        consume(SqlToken.FROM)
        reading("'FROM'")(relationRest(relation()))
      case d if d.isQueryDelimiter =>
        EmptyRelation(spanFrom(t))
      case SqlToken.WHERE | SqlToken.GROUP | SqlToken.HAVING | SqlToken.WINDOW | SqlToken.QUALIFY |
          SqlToken.ORDER | SqlToken.LIMIT | SqlToken.OFFSET | SqlToken.FETCH | SqlToken.CLUSTER |
          SqlToken.DISTRIBUTE | SqlToken.SORT | SqlToken.UNION | SqlToken.INTERSECT | SqlToken
            .EXCEPT | SqlToken.WITH =>
        // SELECT without FROM clause, followed by WHERE/GROUP BY/HAVING/ORDER BY/LIMIT/etc.
        EmptyRelation(spanFrom(t))
      case _ =>
        unexpected(t)

  end fromClause

  def whereClause(input: Relation): Relation =
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.WHERE =>
        consume(SqlToken.WHERE)
        val cond = reading("'WHERE'")(booleanExpression())
        Filter(input, cond, spanFrom(t))
      case _ =>
        input

  def groupBy(input: Relation): Relation =
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.GROUP =>
        consume(SqlToken.GROUP)
        consume(SqlToken.BY)
        val distinct = consumeIfExist(SqlToken.DISTINCT)
        val first    = scanner.lookAhead()
        if first.token == SqlToken.ALL then
          unexpected(first, "GROUP BY ALL isn't supported. List the grouping keys")
        val items = reading("'GROUP BY'")(groupByItemList())
        if items.isEmpty then
          expected("a grouping key", first)
        val hasSets = items.exists {
          case _: GroupingSets | _: Cube | _: Rollup =>
            true
          case _ =>
            false
        }
        GroupBy(input, items, spanFrom(t), distinct = distinct && hasSets, isSql = true)
      case _ =>
        input

  /** A key that starts with a name. A name after it isn't its alias, but a key without a comma */
  private def groupingKey(): UnresolvedGroupingKey =
    val t = scanner.lookAhead()
    expression() match
      case i: Identifier =>
        UnresolvedGroupingKey(i, i, spanFrom(t))
      case e =>
        UnresolvedGroupingKey(NameExpr.EmptyName, e, spanFrom(t))

  def groupByItemList(): List[GroupingKey] =
    val items = List.newBuilder[GroupingKey]
    var more  = true
    while more do
      // Nothing after a trailing comma
      val item = groupByItem()
      items ++= item
      more = item.nonEmpty && consumeIfExist(SqlToken.COMMA)
    items.result()

  /** The keys of an item of GROUP BY, or nothing at the end of the clause */
  private def groupByItem(): List[GroupingKey] =
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.GROUPING =>
        consume(SqlToken.GROUPING)
        consume(SqlToken.SETS)
        consume(SqlToken.L_PAREN)
        val sets = parseGroupingSets()
        consume(SqlToken.R_PAREN)
        List(GroupingSets(sets, spanFrom(t)))
      case SqlToken.CUBE =>
        consume(SqlToken.CUBE)
        val keys = groupingKeysInParentheses()
        List(Cube(keys, spanFrom(t)))
      case SqlToken.ROLLUP =>
        consume(SqlToken.ROLLUP)
        val keys = groupingKeysInParentheses()
        List(Rollup(keys, spanFrom(t)))
      case _ if startsClauseAfterRelation =>
        Nil
      case SqlToken.L_PAREN if scanner.peekTokens(2).last == SqlToken.R_PAREN =>
        // All rows are one group, also when there are none
        List(GroupingSets(List(groupingKeysInParentheses()), spanFrom(t)))
      case SqlToken.L_PAREN
          if scanner.parenHasTopLevelComma() && !scanner.peekTokens(2).last.isQueryStart =>
        consume(SqlToken.L_PAREN)
        val keys = expressionList().map(e => UnresolvedGroupingKey(NameExpr.EmptyName, e, e.span))
        consume(SqlToken.R_PAREN)
        keys
      case token
          if !token.isIdentifier && token.tokenType == TokenType.Keyword &&
            !canStartExpression(token) =>
        Nil
      case SqlToken.EOF =>
        Nil
      case e if e.isQueryDelimiter =>
        Nil
      case _ =>
        List(groupingKeyOrExpression())
    end match

  end groupByItem

  private def groupingKeyOrExpression(): GroupingKey =
    if scanner.lookAhead().token.isIdentifier then
      groupingKey()
    else
      val e = expression()
      UnresolvedGroupingKey(NameExpr.EmptyName, e, e.span)

  /** `(a, b)`, or `()` without a key */
  private def groupingKeysInParentheses(): List[GroupingKey] =
    consume(SqlToken.L_PAREN)
    val keys =
      if scanner.lookAhead().token == SqlToken.R_PAREN then
        Nil
      else
        parseGroupingKeyList()
    consume(SqlToken.R_PAREN)
    keys

  def parseGroupingSets(): List[List[GroupingKey]] =
    val sets = List.newBuilder[List[GroupingKey]]
    var more = true
    while more && scanner.lookAhead().token != SqlToken.R_PAREN do
      sets += (
        if scanner.lookAhead().token == SqlToken.L_PAREN then
          groupingKeysInParentheses()
        else
          val t = scanner.lookAhead()
          if Set("rollup", "cube", "grouping").contains(t.str.toLowerCase) &&
            (scanner.peekTokens(2).last == SqlToken.L_PAREN || t.token == SqlToken.GROUPING)
          then
            unexpected(t, s"${t.str} inside grouping sets isn't supported")
          // A key without parentheses is a set of its own
          List(groupingKeyOrExpression())
      )
      more = consumeIfExist(SqlToken.COMMA)
    sets.result()

  def parseGroupingKeyList(): List[GroupingKey] = parseCommaSeparatedList(() =>
    groupingKeyOrExpression()
  )

  def having(input: Relation): Relation =
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.HAVING =>
        consume(SqlToken.HAVING)
        val cond    = reading("'HAVING'")(booleanExpression())
        val grouped =
          input match
            case g: GroupBy =>
              g
            case other =>
              // HAVING without GROUP BY filters the single group of all rows
              GroupBy(other, Nil, spanFrom(t), isSql = true)
        Filter(grouped, cond, spanFrom(t))
      case _ =>
        input

  private def qualify(select: Project): Option[Qualify] =
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.QUALIFY =>
        consume(SqlToken.QUALIFY)
        val cond = booleanExpression()
        if !(cond :: select.selectItems).exists(SqlGenerator.hasWindow) then
          unexpected(t, "QUALIFY needs a window function in it or in the SELECT list. Use WHERE")
        Some(Qualify(select, cond, spanFrom(t)))
      case _ =>
        None

  /**
    * The clauses ending a query: ORDER BY, LIMIT / OFFSET / FETCH, and Hive's CLUSTER / DISTRIBUTE
    * / SORT BY, which come before LIMIT. After `(with ... select ...)` they belong to that SELECT,
    * as in DuckDB
    */
  private def queryTail(input: Relation): Relation =
    input match
      case w: WithQuery =>
        w.copy(queryBody = queryTail(w.queryBody))
      case _ =>
        val sorted  = orderBy(input)
        val limited = limitAndOffset(sorted)
        val hinted  = hivePartitionClauses(limited)
        if limited eq sorted then
          limitAndOffset(hinted)
        else
          hinted

  /** The number of columns a SELECT returns, when it has no `*` or other item of many columns */
  private def outputColumns(r: Relation): Option[Int] =
    def single(a: Attribute): Boolean =
      a match
        case SingleColumn(_, e, _) =>
          e match
            case _: Wildcard =>
              false
            case n: NameExpr =>
              n.leafName != "*"
            case f: FunctionApply if isMapCall(f) =>
              true
            case _: FunctionApply =>
              // COLUMNS(*) and unnest can return many columns
              false
            case _ =>
              true
        case _ =>
          false
    r match
      case p: Project if p.selectItems.forall(single) =>
        Some(p.selectItems.size)
      case Project(q: Qualify, _, _) =>
        // SELECT DISTINCT ... QUALIFY
        outputColumns(q)
      case q: Qualify =>
        outputColumns(q.child)
      case d: Distinct =>
        outputColumns(d.child)
      case s: SetOperation =>
        s.children.headOption.flatMap(outputColumns)
      case _ =>
        None

  end outputColumns

  def orderBy(input: Relation): Relation =
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.ORDER =>
        consume(SqlToken.ORDER)
        consume(SqlToken.BY)
        val items = reading("'ORDER BY'")(sortItems())
        items.foreach(i => rejectLiteralSortKey(i, positional = true))
        outputColumns(input).foreach { n =>
          items
            .map(_.sortKey)
            .collect {
              case l: LongLiteral if l.value > n =>
                l
            }
            .foreach(l => unexpected(l, s"ORDER term out of range - should be between 1 and ${n}"))
        }
        val keys =
          input match
            case Distinct(Project(q: Qualify, _, _), _) =>
              items.map(k => k.copy(sortKey = QualifyRewrite.distinctSortKey(k.sortKey, q)))
            case _ =>
              items
        Sort(input, keys, spanFrom(t), readsInput = true)
      case _ =>
        input

  /**
    * Parse `LIMIT l OFFSET o`. SQL skips the offset rows before applying the limit, so the plan is
    * Limit(Offset(input)), which reads in pipeline order like every other plan node
    */
  def limitAndOffset(input: Relation): Relation =
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.LIMIT =>
        val n = rowCount()
        limitOver(offset(input), n, t)
      case SqlToken.OFFSET =>
        // `OFFSET o LIMIT l` and `OFFSET o FETCH FIRST n ROWS ONLY`
        val skipped = offset(input)
        val t2      = scanner.lookAhead()
        t2.token match
          case SqlToken.LIMIT | SqlToken.FETCH =>
            limitOver(skipped, rowCount(), t2)
          case _ =>
            skipped
      case SqlToken.FETCH =>
        limitOver(input, rowCount(), t)
      case _ =>
        input

  private def limitOver(
      input: Relation,
      rowCount: Option[LongLiteral],
      t: TokenData[SqlToken]
  ): Relation =
    rowCount match
      case Some(n) =>
        Limit(input, n, spanFrom(t))
      case None =>
        input

  /**
    * The row count of `LIMIT n` or `FETCH (FIRST | NEXT) [n] (ROW | ROWS) ONLY`, or None for `LIMIT
    * ALL`
    */
  private def rowCount(): Option[LongLiteral] =
    def integer(): LongLiteral =
      val n = consume(SqlToken.INTEGER_LITERAL)
      LongLiteral(longValue(n), n.str, n.span)

    if consumeIfExist(SqlToken.LIMIT) then
      Option.unless(consumeIfExist(SqlToken.ALL))(integer())
    else
      val t = consume(SqlToken.FETCH)
      if !consumeIfExist(SqlToken.FIRST) then
        consume(SqlToken.NEXT)
      val n =
        if scanner.lookAhead().token == SqlToken.INTEGER_LITERAL then
          integer()
        else
          LongLiteral(1, "1", spanFrom(t))
      if !consumeIfExist(SqlToken.ROWS) then
        consume(SqlToken.ROW)
      consume(SqlToken.ONLY)
      Some(n)

  def offset(input: Relation): Relation =
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.OFFSET =>
        consume(SqlToken.OFFSET)
        val offset = consume(SqlToken.INTEGER_LITERAL)
        if !consumeIfExist(SqlToken.ROWS) then
          consumeIfExist(SqlToken.ROW)
        Offset(input, LongLiteral(longValue(offset), offset.str, offset.span), spanFrom(t))
      case _ =>
        input

  def values(): Values =
    def value(): Expression =
      val t = scanner.lookAhead()
      t.token match
        case SqlToken.L_PAREN =>
          consume(SqlToken.L_PAREN)
          val values = expressionList()
          consume(SqlToken.R_PAREN)
          ArrayConstructor(values, spanFrom(t))
        case _ =>
          expression() match
            case a: ArrayConstructor =>
              // A row with an array. An array alone would be a row with its elements
              ArrayConstructor(List(a), a.span)
            case e =>
              e

    def valueList(): List[Expression] =
      @tailrec
      def loop(acc: List[Expression]): List[Expression] =
        val v = value()
        scanner.lookAhead().token match
          case SqlToken.COMMA =>
            consume(SqlToken.COMMA)
            loop(v :: acc)
          case _ =>
            (v :: acc).reverse
      loop(Nil)

    val t = scanner.lookAhead()
    t.token match
      case SqlToken.VALUES =>
        consume(t.token)
        val values = valueList()
        Values(values, EmptyRelationType, spanFrom(t))
      case _ =>
        unexpected(t)

  end values

  def show(): Relation =
    def inExpr(): QualifiedName =
      scanner.lookAhead().token match
        case SqlToken.IN | SqlToken.FROM =>
          consumeToken()
          qualifiedName()
        case _ =>
          EmptyName

    def likePattern(): Option[Expression] =
      if consumeIfExist(SqlToken.LIKE) then
        val t = scanner.lookAhead()
        expression() match
          case s: StringLiteral =>
            Some(s)
          case _ =>
            unexpected(t, "LIKE of SHOW takes a text")
      else
        None

    val t = consume(SqlToken.SHOW)

    // Use token pattern matching instead of consuming identifiers
    scanner.lookAhead().token match
      case SqlToken.CREATE =>
        consume(SqlToken.CREATE)
        scanner.lookAhead().token match
          case SqlToken.TABLE =>
            consume(SqlToken.TABLE)
            val tableName = qualifiedName()
            Show(ShowType.createTable, tableName, None, spanFrom(t))
          case SqlToken.VIEW =>
            consume(SqlToken.VIEW)
            val viewName = qualifiedName()
            Show(ShowType.createView, viewName, None, spanFrom(t))
          case SqlToken.SCHEMA =>
            consume(SqlToken.SCHEMA)
            val schemaName = qualifiedName()
            Show(ShowType.createSchema, schemaName, None, spanFrom(t))
          case SqlToken.MATERIALIZED =>
            consume(SqlToken.MATERIALIZED)
            consume(SqlToken.VIEW)
            val viewName = qualifiedName()
            Show(ShowType.createMaterializedView, viewName, None, spanFrom(t))
          case _ =>
            // Handle FUNCTION as identifier since there's no FUNCTION token, only FUNCTIONS
            val next = identifier()
            if next.leafName.toLowerCase == "function" then
              val functionName = qualifiedName()
              Show(ShowType.createFunction, functionName, None, spanFrom(t))
            else
              unexpected(
                next,
                s"Expected TABLE, VIEW, SCHEMA, MATERIALIZED VIEW, or FUNCTION after CREATE, but found: ${next
                    .leafName}"
              )
        end match
      case SqlToken.FUNCTIONS =>
        consume(SqlToken.FUNCTIONS)
        Show(ShowType.functions, EmptyName, likePattern(), spanFrom(t))
      case SqlToken.GRANTS =>
        consume(SqlToken.GRANTS)
        if consumeIfExist(SqlToken.ON) then
          val k = scanner.lookAhead()
          if k.token != SqlToken.TABLE && PrivilegeSyntax.isObjectKind(k.str) && !nextIsNameEnd(1)
          then
            consumeToken()
            ShowGrants(Some(PrivilegeSyntax.objectKind(k.str)), qualifiedName(), None, spanFrom(t))
          else
            // Passed through to Trino without an access policy
            consumeIfExist(SqlToken.TABLE)
            Show(ShowType.grants, qualifiedName(), None, spanFrom(t))
        else if consumeIfExist(SqlToken.TO) then
          ShowGrants(None, EmptyName, Some(granteeName()), spanFrom(t))
        else
          Show(ShowType.grants, EmptyName, None, spanFrom(t))
      case SqlToken.STATS =>
        consume(SqlToken.STATS)
        consume(SqlToken.FOR)
        scanner.lookAhead().token match
          case SqlToken.L_PAREN =>
            // TODO: SHOW STATS FOR (query) - for now, skip query parsing
            // This would require more sophisticated parsing of nested queries
            throw StatusCode
              .SYNTAX_ERROR
              .newException("SHOW STATS FOR (query) is not yet supported")
          case _ =>
            // SHOW STATS FOR table
            val tableName = qualifiedName()
            Show(ShowType.stats, tableName, None, spanFrom(t))
      case SqlToken.BRANCHES =>
        consume(SqlToken.BRANCHES)
        val inExpr =
          if consumeIfExist(SqlToken.FROM) || consumeIfExist(SqlToken.IN) then
            consume(SqlToken.TABLE)
            qualifiedName()
          else
            EmptyName
        Show(ShowType.branches, inExpr, None, spanFrom(t))
      case SqlToken.CURRENT =>
        consume(SqlToken.CURRENT)
        consume(SqlToken.ROLES)
        val inExpr =
          if consumeIfExist(SqlToken.FROM) || consumeIfExist(SqlToken.IN) then
            qualifiedName()
          else
            EmptyName
        Show(ShowType.currentRoles, inExpr, None, spanFrom(t))
      case SqlToken.ROLE =>
        consume(SqlToken.ROLE)
        consume(SqlToken.GRANTS)
        val inExpr =
          if consumeIfExist(SqlToken.FROM) || consumeIfExist(SqlToken.IN) then
            qualifiedName()
          else
            EmptyName
        Show(ShowType.roleGrants, inExpr, None, spanFrom(t))
      case SqlToken.SESSION =>
        consume(SqlToken.SESSION)
        Show(ShowType.session, EmptyName, None, spanFrom(t))
      case _ =>
        // Handle remaining SHOW commands that don't have specific tokens (like TABLES, COLUMNS, etc.)
        // Fall back to identifier-based parsing for backwards compatibility
        val name = identifier()
        try
          val tpe = ShowType.valueOf(name.leafName.toLowerCase)
          tpe match
            case ShowType.databases | ShowType.tables | ShowType.schemas =>
              val in = inExpr()
              Show(tpe, in, likePattern(), spanFrom(t))
            case ShowType.catalogs =>
              Show(ShowType.catalogs, EmptyName, likePattern(), spanFrom(t))
            case ShowType.columns =>
              // Handle "SHOW COLUMNS FROM table" syntax
              consume(SqlToken.FROM)
              val tableName = qualifiedName()
              Show(ShowType.columns, tableName, likePattern(), spanFrom(t))
            case _ =>
              unexpected(name)
        catch
          case e: IllegalArgumentException =>
            unexpected(name, s"Unknown SHOW type: ${name.leafName}")
    end match

  end show

  def use(): UseSchema =
    val t      = consume(SqlToken.USE)
    val schema = qualifiedName()
    UseSchema(schema, spanFrom(t))

  def expressionList(): List[Expression] =
    @tailrec
    def next(acc: List[Expression]): List[Expression] =
      val e = expression()
      scanner.lookAhead().token match
        case SqlToken.COMMA =>
          consume(SqlToken.COMMA)
          next(e :: acc)
        case _ =>
          (e :: acc).reverse

    next(Nil)

  def expression(): Expression = booleanExpression()

  /** An expression that spans the whole text: a token after it is a syntax error */
  def wholeExpression(): Expression =
    val e = expression()
    val t = scanner.lookAhead()
    if t.token != SqlToken.EOF then
      unexpected(t)
    e

  // Boolean and arithmetic operators parse with standard SQL precedence, each level
  // left-associative: OR < AND < NOT < IS < comparison < IN/LIKE/RLIKE/BETWEEN < +,- < *,/,% <
  // unary +/-.
  // Every level of nesting calls them all, so each reads its first operand before it needs the
  // locals of its loop: a thread's stack of 1 MB has to hold hundreds of levels
  def booleanExpression(): Expression = orRest(andExpression())

  private def orRest(first: Expression): Expression =
    var expr     = first
    var continue = true
    while continue do
      val t = scanner.lookAhead()
      t.token match
        case SqlToken.OR =>
          consume(SqlToken.OR)
          expr = Or(expr, andExpression(), spanFrom(t))
        case _ =>
          continue = false
    expr

  private def andExpression(): Expression = andRest(notExpression())

  private def andRest(first: Expression): Expression =
    var expr     = first
    var continue = true
    while continue do
      val t = scanner.lookAhead()
      t.token match
        case SqlToken.AND =>
          consume(SqlToken.AND)
          expr = And(expr, notExpression(), spanFrom(t))
        case _ =>
          continue = false
    expr

  private def notExpression(): Expression =
    scanner.lookAhead().token match
      case SqlToken.EXCLAMATION | SqlToken.NOT =>
        negation()
      case _ =>
        valueExpression()

  private def negation(): Expression =
    val t = consumeToken()
    Not(nested(notExpression()), spanFrom(t))

  /**
    * Eq and NotEq with a bare NullLiteral are Wvlet's null checks. In SQL `x = null` is never true,
    * so keep it a comparison with the parenthesized NULL
    */
  private def nullOperand(e: Expression): Expression =
    e match
      case n: NullLiteral =>
        ParenthesizedExpression(n, n.span)
      case _ =>
        e

  /**
    * Predicates that DuckDB doesn't chain: `a = b = c`, `a < b < c`, `a IS DISTINCT FROM b IS
    * DISTINCT FROM c`. Nor does it chain `a BETWEEN b AND c IN (...)`
    */
  private enum Chained:
    case Nothing,
      Comparison,
      Distinct

  /** True before the query of `x IN (SELECT ...)` or `ANY(SELECT ...)`, which has no parentheses */
  private var queryArgumentAllowed = false

  def valueExpression(): Expression =
    /** @param after the predicate `left` ends with, which can't be followed by another one */
    def valueExpressionRest(left: Expression, after: Chained = Chained.Nothing): Expression =
      val expr    = rangePredicateRest(left)
      val t       = scanner.lookAhead()
      val chained =
        after match
          case Chained.Comparison =>
            comparisonTokens.contains(t.token)
          case Chained.Distinct =>
            comparisonTokens.contains(t.token) ||
            t.token == SqlToken.IS &&
            scanner
              .peekTokens(3)
              .drop(1)
              .dropWhile(_ == SqlToken.NOT)
              .headOption
              .contains(SqlToken.DISTINCT)
          case Chained.Nothing =>
            false
      if chained then
        chainedPredicates(t)
      t.token match
        case op if comparisonTokens.contains(op) =>
          valueExpressionRest(comparisonRest(expr), Chained.Comparison)
        case SqlToken.IS =>
          consume(SqlToken.IS)
          scanner.lookAhead().token match
            case SqlToken.NOT =>
              consume(SqlToken.NOT)
              scanner.lookAhead().token match
                case SqlToken.NULL =>
                  consume(SqlToken.NULL)
                  valueExpressionRest(IsNotNull(expr, spanFrom(t)))
                case SqlToken.DISTINCT =>
                  consume(SqlToken.DISTINCT)
                  consume(SqlToken.FROM)
                  val right = comparison()
                  valueExpressionRest(NotDistinctFrom(expr, right, spanFrom(t)), Chained.Distinct)
                case SqlToken.TRUE | SqlToken.FALSE =>
                  // Unlike !=, never NULL
                  valueExpressionRest(DistinctFrom(expr, literal(), spanFrom(t)))
                case SqlToken.UNKNOWN =>
                  consume(SqlToken.UNKNOWN)
                  valueExpressionRest(IsNotNull(expr, spanFrom(t)))
                case _ =>
                  expected(
                    "'NULL', 'TRUE', 'FALSE', 'UNKNOWN', or 'DISTINCT FROM'",
                    scanner.lookAhead()
                  )
            case SqlToken.NULL =>
              consume(SqlToken.NULL)
              valueExpressionRest(IsNull(expr, spanFrom(t)))
            case SqlToken.DISTINCT =>
              consume(SqlToken.DISTINCT)
              consume(SqlToken.FROM)
              val right = comparison()
              valueExpressionRest(DistinctFrom(expr, right, spanFrom(t)), Chained.Distinct)
            case SqlToken.TRUE | SqlToken.FALSE =>
              // Unlike =, never NULL
              valueExpressionRest(NotDistinctFrom(expr, literal(), spanFrom(t)))
            case SqlToken.UNKNOWN =>
              consume(SqlToken.UNKNOWN)
              valueExpressionRest(IsNull(expr, spanFrom(t)))
            case _ =>
              expected(
                "'NULL', 'NOT', 'TRUE', 'FALSE', 'UNKNOWN', or 'DISTINCT FROM'",
                scanner.lookAhead()
              )
          end match
        // `x ISNULL` and `x NOTNULL` of DuckDB and PostgreSQL
        case SqlToken.IDENTIFIER if t.str.equalsIgnoreCase("isnull") =>
          consumeToken()
          valueExpressionRest(IsNull(expr, spanFrom(t)))
        case SqlToken.IDENTIFIER if t.str.equalsIgnoreCase("notnull") =>
          consumeToken()
          valueExpressionRest(IsNotNull(expr, spanFrom(t)))
        case _ =>
          expr
      end match
    end valueExpressionRest

    valueExpressionRest(additiveExpression())

  end valueExpression

  /** The right side of IS DISTINCT FROM: `a IS DISTINCT FROM b = c` compares a with `b = c` */
  private def comparison(): Expression =
    val left = rangePredicate()
    if comparisonTokens.contains(scanner.lookAhead().token) then
      comparisonRest(left)
    else
      left

  /** The comparison of `left` whose operator comes next */
  private def comparisonRest(left: Expression): Expression =
    val t     = consumeToken()
    val right = rangePredicate()
    val span  = spanFrom(t)
    t.token match
      case SqlToken.NEQ | SqlToken.NEQ2 =>
        NotEq(left, nullOperand(right), span)
      case SqlToken.LT =>
        LessThan(left, right, span)
      case SqlToken.GT =>
        GreaterThan(left, right, span)
      case SqlToken.LTEQ =>
        LessThanOrEq(left, right, span)
      case SqlToken.GTEQ =>
        GreaterThanOrEq(left, right, span)
      case _ =>
        Eq(left, nullOperand(right), span)

  /**
    * A value with the predicates that bind more tightly than a comparison: `a = b IN (1, 2)` is `a =
    * (b IN (1, 2))`, as in DuckDB and PostgreSQL
    */
  private def rangePredicate(): Expression = rangePredicateRest(additiveExpression())

  /** @param chained whether `expr` ends with a BETWEEN, which no other one can follow */
  @tailrec
  private def rangePredicateRest(expr: Expression, chained: Boolean = false): Expression =
    val t           = scanner.lookAhead()
    val endsDefault =
      inColumnDefault && t.token == SqlToken.NOT &&
        scanner.peekTokens(2) == List(SqlToken.NOT, SqlToken.NULL)
    if chained && !endsDefault && rangeTokens.contains(t.token) then
      chainedPredicates(t)
    t.token match
      case _ if endsDefault =>
        expr
      case SqlToken.IN =>
        consume(SqlToken.IN)
        val values = inExprList()
        rangePredicateRest(In(expr, values, spanFrom(t)))
      case SqlToken.LIKE =>
        consume(SqlToken.LIKE)
        val right  = additiveExpression()
        val escape = parseEscapeClause()
        rangePredicateRest(Like(expr, right, escape, spanFrom(t)))
      case SqlToken.RLIKE =>
        consume(SqlToken.RLIKE)
        val right = additiveExpression()
        rangePredicateRest(RLike(expr, right, spanFrom(t)))
      case SqlToken.NOT =>
        consume(SqlToken.NOT)
        val t2 = scanner.lookAhead()
        t2.token match
          case SqlToken.LIKE =>
            consume(SqlToken.LIKE)
            val right  = additiveExpression()
            val escape = parseEscapeClause()
            rangePredicateRest(NotLike(expr, right, escape, spanFrom(t)))
          case SqlToken.RLIKE =>
            consume(SqlToken.RLIKE)
            val right = additiveExpression()
            rangePredicateRest(NotRLike(expr, right, spanFrom(t)))
          case SqlToken.IN =>
            consume(SqlToken.IN)
            val values = inExprList()
            rangePredicateRest(NotIn(expr, values, spanFrom(t)))
          case SqlToken.BETWEEN =>
            consume(SqlToken.BETWEEN)
            val start = additiveExpression()
            consume(SqlToken.AND)
            val end = additiveExpression()
            rangePredicateRest(NotBetween(expr, start, end, spanFrom(t)), chained = true)
          case _ =>
            expected("'LIKE', 'IN', or 'BETWEEN'", t2)
      case SqlToken.BETWEEN =>
        consume(SqlToken.BETWEEN)
        val start = additiveExpression()
        consume(SqlToken.AND)
        val end = additiveExpression()
        rangePredicateRest(Between(expr, start, end, spanFrom(t)), chained = true)
      case _ =>
        expr
    end match

  end rangePredicateRest

  private def chainedPredicates(t: TokenData[SqlToken]): Nothing = unexpected(
    t,
    "Chained comparisons are not supported, use AND to combine comparisons"
  )

  private def additiveExpression(): Expression = additiveRest(multiplicativeExpression())

  private def additiveRest(first: Expression): Expression =
    var expr     = first
    var continue = true
    while continue do
      val t = scanner.lookAhead()
      t.token match
        case SqlToken.PLUS =>
          consume(SqlToken.PLUS)
          expr = ArithmeticBinaryExpr(
            BinaryExprType.Add,
            expr,
            multiplicativeExpression(),
            spanFrom(t)
          )
        case SqlToken.MINUS =>
          consume(SqlToken.MINUS)
          expr = ArithmeticBinaryExpr(
            BinaryExprType.Subtract,
            expr,
            multiplicativeExpression(),
            spanFrom(t)
          )
        case _ =>
          continue = false
    expr

  private def multiplicativeExpression(): Expression = multiplicativeRest(unaryExpression())

  private def multiplicativeRest(first: Expression): Expression =
    var expr     = first
    var continue = true
    while continue do
      val t = scanner.lookAhead()
      t.token match
        case SqlToken.STAR =>
          consume(SqlToken.STAR)
          expr = ArithmeticBinaryExpr(BinaryExprType.Multiply, expr, unaryExpression(), spanFrom(t))
        case SqlToken.DIV =>
          consume(SqlToken.DIV)
          expr = ArithmeticBinaryExpr(BinaryExprType.Divide, expr, unaryExpression(), spanFrom(t))
        case SqlToken.MOD =>
          consume(SqlToken.MOD)
          expr = ArithmeticBinaryExpr(BinaryExprType.Modulus, expr, unaryExpression(), spanFrom(t))
        case token
            if token == SqlToken.DIV_INT || (token.isIdentifier && t.str.toUpperCase == "DIV") =>
          // The DIV keyword of Hive and MySQL, and the // operator of DuckDB
          consumeToken()
          expr = ArithmeticBinaryExpr(
            if token == SqlToken.DIV_INT then
              BinaryExprType.DivideInt
            else
              BinaryExprType.DivideWhole
            ,
            expr,
            unaryExpression(),
            spanFrom(t)
          )
        case _ =>
          continue = false
    expr

  end multiplicativeRest

  private def unaryExpression(): Expression =
    scanner.lookAhead().token match
      case SqlToken.PLUS =>
        signed(Sign.Positive)
      case SqlToken.MINUS =>
        signed(Sign.Negative)
      case _ =>
        primaryExpression()

  private def signed(sign: Sign): Expression =
    val t = consumeToken()
    ArithmeticUnaryExpr(sign, nested(unaryExpression()), spanFrom(t))

  def inExprList(): List[Expression] =
    consume(SqlToken.L_PAREN)
    val items =
      commaSeparated(SqlToken.R_PAREN) {
        // `x IN (SELECT ...)`
        queryArgumentAllowed = scanner.lookAhead().token.isQueryStart
        setOperationRest(expression())
      }
    consume(SqlToken.R_PAREN)
    items

  /**
    * Items separated by single commas, up to `end` or a token of `otherEnds` (not consumed), with
    * an optional trailing comma as in DuckDB: `(1 2)` and `(1, , 2)` are syntax errors, not lists
    * of two
    */
  private def commaSeparated[A](end: SqlToken, otherEnds: Set[SqlToken] = Set.empty)(
      item: => A
  ): List[A] =
    def ends(token: SqlToken): Boolean = token == end || otherEnds.contains(token)
    val items                          = List.newBuilder[A]
    var more                           = !ends(scanner.lookAhead().token)
    while more do
      items += item
      val hasComma = consumeIfExist(SqlToken.COMMA)
      val next     = scanner.lookAhead()
      more = !ends(next.token)
      if more && !hasComma then
        missingComma(end, next)
    items.result()

  /** Continues `(q1)` of `(q1) UNION (q2)` as the first operand of a set operation */
  private def setOperationRest(e: Expression): Expression =
    e match
      case s: SubQueryExpression =>
        scanner.lookAhead().token match
          case SqlToken.UNION | SqlToken.EXCEPT | SqlToken.INTERSECT =>
            SubQueryExpression(queryTail(queryRest(s.query)), spanFrom(s.span))
          case _ =>
            e
      case _ =>
        e

  /**
    * @param isNamed
    *   true for a table function, where `x = v` names an argument. Scalar and aggregate functions
    *   have no argument names in SQL: it is a comparison
    */
  def functionArgs(isNamed: Boolean = false): List[FunctionArg] =
    @tailrec
    def parseArgs(acc: List[FunctionArg]): List[FunctionArg] =
      val arg = functionArg(isNamed)
      scanner.lookAhead().token match
        case SqlToken.COMMA =>
          consume(SqlToken.COMMA)
          parseArgs(arg :: acc)
        case _ =>
          (arg :: acc).reverse

    val t = scanner.lookAhead()
    t.token match
      case SqlToken.R_PAREN =>
        // ok
        Nil
      case _ =>
        parseArgs(Nil)

  /** Whether the pairs end here, or go on with a clause such as `NULL ON NULL` */
  private def endsJsonParams(): Boolean =
    scanner.lookAhead().token match
      case SqlToken.R_PAREN | SqlToken.ABSENT | SqlToken.WITH | SqlToken.WITHOUT =>
        true
      case SqlToken.NULL =>
        scanner.peekTokens(2).last == SqlToken.ON
      case _ =>
        false

  def jsonParams(): List[JsonParam] =
    @tailrec
    def parseParams(acc: List[JsonParam]): List[JsonParam] =
      val t = scanner.lookAhead()
      t.token match
        case _ if endsJsonParams() =>
          // closing paren or object modifier start keywords
          acc.reverse
        case _ =>
          // Simple alternating key-value syntax json_object(k1, v1, k2, v2, ...)
          val key = expression()
          val t2  = scanner.lookAhead()
          t2.token match
            case SqlToken.COMMA =>
              consume(SqlToken.COMMA)
              val value = expression()
              val next  = scanner.lookAhead()
              next.token match
                case SqlToken.COMMA =>
                  consume(SqlToken.COMMA)
                case _ if endsJsonParams() =>
                case _                     =>
                  missingComma(SqlToken.R_PAREN, next)
              parseParams(JsonParam(key, value, spanFrom(key.span)) :: acc)
            case other =>
              expected("','", t2)

    val t = scanner.lookAhead()
    t.token match
      case _ if endsJsonParams() =>
        // closing paren or object modifier start keywords
        Nil
      case _ =>
        // Check if this is KEY...VALUE syntax
        scanner.lookAhead().token match
          case SqlToken.KEY =>
            // KEY...VALUE syntax - parse KEY expression VALUE expression pairs
            parseJsonKeyValuePairs()
          case _ =>
            parseParams(Nil)

  end jsonParams

  private def parseJsonKeyValuePairs(): List[JsonParam] =
    @tailrec
    def parsePairs(acc: List[JsonParam]): List[JsonParam] =
      // Consume KEY
      consume(SqlToken.KEY)
      val keyExpr = expression()

      // Expect VALUE
      scanner.lookAhead().token match
        case SqlToken.VALUE =>
          consume(SqlToken.VALUE)
          val valueExpr = expression()
          val jsonParam = JsonParam(keyExpr, valueExpr, spanFrom(keyExpr.span))

          // Check for more KEY...VALUE pairs or modifiers
          scanner.lookAhead().token match
            case SqlToken.COMMA =>
              consume(SqlToken.COMMA)
              scanner.lookAhead().token match
                case SqlToken.KEY =>
                  // Another KEY...VALUE pair
                  parsePairs(jsonParam :: acc)
                case _ =>
                  // After a comma, we must have another KEY...VALUE pair
                  unexpected(
                    scanner.lookAhead(),
                    "Expected KEY after a comma in JSON_OBJECT arguments"
                  )
            case _ =>
              (jsonParam :: acc).reverse
        case _ =>
          unexpected(scanner.lookAhead(), "Expected VALUE after KEY")
    end parsePairs

    parsePairs(Nil)

  end parseJsonKeyValuePairs

  def parseJsonObjectModifiers(): List[JsonObjectModifier] =
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.R_PAREN =>
        Nil
      case SqlToken.NULL =>
        consume(SqlToken.NULL)
        consume(SqlToken.ON)
        consume(SqlToken.NULL)
        JsonObjectModifier.NULL_ON_NULL :: parseJsonObjectModifiers()
      case SqlToken.ABSENT =>
        consume(SqlToken.ABSENT)
        consume(SqlToken.ON)
        consume(SqlToken.NULL)
        JsonObjectModifier.ABSENT_ON_NULL :: parseJsonObjectModifiers()
      case SqlToken.WITH =>
        consume(SqlToken.WITH)
        consume(SqlToken.UNIQUE)
        scanner.lookAhead().token match
          case SqlToken.KEYS | SqlToken.KEY =>
            consumeToken()
            JsonObjectModifier.WITH_UNIQUE_KEYS :: parseJsonObjectModifiers()
          case _ =>
            unexpected(scanner.lookAhead(), "Expected UNIQUE KEYS or UNIQUE KEY")
      case SqlToken.WITHOUT =>
        consume(SqlToken.WITHOUT)
        consume(SqlToken.UNIQUE)
        scanner.lookAhead().token match
          case SqlToken.KEYS | SqlToken.KEY =>
            consumeToken()
            JsonObjectModifier.WITHOUT_UNIQUE_KEYS :: parseJsonObjectModifiers()
          case _ =>
            unexpected(scanner.lookAhead(), "Expected UNIQUE KEYS or UNIQUE KEY")
      case _ =>
        Nil

    end match

  end parseJsonObjectModifiers

  private def startsQuantifiedOperand(t: SqlToken): Boolean =
    t match
      case SqlToken.PLUS | SqlToken.MINUS | SqlToken.L_PAREN | SqlToken.CAST | SqlToken.CASE |
          SqlToken.NULL | SqlToken.TRUE | SqlToken.FALSE | SqlToken.EXISTS | SqlToken.INTERVAL =>
        true
      case SqlToken.IGNORE | SqlToken.RESPECT =>
        false
      case _ =>
        t.isLiteral || t.isIdentifier

  private def functionArg(isNamed: Boolean): FunctionArg =
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.DISTINCT =>
        consume(SqlToken.DISTINCT)
        functionArgRest(t, None, expression(), isDistinct = true)
      // ALL is the default set quantifier when an operand follows, `count(ALL x)`, and a column
      // otherwise: `f(all, x)`, `count(all = 1)`
      case SqlToken.ALL if startsQuantifiedOperand(scanner.peekTokens(2).last) =>
        consume(SqlToken.ALL)
        functionArgRest(t, None, expression(), isDistinct = false)
      case _ =>
        namedOrPositionalArg(t, expression(), isNamed)

  private def namedOrPositionalArg(
      t: TokenData[SqlToken],
      nameOrArg: Expression,
      isNamed: Boolean
  ): FunctionArg =
    nameOrArg match
      // Named argument `arg => value` or `arg := value`
      case i: Identifier
          if scanner.lookAhead().token == SqlToken.R_DOUBLE_ARROW ||
            scanner.lookAhead().token == SqlToken.COLON_EQ =>
        consumeToken()
        functionArgRest(t, Some(Name.termName(i.leafName)), expression(), isDistinct = false)
      // Check for named argument `arg = value`
      case i: Identifier if isNamed && scanner.lookAhead().token == SqlToken.EQ =>
        consume(SqlToken.EQ)
        functionArgRest(t, Some(Name.termName(i.leafName)), expression(), isDistinct = false)
      // This case handles `arg = value` when it's parsed as Eq expression.
      case Eq(i: Identifier, v: Expression, _) if isNamed =>
        functionArgRest(t, Some(Name.termName(i.leafName)), v, isDistinct = false)
      // Positional argument
      case _ =>
        functionArgRest(t, None, nameOrArg, isDistinct = false)

  private def functionArgRest(
      t: TokenData[SqlToken],
      name: Option[TermName],
      expr: Expression,
      isDistinct: Boolean
  ): FunctionArg =
    // Check for ORDER BY clause within the function argument
    val orderByList =
      scanner.lookAhead().token match
        case SqlToken.ORDER =>
          consume(SqlToken.ORDER)
          consume(SqlToken.BY)
          val items = sortItems()
          items.foreach(i => rejectLiteralSortKey(i, positional = false))
          items
        case _ =>
          Nil

    FunctionArg(name, expr, isDistinct, orderByList, spanFrom(t))

  end functionArgRest

  private def isWord(word: String): Boolean =
    val t = scanner.lookAhead()
    (t.token.isIdentifier || t.token.isKeyword) && t.str.equalsIgnoreCase(word)

  private def consumeWordIf(word: String): Boolean =
    if isWord(word) then
      consumeToken()
      true
    else
      false

  private def consumeWord(word: String): Unit =
    if !consumeWordIf(word) then
      unexpected(scanner.lookAhead(), s"Expected ${word.toUpperCase}")

  /**
    * `sep ON OVERFLOW ERROR | TRUNCATE [filler] WITH|WITHOUT COUNT` after the separator of LISTAGG.
    * ERROR is the default
    */
  private def listAggOverflow(args: List[FunctionArg]): List[FunctionArg] =
    if scanner.lookAhead().token != SqlToken.ON || args.isEmpty then
      args
    else
      val t = consume(SqlToken.ON)
      consumeWord("overflow")
      if consumeWordIf("error") then
        args
      else
        consumeWord("truncate")
        val filler =
          if scanner.lookAhead().token.isStringLiteral then
            Some(literal())
          else
            None
        val withCount =
          if consumeIfExist(SqlToken.WITH) then
            true
          else
            consume(SqlToken.WITHOUT)
            false
        consumeWord("count")
        val sep = args.last
        args.init :+
          sep.copy(value = ListAggOverflowTruncate(sep.value, filler, withCount, spanFrom(t)))

  /**
    * `WITHIN GROUP (ORDER BY ...)` after LISTAGG's arguments, the same as an ORDER BY after its
    * last argument
    */
  private def withinGroup(args: List[FunctionArg]): List[FunctionArg] =
    val t = scanner.lookAhead()
    if isWord("within") && (
        scanner.peekTokens(3) match
          case List(_, SqlToken.GROUP, SqlToken.L_PAREN) =>
            true
          case _ =>
            false
      )
    then
      consumeToken()
      consume(SqlToken.GROUP)
      consume(SqlToken.L_PAREN)
      consume(SqlToken.ORDER)
      consume(SqlToken.BY)
      val items = sortItems()
      consume(SqlToken.R_PAREN)
      if args.isEmpty || args.exists(_.orderBy.nonEmpty) then
        unexpected(t, "WITHIN GROUP needs arguments without their own ORDER BY")
      args.init :+ args.last.copy(orderBy = items)
    else
      args

  /** The ERROR | NULL | DEFAULT v | EMPTY ARRAY | EMPTY OBJECT of `... ON EMPTY|ERROR` */
  private def jsonBehavior(): Option[(JsonBehavior, Option[Expression])] =
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.NULL =>
        consume(SqlToken.NULL)
        Some((JsonBehavior.Null, None))
      case SqlToken.DEFAULT =>
        consume(SqlToken.DEFAULT)
        Some((JsonBehavior.Default, Some(expression())))
      case _ if isWord("error") =>
        consumeToken()
        Some((JsonBehavior.Error, None))
      case _ if isWord("empty") =>
        consumeToken()
        if consumeIfExist(SqlToken.ARRAY) then
          Some((JsonBehavior.EmptyArray, None))
        else
          consumeWord("object")
          Some((JsonBehavior.EmptyObject, None))
      case _ =>
        None

  /**
    * The arguments and clauses of JSON_VALUE or JSON_QUERY. A call whose clauses are all defaults
    * is an ordinary function call
    */
  private def jsonPathCall(name: Expression, isQuery: Boolean, t: TokenData[SqlToken]): Expression =
    val inputStart = scanner.lookAhead()
    val input      = expression()
    // FORMAT JSON is the default for a character string input
    if consumeIfExist(SqlToken.FORMAT) then
      consume(SqlToken.JSON)
      if isWord("encoding") then
        unexpected(scanner.lookAhead(), "FORMAT JSON ENCODING is not supported")
    val inputArg  = FunctionArg(None, input, false, Nil, spanFrom(inputStart))
    val _         = consume(SqlToken.COMMA)
    val pathStart = scanner.lookAhead()
    val path      = expression()
    val pathArg   = FunctionArg(None, path, false, Nil, spanFrom(pathStart))

    val returning =
      if consumeWordIf("returning") then
        val tpe = typeName()
        if isQuery && consumeIfExist(SqlToken.FORMAT) then
          consume(SqlToken.JSON)
        Some(tpe)
      else
        None

    var wrapper = JsonWrapper.Without
    if isQuery then
      if consumeIfExist(SqlToken.WITHOUT) then
        consumeIfExist(SqlToken.ARRAY)
        consumeWord("wrapper")
      else if consumeIfExist(SqlToken.WITH) then
        wrapper =
          if consumeWordIf("conditional") then
            JsonWrapper.WithConditional
          else
            consumeWordIf("unconditional")
            JsonWrapper.With
        consumeIfExist(SqlToken.ARRAY)
        consumeWord("wrapper")

    val omitQuotes =
      if isQuery && (isWord("keep") || isWord("omit")) then
        val omit = isWord("omit")
        consumeToken()
        consumeWord("quotes")
        if consumeIfExist(SqlToken.ON) then
          consumeWord("scalar")
          consumeWord("string")
        omit
      else
        false

    var onEmpty: (JsonBehavior, Option[Expression]) = (JsonBehavior.Null, None)
    var onError: (JsonBehavior, Option[Expression]) = (JsonBehavior.Null, None)
    var behavior                                    = jsonBehavior()
    while behavior.nonEmpty do
      consume(SqlToken.ON)
      if consumeWordIf("empty") then
        onEmpty = behavior.get
      else
        consumeWord("error")
        onError = behavior.get
      behavior = jsonBehavior()

    val isDefault =
      returning.forall(r =>
        r == DataType.StringType || (r.typeName.name == "varchar" && r.typeParams.isEmpty)
      ) && wrapper == JsonWrapper.Without && !omitQuotes && onEmpty._1 == JsonBehavior.Null &&
        onError._1 == JsonBehavior.Null
    if isDefault then
      FunctionApply(name, List(inputArg, pathArg), None, None, None, spanFrom(t))
    else
      JsonPathFunction(
        isQuery,
        input,
        path,
        returning,
        wrapper,
        omitQuotes,
        onEmpty._1,
        onEmpty._2,
        onError._1,
        onError._2,
        spanFrom(t)
      )

  end jsonPathCall

  def primaryExpression(): Expression = nested(primaryExpressionBody())

  private def hasWindow(e: Expression): Boolean =
    e match
      case f: FunctionApply =>
        f.window.isDefined
      case _: WindowApply =>
        true
      case _ =>
        false

  /** The zone of AT TIME ZONE, which binds tighter than operators and applies from left to right */
  private def timeZone(): Expression =
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.PLUS | SqlToken.MINUS =>
        consumeToken()
        val sign =
          if t.token == SqlToken.PLUS then
            Sign.Positive
          else
            Sign.Negative
        ArithmeticUnaryExpr(sign, nested(timeZone()), spanFrom(t))
      case _ =>
        nested(primaryExpressionBody(isTimeZone = true))

  // Each level of nesting calls these again. They are apart so that a level needs the locals of
  // only its own form on the stack
  private def primaryExpressionBody(isTimeZone: Boolean = false): Expression =
    val t    = scanner.lookAhead()
    val expr =
      t.token match
        case SqlToken.L_PAREN =>
          parenthesized(t)
        case SqlToken.CASE =>
          caseExpression(t)
        case SqlToken.CAST | SqlToken.TRY_CAST =>
          castCall(t)
        case SqlToken.ARRAY | SqlToken.L_BRACKET =>
          array()
        case _ =>
          otherPrimaryExpression(t, isTimeZone)
    primaryExpressionRest(expr, isTimeZone)

  private def otherPrimaryExpression(t: TokenData[SqlToken], isTimeZone: Boolean): Expression =
    /** A literal such as `json '{}'` if one of `values` follows, or the name of a column */
    def typedLiteralOrName(values: Set[SqlToken])(create: Literal => Expression): Expression =
      val t = consumeToken()
      if values.contains(scanner.lookAhead().token) then
        create(literal())
      else
        UnquotedIdentifier(t.str, spanFrom(t))

    def parseFunctionCallOrLiteral(
        createLiteral: (TokenData[SqlToken], Literal) => GenericLiteral
    ): Expression =
      val keywordToken = consumeToken() // consume the DATE/TIME/TIMESTAMP token
      val nextToken    = scanner.lookAhead().token
      if nextToken == SqlToken.L_PAREN then
        // Treat as a function call, e.g., date(...)
        val identifier = UnquotedIdentifier(keywordToken.str, spanFrom(keywordToken))
        primaryExpressionRest(identifier, isTimeZone)
      else if keywordToken.token.isNonReservedKeyword &&
        nextToken != SqlToken.SINGLE_QUOTE_STRING && nextToken != SqlToken.TRIPLE_QUOTE_STRING
      then
        // Non-reserved keyword used as identifier (e.g., column name)
        val identifier = UnquotedIdentifier(keywordToken.str, spanFrom(keywordToken))
        primaryExpressionRest(identifier, isTimeZone)
      else
        // Treat as a literal prefix, e.g., DATE '...'
        val lit = literal()
        createLiteral(keywordToken, lit)

    t.token match
      case SqlToken.NULL | SqlToken.TRUE | SqlToken.FALSE | SqlToken.INTEGER_LITERAL | SqlToken
            .DOUBLE_LITERAL | SqlToken.FLOAT_LITERAL | SqlToken.DECIMAL_LITERAL | SqlToken
            .EXP_LITERAL | SqlToken.SINGLE_QUOTE_STRING | SqlToken.TRIPLE_QUOTE_STRING =>
        literal()
      case SqlToken.LEFT | SqlToken.RIGHT | SqlToken.UNNEST if keywordFunctionCall =>
        consumeToken()
        primaryExpressionRest(UnquotedIdentifier(t.str, spanFrom(t)), isTimeZone)
      case SqlToken.EXISTS =>
        consume(SqlToken.EXISTS)
        consume(SqlToken.L_PAREN)
        val subQuery = query()
        consume(SqlToken.R_PAREN)
        Exists(SubQueryExpression(subQuery, subQuery.span), spanFrom(t))
      case q if q.isQueryStart && queryArgumentAllowed =>
        queryArgumentAllowed = false
        val subQuery = query()
        SubQueryExpression(subQuery, spanFrom(t))
      case q if q.isQueryStart =>
        unexpected(t, "A subquery needs parentheses")
      case SqlToken.TRIM =>
        trimCall(t)
      case SqlToken.MAP =>
        map()
      case SqlToken.DATE =>
        parseFunctionCallOrLiteral { (token, lit) =>
          GenericLiteral(DataType.DateType, lit, spanFrom(token))
        }
      case SqlToken.TIME =>
        parseFunctionCallOrLiteral { (token, lit) =>
          GenericLiteral(
            DataType.TimestampType(DataType.TimestampField.TIME, withTimeZone = false),
            lit,
            spanFrom(token)
          )
        }
      case SqlToken.TIMESTAMP =>
        parseFunctionCallOrLiteral { (token, lit) =>
          GenericLiteral(
            DataType.TimestampType(DataType.TimestampField.TIMESTAMP, withTimeZone = false),
            lit,
            spanFrom(token)
          )
        }
      case SqlToken.DECIMAL =>
        typedLiteralOrName(SqlParser.decimalValueTokens) { i =>
          DecimalLiteral(i.unquotedValue, s"DECIMAL ${i.stringValue}", spanFrom(t))
        }
      case SqlToken.JSON =>
        typedLiteralOrName(SqlParser.stringTokens)(i => JsonLiteral(i.unquotedValue, spanFrom(t)))
      case SqlToken.INTERVAL =>
        intervalOrIdentifier()
      case SqlToken.EXTRACT =>
        extractExpression()
      case SqlToken.QUESTION | SqlToken.DOLLAR =>
        queryParameter()
      case id if id.isIdentifier && t.str.equalsIgnoreCase("lambda") =>
        lambdaOrIdentifier()
      case id if id.isIdentifier =>
        identifier()
      case SqlToken.DOUBLE_QUOTE_STRING =>
        identifier()
      case SqlToken.STAR =>
        identifier()
      case SqlToken.UNDERSCORE =>
        identifier()
      case _ =>
        expected("a value", t)
    end match

  end otherPrimaryExpression

  /** What follows a primary expression, such as a call, `[i]`, or `::type` */
  @tailrec
  private def primaryExpressionRest(expr: Expression, isTimeZone: Boolean): Expression =
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.DOT
          if expr.isInstanceOf[LongLiteral] || expr.isInstanceOf[DecimalLiteral] ||
            expr.isInstanceOf[DoubleLiteral] =>
        // As DuckDB: `1.5.abs()` is a syntax error, `(1.5).abs()` is not
        unexpected(t, "A literal needs parentheses before a method call")
      case SqlToken.DOT =>
        primaryExpressionRest(methodCall(expr, t), isTimeZone)
      case SqlToken.L_PAREN =>
        expr match
          case n: NameExpr =>
            primaryExpressionRest(functionCall(n, t), isTimeZone)
          case _ =>
            unexpected(expr, s"${quoted(expr.span)} is not the name of a function")
      case SqlToken.L_BRACKET =>
        consume(SqlToken.L_BRACKET)
        val index = expression()
        consume(SqlToken.R_BRACKET)
        primaryExpressionRest(ArrayAccess(expr, index, spanFrom(t)), isTimeZone)
      case SqlToken.R_ARROW if expr.isIdentifier && !expr.isInstanceOf[Wildcard] =>
        consume(SqlToken.R_ARROW)
        // In Trino, lambda bodies are full expressions (e.g., x IS NOT NULL, x + y)
        val body = expression()
        primaryExpressionRest(
          LambdaExpr(args = List(expr.asInstanceOf[Identifier]), body, spanFrom(t)),
          isTimeZone
        )
      case SqlToken.OVER if expr.isInstanceOf[Extract] =>
        unexpected(t, "EXTRACT isn't a window function")
      case SqlToken.OVER if isMapCall(expr) =>
        unexpected(t, "MAP isn't a window function")
      case SqlToken.OVER if hasWindow(expr) =>
        unexpected(t, "A call takes only one OVER clause")
      case SqlToken.OVER =>
        window() match
          case Some(w) =>
            if !expr.isInstanceOf[FunctionApply] then
              unexpected(t, "OVER needs a function call before it")
            primaryExpressionRest(WindowApply(expr, w, None, spanFrom(t)), isTimeZone)
          case _ =>
            expr
      case SqlToken.IGNORE | SqlToken.RESPECT
          if scanner.peekTokens(3) == List(t.token, SqlToken.NULLS, SqlToken.OVER) =>
        // Trino style IGNORE/RESPECT NULLS OVER (...). Without OVER, as inside a call's
        // parentheses, the caller reads the words
        if hasWindow(expr) then
          unexpected(t, "A call takes only one OVER clause")
        if !expr.isInstanceOf[FunctionApply] then
          unexpected(t, "IGNORE or RESPECT NULLS needs a function call before it")
        val nullTreatment = parseNullTreatment().get
        primaryExpressionRest(
          WindowApply(expr, window().get, Some(nullTreatment), spanFrom(t)),
          isTimeZone
        )
      case SqlToken.DOUBLE_COLON =>
        consume(SqlToken.DOUBLE_COLON)
        val tpe = typeName()
        primaryExpressionRest(Cast(expr, tpe, tryCast = false, spanFrom(t)), isTimeZone)
      case _ if isWord(t, "collate") && scanner.peekTokens(2).lastOption.exists(_.isIdentifier) =>
        consume(t.token)
        val names = List.newBuilder[String]
        names += identifier().unquotedValue
        while scanner.lookAhead().token == SqlToken.DOT do
          consume(SqlToken.DOT)
          names += identifier().unquotedValue
        primaryExpressionRest(Collate(expr, names.result().mkString("."), spanFrom(t)), isTimeZone)
      case SqlToken.AT if !isTimeZone =>
        consume(SqlToken.AT)
        consume(SqlToken.TIME)
        consume(SqlToken.ZONE)
        val timezone = timeZone()
        primaryExpressionRest(AtTimeZone(expr, timezone, spanFrom(t)), isTimeZone)
      case token if token.isStringLiteral && token != SqlToken.DOUBLE_QUOTE_STRING =>
        expr match
          case i: Identifier =>
            primaryExpressionRest(prefixedLiteral(i, t), isTimeZone)
          case _ =>
            expr
      case _ =>
        expr
    end match

  end primaryExpressionRest

  /** `expr.name` or `expr.name(...)` */
  private def methodCall(expr: Expression, t: TokenData[SqlToken]): Expression =
    consume(SqlToken.DOT)
    val next = identifier()
    scanner.lookAhead().token match
      case SqlToken.L_PAREN =>
        val sel =
          expr match
            // As DuckDB: the schema of built-in functions comes before a column of its name
            case i: (UnquotedIdentifier | DoubleQuotedIdentifier)
                if SqlParser.FunctionSchemas(i.leafName.toLowerCase) =>
              if SqlParser.isReservedAlone(next) then
                unexpected(next, s"${next.leafName} is not the name of a function")
              next
            case _ =>
              DotRef(expr, next, DataType.UnknownType, spanFrom(t))
        val p    = consume(SqlToken.L_PAREN)
        val args = functionArgs()
        // As DuckDB writes them: s.f(x IGNORE NULLS) OVER (...)
        val treatmentToken = scanner.lookAhead()
        val nullTreatment  = parseNullTreatment()
        consume(SqlToken.R_PAREN)
        val w = window()
        val f = FunctionApply(sel, args, w, None, None, spanFrom(t))
        if nullTreatment.isEmpty then
          f
        else if w.isEmpty then
          unexpected(treatmentToken, "IGNORE or RESPECT NULLS needs an OVER clause")
        else
          WindowApply(f.copy(window = None), w.get, nullTreatment, spanFrom(t))
      case _ =>
        DotRef(expr, next, DataType.UnknownType, spanFrom(t))
    end match

  end methodCall

  private def functionCall(functionName: NameExpr, t: TokenData[SqlToken]): Expression =
    consume(SqlToken.L_PAREN)
    functionName match
      case id: Identifier if SqlParser.jsonCalls(id.unquotedValue.toLowerCase) =>
        jsonCall(id, t)
      case _ =>
        plainCall(functionName, t)

  private def plainCall(functionName: NameExpr, t: TokenData[SqlToken]): Expression =
    allowQueryArgument(functionName)
    val args =
      try functionArgs()
      finally queryArgumentAllowed = false
    callWithArgs(functionName, args, t)

  /** `x = ANY(SELECT ...)`: only these read a query without its own parentheses */
  private def allowQueryArgument(functionName: NameExpr): Unit =
    queryArgumentAllowed =
      scanner.lookAhead().token.isQueryStart && (
        functionName match
          case id: Identifier =>
            Set("any", "some", "all").contains(id.unquotedValue.toLowerCase)
          case _ =>
            false
      )

  /** JSON_OBJECT, JSON_VALUE, and JSON_QUERY, which have clauses of their own */
  private def jsonCall(functionName: Identifier, t: TokenData[SqlToken]): Expression =
    val name = functionName.unquotedValue.toLowerCase
    if name == "json_object" then
      val params              = jsonParams()
      val jsonObjectModifiers = parseJsonObjectModifiers()
      val jsonObj             = JsonObjectConstructor(params, jsonObjectModifiers, spanFrom(t))
      consume(SqlToken.R_PAREN)
      jsonObj
    else if scanner.lookAhead().token != SqlToken.R_PAREN then
      val e = jsonPathCall(functionName, isQuery = name == "json_query", t)
      consume(SqlToken.R_PAREN)
      e
    else
      plainCall(functionName, t)

  end jsonCall

  /** A call whose arguments are read, with what follows them, such as FILTER or OVER */
  private def callWithArgs(
      functionName: NameExpr,
      parsedArgs: List[FunctionArg],
      t: TokenData[SqlToken]
  ): Expression =
    val isListAgg =
      functionName match
        case id: Identifier =>
          id.unquotedValue.equalsIgnoreCase("listagg")
        case _ =>
          false
    // DuckDB style: first_value(x IGNORE NULLS) OVER (...)
    val nullTreatmentToken = scanner.lookAhead()
    val innerNullTreatment = parseNullTreatment()
    val args               =
      if isListAgg then
        val withOverflow = listAggOverflow(parsedArgs)
        consume(SqlToken.R_PAREN)
        withinGroup(withOverflow)
      else
        consume(SqlToken.R_PAREN)
        parsedArgs

    // Trino style: first_value(x) IGNORE NULLS OVER (...)
    val outer = scanner.lookAhead()
    // In `f(g(x) IGNORE NULLS)`, the words belong to f
    val endsArgument  = scanner.peekTokens(3).lastOption.contains(SqlToken.R_PAREN)
    val nullTreatment =
      (
        if endsArgument then
          None
        else
          parseNullTreatment()
      ) match
        case Some(_) if innerNullTreatment.isDefined =>
          unexpected(outer, "IGNORE or RESPECT NULLS is given twice")
        case other =>
          other.orElse(innerNullTreatment)

    // Global function call
    val w = window()
    // Check for FILTER clause after function arguments
    val filter =
      if scanner.lookAhead().token == SqlToken.FILTER then
        if w.isDefined && scanner.peekTokens(2).last == SqlToken.L_PAREN then
          unexpected(scanner.lookAhead(), "FILTER comes before OVER")
        consume(SqlToken.FILTER)
        consume(SqlToken.L_PAREN)
        consume(SqlToken.WHERE)
        val filterExpr = expression()
        consume(SqlToken.R_PAREN)
        Some(filterExpr)
      else
        None

    val f = FunctionApply(functionName, args, w, filter, None, spanFrom(t))

    // An OVER after FILTER, as in f(x IGNORE NULLS) FILTER (WHERE ...) OVER (...)
    (nullTreatment, w.orElse(nullTreatment.flatMap(_ => window()))) match
      case (Some(nt), Some(window)) =>
        WindowApply(f.copy(window = None), window, Some(nt), spanFrom(t))
      case (Some(_), None) =>
        val at =
          if innerNullTreatment.isDefined then
            nullTreatmentToken
          else
            outer
        unexpected(at, "IGNORE or RESPECT NULLS needs an OVER clause")
      case _ =>
        f

  end callWithArgs

  /** A name before a string literal, as in `IPADDRESS '192.168.1.1'` */
  private def prefixedLiteral(name: Identifier, t: TokenData[SqlToken]): Expression =
    name match
      case x: UnquotedIdentifier
          if x.unquotedValue.equalsIgnoreCase("x") && t.token == SqlToken.SINGLE_QUOTE_STRING &&
            x.span.end == t.offset =>
        val lit = literal()
        binaryLiteral(lit.unquotedValue, x.span.extendTo(lit.span))
      case n: UnquotedIdentifier
          if n.unquotedValue.equalsIgnoreCase("n") && t.token == SqlToken.SINGLE_QUOTE_STRING &&
            n.span.end == t.offset =>
        // A national string is a plain one
        literal()
      case identifier: Identifier =>
        val lit      = literal()
        val dataType = DataType.parse(identifier.unquotedValue)
        val typeName = identifier.unquotedValue.toLowerCase
        if nestedTypeNames.contains(typeName) || !NameExpr.isPlainName(typeName) ||
          typeName == "null" || NameExpr.isKeyword(typeName) && !DataType.isKnownTypeName(typeName)
        then
          unexpected(identifier, s"${identifier.unquotedValue} takes no text literal")
        GenericLiteral(dataType, lit, identifier.span.extendTo(lit.span))

  end prefixedLiteral

  private def caseExpression(t: TokenData[SqlToken]): Expression =
    val cases                          = List.newBuilder[WhenClause]
    var elseClause: Option[Expression] = None
    def nextCase: Unit                 =
      val t = scanner.lookAhead()
      t.token match
        case SqlToken.WHEN =>
          consume(SqlToken.WHEN)
          val cond = booleanExpression()
          consume(SqlToken.THEN)
          val thenExpr = expression()
          cases += WhenClause(cond, thenExpr, spanFrom(t))
          nextCase
        case SqlToken.ELSE =>
          consume(SqlToken.ELSE)
          val elseExpr = expression()
          elseClause = Some(elseExpr)
        case _ =>
    // done
    end nextCase

    consume(SqlToken.CASE)
    val target =
      scanner.lookAhead().token match
        case SqlToken.WHEN =>
          None
        case other =>
          Some(expression())
    nextCase
    consume(SqlToken.END)
    CaseExpr(target, cases.result(), elseClause, spanFrom(t))

  end caseExpression

  private def castCall(t: TokenData[SqlToken]): Expression =
    val isTryCast: Boolean = t.token == SqlToken.TRY_CAST
    consumeToken()
    consume(SqlToken.L_PAREN)
    val e = expression()
    consume(SqlToken.AS)
    val dt = typeName()
    consume(SqlToken.R_PAREN)
    Cast(e, dt, isTryCast, spanFrom(t))

  end castCall

  private def trimCall(t: TokenData[SqlToken]): Expression =
    consumeToken()
    consume(SqlToken.L_PAREN)

    // Parse optional LEADING/TRAILING/BOTH
    val trimType =
      scanner.lookAhead().token match
        case SqlToken.LEADING =>
          consumeToken()
          Some("LEADING")
        case SqlToken.TRAILING =>
          consumeToken()
          Some("TRAILING")
        case SqlToken.BOTH =>
          consumeToken()
          Some("BOTH")
        case _ =>
          None

    // The characters of trim(string, chars)
    var secondArg: Option[Expression] = None

    // Check for the pattern: [chars] FROM string
    // or just: string
    // Special case: if we have trimType and next is FROM, there's no chars to trim
    val (trimChars, trimFrom) =
      if trimType.isDefined && scanner.lookAhead().token == SqlToken.FROM then
        consume(SqlToken.FROM)
        val fromExpr = expression()
        (None, fromExpr)
      else
        val firstExpr = expression()
        scanner.lookAhead().token match
          case SqlToken.FROM =>
            consume(SqlToken.FROM)
            val fromExpr = expression()
            (Some(firstExpr), fromExpr)
          case _ =>
            // No FROM clause, firstExpr is the string to trim
            if trimType.isEmpty && consumeIfExist(SqlToken.COMMA) then
              secondArg = Some(expression())
            (None, firstExpr)

    consume(SqlToken.R_PAREN)

    // Create a FunctionApply with the appropriate arguments
    val funcName = UnquotedIdentifier("trim", spanFrom(t))
    val args     =
      (trimType, trimChars) match
        case (Some(tType), Some(chars)) =>
          // TRIM(LEADING/TRAILING/BOTH chars FROM string)
          List(
            FunctionArg(None, UnquotedIdentifier(tType, chars.span), false, Nil, chars.span),
            FunctionArg(None, chars, false, Nil, chars.span),
            FunctionArg(Some(TermName("from")), trimFrom, false, Nil, trimFrom.span)
          )
        case (Some(tType), None) =>
          // TRIM(LEADING/TRAILING/BOTH FROM string)
          List(
            FunctionArg(None, UnquotedIdentifier(tType, trimFrom.span), false, Nil, trimFrom.span),
            FunctionArg(Some(TermName("from")), trimFrom, false, Nil, trimFrom.span)
          )
        case (None, Some(chars)) =>
          // TRIM(chars FROM string)
          List(
            FunctionArg(None, chars, false, Nil, chars.span),
            FunctionArg(Some(TermName("from")), trimFrom, false, Nil, trimFrom.span)
          )
        case (None, None) =>
          // TRIM(string)
          (trimFrom :: secondArg.toList).map(e => FunctionArg(None, e, span = e.span))

    FunctionApply(funcName, args, None, None, None, spanFrom(t))

  end trimCall

  /** A subquery, a lambda with its parameters, or an expression in parentheses */
  private def parenthesized(t: TokenData[SqlToken]): Expression =
    consume(SqlToken.L_PAREN)
    scanner.lookAhead().token match
      case q if q.isQueryStart =>
        parenthesizedQuery(t)
      case SqlToken.STAR if scanner.peekTokens(2).last == SqlToken.R_PAREN =>
        // DuckDB reads `(*)` as `*`
        consume(SqlToken.STAR)
        consume(SqlToken.R_PAREN)
        Wildcard(spanFrom(t))
      case SqlToken.R_PAREN =>
        emptyParentheses(t)
      case id
          if id.isIdentifier || id == SqlToken.UNDERSCORE || id == SqlToken.DOUBLE_QUOTE_STRING =>
        namesOrExpression(t)
      case _ =>
        val e = expression()
        closedParentheses(t, setOperationRest(e))
    end match

  end parenthesized

  private def closedParentheses(t: TokenData[SqlToken], e: Expression): Expression =
    consume(SqlToken.R_PAREN)
    ParenthesizedExpression(e, spanFrom(t))

  private def parenthesizedQuery(t: TokenData[SqlToken]): Expression =
    val subQuery = query()
    consume(SqlToken.R_PAREN)
    SubQueryExpression(subQuery, spanFrom(t))

  private def emptyParentheses(t: TokenData[SqlToken]): Expression =
    val t2 = scanner.lookAhead()
    // Empty parameter list for lambda: () -> expression
    consume(SqlToken.R_PAREN)
    scanner.lookAhead().token match
      case SqlToken.R_ARROW =>
        consume(SqlToken.R_ARROW)
        val body = expression()
        LambdaExpr(Nil, body, spanFrom(t))
      case _ =>
        // Not a lambda, just empty parentheses - should not happen in normal SQL
        ParenthesizedExpression(NullLiteral(spanFrom(t2)), spanFrom(t))

  /** `(a, b) -> ...`, or an expression that starts with a name */
  private def namesOrExpression(t: TokenData[SqlToken]): Expression =
    val exprs = List.newBuilder[Expression]

    // true if the expression is a list of identifiers
    def nextIdentifier: Boolean =
      scanner.lookAhead().token match
        case SqlToken.COMMA =>
          consume(SqlToken.COMMA)
          nextIdentifier
        case SqlToken.R_PAREN =>
          // ok
          true
        case _ =>
          val expr = expression()
          exprs += expr
          expr match
            case i: Identifier if !i.isInstanceOf[Wildcard] =>
              endOfItem(SqlToken.R_PAREN)
              nextIdentifier
            case _ =>
              false

    val isIdentifierList = nextIdentifier
    consume(SqlToken.R_PAREN)
    val args = exprs.result()
    val t3   = scanner.lookAhead()
    t3.token match
      case SqlToken.R_ARROW if isIdentifierList =>
        // Lambda: parameters must be identifiers, body is a general expression
        consume(SqlToken.R_ARROW)
        val body = expression()
        LambdaExpr(args.map(_.asInstanceOf[Identifier]), body, spanFrom(t))
      case _ if args.size == 1 =>
        ParenthesizedExpression(args.head, spanFrom(t))
      case _ =>
        unexpected(t3)

  end namesOrExpression

  private def binaryLiteral(hex: String, span: Span): BinaryLiteral =
    if hex.length % 2 != 0 || !hex.forall(c => Character.digit(c, 16) >= 0 && c < 128) then
      throw StatusCode
        .SYNTAX_ERROR
        .newException(
          s"X'${hex}' must have an even number of hexadecimal digits",
          unit.sourceFile.sourceLocationAt(span.start)
        )
    BinaryLiteral(hex, span)

  /**
    * Parse DuckDB's lambda syntax `lambda x, y: body`, or a plain identifier named `lambda` if no
    * parameter follows it
    */
  private def lambdaOrIdentifier(): Expression =
    val t      = scanner.lookAhead()
    val lambda = identifier()
    scanner.lookAhead().token match
      case id
          if id.isIdentifier || id == SqlToken.UNDERSCORE || id == SqlToken.DOUBLE_QUOTE_STRING =>
        val args = List.newBuilder[Identifier]
        args += identifier()
        while scanner.lookAhead().token == SqlToken.COMMA do
          consume(SqlToken.COMMA)
          args += identifier()
        consume(SqlToken.COLON)
        val body = expression()
        LambdaExpr(args.result(), body, spanFrom(t))
      case _ =>
        lambda

  def queryParameter(): Parameter =
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.QUESTION =>
        consume(SqlToken.QUESTION)
        // Use a counter to track the position of '?' parameters
        NoNameParameter(spanFrom(t))
      case SqlToken.DOLLAR =>
        consume(SqlToken.DOLLAR)
        val nextToken = scanner.lookAhead()
        nextToken.token match
          case SqlToken.INTEGER_LITERAL =>
            val indexToken = consumeToken()
            val index      = intValue(indexToken)
            IndexedParameter(index, spanFrom(t))
          case id if id.isIdentifier =>
            val nameToken = consumeToken()
            if !NameExpr.isPlainName(nameToken.str) then
              unexpected(nameToken, "The name of a parameter has only ASCII letters, digits, and _")
            // Named parameter for prepared statements (e.g., $name_param)
            NamedParameter(nameToken.str, spanFrom(t))
          case _ =>
            expected("a parameter name or number", nextToken)
      case _ =>
        unexpected(t)

  def array(): ArrayConstructor =
    consumeIfExist(SqlToken.ARRAY)
    // Support both ARRAY[...] and ARRAY(...) syntax for Hive compatibility
    val t                      = scanner.lookAhead()
    val (startToken, endToken) =
      t.token match
        case SqlToken.L_PAREN =>
          val start = consume(SqlToken.L_PAREN)
          // `ARRAY(SELECT ...)`
          queryArgumentAllowed = scanner.lookAhead().token.isQueryStart
          (start, SqlToken.R_PAREN)
        case _ =>
          // Default to bracket syntax
          (consume(SqlToken.L_BRACKET), SqlToken.R_BRACKET)

    val elements = commaSeparated(endToken)(expression())
    elements.foreach(refuseWildcard(_, "An array"))
    consume(endToken)
    ArrayConstructor(elements, spanFrom(startToken))

  end array

  def map(): Expression =
    val t = consume(SqlToken.MAP)

    def parseMapLiteral(): MapValue =
      val entries = List.newBuilder[MapEntry]

      def nextEntry: Unit =
        val t = scanner.lookAhead()
        t.token match
          case SqlToken.COMMA =>
            consume(SqlToken.COMMA)
            nextEntry
          case SqlToken.R_BRACE =>
          // ok
          case _ =>
            val key =
              expression() match
                // A column, where a flow query's {"a": 1} has the string a as its key
                case d: DoubleQuotedIdentifier =>
                  BackQuotedIdentifier(d.unquotedValue, DataType.UnknownType, d.span)
                case other =>
                  other
            consume(SqlToken.COLON)
            val value = expression()
            refuseWildcard(key, "A map")
            refuseWildcard(value, "A map")
            entries += MapEntry(key, value, spanFrom(t))
            endOfItem(SqlToken.R_BRACE)
            nextEntry

      consume(SqlToken.L_BRACE)
      nextEntry
      consume(SqlToken.R_BRACE)
      MapValue(entries.result(), spanFrom(t))
    end parseMapLiteral

    def parseMapFunction(): FunctionApply =
      consume(SqlToken.L_PAREN)
      // Support both two-array form: map(keys, values)
      // and variadic key-value pairs: map(k1, v1, k2, v2, ...)
      val args = List.newBuilder[FunctionArg]

      if scanner.lookAhead().token != SqlToken.R_PAREN then
        var continueParsing = true
        while continueParsing do
          val e = expression()
          refuseWildcard(e, "map")
          args += FunctionArg(None, e, isDistinct = false, orderBy = Nil, spanFrom(t))
          if scanner.lookAhead().token == SqlToken.COMMA then
            consume(SqlToken.COMMA)
          else
            continueParsing = false

      consume(SqlToken.R_PAREN)
      FunctionApply(
        UnquotedIdentifier("map", spanFrom(t)),
        args.result(),
        None,
        None,
        None,
        spanFrom(t)
      )

    scanner.lookAhead().token match
      case SqlToken.L_BRACE =>
        parseMapLiteral()
      case SqlToken.L_PAREN =>
        parseMapFunction()
      case _ if t.token.isNonReservedKeyword =>
        // MAP used as identifier (table alias, column name, etc.)
        UnquotedIdentifier(t.str, spanFrom(t))
      case _ =>
        unexpected(scanner.lookAhead(), "Expected '{' or '(' after MAP")

  end map

  def intervalOrIdentifier(): Expression =
    // Check if INTERVAL is followed by a sign or literal to distinguish between
    // INTERVAL literal (e.g., INTERVAL '1' DAY) and INTERVAL as identifier
    val intervalToken = consume(SqlToken.INTERVAL)

    // Inner function to parse interval literal after we've determined it's valid
    def parseIntervalLiteral(sign: Sign): Expression =
      val value = literal()

      def intervalField(): IntervalField =
        val t = consumeToken()
        IntervalField.ofUnit(t.str).getOrElse(unexpected(t))

      IntervalField.ofUnit(scanner.lookAhead().str) match
        case None =>
          // INTERVAL '1 month 2 days': the units are in the text, as in DuckDB
          val text = Cast(value, DataType.DurationType, tryCast = false, spanFrom(intervalToken))
          sign match
            case Sign.Negative =>
              ArithmeticUnaryExpr(sign, text, spanFrom(intervalToken))
            case _ =>
              text
        case Some(_) =>
          val f1 = intervalField()
          scanner.lookAhead().token match
            case SqlToken.TO =>
              consume(SqlToken.TO)
              val f2 = intervalField()
              IntervalLiteral(value.unquotedValue, sign, f1, Some(f2), spanFrom(intervalToken))
            case _ =>
              IntervalLiteral(value.unquotedValue, sign, f1, None, spanFrom(intervalToken))
    end parseIntervalLiteral

    // Determine what type of expression this is
    scanner.lookAhead().token match
      case SqlToken.PLUS | SqlToken.MINUS =>
        // Could be INTERVAL +/- '1' DAY or interval +/- expression
        val signToken = consumeToken()
        val sign      =
          signToken.token match
            case SqlToken.PLUS =>
              Sign.Positive
            case SqlToken.MINUS =>
              Sign.Negative
            case _ =>
              Sign.NoSign // shouldn't happen

        // Check if next is a literal
        scanner.lookAhead().token match
          case t if t.isLiteral =>
            // It's INTERVAL +/- '1' DAY
            parseIntervalLiteral(sign)
          case _ =>
            // It's arithmetic: interval +/- something
            // Problem: we already consumed the sign token
            // We need to error here since we can't push back
            unexpected(scanner.lookAhead(), s"Expected literal after INTERVAL ${signToken.str}")

      case token if token.isLiteral =>
        // It's INTERVAL '1' DAY (no sign)
        parseIntervalLiteral(Sign.NoSign)

      case _ =>
        // INTERVAL is used as an identifier
        UnquotedIdentifier(intervalToken.str, spanFrom(intervalToken))

    end match

  end intervalOrIdentifier

  def extractExpression(): Extract =
    val t = consume(SqlToken.EXTRACT)
    consume(SqlToken.L_PAREN)
    val fieldNode = identifier()
    val field     = IntervalField
      .extractField(fieldNode.leafName)
      .getOrElse {
        throw StatusCode
          .SYNTAX_ERROR
          .newException(
            s"Unknown extract field: ${fieldNode.leafName}",
            fieldNode.sourceLocationOfCompilationUnit
          )
      }
    consume(SqlToken.FROM)
    val expr = expression()
    consume(SqlToken.R_PAREN)
    Extract(field, expr, spanFrom(t))

  def literal(): Literal =
    val t = consumeToken()
    t.token match
      case SqlToken.NULL =>
        NullLiteral(spanFrom(t))
      case SqlToken.TRUE =>
        TrueLiteral(spanFrom(t))
      case SqlToken.FALSE =>
        FalseLiteral(spanFrom(t))
      case SqlToken.INTEGER_LITERAL =>
        Literal.ofInteger(removeUnderscore(t.str), t.str, spanFrom(t))
      case SqlToken.DOUBLE_LITERAL =>
        DoubleLiteral(doubleValue(t), t.str, spanFrom(t))
      case SqlToken.FLOAT_LITERAL =>
        DoubleLiteral(floatValue(t), t.str, spanFrom(t))
      case SqlToken.DECIMAL_LITERAL =>
        DecimalLiteral(removeUnderscore(t.str), t.str, spanFrom(t))
      case SqlToken.EXP_LITERAL =>
        DoubleLiteral(doubleValue(t), t.str, spanFrom(t))
      case SqlToken.SINGLE_QUOTE_STRING =>
        SingleQuoteString(t.str, spanFrom(t))
      case SqlToken.DOUBLE_QUOTE_STRING =>
        DoubleQuoteString(t.str, spanFrom(t))
      case SqlToken.TRIPLE_QUOTE_STRING =>
        TripleQuoteString(t.str, spanFrom(t))
      case _ =>
        expected("a literal value", t)

  end literal

  /**
    * As DuckDB, reject an ORDER BY key that is a constant other than a position, which sorts
    * nothing: `order by 'x'`, `order by null`, `order by true`. With `positional`, an integer is a
    * position, which starts at 1
    */
  private def rejectLiteralSortKey(item: SortItem, positional: Boolean): Unit =
    val key =
      item.sortKey match
        case c: Collate =>
          c.child
        case k =>
          k
    key match
      case l: LongLiteral if positional && l.value < 1 =>
        unexpected(l, "ORDER term out of range: a position starts at 1")
      case ArithmeticUnaryExpr(
            Sign.Negative,
            l @ (_: LongLiteral | _: DecimalLiteral | _: DoubleLiteral),
            _
          ) if positional =>
        unexpected(l, "ORDER term out of range: a position starts at 1")
      case _: LongLiteral =>
        ()
      case l @ (
            _: LongLiteral | _: StringLiteral | _: NullLiteral | _: BooleanLiteral |
            _: DecimalLiteral | _: DoubleLiteral
          ) =>
        unexpected(l, "ORDER BY non-integer literal has no effect")
      case _ =>
        ()

  def sortItems(): List[SortItem] =
    def sortOrder(): Option[SortOrdering] =
      scanner.lookAhead().token match
        case SqlToken.ASC =>
          consume(SqlToken.ASC)
          Some(SortOrdering.Ascending)
        case SqlToken.DESC =>
          consume(SqlToken.DESC)
          Some(SortOrdering.Descending)
        case _ =>
          None

    def nullOrdering(): Option[NullOrdering] =
      scanner.lookAhead().token match
        case SqlToken.NULLS =>
          consume(SqlToken.NULLS)
          scanner.lookAhead().token match
            case SqlToken.FIRST =>
              consume(SqlToken.FIRST)
              Some(NullOrdering.NullIsFirst)
            case SqlToken.LAST =>
              consume(SqlToken.LAST)
              Some(NullOrdering.NullIsLast)
            case _ =>
              unexpected(scanner.lookAhead(), "Expected FIRST or LAST after NULLS")
        case _ =>
          None

    def items(): List[SortItem] =
      val expr      = expression()
      val order     = sortOrder()
      val nullOrder = nullOrdering()
      val item      = SortItem(expr, order, nullOrder, spanFrom(expr.span))
      scanner.lookAhead().token match
        case SqlToken.COMMA =>
          consume(SqlToken.COMMA)
          item :: items()
        case _ =>
          List(item)

    items()

  end sortItems

  /** `OVER w` or `OVER (...)` */
  def window(): Option[Window] =
    scanner.lookAhead().token match
      case SqlToken.OVER =>
        val t = consume(SqlToken.OVER)
        scanner.lookAhead().token match
          case SqlToken.L_PAREN =>
            Some(windowSpec(t))
          case _ =>
            val name = windowReference()
            Some(Window(Nil, Nil, None, spanFrom(t), base = Some(name), isReference = true))
      case _ =>
        None

  /**
    * `([w] [PARTITION BY ...] [ORDER BY ...] [frame])`, where `w` is the window that this extends
    */
  private def windowSpec(start: TokenData[SqlToken], isDefinition: Boolean = false): Window =

    def partitionBy(): List[Expression] =
      scanner.lookAhead().token match
        case SqlToken.PARTITION =>
          consume(SqlToken.PARTITION)
          consume(SqlToken.BY)
          val first = scanner.lookAhead()
          val keys  = commaSeparated(SqlToken.R_PAREN, SqlParser.partitionKeyEnds)(expression())
          if keys.isEmpty then
            expected("a partition key", first)
          keys
        case _ =>
          Nil

    def orderBy(): List[SortItem] =
      scanner.lookAhead().token match
        case SqlToken.ORDER =>
          consume(SqlToken.ORDER)
          consume(SqlToken.BY)
          sortItems()
        case _ =>
          Nil

    def windowFrame(): Option[WindowFrame] =
      def bracketWindowFrame(frameType: FrameType): WindowFrame =
        val t                      = consume(SqlToken.L_BRACKET)
        val frameStart: FrameBound =
          val t = scanner.lookAhead()
          t.token match
            case SqlToken.COLON =>
              FrameBound.UnboundedPreceding
            case SqlToken.INTEGER_LITERAL =>
              val n = intValue(consume(SqlToken.INTEGER_LITERAL))
              if n == 0 then
                FrameBound.CurrentRow
              else
                FrameBound.Preceding(-n)
            case _ =>
              unexpected(t)

        consume(SqlToken.COLON)

        val frameEnd: FrameBound =
          val t = scanner.lookAhead()
          t.token match
            case SqlToken.R_BRACKET =>
              FrameBound.UnboundedFollowing
            case SqlToken.INTEGER_LITERAL =>
              val n = intValue(consume(SqlToken.INTEGER_LITERAL))
              if n == 0 then
                FrameBound.CurrentRow
              else
                FrameBound.Following(n)
            case _ =>
              unexpected(t)
        consume(SqlToken.R_BRACKET)
        WindowFrame(frameType, frameStart, frameEnd, spanFrom(t))
      end bracketWindowFrame

      def frameBound(): FrameBound =
        val t = scanner.lookAhead()
        t.token match
          case SqlToken.UNBOUNDED =>
            consume(SqlToken.UNBOUNDED)
            scanner.lookAhead().token match
              case SqlToken.PRECEDING =>
                consume(SqlToken.PRECEDING)
                FrameBound.UnboundedPreceding
              case SqlToken.FOLLOWING =>
                consume(SqlToken.FOLLOWING)
                FrameBound.UnboundedFollowing
              case _ =>
                unexpected(t)
          case SqlToken.CURRENT =>
            consume(SqlToken.CURRENT)
            scanner.lookAhead().token match
              case SqlToken.ROW =>
                consume(SqlToken.ROW)
                FrameBound.CurrentRow
              case SqlToken.ROWS =>
                consume(SqlToken.ROWS)
                FrameBound.CurrentRow
              case _ =>
                unexpected(t)
          case _ =>
            val t           = scanner.lookAhead()
            val bound: Long =
              expression() match
                case l: LongLiteral =>
                  l.value
                case ArithmeticUnaryExpr(sign, l: LongLiteral, _) =>
                  sign match
                    case Sign.NoSign | Sign.Positive =>
                      l.value
                    case Sign.Negative =>
                      -l.value
                case _ =>
                  unexpected(t)
            if bound < 0 then
              unexpected(t, s"Invalid frame offset: ${bound}")
            scanner.lookAhead().token match
              case SqlToken.PRECEDING =>
                consume(SqlToken.PRECEDING)
                FrameBound.Preceding(bound)
              case SqlToken.FOLLOWING =>
                consume(SqlToken.FOLLOWING)
                FrameBound.Following(bound)
              case _ =>
                unexpected(t)
        end match
      end frameBound

      def sqlWindowFrame(frameType: FrameType): WindowFrame =
        val t          = scanner.lookAhead()
        val hasBetween = consumeIfExist(SqlToken.BETWEEN)
        val start      = frameBound()
        val end        =
          if hasBetween then
            consume(SqlToken.AND)
            frameBound()
          else
            FrameBound.CurrentRow
        checkFrame(t, start, end)
        WindowFrame(frameType, start, end, spanFrom(t))

      def checkFrame(t: TokenData[SqlToken], start: FrameBound, end: FrameBound): Unit =
        import FrameBound.*
        def rank(b: FrameBound): Int =
          b match
            case UnboundedPreceding =>
              0
            case Preceding(_) =>
              1
            case CurrentRow =>
              2
            case Following(_) =>
              3
            case UnboundedFollowing =>
              4
        if start == UnboundedFollowing then
          unexpected(t, "A frame can't start at UNBOUNDED FOLLOWING")
        if end == UnboundedPreceding then
          unexpected(t, "A frame can't end at UNBOUNDED PRECEDING")
        // n PRECEDING to m PRECEDING and n FOLLOWING to m FOLLOWING may be empty, which SQL allows
        if rank(start) > rank(end) then
          unexpected(t, s"A frame starting from ${start.expr} can't end at ${end.expr}")

      val t = scanner.lookAhead()
      t.token match
        case SqlToken.ROWS | SqlToken.RANGE =>
          val frameType =
            if consumeToken().token == SqlToken.RANGE then
              FrameType.RangeFrame
            else
              FrameType.RowsFrame
          val t = scanner.lookAhead()
          t.token match
            case SqlToken.L_BRACKET =>
              Some(bracketWindowFrame(frameType))
            case _ =>
              Some(sqlWindowFrame(frameType))
        case _ =>
          None
      end match
    end windowFrame

    consume(SqlToken.L_PAREN)
    val base =
      scanner.lookAhead().token match
        case SqlToken.PARTITION | SqlToken.ORDER | SqlToken.RANGE | SqlToken.ROWS | SqlToken
              .R_PAREN =>
          None
        case _ =>
          val name = windowReference()
          // As in DuckDB, which reads these names only in `over w` and `over (w)`, quoted or not
          val extended = isDefinition || scanner.lookAhead().token != SqlToken.R_PAREN
          if extended &&
            Set("partition", "range", "rows", "groups").contains(name.leafName.toLowerCase)
          then
            unexpected(name, s"Invalid window name: ${name.leafName}")
          Some(name)
    val partition = partitionBy()
    val order     = orderBy()
    val frame     = windowFrame()
    consume(SqlToken.R_PAREN)
    Window(partition, order, frame, spanFrom(start), base)
  end windowSpec

  def relation(): Relation =
    val r       = relationPrimary()
    val aliased =
      scanner.lookAhead().token match
        case SqlToken.AS =>
          consume(SqlToken.AS)
          tableAlias(r)
        case id
            if (id.isIdentifier || id == SqlToken.DOUBLE_QUOTE_STRING) &&
              !startsClauseAfterRelation && joinKindWord.isEmpty =>
          tableAlias(r)
        case _ =>
          r
    r match
      case _: Unnest | _: Lateral =>
        // It reads the rows of the tables before it, so the sample is taken after the join
        aliased
      case _ =>
        sampled(aliased)

  end relation

  /** `r` with the TABLESAMPLE after it, which samples this table only and not a join before it */
  private def sampled(r: Relation): Relation =
    if scanner.lookAhead().token != SqlToken.TABLESAMPLE then
      r
    else
      val s = handleTableSample(r)
      if consumeIfExist(SqlToken.AS) then
        tableAlias(s)
      else
        s

  /**
    * DuckDB's `semi`, `anti`, or `positional` before JOIN, which is the kind of the join, not the
    * alias of the relation before it
    */
  private def joinKindWord: Option[String] =
    val t = scanner.lookAhead()
    Option
      .when(t.token == SqlToken.IDENTIFIER)(t.str.toLowerCase)
      .filter(w =>
        joinKindWords.contains(w) && scanner.peekTokens(2).lastOption.contains(SqlToken.JOIN)
      )

  /**
    * `l SEMI JOIN r ON c` as `l WHERE EXISTS (SELECT 1 FROM r WHERE c)`, and ANTI JOIN as NOT
    * EXISTS. USING keys compare the columns of `r` with those of `l`, which must have a name
    */
  private def semiOrAntiJoin(left: Relation, kind: String): Relation =
    val t = consumeToken()
    consume(SqlToken.JOIN)
    val right                                 = relation()
    def nameOf(r: Relation): Option[NameExpr] =
      r match
        case a: AliasedRelation =>
          Some(a.alias)
        case ref: TableRef =>
          Some(ref.name)
        case f: Filter =>
          // The left side of an earlier SEMI or ANTI JOIN
          nameOf(f.child)
        case _ =>
          None
    // Inside the subquery, a name both sides have would read the right side only
    (nameOf(left), nameOf(right)) match
      case (Some(l), Some(r)) if l.fullName.equalsIgnoreCase(r.fullName) =>
        unexpected(t, s"Duplicate table name ${r.fullName} in ${kind.toUpperCase} JOIN")
      case _ =>
    val cond =
      // Unlike joinCriteria, ON reads a bare identifier as a condition, not as a USING key
      if consumeIfExist(SqlToken.ON) then
        booleanExpression()
      else
        joinCriteria() match
          case JoinUsing(keys, span) =>
            def qualifierOf(r: Relation): NameExpr = nameOf(r).getOrElse(
              unexpected(t, s"${kind.toUpperCase} JOIN USING needs a name for each side")
            )
            val (l, r) = (qualifierOf(left), qualifierOf(right))
            // A comment at the name would print once for each place of the same node
            def copyOf(k: NameExpr): NameExpr =
              k match
                case DotRef(q: NameExpr, name, tpe, span) =>
                  DotRef(copyOf(q), copyOf(name), tpe, span)
                case u: UnquotedIdentifier =>
                  u.copy()
                case d: DoubleQuotedIdentifier =>
                  d.copy()
                case b: BackQuotedIdentifier =>
                  b.copy()
                case d: DigitIdentifier =>
                  d.copy()
                case other =>
                  other
            keys
              .map[Expression] { k =>
                Eq(
                  DotRef(copyOf(r), copyOf(k), DataType.UnknownType, k.span),
                  DotRef(copyOf(l), k, DataType.UnknownType, k.span),
                  k.span
                )
              }
              .reduce((a, b) => And(a, b, span))
          case _ =>
            unexpected(scanner.lookAhead(), s"${kind.toUpperCase} JOIN needs ON or USING")
    val one      = LongLiteral(1, "1", spanFrom(t))
    val subQuery = Project(
      Filter(right, cond, spanFrom(t)),
      List(SingleColumn(EmptyName, one, spanFrom(t))),
      spanFrom(t)
    )
    val exists = Exists(SubQueryExpression(subQuery, spanFrom(t)), spanFrom(t))
    val filter =
      if kind == "semi" then
        exists
      else
        Not(exists, spanFrom(t))
    Filter(left, filter, spanFrom(t))

  end semiOrAntiJoin

  /**
    * True when the next non-reserved keyword starts a clause following a relation, rather than
    * being its alias: `from t offset 2`, `from t fetch first 2 rows only`, `from t cluster by x`
    */
  private def startsClauseAfterRelation: Boolean =
    scanner.lookAhead().token match
      case SqlToken.OFFSET | SqlToken.FETCH | SqlToken.CLUSTER | SqlToken.DISTRIBUTE | SqlToken
            .SORT =>
        scanner.peekTokens(2) match
          case List(SqlToken.OFFSET, SqlToken.INTEGER_LITERAL) =>
            true
          case List(SqlToken.FETCH, SqlToken.FIRST | SqlToken.NEXT) =>
            true
          case List(SqlToken.CLUSTER | SqlToken.DISTRIBUTE | SqlToken.SORT, SqlToken.BY) =>
            true
          case _ =>
            false
      case _ =>
        false

  def relationPrimary(): Relation = nested(relationPrimaryBody())

  private def relationPrimaryBody(): Relation =
    val t = scanner.lookAhead()
    val r =
      t.token match
        case id if id.isIdentifier || id == SqlToken.DOUBLE_QUOTE_STRING =>
          val name = qualifiedName()
          scanner.lookAhead().token match
            case SqlToken.L_PAREN =>
              refuseScalarFunction(name)
              consume(SqlToken.L_PAREN)
              val args = functionArgs(isNamed = true)
              consume(SqlToken.R_PAREN)
              TableFunctionCall(name, args, spanFrom(t))
            case SqlToken.FOR =>
              // FOR VERSION AS OF <n>
              consume(SqlToken.FOR)
              val v = scanner.lookAhead()
              if !(v.token.isIdentifier && v.str.equalsIgnoreCase("version")) then
                expected("'VERSION'", v)
              consume(v.token)
              consume(SqlToken.AS)
              val of = scanner.lookAhead()
              if !(of.token.isIdentifier && of.str.equalsIgnoreCase("of")) then
                expected("'OF'", of)
              consume(of.token)
              val n = scanner.lookAhead()
              n.token match
                case SqlToken.INTEGER_LITERAL | SqlToken.LONG_LITERAL =>
                  consume(n.token)
                  TableRef(name, spanFrom(t), Some(TablePin.AtVersion(longValue(n))))
                case _ =>
                  expected("an integer", n)
            case _ =>
              TableRef(name, spanFrom(t))
          end match
        case SqlToken.SINGLE_QUOTE_STRING =>
          // A data file, as in DuckDB: from 'data.parquet'
          consume(SqlToken.SINGLE_QUOTE_STRING)
          FileRef(SingleQuoteString(t.str, spanFrom(t)), spanFrom(t))
        case SqlToken.LATERAL =>
          consume(SqlToken.LATERAL)
          // TODO Support LATERAL TABLE ...
          consume(SqlToken.L_PAREN)
          val subQuery = query()
          consume(SqlToken.R_PAREN)
          Lateral(subQuery, spanFrom(t))
        case SqlToken.L_PAREN =>
          consume(SqlToken.L_PAREN)
          val t2 = scanner.lookAhead()

          t2.token match
            case id
                if id.isIdentifier || id == SqlToken.DOUBLE_QUOTE_STRING ||
                  id == SqlToken.SINGLE_QUOTE_STRING =>
              // Single level parenthesized relation: (table alias LEFT JOIN ...)
              val r = relationRest(relation())
              consume(SqlToken.R_PAREN)
              r
            case _ =>
              val subQuery =
                if t2.token.isQueryStart then
                  // Subquery: (SELECT ... UNION ...)
                  query()
                else
                  // Other parenthesized expressions or nested parentheses
                  val r = relationRest(relation())
                  queryRest(r) match
                    case u: SetOperation if !(u eq r) =>
                      queryTail(u)
                    case b: BracedRelation =>
                      // ((select ...) order by x limit 1)
                      queryTail(b)
                    case other =>
                      other
              consume(SqlToken.R_PAREN)
              BracedRelation(subQuery, spanFrom(t2))
        case SqlToken.UNNEST =>
          consume(SqlToken.UNNEST)
          consume(SqlToken.L_PAREN)
          val expr = expressionList()
          consume(SqlToken.R_PAREN)
          scanner.lookAhead().token match
            case SqlToken.WITH =>
              consume(SqlToken.WITH)
              consume(SqlToken.ORDINALITY)
              Unnest(expr, withOrdinality = true, spanFrom(t))
            case _ =>
              Unnest(expr, withOrdinality = false, spanFrom(t))
        case SqlToken.VALUES =>
          // `from values ... order by x` sorts the enclosing query
          values()
        case q if q.isQueryStart =>
          unexpected(t, "A subquery needs parentheses")
        case _ =>
          expected("a table, a function, or a subquery", t)
      end match
    end r

    r
  end relationPrimaryBody

  def tableAlias(input: Relation): AliasedRelation =
    val t = scanner.lookAhead()
    if t.token == SqlToken.STAR then
      unexpected(t)
    if reservedTableAliases.contains(t.token) then
      unexpected(t, s"${t.str} is a reserved word; quote it to use it as a table alias")
    val alias                            = identifier()
    val columns: Option[List[NamedType]] =
      scanner.lookAhead().token match
        case SqlToken.L_PAREN =>
          consume(SqlToken.L_PAREN)
          val cols = namedTypes()
          consume(SqlToken.R_PAREN)
          Some(cols)
        case _ =>
          None
    AliasedRelation(input, alias, columns, spanFrom(alias.span))

  /**
    * The set operations following a query. They associate to the left, and INTERSECT binds tighter
    * than UNION and EXCEPT
    */
  def queryRest(r: Relation): Relation =
    @tailrec
    def intersects(left: Relation): Relation =
      val t = scanner.lookAhead()
      t.token match
        case SqlToken.INTERSECT =>
          consume(SqlToken.INTERSECT)
          val isDistinct = setQuantifier()
          intersects(Intersect(left, setOperand(), isDistinct, spanFrom(t)))
        case _ =>
          left

    @tailrec
    def loop(left: Relation): Relation =
      val t = scanner.lookAhead()
      t.token match
        case SqlToken.UNION =>
          consume(SqlToken.UNION)
          val isDistinct = setQuantifier()
          loop(Union(left, intersects(setOperand()), isDistinct, spanFrom(t)))
        case SqlToken.EXCEPT =>
          consume(SqlToken.EXCEPT)
          val isDistinct = setQuantifier()
          loop(Except(left, intersects(setOperand()), isDistinct, spanFrom(t)))
        case _ =>
          left

    loop(intersects(r))

  end queryRest

  /** The optional ALL or DISTINCT of a set operation; returns whether it is distinct */
  private def setQuantifier(): Boolean =
    if consumeIfExist(SqlToken.ALL) then
      false
    else
      consumeIfExist(SqlToken.DISTINCT)
      true

  private def joinCriteria(): JoinCriteria =
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.ON =>
        consume(SqlToken.ON)
        val cond = reading("the join condition")(booleanExpression())
        cond match
          case i: Identifier =>
            val joinKeys = List.newBuilder[NameExpr]
            joinKeys += i

            def nextKey: Unit =
              val la = scanner.lookAhead()
              la.token match
                case SqlToken.COMMA =>
                  consume(SqlToken.COMMA)
                  val k = identifier()
                  joinKeys += k
                  nextKey
                case other =>
            // stop the search
            nextKey
            JoinUsing(joinKeys.result(), spanFrom(t))
          case _ =>
            JoinOn(cond, spanFrom(t))
      case SqlToken.USING =>
        consume(SqlToken.USING)
        consume(SqlToken.L_PAREN)
        val joinKeys = parseIdentifierList()
        consume(SqlToken.R_PAREN)
        JoinUsing(joinKeys, spanFrom(t))
      case _ =>
        NoJoinCriteria
    end match
  end joinCriteria

  // Whether the joins on the left of a relation start from comma-separated relations
  private def hasCommaJoin(r: Relation): Boolean =
    r match
      case j: Join =>
        j.joinType == JoinType.ImplicitJoin || hasCommaJoin(j.left)
      case _ =>
        false

  def join(r: Relation): Relation =
    def joinType(): JoinType =
      val t = scanner.lookAhead()
      t.token match
        case SqlToken.LEFT =>
          consume(SqlToken.LEFT)
          consumeIfExist(SqlToken.OUTER)
          consume(SqlToken.JOIN)
          JoinType.LeftOuterJoin
        case SqlToken.RIGHT =>
          consume(SqlToken.RIGHT)
          consumeIfExist(SqlToken.OUTER)
          consume(SqlToken.JOIN)
          JoinType.RightOuterJoin
        case SqlToken.INNER =>
          consume(SqlToken.INNER)
          consume(SqlToken.JOIN)
          JoinType.InnerJoin
        case SqlToken.FULL =>
          consume(SqlToken.FULL)
          consumeIfExist(SqlToken.OUTER)
          consume(SqlToken.JOIN)
          JoinType.FullOuterJoin
        case _ =>
          JoinType.InnerJoin

    /** ON or USING, which every join other than CROSS JOIN needs */
    def requiredJoinCriteria(): JoinCriteria =
      joinCriteria() match
        case NoJoinCriteria =>
          unexpected(scanner.lookAhead(), "JOIN needs ON or USING")
        case c =>
          c

    val isAsOfJoin =
      scanner.lookAhead().token match
        case SqlToken.ASOF =>
          consume(SqlToken.ASOF)
          true
        case _ =>
          false
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.CROSS =>
        consume(SqlToken.CROSS)
        consume(SqlToken.JOIN)
        val right = relation()
        Join(JoinType.CrossJoin, r, right, NoJoinCriteria, asof = isAsOfJoin, spanFrom(t))
      case SqlToken.JOIN =>
        consume(SqlToken.JOIN)
        val right  = relation()
        val joinOn = requiredJoinCriteria()
        Join(JoinType.InnerJoin, r, right, joinOn, asof = isAsOfJoin, spanFrom(t))
      case SqlToken.LEFT | SqlToken.RIGHT | SqlToken.INNER | SqlToken.FULL =>
        val joinTpe = joinType()
        val right   = relation()
        val joinOn  = requiredJoinCriteria()
        Join(joinTpe, r, right, joinOn, asof = isAsOfJoin, spanFrom(t))
      case SqlToken.NATURAL if !isAsOfJoin =>
        if hasCommaJoin(r) then
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              "A NATURAL join after a comma and another join is not supported. List the join columns " +
                "with USING",
              t.sourceLocation(using compilationUnit)
            )
        consume(SqlToken.NATURAL)
        val joinTpe =
          scanner.lookAhead().token match
            case SqlToken.JOIN =>
              consume(SqlToken.JOIN)
              JoinType.InnerJoin
            case SqlToken.LEFT | SqlToken.RIGHT | SqlToken.INNER | SqlToken.FULL =>
              joinType()
            case _ =>
              expected("'JOIN'", scanner.lookAhead())
        val right = relation()
        Join(joinTpe, r, right, NaturalJoin(spanFrom(t)), asof = false, spanFrom(t))
      case _ =>
        expected("'JOIN'", t)
    end match

  end join

  /** After an item of a list, go to the next one or the end of the list */
  private def endOfItem(closing: SqlToken): Unit =
    val t = scanner.lookAhead()
    if t.token != SqlToken.COMMA && t.token != closing then
      missingComma(closing, t)

  def namedTypes(): List[NamedType] =
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.EOF | SqlToken.END | SqlToken.R_PAREN =>
        List.empty
      case SqlToken.COMMA =>
        consume(SqlToken.COMMA)
        namedTypes()
      case _ =>
        val e = namedType()
        endOfItem(SqlToken.R_PAREN)
        e :: namedTypes()

  def namedType(): NamedType = NamedType(identifier().toTermName, DataType.UnknownType)

  def typeName(): DataType =
    // DuckDB's list and array types: INT[], VARCHAR[3], INT[][]. Brackets after a type are
    // always part of it, as in DuckDB: x::VARCHAR[i] is an error, not a subscript
    var t = baseTypeName()
    while scanner.lookAhead().token == SqlToken.L_BRACKET do
      consume(SqlToken.L_BRACKET)
      val n    = scanner.lookAhead()
      val size =
        n.token match
          case SqlToken.R_BRACKET =>
            None
          case SqlToken.INTEGER_LITERAL =>
            consume(SqlToken.INTEGER_LITERAL)
            Some(n.str.toIntOption.getOrElse(unexpected(n, "An array size is too large")))
          case _ =>
            unexpected(n, "Expected a constant number as an array size")
      consume(SqlToken.R_BRACKET)
      t = size.fold(DataType.ArrayType(t))(DataType.FixedSizeArrayType(t, _))
    t

  private def baseTypeName(): DataType =
    val id   = identifier()
    val name =
      if Set("character", "char").contains(id.toTermName.name.toLowerCase) &&
        isWord(scanner.lookAhead(), "varying")
      then
        // `character varying(n)` is varchar(n)
        consume(scanner.lookAhead().token)
        Name.termName("varchar")
      else
        id.toTermName

    // Special handling for timestamp types that may have "with time zone" or "without time zone"
    if name.name.toLowerCase == "timestamp" then
      parseTimestampType()
    else if name.name.equalsIgnoreCase("double") && isWord(scanner.lookAhead(), "precision") then
      consume(scanner.lookAhead().token)
      DataType.parseSqlType("double", Nil)
    else
      scanner.lookAhead().token match
        case SqlToken.L_PAREN if integerTypeParams.contains(name.name.toLowerCase) =>
          // `decimal(9, 2)`, `varchar(10)`: integer constants only
          consume(SqlToken.L_PAREN)
          val tpeParams = List.newBuilder[TypeParameter]
          var more      = true
          while more do
            val i = consume(SqlToken.INTEGER_LITERAL)
            tpeParams += IntConstant(intValue(i))
            more = consumeIfExist(SqlToken.COMMA)
          consume(SqlToken.R_PAREN)
          DataType.parseSqlType(name.name, tpeParams.result())
        case SqlToken.L_PAREN =>
          val tpeParams = typeParams(structTypeNames.contains(name.name.toLowerCase))
          if !name.name.equalsIgnoreCase("enum") &&
            tpeParams.exists(_.typeName.name.startsWith("'"))
          then
            unexpected(id, s"${name.name} takes no text as its type parameter")
          checkElementTypes(id, tpeParams)
          DataType.parseSqlType(name.name, tpeParams)
        case SqlToken.LT if hiveTypeNames.contains(name.name.toLowerCase) =>
          // Hive's array<T>, map<K,V>, and struct<a:T>. After other types, `<` compares: `a::int < b`
          val tpeParams = typeParamsWithAngleBrackets(
            structTypeNames.contains(name.name.toLowerCase)
          )
          checkElementTypes(id, tpeParams)
          DataType.parseSqlType(name.name, tpeParams)
        case _ =>
          DataType.parse(name.name)
    end if

  end baseTypeName

  private def checkTypeParameter(param: String, isStruct: Boolean, t: TokenData[SqlToken]): Unit =
    val asType =
      if isStruct then
        s"row(${param})"
      else
        param
    val isValid = DataTypeParser.parseWhole(asType).exists(!isStruct || _.typeParams.size == 1)
    if !isValid then
      unexpected(t, s"Invalid type parameter: ${param}")

  /** An array or a map holds types, not numbers, and as many as it takes */
  private def checkElementTypes(name: Identifier, params: List[TypeParameter]): Unit =
    val size =
      name.unquotedValue.toLowerCase match
        case "array" =>
          Some(1)
        case "map" =>
          Some(2)
        case _ =>
          None
    if integerTypeParams.contains(name.unquotedValue.toLowerCase) &&
      !params.forall(_.isInstanceOf[IntConstant])
    then
      unexpected(name, s"${name.unquotedValue} takes only numbers as its type parameters")
    size.foreach { n =>
      if params.size != n || params.exists(_.isInstanceOf[IntConstant]) then
        unexpected(name, s"${name.unquotedValue} takes ${n} type parameter(s)")
    }

  def parseTimestampType(): DataType =
    // Check for optional precision parameter like timestamp(3)
    val precision =
      scanner.lookAhead().token match
        case SqlToken.L_PAREN =>
          consume(SqlToken.L_PAREN)
          val t = consume(SqlToken.INTEGER_LITERAL)
          consume(SqlToken.R_PAREN)
          Some(IntConstant(intValue(t)))
        case _ =>
          None

    // Check for with/without time zone
    val withTimeZone =
      scanner.lookAhead().token match
        case token @ (SqlToken.WITH | SqlToken.WITHOUT) =>
          consume(token)
          consume(SqlToken.TIME)
          consume(SqlToken.ZONE)
          token == SqlToken.WITH
        case _ =>
          false // default to timestamp without time zone

    TimestampType(TimestampField.TIMESTAMP, withTimeZone, precision)

  /**
    * @param isStruct
    *   whether a parameter is a field, which has a name before its type
    */
  def typeParams(isStruct: Boolean): List[TypeParameter] =
    scanner.lookAhead().token match
      case SqlToken.L_PAREN =>
        consume(SqlToken.L_PAREN)
        val params = List.newBuilder[TypeParameter]

        // Read a single type parameter, supporting nested parentheses like row(key bigint, value bigint)
        def readOneParam(): Option[TypeParameter] =
          // Skip any leading commas to avoid stack overflow from recursion
          while scanner.lookAhead().token == SqlToken.COMMA do
            consume(SqlToken.COMMA)

          val t0 = scanner.lookAhead()
          t0.token match
            case SqlToken.R_PAREN =>
              None
            case SqlToken.INTEGER_LITERAL =>
              val i = consume(SqlToken.INTEGER_LITERAL)
              Some(IntConstant(intValue(i)))
            case _ =>
              // Capture a possibly complex type parameter as raw text, including nested (...) pairs.
              // This allows expressions like ROW(key bigint, value bigint) to be treated as a single parameter.
              val sb            = new StringBuilder
              var parenDepth    = 0
              var continueParam = true
              // Whether each open parenthesis has the values of an enum
              var inEnum   = List.empty[Boolean]
              var lastWord = ""

              def appendTokenText(tok: TokenData[SqlToken]): Unit =
                // Minimal spacing rules to reconstruct a parsable type string
                tok.token match
                  case SqlToken.L_PAREN =>
                    inEnum = lastWord.equalsIgnoreCase("enum") :: inEnum
                    sb.append(tok.str)
                  case SqlToken.R_PAREN =>
                    inEnum = inEnum.drop(1)
                    sb.append(tok.str)
                  case SqlToken.L_BRACKET | SqlToken.R_BRACKET =>
                    sb.append(tok.str)
                  case SqlToken.COMMA =>
                    sb.append(", ")
                  case token =>
                    if sb.nonEmpty then
                      val last = sb.last
                      if last != ' ' && last != '(' && last != '[' && last != ':' then
                        sb.append(' ')
                    if token == SqlToken.DOUBLE_QUOTE_STRING then
                      // The name of a field
                      sb.append('"').append(tok.str).append('"')
                    else if token == SqlToken.SINGLE_QUOTE_STRING then
                      if sb.nonEmpty && !inEnum.headOption.contains(true) then
                        unexpected(tok, "A type takes no text")
                      // A value of ENUM('a', 'b')
                      sb.append('\'').append(tok.str.replace("'", "''")).append('\'')
                    else
                      sb.append(tok.str)
                lastWord = tok.str

              // Consume the first token of the parameter
              appendTokenText(consumeToken())
              val isEnumValue = t0.token == SqlToken.SINGLE_QUOTE_STRING

              while continueParam do
                val la = scanner.lookAhead()
                la.token match
                  case SqlToken.L_PAREN =>
                    parenDepth += 1
                    appendTokenText(consumeToken())
                  case SqlToken.R_PAREN =>
                    if parenDepth > 0 then
                      parenDepth -= 1
                      appendTokenText(consumeToken())
                    else
                      // End of this parameter list (do not consume here)
                      continueParam = false
                  case SqlToken.COMMA if parenDepth == 0 =>
                    // End of current parameter
                    continueParam = false
                  case SqlToken.EOF =>
                    unexpected(la, "The parentheses of the type don't close")
                  case SqlToken.SELECT | SqlToken.FROM | SqlToken.IS =>
                    unexpected(
                      la,
                      "The parentheses of the type don't close, or hold a query or condition"
                    )
                  case _ if isEnumValue =>
                    unexpected(la, "A value of an enum is one text")
                  case _ =>
                    appendTokenText(consumeToken())

              val param = sb.result().trim
              if !isEnumValue then
                checkTypeParameter(param, isStruct, t0)
              Some(UnresolvedTypeParameter(param, None))
          end match
        end readOneParam

        // Read parameters until ')'
        var done = false
        while !done do
          readOneParam() match
            case Some(p) =>
              params += p
              // If the next token is a comma, consume it and continue
              val next = scanner.lookAhead()
              if next.token == SqlToken.COMMA then
                consume(SqlToken.COMMA)
              else if next.token == SqlToken.INTEGER_LITERAL then
                missingComma(SqlToken.R_PAREN, next)
            case None =>
              done = true

        consume(SqlToken.R_PAREN)
        params.result()
      case _ =>
        Nil

  def typeParamsWithAngleBrackets(isStruct: Boolean): List[TypeParameter] =
    consume(SqlToken.LT)
    val params = List.newBuilder[TypeParameter]

    // Unlike `sqlExpr`, it keeps time zones and the sizes of arrays
    def textOf(t: DataType): String =
      t match
        case t: DataType.TimestampType =>
          t.toString
        case DataType.ArrayType(elem) =>
          s"${textOf(elem)}[]"
        case DataType.FixedSizeArrayType(elem, size) =>
          s"${textOf(elem)}[${size}]"
        case t =>
          t.sqlExpr

    // The type is kept as text, as in parentheses
    def elementType(): String =
      scanner.peekTokens(2).last match
        case SqlToken.GT | SqlToken.COMMA =>
          // A name alone is kept as it is written
          val name = identifier()
          if SqlParser.isReservedAlone(name) then
            unexpected(name, s"${name.unquotedValue} is not the name of a type")
          name.unquotedValue
        case _ =>
          textOf(nested(typeName()))

    def readOneParam(): TypeParameter =
      val t0 = scanner.lookAhead()
      t0.token match
        case SqlToken.INTEGER_LITERAL =>
          val i = consume(SqlToken.INTEGER_LITERAL)
          IntConstant(intValue(i))
        case _ if isStruct =>
          val field = identifier()
          consume(SqlToken.COLON)
          val name =
            field match
              case u: UnquotedIdentifier =>
                u.unquotedValue
              case q =>
                s"\"${q.unquotedValue.replace("\"", "\"\"")}\""
          val param = s"${name} ${elementType()}"
          checkTypeParameter(param, isStruct = true, t0)
          UnresolvedTypeParameter(param, None)
        case _ =>
          val param = elementType()
          checkTypeParameter(param, isStruct = false, t0)
          UnresolvedTypeParameter(param, None)

    // Read parameters until '>'
    while scanner.lookAhead().token != SqlToken.GT do
      params += readOneParam()
      // If the next token is a comma, consume it and continue
      if scanner.lookAhead().token == SqlToken.COMMA then
        consume(SqlToken.COMMA)
        if scanner.lookAhead().token == SqlToken.GT then
          // A comma must be followed by a type parameter
          unexpected(scanner.lookAhead(), "Trailing comma in type parameter list")
      else if scanner.lookAhead().token != SqlToken.GT then
        // Expected comma or closing bracket
        expectedToken(SqlToken.GT, scanner.lookAhead())

    consume(SqlToken.GT)
    params.result()

  end typeParamsWithAngleBrackets

  def identifierList(): List[QualifiedName] =
    val t = scanner.lookAhead()

    def next(): List[QualifiedName] =
      val id = identifier()
      scanner.lookAhead().token match
        case SqlToken.COMMA =>
          consume(SqlToken.COMMA)
          id :: next()
        case _ =>
          List(id)

    next()

  def identifier(): Identifier =
    val t = scanner.lookAhead()
    t.token match
      case SqlToken.BACK_QUOTED_IDENTIFIER =>
        consume(SqlToken.BACK_QUOTED_IDENTIFIER)
        NameExpr.quotedName(t.str, spanFrom(t))
      case id if id.isIdentifier =>
        consume(id)
        UnquotedIdentifier(t.str, spanFrom(t))
      case SqlToken.STAR =>
        consume(SqlToken.STAR)
        Wildcard(spanFrom(t))
      case SqlToken.UNDERSCORE =>
        consume(SqlToken.UNDERSCORE)
        UnquotedIdentifier(t.str, spanFrom(t))
      case SqlToken.INTEGER_LITERAL =>
        consume(SqlToken.INTEGER_LITERAL)
        DigitIdentifier(t.str, spanFrom(t))
      case SqlToken.DOUBLE_QUOTE_STRING =>
        consume(SqlToken.DOUBLE_QUOTE_STRING)
        NameExpr.quotedName(t.str, spanFrom(t))
      case _ =>
        reserved()

  def qualifiedName(): QualifiedName = dotRef(identifier())

  def dotRef(expr: QualifiedName): QualifiedName =
    val token = scanner.lookAhead()
    token.token match
      case SqlToken.DOT =>
        val dt = consume(SqlToken.DOT)
        scanner.lookAhead().token match
          case SqlToken.STAR =>
            consume(SqlToken.STAR)
            DotRef(expr, Wildcard(spanFrom(token)), DataType.UnknownType, spanFrom(token))
          case _ =>
            val next = identifier()
            dotRef(DotRef(expr, next, DataType.UnknownType, spanFrom(token)))
      case _ =>
        expr

  def partitionWriteOptions(): List[PartitionWriteOption] =
    import PartitionWriteMode.*
    import scala.collection.mutable.ListBuffer

    val options         = ListBuffer.empty[PartitionWriteOption]
    var hasClusterBy    = false
    var hasDistributeBy = false
    var hasSortBy       = false
    var continueLoop    = true

    while continueLoop do
      val t = scanner.lookAhead()
      t.token match
        case SqlToken.CLUSTER =>
          if hasDistributeBy || hasSortBy then
            unexpected(t, "CLUSTER BY cannot be used with DISTRIBUTE BY or SORT BY")
          consume(SqlToken.CLUSTER)
          consume(SqlToken.BY)
          val expressions = expressionList()
          options += PartitionWriteOption(HIVE_CLUSTER_BY, expressions = expressions)
          hasClusterBy = true
        case SqlToken.DISTRIBUTE =>
          if hasClusterBy then
            unexpected(t, "DISTRIBUTE BY cannot be used with CLUSTER BY")
          consume(SqlToken.DISTRIBUTE)
          consume(SqlToken.BY)
          val expressions = expressionList()
          options += PartitionWriteOption(HIVE_DISTRIBUTE_BY, expressions = expressions)
          hasDistributeBy = true
        case SqlToken.SORT =>
          if hasClusterBy then
            unexpected(t, "SORT BY cannot be used with CLUSTER BY")
          consume(SqlToken.SORT)
          consume(SqlToken.BY)
          val items = sortItems()
          options += PartitionWriteOption(HIVE_SORT_BY, sortItems = items)
          hasSortBy = true
        case _ =>
          continueLoop = false
    options.toList

  end partitionWriteOptions

  private def extractAllPartitionOptions(q: Relation): (Relation, List[PartitionWriteOption]) =
    val (childRelation, hintOptions) = Update.extractPartitionOptions(q)
    val explicitOptions              = partitionWriteOptions()
    (childRelation, hintOptions ++ explicitOptions)

  def hivePartitionClauses(input: Relation): Relation =
    val options = partitionWriteOptions()
    if options.nonEmpty then
      PartitioningHint(input, options, input.span)
    else
      input

  def reserved(): Identifier =
    val t = consumeToken()
    t.token match
      case token if token.isKeyword =>
        UnquotedIdentifier(t.str, spanFrom(t))
      case _ =>
        expected("a name", t)

  private def parseNullTreatment(): Option[NullTreatment] =
    scanner.lookAhead().token match
      case SqlToken.IGNORE =>
        consume(SqlToken.IGNORE)
        consume(SqlToken.NULLS)
        Some(NullTreatment.IgnoreNulls)
      case SqlToken.RESPECT =>
        consume(SqlToken.RESPECT)
        consume(SqlToken.NULLS)
        Some(NullTreatment.RespectNulls)
      case _ =>
        None

end SqlParser

object SqlParser:
  /** A PRIMARY KEY or UNIQUE constraint of CREATE TABLE, given beside the columns */
  private case class TableKey(column: NameExpr, isPrimary: Boolean)

  private val stringTokens = Set(SqlToken.SINGLE_QUOTE_STRING, SqlToken.TRIPLE_QUOTE_STRING)

  private val decimalValueTokens =
    stringTokens ++
      Set(
        SqlToken.INTEGER_LITERAL,
        SqlToken.DECIMAL_LITERAL,
        SqlToken.EXP_LITERAL,
        SqlToken.FLOAT_LITERAL,
        SqlToken.DOUBLE_LITERAL
      )

  private val comparisonTokens = Set(
    SqlToken.EQ,
    SqlToken.NEQ,
    SqlToken.NEQ2,
    SqlToken.LT,
    SqlToken.GT,
    SqlToken.LTEQ,
    SqlToken.GTEQ
  )

  /** What may follow the keys of `PARTITION BY`, other than `)` */
  private val partitionKeyEnds: Set[SqlToken] = Set(SqlToken.ORDER, SqlToken.RANGE, SqlToken.ROWS)
  private val rangeTokens                     = Set(
    SqlToken.IN,
    SqlToken.NOT,
    SqlToken.LIKE,
    SqlToken.RLIKE,
    SqlToken.BETWEEN
  )

  private val joinKindWords = Set("semi", "anti", "positional")

  /** Words that DuckDB and Trino both reserve, which can't name a table unless quoted */
  private val reservedTableAliases: Set[SqlToken] = Set(
    SqlToken.AND,
    SqlToken.AS,
    SqlToken.CASE,
    SqlToken.CAST,
    SqlToken.CONSTRAINT,
    SqlToken.CREATE,
    SqlToken.DESCRIBE,
    SqlToken.DISTINCT,
    SqlToken.ELSE,
    SqlToken.END,
    SqlToken.EXCEPT,
    SqlToken.FALSE,
    SqlToken.FOR,
    SqlToken.FROM,
    SqlToken.GROUP,
    SqlToken.HAVING,
    SqlToken.IN,
    SqlToken.INTERSECT,
    SqlToken.INTO,
    SqlToken.NOT,
    SqlToken.NULL,
    SqlToken.ON,
    SqlToken.OR,
    SqlToken.ORDER,
    SqlToken.SELECT,
    SqlToken.TABLE,
    SqlToken.THEN,
    SqlToken.TRUE,
    SqlToken.UNION,
    SqlToken.USING,
    SqlToken.WHEN,
    SqlToken.WHERE,
    SqlToken.WITH
  )

  private val structTypeNames = Set("row", "struct", "union")
  private val nestedTypeNames = Set("array", "map", "row", "struct")
  private val hiveTypeNames   = nestedTypeNames + "uniontype"

  private val integerTypeParams = Set("decimal", "numeric", "varchar", "char", "character")

  private val functionKeywords = Set(SqlToken.LEFT, SqlToken.RIGHT, SqlToken.UNNEST)

  private val jsonCalls = Set("json_object", "json_value", "json_query")

  /** Whether `name` is a word that can't name a function without quotes or a schema */
  private def isReservedAlone(name: NameExpr): Boolean =
    name match
      case u: UnquotedIdentifier =>
        SqlToken
          .keywords
          .exists(k =>
            k.isReservedKeyword && !functionKeywords.contains(k) &&
              k.str.equalsIgnoreCase(u.unquotedValue)
          )
      case _ =>
        false

  // DuckDB's schema of built-in functions (pg_catalog.f() chains over a column pg_catalog)
  private val FunctionSchemas = Set("main")

  /**
    * Words that can follow an expression, so that DuckDB doesn't read them as a column alias
    * without AS: `select 1 year` is a syntax error there
    */
  val notBareColumnAliases: Set[String] = Set(
    "year",
    "years",
    "month",
    "months",
    "day",
    "days",
    "hour",
    "hours",
    "minute",
    "minutes",
    "second",
    "seconds",
    "millisecond",
    "milliseconds",
    "microsecond",
    "microseconds",
    "week",
    "weeks",
    "quarter",
    "quarters",
    "decade",
    "decades",
    "century",
    "centuries",
    "millennium",
    "millennia",
    "filter",
    "over",
    "within",
    "ignore",
    "respect",
    "escape",
    "varying",
    "precision",
    "without",
    "exclude",
    "replace",
    "rename",
    "glob",
    "similar",
    "positional"
  )

end SqlParser
