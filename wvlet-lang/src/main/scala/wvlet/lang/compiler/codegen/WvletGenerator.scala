package wvlet.lang.compiler.codegen

import wvlet.lang.compiler.Name
import wvlet.lang.compiler.DBType
import wvlet.lang.access.Grantee
import wvlet.lang.api.StatusCode
import wvlet.lang.api.Span
import wvlet.lang.api.search.TextAnalyzer
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.QueryLimits
import wvlet.lang.compiler.codegen.SyntaxContext.*
import wvlet.lang.compiler.codegen.CodeFormatter
import wvlet.lang.compiler.codegen.CodeFormatterConfig
import wvlet.lang.compiler.parser.TokenData
import wvlet.lang.compiler.parser.WvletParser
import wvlet.lang.compiler.parser.WvletToken
import wvlet.lang.compiler.analyzer.GroupedRows
import wvlet.lang.compiler.fusion.ExprKey
import wvlet.lang.model.DataType
import wvlet.lang.model.SyntaxTreeNode
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*
import wvlet.uni.log.LogSupport

/**
  * Prints a plan as Wvlet
  *
  * @param fromSQL
  *   whether the plan is of a SQL text, whose operators can mean something else. This is known
  *   without it when the context has the text
  */
class WvletGenerator(
    config: CodeFormatterConfig = CodeFormatterConfig(),
    fromSQL: Boolean = false,
    withComments: Boolean = true
)(using ctx: Context = Context.NoContext)
    extends QueryPrinter(CodeFormatter(config))
    with LogSupport:

  import CodeFormatter.*

  /**
    * Shared helper for formatting map keys to ensure Wvlet compatibility
    */
  private def mapKeyDoc(k: Expression)(using sc: SyntaxContext): Doc =
    k match
      case s: StringLiteral =>
        text(s"\"${s.unquotedValue}\"")
      case d: DoubleQuotedIdentifier =>
        text(s"\"${d.unquotedValue}\"")
      // Of SQL, it is a column, where quotes would make it a string
      case i: Identifier if i.unquotedValue.contains('`') && !fromSQL =>
        fieldName(i.unquotedValue)
      case other =>
        expr(other)

  /** A quoted name in the arguments of `map` is a column, where `{"a": 1}` has the string a */
  private def mapArg(e: Expression): Expression =
    e match
      case d: DoubleQuotedIdentifier =>
        BackQuotedIdentifier(d.unquotedValue, d.dataType, d.span)
      case ArrayConstructor(values, span) =>
        ArrayConstructor(values.map(mapArg), span)
      case _ =>
        e

  /** Whether a key can be written before the colon of an entry */
  private def isMapKey(k: Expression): Boolean =
    k match
      case s: StringLiteral =>
        !s.unquotedValue.contains('"')
      case _: (Identifier | LongLiteral | BooleanLiteral | NullLiteral) =>
        true
      case d: DecimalLiteral =>
        // A whole number past 64 bits
        d.stringValue.forall(c => c.isDigit || c == '_')
      case _ =>
        false

  /** `map` is a keyword, so that a call of the function needs the quotes */
  private def mapCall(keys: Doc, values: Doc): Doc = text("`map`") + paren(cl(keys, values))

  private def mapOf(entries: List[(Expression, Expression)])(using sc: SyntaxContext): Doc =
    if entries.forall((k, _) => isMapKey(k)) then
      wl("map", brace(cl(entries.map((k, v) => wl(mapKeyDoc(k) + ":", expr(v))))))
    else
      val (keys, values) = entries.unzip
      mapCall(bracket(cl(keys.map(expr))), bracket(cl(values.map(expr))))

  /** The text of one expression, on one line unless it has a query or comments in it */
  def printExpression(e: Expression): String =
    QueryLimits.withinStack("print")(formatter.render(0, expr(e)(using InStatement).flatten))

  override def render(l: LogicalPlan): Doc =
    def concatStmts(lst: List[LogicalPlan]): Doc =
      lst match
        case Nil =>
          empty
        case head :: Nil =>
          withAllComments(head, toDoc(head))
        case head :: tail =>
          val d = withAllComments(head, toDoc(head))
          head match
            case _ if isExecute(d) =>
              d + linebreak + concatStmts(tail)
            case _: Relation | _: ExplainPlan =>
              (
                d + linebreak + ";" + linebreak
              ) / concatStmts(tail)
            case p: PartialQueryDef
                if tail.head.isInstanceOf[Relation | Update | TransactionBlock] =>
              // The steps of the definition would go on with the query
              (
                d + linebreak + ";" + linebreak
              ) / concatStmts(tail)
            case _: DDL if tail.head.isInstanceOf[Relation] =>
              // `with` of the query would be the options of the statement
              (
                d + linebreak + ";" + linebreak
              ) / concatStmts(tail)
            case _ =>
              d + linebreak + concatStmts(tail)
    end concatStmts

    def toDoc(plan: LogicalPlan): Doc =
      plan match
        case p: PackageDef =>

          code(p) {
            if p.name.isEmpty then
              concatStmts(p.statements)
            else
              withAllComments(
                p.name,
                group(text("package") + ws + expr(p.name)(using InStatement))
              ) + linebreak +
                concatStmts(p.statements)
          }
        case f: ForLoop =>
          code(f) {
            val until = f.until.map(u => wl("until", expr(u)(using InStatement))).toList
            group(
              wl(
                "for",
                fieldName(f.variable.name),
                "in",
                expr(f.iterable)(using InStatement),
                until
              )
            ) + ws + indentedBrace(concatStmts(f.body))
          }
        case t: TransactionBlock if t.rollback =>
          unsupportedNode("A transaction that ends with ROLLBACK", t.span)
        case t: TransactionBlock =>
          code(t) {
            text("transaction") + ws + indentedBrace(concatStmts(t.body))
          }
        case d: DDL =>
          ddl(d)(using InStatement)
        case u: Update =>
          update(u)(using InStatement)
        case r: Relation =>
          relation(r)(using InStatement)
        case s: TopLevelStatement =>
          statement(s)(using InStatement)
        case other =>
          warn(s"Unsupported plan: ${other}")
          code(other) {
            text(s"-- ${other.toString}")
          }

    toDoc(l)

  end render

  /** `group by` without keys, which would take a name after it as a key */
  private object EmptyGroups:
    def unapply(r: Relation): Boolean =
      r match
        case g: GroupBy =>
          g.groupingKeys.isEmpty
        case _ =>
          false

  // `describe apply f` would read as `describe <table>`, and `pivot on a apply f` as three keys, so
  // a step after them keeps `|`
  private def applyHead(child: Relation): Doc =
    child match
      case _: Describe | _: Pivot =>
        text("|")
      case EmptyGroups() =>
        text("|")
      case _ =>
        text(WvletParser.applyKeyword)

  /**
    * The first word of a step that isn't a keyword everywhere, so an empty `group by` would take it
    */
  private def stepHead(child: Relation, word: String): Doc =
    child match
      case EmptyGroups() =>
        text(s"| ${word}")
      case _ =>
        text(word)

  /**
    * SQL's `select *` over a `group by` reads the columns of the input, while a flow's also returns
    * the rows of each group. Its keys determine every column, so alone it removes duplicate rows
    */
  private def starOverGroups(p: Project): Relation =
    def isStar(item: Attribute): Boolean =
      item match
        case _: AllColumns | SingleColumn(_, _: Wildcard, _) =>
          true
        case _ =>
          false
    def expanded(g: GroupBy): Relation =
      GroupedRows.namedColumns(g.child.relationType) match
        case Some(names) =>
          p.copy(selectItems =
            p.selectItems
              .flatMap { item =>
                if isStar(item) then
                  names.map(n =>
                    SingleColumn(NameExpr.EmptyName, NameExpr.fromString(n), item.span)
                  )
                else
                  List(item)
              }
          )
        case None =>
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              "SELECT * with GROUP BY can't be converted to Wvlet when the columns of the input " +
                "aren't known: list the columns"
            )
    def isNamed(item: Attribute): Boolean =
      item match
        case SingleColumn(name, _: Wildcard, _) =>
          !name.isEmpty && !name.isInstanceOf[Wildcard]
        case _ =>
          false
    p.selectItems
      .find(isNamed)
      .foreach { item =>
        unsupportedNode("* with a name", item.span)
      }
    if !p.selectItems.exists(isStar) then
      p
    else
      p.child match
        case g: GroupBy
            if g.isSql && p.selectItems.size == 1 &&
              g.groupingKeys
                .forall {
                  case k: UnresolvedGroupingKey =>
                    k.child.isInstanceOf[Identifier | LongLiteral | DotRef]
                  case _ =>
                    false
                } =>
          Dedup(g.child, p.span)
        case g: GroupBy if g.isSql =>
          expanded(g)
        case Filter(g: GroupBy, _, _) if g.isSql =>
          expanded(g)
        case _ =>
          p

  end starOverGroups

  private def unary(r: UnaryRelation, op: String, item: Expression)(using sc: SyntaxContext): Doc =
    unary(r, op, List(item))

  private def unary(r: UnaryRelation, op: String, items: List[Expression])(using
      sc: SyntaxContext
  ): Doc =
    val in =
      if readsOneRow(r) then
        text("from [[1]]")
      else
        relation(r.child)
    val lst      = items.map(expr)
    val argBlock =
      if lst.isEmpty then
        None
      else
        Some(nest(maybeNewline + cl(lst)))

    val opBlock =
      code(r) {
        group(wl(text(op), argBlock))
      }
    val d = in / opBlock
    d

  private def tableAliasOf(a: AliasedRelation)(using sc: SyntaxContext): Doc =
    val name = expr(a.alias)
    a.columnNames match
      case Some(columns) =>
        val cols = cl(
          columns.map { c =>
            val column = ownName(NameExpr.quotedName(c.name.name, a.span))
            c.dataType match
              case DataType.UnknownType =>
                column
              case t =>
                column + text(":") + ws + typeAfterColon(t)
          }
        )
        name + paren(cols)
      case None =>
        name

  /**
    * Wvlet has no block comments, so comments, trailing ones too, are printed on lines of their own
    * before the node
    */
  private def code(n: SyntaxTreeNode)(d: Doc): Doc =
    if withComments then
      concat(
        (
          n.postComments.reverse ++ n.comments.reverse
        ).map(comment)
      ) + d
    else
      d

  private def comment(c: TokenData[?]): Doc =
    val s = c.str.trim
    if s.startsWith("---") && c.token != WvletToken.DOC_COMMENT then
      // `---` would start a doc comment
      val content = s.dropWhile(_ == '-').trim
      Comment(
        s"-- ${
            if content.isEmpty then
              s.drop(2)
            else
              content
          }"
      )
    else
      Comment(s)

  /**
    * Print the comments of nodes without a text of their own, such as a name, before the statement
    */
  private def withAllComments(n: SyntaxTreeNode, d: Doc): Doc =
    val comments = n
      .collectAllNodes
      .flatMap(n => n.comments ++ n.postComments)
      .distinctBy(_.span)
      .sortBy(_.span.start)
    if comments.isEmpty || !withComments then
      d
    else
      val lost = comments.map(comment).diff(commentsIn(d))
      concat(lost) + d

  private def commentsIn(d: Doc): List[Doc] =
    val found              = List.newBuilder[Doc]
    def loop(d: Doc): Unit =
      if d.hasComment then
        d match
          case HList(a, b) =>
            loop(a)
            loop(b)
          case VList(a, b) =>
            loop(a)
            loop(b)
          case Nest(a) =>
            loop(a)
          case Block(a) =>
            loop(a)
          case Group(a) =>
            loop(a)
          case c =>
            found += c
    loop(d)
    found.result()

  /** The comments of a table, which its name has as the innermost node */
  private def source(t: Relation)(d: Doc): Doc =
    t match
      case t: TableRef =>
        code(t)(code(t.name)(d))
      case t =>
        code(t)(d)

  /**
    * Flatten a Doc tree replacing VList (newlines) with explicit pipe operators. This is used for
    * stage bodies in flows where newline-as-implicit-pipe doesn't work due to parsing ambiguity.
    */
  private def flattenWithPipes(d: Doc): Doc =
    import CodeFormatter.*
    @scala.annotation.tailrec
    def hasPipe(d: Doc): Boolean =
      d match
        case HList(first, _) =>
          hasPipe(first)
        case Group(inner) =>
          hasPipe(inner)
        case Text(s) =>
          s.startsWith("|")
        case _ =>
          false
    d match
      case VList(d1, d2) if hasPipe(d2) =>
        flattenWithPipes(d1) + ws + flattenWithPipes(d2)
      case VList(d1, d2) =>
        flattenWithPipes(d1) + text(" | ") + flattenWithPipes(d2)
      case HList(d1, d2) =>
        flattenWithPipes(d1) + flattenWithPipes(d2)
      case Nest(inner) =>
        flattenWithPipes(inner)
      case Block(inner) =>
        ws + flattenWithPipes(inner)
      case Group(inner) =>
        flattenWithPipes(inner)
      case NewLine | WhiteSpaceOrNewLine | MaybeNewLine =>
        ws
      case LineBreak =>
        d // preserve explicit line breaks
      case _ =>
        d

  end flattenWithPipes

  /** AlterTable operations expressible with the wvlet reshape / rename statements */
  private def isReshapeOp(op: AlterTableOps): Boolean =
    op match
      case r: RenameColumnOp =>
        !r.ifExists
      case _: RenameTableOp | _: AlterColumnSetNotNullOp | _: AlterColumnDropNotNullOp |
          _: AlterColumnSetDefaultOp | _: AlterColumnDropDefaultOp =>
        true
      case a: AddColumnOp =>
        !a.ifNotExists &&
        a.column == ColumnDef(a.column.columnName, a.column.columnType, a.column.span)
      case d: DropColumnOp =>
        !d.ifExists
      case c: AlterColumnSetDataTypeOp =>
        c.using.isEmpty
      case _ =>
        false

  private def tableCommentNotImplemented: Nothing =
    throw StatusCode.NOT_IMPLEMENTED.newException("A table COMMENT can't be converted to Wvlet")

  private def ddl(d: DDL)(using sc: SyntaxContext): Doc =
    d match
      case c: CreateTable if c.comment.nonEmpty =>
        tableCommentNotImplemented
      case c: CreateSchema =>
        code(c) {
          val opts =
            if c.options.isEmpty then
              None
            else
              Some(wl("with", cl(c.options.map(o => expr(o)))))
          group(
            wl(
              "create schema",
              expr(c.schema),
              c.location.map(l => wl("in", expr(l))),
              Option.when(c.ifNotExists) {
                "if not exists"
              },
              opts
            )
          )
        }
      case s: DropSchema =>
        code(s) {
          group(
            wl(
              "drop schema",
              expr(s.schema),
              Option.when(s.ifExists) {
                "if exists"
              },
              Option.when(s.cascade) {
                "with cascade: true"
              }
            )
          )
        }
      case c: CreateTable if c.tableElems.isEmpty && c.properties.isEmpty =>
        // The action form: the table shape lives in the `table` declaration
        code(c) {
          val verb =
            if c.replace then
              "create or replace table"
            else
              "create table"
          group(
            wl(
              verb,
              expr(c.table),
              Option.when(c.ifNotExists) {
                "if not exists"
              }
            )
          )
        }
      case t: DropTable =>
        code(t) {
          group(
            wl(
              "drop table",
              expr(t.table),
              Option.when(t.ifExists) {
                "if exists"
              }
            )
          )
        }
      case v: DropView =>
        code(v) {
          group(
            wl(
              "drop view",
              expr(v.viewName),
              Option.when(v.ifExists) {
                "if exists"
              }
            )
          )
        }
      case r: RenameDatabase =>
        code(r) {
          group(wl("rename schema", expr(r.database), "to", expr(r.renameTo)))
        }
      case a: AttachDatabase =>
        code(a) {
          val opts =
            if a.options.isEmpty then
              None
            else
              Some(ws + "with" + nest(wsOrNL + cl(a.options.map(o => expr(o)))))
          group(wl("import database", expr(a.path), "as", expr(a.alias)) + opts)
        }
      case c: CreateDatabase =>
        code(c) {
          val opts =
            if c.options.isEmpty then
              None
            else
              Some(ws + "with" + nest(wsOrNL + cl(c.options.map(o => expr(o)))))
          group(
            wl(
              "create database",
              expr(c.path),
              "as",
              expr(c.alias),
              Option.when(c.ifNotExists) {
                "if not exists"
              }
            ) + opts
          )
        }
      case c: CreateSnapshot =>
        code(c) {
          group(wl("create snapshot", expr(c.name)))
        }
      case c: CloneTable =>
        code(c) {
          group(wl("create table", expr(c.table), "clone", expr(c.source)) + pinDoc(c.pin))
        }
      case r: RestoreTable =>
        code(r) {
          group(
            wl("restore table", expr(r.table)) + pinDoc(r.pin) +
              r.as.map(a => ws + wl("as", expr(a))).getOrElse(empty)
          )
        }
      case c: CreateBranch =>
        code(c) {
          group(wl("create branch", expr(c.name)) + pinDoc(c.pin))
        }
      case u: UseBranch =>
        code(u) {
          group(wl("use branch", expr(u.name)))
        }
      case c: CreateWorkspace =>
        code(c) {
          group(
            wl("create workspace", expr(c.name), Option.when(c.ifNotExists)("if not exists")) +
              withOptions(c.options)
          )
        }
      case d: DropWorkspace =>
        code(d) {
          group(wl("drop workspace", expr(d.name), Option.when(d.ifExists)("if exists")))
        }
      case p: PutWorkspaceFiles =>
        code(p) {
          group(
            wl("put", expr(p.source), "to", workspacePath(p.workspace, p.path)) +
              withOptions(p.options)
          )
        }
      case r: RemoveWorkspaceFiles =>
        code(r) {
          group(
            text("remove") + ws + cl(r.paths.map(x => workspacePath(r.workspace, Some(x)))) +
              withOptions(r.options)
          )
        }
      case m: MergeBranch =>
        code(m) {
          group(
            wl("merge branch", expr(m.source)) +
              m.into.map(b => ws + wl("into", expr(b))).getOrElse(empty) + withOptions(m.options)
          )
        }
      case r: ResolveConflict =>
        code(r) {
          group(
            wl("resolve", workspacePath(r.workspace, Some(r.path)), "using", expr(r.using)) +
              withOptions(r.options)
          )
        }
      case a: AbortMerge =>
        code(a) {
          group(wl("abort merge", a.mergeId.map(expr(_))))
        }
      case r: RebaseBranch =>
        code(r) {
          group(
            wl("rebase branch", expr(r.source), "onto", expr(r.onto)) +
              r.as.map(b => ws + wl("as", expr(b))).getOrElse(empty)
          )
        }
      case p: PickChangeset =>
        code(p) {
          group(
            wl(p.operation, "changeset", s"${p.version}${p.ordinal.fold("")(o => s".${o}")}") +
              p.from.map(b => ws + wl("from branch", expr(b))).getOrElse(empty) +
              withOptions(p.options)
          )
        }
      case d: DropBranch =>
        code(d) {
          group(wl("drop branch", expr(d.name)))
        }
      case c: CreateSubscription =>
        code(c) {
          val on =
            if c.tables.isEmpty then
              None
            else
              Some(ws + "on" + nest(ws + cl(c.tables.map(t => expr(t)))))
          val opts =
            if c.options.isEmpty then
              None
            else
              Some(ws + "with" + nest(wsOrNL + cl(c.options.map(o => expr(o)))))
          group(
            wl("create subscription", expr(c.name)) + on.getOrElse(empty) + opts.getOrElse(empty)
          )
        }
      case d: DropSubscription =>
        code(d) {
          group(wl("drop subscription", expr(d.name)))
        }
      case a: AdvanceSubscription =>
        code(a) {
          group(wl("advance subscription", expr(a.name), "to version", a.version.toString))
        }
      // reshape and rename have no IF EXISTS form, so ALTER TABLE IF EXISTS stays SQL
      case a: AlterTable if !a.ifExists && a.operations.forall(isReshapeOp) =>
        a.operations match
          case List(r: RenameTableOp) =>
            code(a) {
              group(wl("rename table", expr(a.table), "to", expr(r.newName)))
            }
          case ops =>
            val opDocs = ops.collect {
              case c: AddColumnOp =>
                wl("add", expr(c.column.columnName) + ":", declarationOf(c.column.columnType))
              case r: RenameColumnOp =>
                wl("rename", expr(r.oldName), "as", expr(r.newName))
              case d: DropColumnOp =>
                wl("exclude", expr(d.column))
              case c: AlterColumnSetDataTypeOp =>
                wl("cast", expr(c.column), "as", declarationOf(c.dataType))
              case c: AlterColumnSetNotNullOp =>
                wl("set", expr(c.column), "not null")
              case c: AlterColumnDropNotNullOp =>
                wl("drop", expr(c.column), "not null")
              case c: AlterColumnSetDefaultOp =>
                wl("set", expr(c.column), "=", expr(c.defaultValue))
              case c: AlterColumnDropDefaultOp =>
                wl("drop", expr(c.column), "default")
            }
            code(a) {
              group(wl("reshape", expr(a.table), "{")) + nest(linebreak + lines(opDocs)) +
                linebreak + "}"
            }
      case _ =>
        executeSQL(d)

  /** Runs a statement that Wvlet has no form of, after the comments in it */
  private def executeSQL(p: LogicalPlan): Doc =
    val comments = p
      .collectAllNodes
      .flatMap(n => n.comments ++ n.postComments)
      .distinctBy(_.span)
      .sortBy(_.span.start)
    concat(comments.map(comment)) +
      group(wl("execute", rawSQL(SqlGenerator(formatter.config).render(p))))

  private def isExecute(d: Doc): Boolean =
    def firstWord(d: Doc): Option[String] =
      d match
        case _: Comment | Text("") =>
          None
        case HList(first, rest) =>
          firstWord(first).orElse(firstWord(rest))
        case Group(d) =>
          firstWord(d)
        case Text(s) =>
          Some(s)
        case _ =>
          Some("")
    firstWord(d).contains("execute")

  private def readsTable(r: Relation): Boolean =
    var found = false
    r.traverse { case _: TableRef =>
      found = true
    }
    found

  /** Whether `show <type>` takes `in` */
  private def hasShowIn(t: ShowType): Boolean =
    t match
      case ShowType.models | ShowType.tables | ShowType.schemas | ShowType.databases | ShowType
            .columns | ShowType.versions | ShowType.log =>
        true
      case _ =>
        false

  /** Generated SQL as it is, so what looks like an interpolation in it stays text */
  private def rawSQL(sql: Doc): Doc =
    val rendered = formatter.format(sql)
    if rendered.contains("\"\"\"") then
      throw StatusCode.NOT_IMPLEMENTED.newException("SQL with \"\"\" can't be converted to Wvlet")
    val body =
      if rendered.contains("${") then
        // Not as lines, which could become one
        text(rendered.replace("${", "\\${"))
      else
        sql
    text("sql\"\"\"") + linebreak + body + linebreak + text("\"\"\"")

  private def update(u: Update)(using sc: SyntaxContext): Doc =
    u match
      case c: CreateTableAs if c.comment.nonEmpty =>
        tableCommentNotImplemented
      case c: CreateTableAs if c.createMode == CreateMode.Replace && c.properties.isEmpty =>
        val query  = relation(c.child)(using InStatement)
        val target = expr(c.target)
        val stmt   =
          code(c) {
            query / group(wl("save to", target))
          }
        stmt
      case i: InsertInto =>
        val query  = relation(i.child)(using InStatement)
        val target = expr(i.target)
        val cols   =
          if i.columns.isEmpty then
            None
          else
            Some(paren(cl(i.columns.map(listedName))))
        // TODO:
        //  Translating `insert into` to `append to` is not always the correct behavior
        //  especially when the user wans to protect a wrong insertion to a non-existent table
        val stmt =
          code(i) {
            query / group(wl("append to", target + cols))
          }
        stmt
      case s: SaveTo =>
        relation(s)
      case a: AppendTo =>
        relation(a)
      case u: UpdateColumns =>
        relation(u)
      case d: Delete =>
        relation(d)
      case t: Truncate =>
        code(t) {
          group(wl("truncate", expr(t.target)))
        }
      // `save as view` replaces a view
      case c: CreateView if c.replace =>
        relation(c.child) /
          code(c) {
            group(wl("save as view", expr(c.target)))
          }
      case _ =>
        executeSQL(u)

  private def relation(r: Relation)(using sc: SyntaxContext): Doc =
    r match
      case q: Query =>
        code(q) {
          relation(q.child)
        }
      case w: WithQuery if w.readsItself =>
        unsupportedNode("A recursive query", w.span)
      case w: WithQuery =>
        code(w) {
          val defs = w
            .queryDefs
            .map { d =>
              val alias = tableAliasOf(d)
              val body  =
                d.child match
                  case v: Values =>
                    // Values inside with clause is supported
                    values(v)(using InFromClause)
                  case _ =>
                    indentedBrace(relation(d.child)(using InStatement))
              text("with") + ws + alias + ws + text("as") + ws + body
            }
          lines(defs) + linebreak + relation(w.queryBody)
        }
      case s @ Sort(q: Qualify, _, _, _) =>
        relation(QualifyRewrite(q, Some(s), sortsInside = true))
      case q: Qualify =>
        relation(QualifyRewrite(q, None, sortsInside = false))
      case s: Sort =>
        unary(s, "order by", s.orderBy.map(flowSortKey(s, _)))
      case h: PartitioningHint =>
        // Ignore Hive partition hints in Wvlet and just process the child
        relation(h.child)
      case p: Project =>
        starOverGroups(p) match
          case same: Project if same eq p =>
            unary(p, "select", p.selectItems)
          case other =>
            relation(other)
      case g: GroupBy if g.distinct =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException("GROUP BY DISTINCT over grouping sets can't be converted to Wvlet")
      case g: GroupBy =>
        g.child match
          case p: Pivot if p.groupingKeys.isEmpty =>
            // Without the pipe, these would be the keys of the pivot
            unary(g, "| group by", g.groupingKeys)
          case _ =>
            unary(g, "group by", g.groupingKeys)
      case a: Agg =>
        unary(a, "agg", a.aggExprs)
      case f: Filter =>
        unary(f, "where", f.filterExpr)
      case l: Limit =>
        unary(l, "limit", l.limit)
      case l: UnresolvedLimit =>
        unary(l, "limit", l.limit)
      case o: Offset =>
        unsupportedNode("OFFSET", o.span)
      case c: Count =>
        c.child match
          case EmptyGroups() =>
            unary(c, "| count", Nil)
          case _ =>
            unary(c, "count", Nil)
      case t: TableInput =>
        source(t) {
          if sc.inFromClause then
            tableInput(t)
          else
            group(text("from") + block(tableInput(t)))
        }
      // Wvlet has no `with ordinality`
      case u: Unnest if !u.withOrdinality =>
        code(u) {
          if sc.inFromClause then
            unnest(u)
          else
            group(text("from") + block(unnest(u)))
        }
      case a: AddColumnsToRelation =>
        unary(a, "add", a.newColumns)
      case p: PrependColumnsToRelation =>
        unary(p, "add to left", p.newColumns)
      case s: ShiftColumns =>
        if s.isLeftShift then
          unary(s, "shift", s.shiftItems)
        else
          unary(s, "shift to right", s.shiftItems)
      case e: ExcludeColumnsFromRelation =>
        unary(e, "exclude", e.columnNames)
      case r: RenameColumnsFromRelation =>
        unary(r, "rename", r.columnAliases)
      case a: AliasedRelation =>
        code(a) {
          val tableAlias: Doc = tableAliasOf(a)
          a.child match
            case u: Unnest if sc.inFromClause && !u.withOrdinality =>
              group(unnest(u) + wsOrNL + "as" + ws + tableAlias)
            case u: Unnest if !u.withOrdinality =>
              group(wl("from", unnest(u)) + wsOrNL + "as" + ws + tableAlias)
            case t: TableInput if sc.inFromClause =>
              source(t)(group(tableInput(t) + wsOrNL + "as" + ws + tableAlias))
            case t: TableInput =>
              source(t)(group(wl("from", tableInput(t)) + wsOrNL + "as" + ws + tableAlias))
            case v: Values =>
              group(values(v) + wsOrNL + "as" + ws + tableAlias)
            case _ if sc.inFromClause =>
              // A subquery appearing as a join item: emit only the braced subquery, as a
              // leading `from` here would start a nested lateral query
              group(indentedBrace(subquery(a.child)) + nest(ws + "as" + ws + tableAlias))
            case _ =>
              group(
                wl("from", indentedBrace(subquery(a.child))) + nest(ws + "as" + ws + tableAlias)
              )
        }
      case JoinedOneByOne(joined) =>
        relation(joined)
      case j: Join =>
        val hasLeft = !j.left.isInstanceOf[EmptyRelation]
        val left    =
          if sc.inFromClause || hasNoSource(j.left) then
            relation(j.left)
          else
            relationWithFrom(j.left)
        // Braces would hide the names of the tables in a nested join
        val keepsOnlyMatches =
          j.joinType == JoinType.CrossJoin || j.joinType == JoinType.ImplicitJoin ||
            j.joinType == JoinType.InnerJoin
        val right =
          if !isPipeline(j.right) || j.cond == NoJoinCriteria && keepsOnlyMatches &&
            joinsOneByOne(j.right)
          then
            relation(j.right)(using InFromClause)
          else if j.cond != NoJoinCriteria && endsBeforeOn(j.right) then
            relationWithFrom(j.right)(using InStatement)
          else
            // Its steps would apply to the join
            val block = codeBlock(relation(j.right)(using InStatement))
            // The braces hide the name of a sampled table
            j.right match
              case s: Sample =>
                group(
                  wl(
                    block,
                    JoinInput.visibleName(s.child).map(n => wl("as", expr(NameExpr.fromString(n))))
                  )
                )
              case _ =>
                block

        val asof: Option[Doc] =
          if j.asof then
            Some(text("asof") + ws)
          else
            None

        val separator =
          j.left match
            case _: FlowMerge =>
              // Only a pipe continues the names of a merge with a step
              ws + text("|") + ws
            case _ if !hasLeft =>
              empty
            case _ =>
              wsOrNL

        val joinType =
          j.joinType match
            case JoinType.InnerJoin =>
              separator + asof + text("join")
            case JoinType.LeftOuterJoin =>
              separator + asof + text("left join")
            case JoinType.RightOuterJoin =>
              separator + asof + text("right join")
            case JoinType.FullOuterJoin =>
              separator + asof + text("full join")
            case JoinType.CrossJoin =>
              separator + asof + text("cross join")
            case JoinType.ImplicitJoin if endsWithSource(j.left) && !joinsTwice(j.left) =>
              text(",")
            case JoinType.ImplicitJoin =>
              separator + text("cross join")

        val cond =
          j.cond match
            case NoJoinCriteria =>
              None
            case n: NaturalJoin =>
              j.naturalKeys match
                case Some(keys) if keys.nonEmpty =>
                  val names = keys.map(k => ownName(NameExpr.quotedName(k, n.span)))
                  Some(wl("on", cl(names)))
                case _ =>
                  throw StatusCode
                    .NOT_IMPLEMENTED
                    .newException(
                      "A NATURAL join can't be converted to Wvlet without the columns of its " +
                        "inputs. List the join columns with USING",
                      ctx.sourceLocationAt(n.span)
                    )
            case u: JoinOnTheSameColumns =>
              if u.columns.size == 1 then
                Some(wl("on", expr(u.columns.head)))
              else
                // In parentheses, the keys would be a condition
                Some(wl("on", cl(expr(u.columns.head) :: u.columns.tail.map(listedName))))
            case JoinOn(column: Identifier, _) =>
              // `on ok` would join on the columns ok of both sides
              Some(wl("on", paren(expr(column))))
            case u: JoinOn =>
              Some(wl("on", expr(u.expr)))
            case u: JoinOnEq =>
              Some(wl("on", expr(Expression.concatWithEq(u.keys))))

        code(j) {
          group(left + joinType + ws + right + nest(wsOrNL + cond))
        }
      case u: Union if u.isDistinct =>
        // union is not supported in Wvlet, so rewrite it to dedup(concat)
        code(u) {
          relation(Dedup(Concat(u.left, u.right, u.span), u.span))
        }
      case other =>
        combinedRelation(other)

  /**
    * Set operations, samples, pivots, and writes, apart from `relation` for the size of its stack
    * frame
    */
  private def combinedRelation(r: Relation)(using sc: SyntaxContext): Doc =
    r match
      case s: SetOperation =>
        // TODO union is not supported in Wvlet. Replace tree to dedup(concat)
        val op              = s.toWvOp
        val rels: List[Doc] =
          s.children.toList match
            case Nil =>
              Nil
            case head :: tail =>
              val hd =
                if hasOwnDefs(head) then
                  // The other inputs can't read these definitions
                  text("from") + ws + codeBlock(relation(head)(using InStatement))
                else
                  relation(head)
              // The operator and its input stay on one line, as a stage reads a new line as a pipe
              val tl = tail.map {
                case b: BracedRelation =>
                  text(op) + ws + relation(b)
                case x =>
                  text(op) + ws + codeBlock(relation(x)(using InStatement))
              }
              head match
                case _: FlowMerge | EmptyGroups() =>
                  hd :: (
                    text("|") + ws + tl.head
                  ) :: tl.tail
                case _ =>
                  hd :: tl
        code(s) {
          lines(rels.filter(_.nonEmpty))
        }
      case d: Dedup =>
        unary(d, "dedup", Nil)
      case d: Distinct =>
        starOverGroups(d.child) match
          case p: Project =>
            unary(p, "select distinct", p.selectItems)
          case dedup =>
            relation(dedup)
      case d: Describe =>
        unary(d, "describe", Nil)
      case s: SelectAsAlias =>
        unary(s, "select as", s.target)
      case t: TestRelation =>
        unary(t, "test", t.testExpr)
      case d: Debug =>
        val r = relation(d.child)
        // Render the debug expr like a top-level query
        val body      = partial(relation(d.partialDebugExpr)(using InStatement))
        val debugExpr =
          code(d) {
            text("debug") + ws + indentedBrace(body)
          }
        r / debugExpr
      case s: Sample =>
        val prev = relation(s.child)
        val opts =
          val sizeDoc =
            s.size match
              case SamplingSize.Rows(n) =>
                text(n.toString)
              case SamplingSize.Percentage(p) =>
                // `50.0%` samples by another method than `50%`
                val percent = BigDecimal(p).bigDecimal.stripTrailingZeros.toPlainString
                text(s"${percent}%")
              case SamplingSize.PercentageExpr(e) =>
                unsupportedNode("A computed sampling size", e.span)
          s.method match
            case Some(SamplingMethod.rendezvous) =>
              val args =
                if s.seed == 0L then
                  sizeDoc
                else
                  cl(sizeDoc, text(s"seed = ${s.seed}"))
              wl(text("rendezvous") + paren(args), "by", cl(s.keys.map(expr)))
            case Some(m) =>
              text(m.toString) + paren(sizeDoc)
            case None if s.size match
                  case SamplingSize.Percentage(p) =>
                    p != p.floor
                  case _ =>
                    false
                =>
              text(SamplingMethod.reservoir.toString) + paren(sizeDoc)
            case None =>
              sizeDoc
        end opts
        prev /
          code(s) {
            group(wl("sample", opts))
          }
      case v: Values =>
        values(v)
      case b: BracedRelation =>
        code(b) {
          codeBlock(relation(b.child)(using InStatement))
        }
      case p: Pivot =>
        val prev      = relation(p.child)
        val pivotKeys = p.pivotKeys.map(expr)
        val groupBy   =
          Option.when(p.groupingKeys.nonEmpty)(wl("group by", cl(p.groupingKeys.map(expr))))
        val pivot =
          code(p) {
            group(wl("pivot", "on", cl(pivotKeys), groupBy))
          }
        val t = prev / pivot
        t
      case u: Unpivot =>
        val prev    = relation(u.child)
        val unpivot =
          code(u) {
            group(
              wl(
                "unpivot",
                u.unpivotKey.valueColumnName.map(expr),
                "for",
                expr(u.unpivotKey.unpivotColumnName),
                "in",
                paren(cl(u.unpivotKey.targetColumns.map(expr)))
              )
            )
          }
        prev / unpivot
      case d: Delete =>
        unary(d, "delete", Nil)
      case a: AppendTo =>
        relation(a.child) /
          code(a) {
            val targetExpr =
              if a.columns.nonEmpty then
                group(wl("append to", expr(a.target)) + paren(cl(a.columns.map(expr))))
              else
                group(wl("append to", expr(a.target)))
            val keys =
              if a.keyColumns.isEmpty then
                None
              else
                Some(ws + wl("on", cl(a.keyColumns.map(expr))))
            val clauses = a
              .mergeClauses
              .map { c =>
                def assignments(x: List[UpdateAssignment]) = cl(
                  x.map(u => wl(expr(u.target), "=", expr(u.expr)))
                )
                val action =
                  c.action match
                    case MergeAction.Delete =>
                      text("delete")
                    case MergeAction.Update(x) =>
                      wl("update", assignments(x))
                    case MergeAction.Insert(Nil) =>
                      text("insert")
                    case MergeAction.Insert(x) =>
                      wl("insert", assignments(x))
                val cond = c.condition.map(e => wl("and", expr(e)))
                newline + group(wl("when", c.kind.keyword, cond, "then", action))
              }
            group(targetExpr + keys) + nest(concat(clauses))
          }
      case u: UpdateColumns =>
        relation(u.child) /
          code(u) {
            group(wl("update", cl(u.assignments.map(a => wl(expr(a.target), "=", expr(a.expr))))))
          }
      case s: SaveTo =>
        val prev = relation(s.child)
        val path = expr(s.target)
        val opts =
          if s.saveOptions.isEmpty then
            None
          else
            val lst = s
              .saveOptions
              .map { x =>
                expr(x)
              }
            Some(ws + "with" + nest(wsOrNL + cl(lst)))
        val ifNotExists =
          Option.when(s.ifNotExists) {
            ws + "if not exists"
          }
        prev /
          code(s) {
            group(wl("save to", path) + ifNotExists + opts)
          }
      case e: EmptyRelation =>
        empty
      case c: CastAs =>
        relation(c.child) /
          code(c) {
            group(wl("cast", "as", expr(c.target)))
          }
      case other =>
        appliedRelation(other)

  /** Applied functions, `show`, and calls, apart from `relation` for the size of its stack frame */
  private def appliedRelation(r: Relation)(using sc: SyntaxContext): Doc =
    r match
      case p: PartialQueryApply =>
        val partialQueryCall =
          if p.args.isEmpty then
            expr(p.partialQueryRef)
          else
            val args = p
              .args
              .map {
                case a: FunctionArg =>
                  callArg(a)
                case a =>
                  expr(a)
              }
            expr(p.partialQueryRef) + paren(cl(args))
        relation(p.child) /
          code(p) {
            applyHead(p.child) + ws + partialQueryCall
          }
      case r: Reachable =>
        val args =
          List(expr(r.src), expr(r.dst)) ++
            r.maxDepth.map(d => text(s"${Reachable.maxDepthArg} = ${d}"))
        val call =
          relation(r.child) /
            code(r) {
              applyHead(r.child) + ws + text(Reachable.name) + paren(cl(args))
            }
        r.seed match
          case Some(c) =>
            call / wl("where", expr(c))
          case None =>
            call
      case u: UserTableFunctionApply =>
        relation(u.child) /
          code(u) {
            applyHead(u.child) + ws + text(u.name) + paren(cl(u.args.map(expr)))
          }
      case s: TextSearch =>
        val tokenizer =
          Option.when(s.analyzer != TextAnalyzer.default)(
            text(s"${TextSearch.tokenizerArg} = '${s.analyzer.name}'")
          )
        relation(s.child) /
          code(s) {
            applyHead(s.child) + ws + text(TextSearch.name) +
              paren(cl(expr(s.query) :: s.columns.map(expr) ++ tokenizer))
          }
      case n: Nearest =>
        val metric =
          Option.when(n.metric != NearestMetric.Cosine)(
            text(s"${Nearest.metricArg} = '${n.metric.name}'")
          )
        val effort = n.effort.map(e => text(s"${Nearest.effortArg} = ${e}"))
        val exact  = Option.when(n.exact)(text(s"${Nearest.exactArg} = true"))
        relation(n.child) /
          code(n) {
            applyHead(n.child) + ws + text(Nearest.name) +
              paren(cl(List(expr(n.column), expr(n.query), expr(n.k)) ++ metric ++ effort ++ exact))
          }
      case c: ConnectedComponents =>
        relation(c.child) /
          code(c) {
            applyHead(c.child) + ws + text(ConnectedComponents.name) +
              paren(cl(expr(c.src), expr(c.dst)))
          }
      case s: Show if s.showType == ShowType.grants && !s.inExpr.isEmpty =>
        code(s)(wl("show", "grants", "on", "table", expr(s.inExpr)))
      case s: ShowGrants =>
        code(s) {
          (s.objectKind, s.grantee) match
            case (Some(kind), _) =>
              wl("show", "grants", "on", kind, expr(s.objectName))
            case (None, Some(g)) =>
              wl("show", "grants", "to", grantee(g))
            case _ =>
              wl("show", "grants")
        }
      case s: Show if !s.inExpr.isEmpty && !hasShowIn(s.showType) =>
        code(s)(text("from") + ws + rawSQL(SqlGenerator(formatter.config).render(s)))
      case s: Show =>
        val show =
          code(s) {
            wl("show", s.showType.toString, s.inExpr.map(x => wl("in", expr(x))))
          }
        val nameColumn =
          if s.showType == ShowType.columns then
            "column_name"
          else
            "name"
        s.likePattern match
          case Some(p) =>
            show / wl("where", nameColumn, "like", expr(p))
          case None =>
            show
      case r: RunFlow =>
        code(r) {
          val call =
            if r.args.isEmpty then
              expr(r.flowName)
            else
              expr(r.flowName) + paren(cl(r.args.map(a => expr(itemArg(a)))))
          wl("run", "flow", call)
        }
      case c: CallTool =>
        code(c) {
          val target = c
            .qualifier
            .map(q => expr(q) + text(".") + expr(c.toolName))
            .getOrElse(expr(c.toolName))
          val args = c
            .args
            .map {
              case f: FunctionArg if f.name.isDefined =>
                wl(fieldName(f.name.get.name) + ":", expr(f.value))
              case a =>
                expr(itemArg(a))
            }
          wl("call", target + paren(cl(args)))
        }
      case other =>
        flowRelation(other)

  /**
    * Stages and steps of a flow, and what is left, apart from `relation` for the size of its stack
    * frame
    */
  private def flowRelation(r: Relation)(using sc: SyntaxContext): Doc =
    r match
      // Flow-related relations
      case s: StageDef =>
        // Note: inputRefs are tracked for dependency analysis but the body already contains
        // the full relation (including 'from' clause), so we only output the body.
        // Use flattenWithPipes to output stage body inline with explicit pipes,
        // avoiding parsing ambiguity with newline-as-implicit-pipe inside flows.
        val trigger =
          s.trigger match
            case Some(t) =>
              wl("if", triggerExpr(t))
            case None =>
              empty
        val config =
          if s.config.isEmpty then
            empty
          else
            wl("with", "{") + nest(linebreak + configItems(s.config)) + linebreak + "}"
        val deps =
          if s.dependsOn.isEmpty then
            empty
          else
            wl("depends on", cl(s.dependsOn.map(d => expr(d))))
        val engine = s.engine.map(e => wl("in", expr(e))).getOrElse(empty)
        val body   = s
          .body
          .map(crossJoins)
          .map {
            case t: TableRef if s.inputRefs.isEmpty =>
              // With `from`, it would be another stage
              source(t)(tableInput(t))
            case t @ (_: TableFunctionCall | _: Values) if s.inputRefs.isEmpty && readsTable(t) =>
              relation(t)(using InFromClause)
            case a @ AliasedRelation(c @ (_: TableRef | _: TableFunctionCall | _: Values), _, _, _)
                if s.inputRefs.isEmpty && readsTable(c) =>
              relation(a)(using InFromClause)
            case b if s.inputRefs.nonEmpty || b.isInstanceOf[Save] || hasStepsOnBraces(b) =>
              // A stage reads the stages it depends on only from a body that starts with `from`
              relationWithFrom(b)
            case b =>
              relation(b)
          }
          .map(flattenWithPipes)
          .getOrElse(empty)
        code(s) {
          // depends-on follows the body in the grammar (stage x = <body> depends on y)
          val end =
            s.body match
              case Some(EmptyGroups()) =>
                // The next `stage` would be a key
                text(";")
              case _ =>
                empty
          group(wl("stage", fieldName(s.name.name), trigger, config, engine, "=", body, deps, end))
        }
      case r: FlowRoute =>
        val prev     = relation(r.child)
        val byClause = r.byExpr.map(e => wl("by", expr(e))).getOrElse(empty)
        val cases    = r
          .cases
          .map { c =>
            c.percentage match
              case Some(pct) =>
                wl("case", text(s"${pct}"), "->", expr(c.target))
              case None =>
                wl("case", expr(c.condition.get), "->", expr(c.target))
          }
        val elseCase = r.elseTarget.map(t => wl("else", "->", expr(t)))
        prev /
          code(r) {
            wl(stepHead(r.child, "route"), byClause) + text(" {") + nest(
              linebreak + lines(cases ++ elseCase.toList)
            ) +
              linebreak + "}"
          }
      case f: FlowFork =>
        val prev   = relation(f.child)
        val stages = f.stages.map(s => relation(s))
        prev /
          code(f) {
            stepHead(f.child, "fork") + text(" {") + nest(
              linebreak + lines(stages)
            ) + linebreak + "}"
          }
      case m: FlowMerge =>
        val sources  = cl(m.sources.map(s => expr(s)))
        val joinCond = m.joinCondition.map(c => wl("on", expr(c)))
        code(m) {
          group(wl("merge", sources, joinCond))
        }
      case w: FlowWait =>
        val prev = relation(w.child)
        prev /
          code(w) {
            group(wl(stepHead(w.child, "wait"), paren(expr(w.duration))))
          }
      case w: FlowWaitUntil =>
        val prev = relation(w.child)
        prev /
          code(w) {
            group(wl(stepHead(w.child, "wait until"), expr(w.condition)))
          }
      case a: FlowActivate =>
        val prev    = relation(a.child)
        val allArgs =
          expr(a.target) ::
            a.params
              .map {
                case f: FunctionArg if f.name.isDefined =>
                  wl(fieldName(f.name.get.name), "=", expr(f.value))
                case f: FunctionArg =>
                  expr(itemArg(f))
                case p =>
                  expr(p)
              }
        val params = paren(cl(allArgs))
        prev /
          code(a) {
            group(wl(stepHead(a.child, "activate"), params))
          }
      case j: FlowJump =>
        // After a name, `->` on a new line would start a lambda
        relation(j.child) + text(" | ") +
          code(j) {
            group(wl("->", expr(j.targetFlow)))
          }
      case e: FlowEnd =>
        val prev = relation(e.child)
        prev /
          code(e) {
            stepHead(e.child, "end()")
          }
      case a: FlowActivity =>
        val prev = relation(a.child)
        prev /
          code(a) {
            group(wl(stepHead(a.child, "activity"), expr(a.activityType)))
          }
      case f: ForEachFanOut =>
        val prev = relation(f.child)
        prev /
          code(f) {
            group(wl("for each", expr(f.keyExpr), "activity", expr(f.activity.activityType)))
          }
      case s: FlowShell =>
        s.forEachKey match
          case Some(key) =>
            relation(s.child) /
              code(s) {
                group(wl("for each", expr(key), expr(s.command)))
              }
          case None =>
            code(s) {
              expr(s.command)
            }
      case i: InsertInto =>
        update(i)
      case other =>
        unsupportedNode(other.nodeName, other.span)

  /** A flow `order by` reads the selected columns, while an expression in SQL's reads the input */
  private def flowSortKey(s: Sort, key: SortItem): SortItem =
    SqlGenerator.itemsRedefining(s, key.sortKey) match
      case Nil =>
        key
      case items =>
        val sortKey = ExprKey.of(key.sortKey)
        items
          .collectFirst {
            case SingleColumn(name, e, _)
                if !name.isEmpty && sortKey.isDefined && ExprKey.of(e) == sortKey =>
              name
          }
          .filter { name =>
            items.flatMap(SqlGenerator.outputName).count(_.equalsIgnoreCase(name.leafName)) == 1
          }
          .map(name => key.copy(sortKey = name))
          .getOrElse(
            unsupportedNode(
              "ORDER BY with an expression over a column that the SELECT redefines",
              key.span
            )
          )

  /** An error, as the rest of the text would be another query */
  private def unsupportedNode(nodeType: String, span: Span): Nothing =
    throw StatusCode
      .NOT_IMPLEMENTED
      .newException(s"${nodeType} can't be converted to Wvlet", ctx.sourceLocationAt(span))

  private def values(values: Values)(using sc: SyntaxContext): Doc =
    val rows: List[Doc] = values
      .rows
      .map {
        case row: (ArrayConstructor | RowConstructor) =>
          expr(row)
        case value =>
          bracket(expr(value))
      }
    def newBlock = bracket(cl(rows))

    code(values) {
      if sc.inFromClause then
        newBlock
      else
        group(text("from") + ws + newBlock)
    }

  private def statement(s: TopLevelStatement)(using sc: SyntaxContext): Doc =
    s match
      case _: PrepareStatement | _: ExecuteStatement | _: DeallocateStatement | _: DescribeInput |
          _: DescribeOutput =>
        executeSQL(s)
      case e: ExplainPlan if e.options.nonEmpty || e.verbose =>
        executeSQL(e)
      case ExplainPlan(_: (Show | ShowGrants), _, _, _, span) =>
        unsupportedNode("EXPLAIN of SHOW", span)
      // `explain` of Wvlet takes only a query
      case e: ExplainPlan if e.child.isInstanceOf[DDL] || isExecute(render(e.child)) =>
        executeSQL(e)
      case _ =>
        ownStatement(s)

  private def ownStatement(s: TopLevelStatement)(using sc: SyntaxContext): Doc =
    code(s) {
      s match
        case e: ExecuteExpr =>
          group(wl("execute", expr(e.expr)))
        case i: Import =>
          val importRef = expr(i.importRef)
          val alias     = i.alias.map(a => wl("as", expr(a)))
          group(wl("import", importRef, alias))
        case v: ValDef =>
          val name             = fieldName(v.name.name)
          val nameAndType: Doc =
            v.dataType match
              case s: DataType.SchemaType =>
                val columns = s
                  .columnTypes
                  .map { c =>
                    if c.dataType.isUnknownType then
                      fieldName(c.name.name)
                    else
                      columnType(c.name.name, c.dataType)
                  }
                name + paren(cl(columns))
              case t if t.isUnknownType && v.expr.isInstanceOf[StringLiteral] =>
                // The formatted text reads as a val of this type
                name + ": string"
              case t
                  if t.typeParams.isEmpty && NameExpr.isPlainName(
                    t.typeName.name.stripPrefix("$")
                  ) =>
                name + ": " + t.typeName.toString
              case t if t.isUnknownType || !NameExpr.isPlainName(t.typeName.name) =>
                // The type of a value such as (1, 1) has no name to print
                name
              case t if t.typeParams.isEmpty =>
                name + ": " + t.typeName.toString
              case t if t == v.expr.dataType =>
                // The type of the value, which only a quoted name can write
                name
              case t =>
                name + ": " + quoted(t.toString)
          group(wl("val", nameAndType, "=", expr(v.expr)))
        case m: ModelDef =>
          val modelName =
            fieldName(m.name.fullName) + {
              if m.params.isEmpty then
                None
              else
                Some(paren(cl(m.params.map(x => expr(x)))))
            }
          // The type annotation attaches to the name (`model m: t = ...`). TypeName is not a
          // Doc-convertible value, so its name string must be passed explicitly
          val nameAndType = m
            .givenRelationType
            .map(t => modelName + ": " + fieldName(t.typeName.name))
            .getOrElse(modelName)
          val config =
            if m.config.isEmpty then
              empty
            else
              // One line, comma-separated: the enclosing group may flatten line breaks
              wl(
                "with",
                "{",
                cl(m.config.map(item => wl(text(item.key.unquotedValue) + ":", expr(item.value)))),
                "}"
              )
          val connector = m.connector.map(c => wl("in", expr(c))).getOrElse(empty)
          val parents   =
            if m.parents.isEmpty then
              empty
            else
              wl("extends", cl(m.parents.map(p => expr(p))))
          group(wl("model", nameAndType, parents, connector, config, "= {")) +
            nest(linebreak + relation(m.child)) + linebreak + "}" + linebreak
        case t: TypeDef =>
          val typeParams =
            if t.params.isEmpty then
              empty
            else
              bracket(cl(t.params.map(DataType.declarationOf)))
          val defContexts = contexts(t.defContexts)
          val parent      =
            if t.parents.isEmpty then
              None
            else
              Some(wl("extends", cl(t.parents.map(p => expr(p)))))

          val sep =
            if t.elems.isEmpty && !t.isTableDef then
              empty
            else
              "= "
          val keyword =
            if t.isTableDef then
              "table"
            else if t.isTrait then
              "trait"
            else
              "type"
          t.likeSource match
            case Some(source) =>
              // `table <name> like <source>` carries no body of its own
              group(wl(keyword, fieldName(t.name.name), defContexts, "like", expr(source)))
            case None =>
              val head = group(
                wl(keyword, fieldName(t.name.name) + typeParams, defContexts, parent, sep)
              )
              if t.elems.isEmpty && !t.isTableDef then
                head
              else
                head + indentedBrace(concat(t.elems.map(e => group(expr(e))), linebreak))
        case e: ExtendDef =>
          group(
            wl(
              "extend",
              expr(e.name),
              "as",
              expr(e.traitName) + bracket(text(declarationOf(e.typeArg))),
              "= "
            )
          ) + indentedBrace(concat(e.defs.map(d => group(expr(d))), linebreak))
        case p: PartialQueryDef =>
          val params =
            if p.params.isEmpty then
              empty
            else
              paren(cl(p.params.map(x => expr(x))))
          group(wl("def", functionName(p.name.name) + params, contexts(p.defContexts), "=")) +
            nest(linebreak + partial(relation(p.body)))
        case f: FlowDef =>
          val dependency =
            f.dependency match
              case Some(DependsOnFlow(flowName, _)) =>
                wl("depends", "on", expr(flowName))
              case Some(FlowStatePredicate(flowName, stateName, _)) =>
                wl("if", expr(flowName) + "." + stateName)
              case None =>
                empty
          val params =
            if f.params.isEmpty then
              empty
            else
              paren(cl(f.params.map(x => expr(x))))
          val config =
            if f.config.isEmpty then
              empty
            else
              wl("with", "{") + nest(linebreak + configItems(f.config)) + linebreak + "}"
          group(wl("flow", fieldName(f.name.name), dependency, params, config, "= {")) +
            nest(linebreak + lines(f.stages.map(s => relation(s)))) + linebreak + "}"
        case t: ShowQuery =>
          group(wl("show", "query", expr(t.name)))
        case u: UseSchema if u.explicit =>
          group(wl("use", "schema", expr(u.schema)))
        case u: UseSchema =>
          group(wl("use", expr(u.schema)))
        case u: UseDatabase =>
          group(wl("use", "database", expr(u.name)))
        case u: UseDevice =>
          group(wl("use", "device", expr(u.device)))
        case u: UseConnector =>
          group(wl("use", "connector", expr(u.connector)))
        case e: ExplainPlan =>
          group(
            wl(
              "explain",
              if e.analyze then
                Some("analyze")
              else
                None
              ,
              e.child match
                case d: Delete =>
                  relation(d)(using InStatement)
                case child =>
                  render(child)
            )
          )
        case p: PrivilegeCommand =>
          val (verb, prep) =
            p match
              case _: GrantPrivileges =>
                ("grant", "to")
              case _: RevokePrivileges =>
                ("revoke", "from")
          group(
            wl(
              verb,
              cl(p.privileges.map(_.toString)*),
              "on",
              p.objectKind,
              expr(p.objectName),
              prep,
              grantee(p.grantee)
            )
          )
        case f: TopLevelFunctionDef =>
          expr(f.functionDef)
        case other =>
          unsupportedNode(other.nodeName, other.span)
    }

  // user alice, or user 'alice@example.com' for a name that isn't an identifier
  private def grantee(g: Grantee): Doc =
    val name   = g.granteeName
    val quoted =
      if name.matches("[A-Za-z_][A-Za-z0-9_]*") && !WvletToken.keywords.exists(_.str == name) then
        name
      else
        s"'${name.replace("'", "''")}'"
    wl(g.kind, quoted)

  /**
    * Print an expression appearing as an operand of a larger expression. Wvlet's `case` and `if`
    * expressions have no closing keyword (no `end`), so their last then/else expression parses
    * greedily: printed bare inside another expression (e.g. `case ... else null > x`), the operator
    * and everything after it would be re-parsed as part of the last branch. Wrap them in
    * parentheses to preserve the expression boundary
    */
  private def operand(e: Expression)(using sc: SyntaxContext): Doc =
    e match
      // Has parentheses of its own
      case r: RLikeExpression if config.sqlDBType.supportRLike =>
        expr(r)
      // `not regexp_matches(...)` would negate the comparison it is an operand of
      case _: CaseExpr | _: IfExpr | _: NotRLike | _: NotBetween | _: ShouldExpr | _: LambdaExpr =>
        paren(expr(e))
      // The escape character would go on with the next operator
      case l: LikeExpression if l.escape.isDefined =>
        paren(expr(l))
      // The inlined body of a def
      case t: TypedExpression if SqlPrecedence.of(t) < SqlPrecedence.Atom =>
        paren(expr(t))
      case _ =>
        expr(e)

  /**
    * An operand of `and`, `or`, or `not`. A rewrite puts an `or` below an `and` without parentheses
    */
  private def condition(e: Expression, precedence: Int)(using sc: SyntaxContext): Doc =
    e match
      case c: LogicalConditionalExpression if SqlPrecedence.of(c) < precedence =>
        paren(expr(c))
      case _ =>
        operand(e)

  /** An item of `in (...)`, which takes no condition */
  private def listItem(e: Expression)(using sc: SyntaxContext): Doc =
    if SqlPrecedence.of(e) < SqlPrecedence.Additive then
      paren(expr(e))
    else
      operand(e)

  private def signed(sign: String, e: Expression)(using sc: SyntaxContext): Doc =
    val d = tightOperand(e)
    if startsWithComment(d) then
      // `---` starts a doc comment
      text(sign) + ws + d
    else
      text(sign) + d

  @scala.annotation.tailrec
  private def startsWithComment(d: Doc): Boolean =
    d match
      case CodeFormatter.Text(s) =>
        s.startsWith("--")
      case _: Comment =>
        true
      case CodeFormatter.HList(a, b) =>
        startsWithComment(
          if a.length == 0 then
            b
          else
            a
        )
      case CodeFormatter.VList(a, _) =>
        startsWithComment(a)
      case CodeFormatter.Group(a) =>
        startsWithComment(a)
      case CodeFormatter.Nest(a) =>
        startsWithComment(a)
      case _ =>
        false

  /**
    * The operand of a sign or of a postfix form (`x::t`, `x.f`, `x[i]`), which bind tighter than
    * every operator. SQL brackets many of them otherwise (`cast(a + b as t)`), so that the operand
    * has no parentheses of its own. A sign in parentheses also keeps `--` from starting a comment
    */
  private def tightOperand(e: Expression)(using sc: SyntaxContext): Doc =
    if SqlPrecedence.of(e) < SqlPrecedence.Atom then
      paren(expr(e))
    else
      operand(e)

  /** Whether a relation is only steps, as in `debug { ... }` and in a partial query */
  @scala.annotation.tailrec
  private def hasNoSource(r: LogicalPlan): Boolean =
    r match
      case _: EmptyRelation =>
        true
      case _: BracedRelation | _: AliasedRelation =>
        false
      case u: UnaryRelation =>
        hasNoSource(u.child)
      case j: Join =>
        hasNoSource(j.left)
      case s: SetOperation =>
        hasNoSource(s.children.head)
      case _ =>
        false

  // Whether the relations being printed are steps to apply to another one
  private var isPartial = false

  private def partial(d: => Doc): Doc =
    val saved = isPartial
    isPartial = true
    try d
    finally isPartial = saved

  /** `select x where c` reads one row, which a flow needs before `where` */
  private def readsOneRow(r: LogicalPlan): Boolean =
    r match
      case Filter(_: EmptyRelation, _, _) | GroupBy(_: EmptyRelation, _, _, _, _, _) |
          Dedup(_: EmptyRelation, _) =>
        !isPartial
      case _ =>
        false

  @scala.annotation.tailrec
  private def startsWithDefs(r: Relation): Boolean =
    r match
      case q: Query =>
        startsWithDefs(q.child)
      case _ =>
        r.isInstanceOf[WithQuery]

  /** Whether `with` would come first when the relation is printed as steps */
  @scala.annotation.tailrec
  private def hasOwnDefs(r: LogicalPlan): Boolean =
    r match
      case _: WithQuery =>
        true
      case _: BracedRelation | _: AliasedRelation =>
        false
      case u: UnaryRelation =>
        hasOwnDefs(u.child)
      case _ =>
        false

  /** Whether a relation starts with a query in braces that steps follow, which needs a `from` */
  @scala.annotation.tailrec
  private def hasStepsOnBraces(r: LogicalPlan): Boolean =
    r match
      case _: BracedRelation | _: AliasedRelation =>
        false
      case u: UnaryRelation =>
        u.child.isInstanceOf[BracedRelation] || hasStepsOnBraces(u.child)
      case s: SetOperation =>
        s.children.head.isInstanceOf[BracedRelation] || hasStepsOnBraces(s.children.head)
      case _ =>
        false

  private def isCrossJoin(j: Join): Boolean =
    j.joinType == JoinType.CrossJoin || j.joinType == JoinType.ImplicitJoin

  /** Comma joins as cross joins, since a stage can't have steps after a comma */
  private def crossJoins(r: Relation): Relation = r
    .transform {
      case j: Join if j.joinType == JoinType.ImplicitJoin =>
        val cross = j.copy(joinType = JoinType.CrossJoin)
        cross.copyMetadataFrom(j)
        cross
    }
    .asInstanceOf[Relation]

  /**
    * Whether joining the inputs of `r` one by one to the left side of a cross join gives the same
    * rows as joining `r`
    */
  private def joinsOneByOne(r: Relation): Boolean =
    r match
      case q: Query =>
        joinsOneByOne(q.child)
      case j: Join =>
        val keepsRows =
          j.joinType != JoinType.RightOuterJoin && j.joinType != JoinType.FullOuterJoin
        // The columns of `on k` could be ambiguous with the left side
        val keepsKeys =
          j.cond match
            case JoinOn(_: Identifier, _) =>
              false
            case NoJoinCriteria | _: JoinOn | _: JoinOnEq =>
              true
            case _ =>
              false
        keepsRows && keepsKeys && joinsOneByOne(j.left)
      case _ =>
        !isPipeline(r)

  /** `a cross join (b join c on x)` as it's printed: `(a cross join b) join c on x` */
  private object JoinedOneByOne:
    def unapply(r: Relation): Option[Join] =
      r match
        case j @ Join(_, _, right: Join, NoJoinCriteria, false, _)
            if (
              isCrossJoin(j) || j.joinType == JoinType.InnerJoin
            ) &&
              (right.joinType == JoinType.ImplicitJoin || joinsOneByOne(right)) =>
          val left = j.copy(right = right.left)
          left.copyMetadataFrom(j)
          val joined = right.copy(left = left)
          joined.copyMetadataFrom(right)
          Some(joined)
        case _ =>
          None

  /**
    * Whether joins follow the sources twice, as in `a join b on x, c join d on y`. A query takes no
    * comma after the second ones
    */
  private def joinsTwice(r: Relation): Boolean =
    @scala.annotation.tailrec
    def loop(r: Relation, beforeJoin: Boolean, beforeComma: Boolean): Boolean =
      r match
        case JoinedOneByOne(joined) =>
          loop(joined, beforeJoin, beforeComma)
        case j: Join if j.joinType == JoinType.ImplicitJoin =>
          loop(j.left, beforeJoin, beforeComma = beforeJoin)
        case j: Join =>
          beforeComma || loop(j.left, beforeJoin = true, beforeComma = false)
        case _ =>
          false
    loop(r, beforeJoin = false, beforeComma = false)

  /** Whether `on` after a nested join belongs to the outer join */
  private def endsBeforeOn(r: Relation): Boolean =
    r match
      case q: Query =>
        endsBeforeOn(q.child)
      case j: Join if j.cond != NoJoinCriteria =>
        true
      case j: Join =>
        (
          j.joinType == JoinType.CrossJoin || j.joinType == JoinType.ImplicitJoin
        ) &&
        (!isNestedJoin(j.right) || endsBeforeOn(j.right))
      case _ =>
        false

  private def isNestedJoin(r: Relation): Boolean =
    r match
      case q: Query =>
        isNestedJoin(q.child)
      case _ =>
        r.isInstanceOf[Join]

  /** Whether a relation is printed as a source and the steps on it */
  private def isPipeline(r: Relation): Boolean =
    r match
      case _: AliasedRelation | _: BracedRelation | _: Lateral =>
        false
      case q: Query =>
        isPipeline(q.child)
      case _: UnaryRelation | _: SetOperation | _: Join =>
        true
      case _ =>
        false

  /** Whether a comma after the printed relation starts another source, not an item of its list */
  private def endsWithSource(r: Relation): Boolean =
    r match
      case j: Join =>
        j.cond match
          case _: JoinOnTheSameColumns | _: NaturalJoin =>
            false
          case NoJoinCriteria =>
            // Its right side is printed last
            j.joinType == JoinType.ImplicitJoin && endsWithSource(j.left) && endsWithSource(j.right)
          case _ =>
            endsWithSource(j.left)
      case _: EmptyRelation =>
        false
      case _: LeafPlan | _: AliasedRelation | _: BracedRelation | _: Unnest =>
        true
      case _ =>
        false

  /** Whether the plan is from SQL text, which means what its database does */
  private def ofSqlText: Boolean = fromSQL || ctx.compilationUnit.isSQL

  /** SQL that Wvlet has no form of. An operand is evaluated once, where its hole is */
  private def sqlTemplate(parts: (Doc | String)*): Doc =
    val body = parts.map {
      case s: String =>
        text(s)
      case d: Doc =>
        d
    }
    text("sql\"") + body.reduce(_ + _) + text("\"")

  private def hole(e: Expression)(using sc: SyntaxContext): Doc = text("$") + brace(expr(e))

  /** The name of a type in the SQL of a template, which is not translated for the database later */
  private def sqlTypeName(t: DataType): String =
    def isTrino = config.sqlDBType == DBType.Trino
    def isHive  = config.sqlDBType == DBType.Hive
    t match
      case DataType.ByteType =>
        "tinyint"
      case DataType.ShortType =>
        "smallint"
      case DataType.IntType =>
        "integer"
      case DataType.LongType =>
        "bigint"
      case DataType.FloatType | DataType.RealType if !isHive =>
        "real"
      case DataType.StringType if isHive =>
        "string"
      case DataType.StringType =>
        "varchar"
      case DataType.BinaryType if !isHive =>
        "varbinary"
      case t: DataType.TimestampType =>
        // Its own name has no time zone
        val precision = t.precision.map(p => s"(${p.sqlExpr})").getOrElse("")
        val zone      =
          if t.withTimeZone then
            " with time zone"
          else
            ""
        s"${t.typeName.name}${precision}${zone}"
      case DataType.ArrayType(e) if !isHive =>
        if isTrino then
          s"array(${sqlTypeName(e)})"
        else
          s"${sqlTypeName(e)}[]"
      case other =>
        val name = other.sqlExpr
        // Nested types are written differently in each database, and quotes would end the template
        if !name.matches("[A-Za-z_][A-Za-z0-9_]*(\\([0-9, ]*\\))?") then
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(s"TRY_CAST to ${name} can't be converted to Wvlet")
        name
    end match

  end sqlTypeName

  /** The operand of `.f` or `[i]`, which the type of a cast before it would take as its own */
  private def receiver(e: Expression)(using sc: SyntaxContext): Doc =
    e match
      case c: Cast if !c.tryCast =>
        paren(expr(e))
      case _: GenericLiteral | _: IntervalLiteral | _: JsonLiteral =>
        paren(expr(e))
      case _ =>
        tightOperand(e)

  /** Whether `e` is printed as `x = v`, which names v where a name is allowed */
  private def isAssignment(e: Expression): Boolean =
    e match
      case Eq(_: Identifier, right, _) =>
        !right.isInstanceOf[NullLiteral]
      case _ =>
        false

  /** Whether the text of `e` starts with `x = `, which Wvlet reads as a name for the rest */
  @scala.annotation.tailrec
  private def startsWithAssignment(e: Expression): Boolean =
    e match
      case _ if isAssignment(e) =>
        true
      case b: BinaryExpression =>
        startsWithAssignment(b.left)
      case l: LikeExpression =>
        startsWithAssignment(l.left)
      case b: Between =>
        startsWithAssignment(b.e)
      case u @ (_: IsNull | _: IsNotNull | _: TypedExpression | _: In | _: NotIn) =>
        startsWithAssignment(u.children.head)
      case _ =>
        false

  /** An item of a list where `x = v` would name v, which takes the rest of the item */
  private def notAssignment(e: Expression)(using sc: SyntaxContext): Doc =
    if startsWithAssignment(e) then
      paren(expr(e))
    else
      expr(e)

  /** An argument in a list where `x = v` always names v: of table functions, flows, and tools */
  private def itemArg(a: FunctionArg): FunctionArg =
    if a.name.isEmpty && a.paramName.isEmpty && startsWithAssignment(a.value) then
      a.copy(value = ParenthesizedExpression(a.value, a.value.span))
    else
      a

  /**
    * An argument of a scalar or aggregate call, where `x = v` names an argument if the function has
    * a parameter x
    */
  private def callArg(a: FunctionArg)(using sc: SyntaxContext): Doc =
    (a.name, a.value) match
      case (Some(n), v) =>
        if fromSQL && n.name.contains('`') then
          unsupportedNode(s"The name ${n.name} of an argument, which has a backquote,", a.span)
        wl(
          Option.when(a.isDistinct)(text("distinct")),
          text(NameExpr.fromString(n.name).toWvletAttributeName),
          text("=>"),
          expr(a.withoutName.copy(isDistinct = false))
        )
      case (None, Eq(_, n: NullLiteral, _)) if a.paramName.nonEmpty =>
        // `x is null` would pass the result of the comparison to the parameter x
        expr(a.copy(name = a.paramName, value = n, paramName = None))
      case (None, v) if a.paramName.isEmpty && isAssignment(v) =>
        expr(a.copy(value = ParenthesizedExpression(a.value, a.value.span)))
      case _ =>
        expr(a)

  /** The SQL parser's trim([side] [chars] from string), as the functions Wvlet can call */
  private def sqlTrim(f: FunctionApply): FunctionApply =
    val isTrim =
      f.base match
        case i: Identifier =>
          i.unquotedValue.equalsIgnoreCase("trim")
        case _ =>
          false
    f.args match
      case init :+ string if string.name.exists(_.name == "from") && isTrim =>
        val sides         = Map("LEADING" -> "ltrim", "TRAILING" -> "rtrim", "BOTH" -> "trim")
        val (name, chars) =
          init match
            case FunctionArg(_, i: UnquotedIdentifier, _, _, _, _) :: rest
                if sides.contains(i.leafName.toUpperCase) =>
              (sides(i.leafName.toUpperCase), rest)
            case _ =>
              ("trim", init)
        f.copy(base = UnquotedIdentifier(name, f.base.span), args = string.withoutName :: chars)
      case _ =>
        f

  /**
    * SQL's `x is [not] true`, which is never NULL. Wvlet has no such test, and its `is` is `=`,
    * which is NULL for a NULL x
    */
  private def truthTest(e: BinaryExpression, whenNull: Boolean)(using sc: SyntaxContext): Doc =
    // Parentheses keep x = true from naming an argument
    val left =
      e.left match
        case i: Identifier =>
          expr(i)
        case other =>
          paren(expr(other))
    val op =
      if whenNull then
        "!="
      else
        "="
    text("coalesce") + paren(cl(paren(wl(left, op, expr(e.right))), text(whenNull.toString)))

  private def expr(e: Expression)(using sc: SyntaxContext): Doc =
    code(e) {
      e match
        case g: UnresolvedGroupingKey =>
          val key = notAssignment(g.child)
          // The list of grouping keys ends at a keyword, such as `case`, `not`, or `null`
          val firstWord = formatter.render(0, key).takeWhile(c => c.isLetterOrDigit || c == '_')
          val item      =
            if WvletToken.keywords.exists(_.str == firstWord) then
              paren(key)
            else
              key
          if g.name.isEmpty || g.name == g.child then
            item
          else
            wl(item, "as", aliasName(g.name))
        case f: FunctionApply if f.filter.nonEmpty =>
          unsupportedNode("FILTER of an aggregate", f.span)
        case f: FunctionApply if f.columnAliases.nonEmpty =>
          unsupportedNode("A function with several column names", f.span)
        case trim: FunctionApply if sqlTrim(trim) ne trim =>
          expr(sqlTrim(trim))
        case f: FunctionApply =>
          // Special handling for MAP(...) so we can emit Wvlet-native map { key: value, ... }
          f.base match
            case id: Identifier if id.unquotedValue.equalsIgnoreCase("map") && f.window.isEmpty =>
              MapArguments.of(f.args.map(a => mapArg(a.value))) match
                case MapArguments.Entries(entries) =>
                  mapOf(entries)
                case MapArguments.Lists(keys, values) =>
                  mapCall(expr(keys), expr(values))
                case MapArguments.Undecided(first, second) =>
                  mapCall(expr(first), expr(second))
                case _: MapArguments.Unpaired =>
                  expr(f.base) + paren(cl(f.args.map(x => expr(x))))
            case _ =>
              val base =
                f.base match
                  case d: DoubleQuoteString =>
                    // Some SQL engines like Trino, DuckDB allow using double-quoted identifiers for function names, but
                    // Wvlet doesn't support double-quoted identifiers, so convert it to a backquoted identifier
                    expr(BackQuotedIdentifier(d.unquotedValue, d.dataType, d.span))
                  case i: UnquotedIdentifier
                      if Set("cast", "try_cast").contains(i.unquotedValue.toLowerCase) =>
                    // Wvlet reads cast(...) as a cast in any case, and `cast`(...) as a function
                    expr(BackQuotedIdentifier(i.unquotedValue, i.dataType, i.span))
                  case other =>
                    expr(other)
              val args = paren(cl(f.args.map(x => callArg(x))))
              val w    = f.window.map(x => expr(x))
              val stem = base + args
              wl(stem, w)
        case w: WindowApply if w.nullTreatment.nonEmpty =>
          unsupportedNode("IGNORE NULLS or RESPECT NULLS", w.span)
        case w: WindowApply =>
          val base   = expr(w.base)
          val window = expr(w.window)
          wl(base, window)
        case f: FunctionArg if f.orderBy.nonEmpty =>
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              "An aggregate's ORDER BY or WITHIN GROUP can't be converted to Wvlet",
              ctx.sourceLocationAt(f.span)
            )
        case l: ListAggOverflowTruncate =>
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              "LISTAGG ... ON OVERFLOW TRUNCATE can't be converted to Wvlet",
              ctx.sourceLocationAt(l.span)
            )
        case j: JsonPathFunction =>
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"${j
                  .functionName
                  .toUpperCase} with non-default SQL/JSON clauses can't be converted to Wvlet",
              ctx.sourceLocationAt(j.span)
            )
        case f: FunctionArg =>
          wl(
            Option.when(f.isDistinct)(text("distinct")),
            f.name.map(n => fieldName(n.name) + ws + text("=")),
            f.value match
              case v if f.name.isEmpty && f.paramName.isEmpty && isAssignment(v) =>
                paren(expr(v))
              // `x = a = b` is hard to read
              case c: BinaryExpression
                  if f.name.nonEmpty && !c.isInstanceOf[ArithmeticBinaryExpr] =>
                paren(expr(c))
              case v =>
                expr(v)
          )
        case w: Window =>
          val s = List.newBuilder[Doc]
          if w.partitionBy.nonEmpty then
            s += wl("partition by", cl(w.partitionBy.map(x => expr(x))))
          if w.orderBy.nonEmpty then
            s += wl("order by", cl(w.orderBy.map(x => expr(x))))
          w.frame
            .foreach { f =>
              if f.frameType == FrameType.RangeFrame then
                throw StatusCode
                  .NOT_IMPLEMENTED
                  .newException(
                    "RANGE window frames have no Wvlet syntax yet",
                    ctx.sourceLocationAt(f.span)
                  )
              s += text(f.frameType.expr) + "[" + f.start.wvExpr + "," + f.end.wvExpr + "]"
            }
          wl("over", paren(wl(s.result())))
        case other =>
          operatorExpr(other)
    }

  /** Operators, literals, and names, apart from `expr` for the size of its stack frame */
  private def operatorExpr(e: Expression)(using sc: SyntaxContext): Doc =
    e match
      case Eq(left, n: NullLiteral, _) =>
        wl(operand(left), "is", expr(n))
      case NotEq(left, n: NullLiteral, _) =>
        wl(operand(left), "is not", expr(n))
      case IsNull(child, _) =>
        wl(operand(child), "is null")
      case IsNotNull(child, _) =>
        wl(operand(child), "is not null")
      case d @ DistinctFrom(_, _: BooleanLiteral, _) =>
        truthTest(d, whenNull = true)
      case d @ NotDistinctFrom(_, _: BooleanLiteral, _) =>
        truthTest(d, whenNull = false)
      case DistinctFrom(left, right, _) =>
        sqlTemplate(hole(left), " is distinct from ", hole(right))
      case NotDistinctFrom(left, right, _) =>
        sqlTemplate(hole(left), " is not distinct from ", hole(right))
      case a: ArithmeticUnaryExpr =>
        a.sign match
          case Sign.NoSign =>
            expr(a.child)
          case Sign.Positive =>
            signed("+", a.child)
          case Sign.Negative =>
            signed("-", a.child)
      case l: LikeExpression =>
        // Handle LIKE and NOT LIKE with optional ESCAPE clause
        val escapeClause = l.escape.map(e => ws + text("escape") + ws + expr(e)).getOrElse(empty)
        val left         =
          l.left match
            case _: LikeExpression =>
              paren(expr(l.left))
            case e =>
              operand(e)
        left + ws + text(l.operatorName) + ws + operand(l.right) + escapeClause
      case r: RLikeExpression if config.sqlDBType.supportRLike =>
        sqlTemplate("(", hole(r.left), s" ${r.operatorName} ", hole(r.right), ")")
      case r: RLikeExpression =>
        // Wvlet doesn't have native RLIKE, translate to regexp_matches
        r match
          case _: RLike =>
            text("regexp_matches") + paren(cl(expr(r.left), expr(r.right)))
          case _: NotRLike =>
            text("not") + ws + text("regexp_matches") + paren(cl(expr(r.left), expr(r.right)))
      case c: LogicalConditionalExpression =>
        val p = SqlPrecedence.of(c)
        condition(c.left, p) + wsOrNL + text(c.operatorName) + ws + condition(c.right, p)
      case ArithmeticBinaryExpr(BinaryExprType.DivideInt | BinaryExprType.DivideWhole, l, r, _)
          if WvletGenerator.isInteger(l) && WvletGenerator.isInteger(r) =>
        receiver(l) + text(".div") + paren(expr(r))
      case a @ ArithmeticBinaryExpr(BinaryExprType.DivideWhole, _, _, _) =>
        val (l, r) = a.wholeOperands
        sqlTemplate("(", hole(l), " // ", hole(r), ")")
      case ArithmeticBinaryExpr(BinaryExprType.DivideInt, l, r, _) =>
        sqlTemplate("(", hole(l), " // ", hole(r), ")")
      case a @ ArithmeticBinaryExpr(_, l, r, _) if ofSqlText && WvletGenerator.isTextAddition(a) =>
        // The + of Wvlet would join the text
        sqlTemplate("(", hole(l), " + ", hole(r), ")")
      case ArithmeticBinaryExpr(BinaryExprType.Divide, l, r, _)
          if ofSqlText && config.sqlDBType == DBType.Trino &&
            !WvletGenerator.isFraction(l) && !WvletGenerator.isFraction(r) =>
        // Trino drops the fraction if both are integers, and the / of Wvlet doesn't
        sqlTemplate("(", hole(l), " / ", hole(r), ")")
      case b: BinaryExpression =>
        val right =
          if SqlPrecedence.of(b) == SqlPrecedence.Comparison &&
            b.right.isInstanceOf[ConditionalExpression]
          then
            // Wvlet reads `a = b in (1)` from left to right, and SQL as `a = (b in (1))`
            paren(expr(b.right))
          else
            operand(b.right)
        wl(operand(b.left), b.operatorName, right)
      case s: StringPart =>
        text(s.stringValue)
      case i: IntervalLiteral =>
        val d = DurationText
          .of(i)
          .getOrElse(
            throw StatusCode
              .NOT_IMPLEMENTED
              .newException(s"${i.sqlExpr} can't be converted to Wvlet")
          )
        text(s"'${d}':duration")
      case d: DurationLiteral =>
        text(d.stringValue)
      case g: GenericLiteral =>
        text(s"${g.value.stringValue}:") + typeAfterColon(g.literalType)
      case c: ConfigItem =>
        wl(expr(c.key) + ":", expr(c.value))
      case b: BinaryLiteral =>
        text(s"from_hex('${b.hex}')")
      case d: DecimalLiteral if d.stringValue.headOption.exists(_.isLetter) =>
        // DECIMAL '1.5'
        d.dataType match
          case t: DataType.DecimalType if d.value.matches("-?\\d+(\\.\\d+)?") =>
            text(s"'${d.value}':") + typeAfterColon(t)
          case _ =>
            unsupportedNode(d.stringValue, d.span)
      case j: JsonLiteral =>
        expr(GenericLiteral(DataType.JsonType, SingleQuoteString(j.value, j.span), j.span))
      case l: Literal =>
        text(l.stringValue)
      case bq: BackquoteInterpolatedIdentifier =>
        val p    = expr(bq.prefix)
        val body = bq
          .parts
          .map {
            case s: StringPart =>
              text(s.value.replace("`", "\\`").replace("${", "\\${"))
            case e =>
              text("${") + expr(e) + text("}")
          }
        p + text("`") + concat(body) + text("`")
      case w: Wildcard =>
        text(w.toWvletAttributeName)
      case i: Identifier =>
        ownName(i)
      case s: SortItem =>
        val nulls = s
          .nullOrdering
          .orElse(
            // Wvlet sorts NULLs last
            Option.when(
              ofSqlText && config.sqlDBType.sortsNullsHigh &&
                s.ordering.contains(SortOrdering.Descending)
            )(NullOrdering.NullIsFirst)
          )
        wl(operand(s.sortKey), s.ordering.map(x => text(x.expr)), nulls.map(x => text(x.expr)))
      case a: Alias =>
        wl(expr(a.expr), "as", expr(a.nameExpr))
      case s: SingleColumn =>
        val item      = notAssignment(s.expr)
        val firstWord = formatter.render(0, item).takeWhile(c => c.isLetterOrDigit || c == '_')
        val left      =
          if firstWord == WvletToken.THIS.str then
            // The list of columns would end before `this`
            paren(item)
          else
            item
        val leftStr = formatter.render(0, left)
        // Its text may start with a comment
        val isOwnName = s.expr.isInstanceOf[Identifier] && (s.expr eq s.nameExpr)
        if s.nameExpr.isEmpty || isOwnName then
          left
        else if s.expr.isInstanceOf[StringLiteral] ||
          leftStr != s.nameExpr.toWvletAttributeName
        then
          group(left + wsOrNL + "as" + ws + aliasName(s.nameExpr))
        else
          left
      case a: Attribute =>
        text(a.fullName)
      case t: TypedExpression =>
        expr(t.child)
      case p: ParenthesizedExpression =>
        paren(expr(p.child))
      case i: InterpolatedString =>
        // TODO: Switch sql"..." (single quote) or sql""" ... """ (triple quote)
        def doc(e: Expression): Doc =
          e match
            case s: StringPart =>
              text(
                if i.isTripleQuote then
                  s.value.replace("${", "\\${")
                else if i.prefix.leafName == FlowShell.Prefix then
                  s.value.replace("${", "\\${").replace("\"", "\\\"")
                else
                  escapedPart(s.value)
              )
            case other =>
              text("$") + brace(expr(e))

        def loop(lst: List[Expression]): Doc =
          lst match
            case Nil =>
              empty
            case head :: Nil =>
              doc(head)
            case head :: tail =>
              doc(head) + loop(tail)

        // Not in backquotes, as in json"...", though a column of this name needs them
        val prefix =
          if i.prefix.isEmpty then
            empty
          else
            text(i.prefix.leafName)

        val quote =
          if i.isTripleQuote then
            text("\"\"\"")
          else
            text("\"")
        prefix + quote + loop(i.parts) + quote
      case s: SubQueryExpression =>
        val wv =
          if startsWithDefs(s.query) then
            // `{ with` would start a struct
            text("from") + ws + codeBlock(relation(s.query)(using InStatement))
          else
            relationWithFrom(s.query)(using InStatement)
        codeBlock(wv)
      case other =>
        compoundExpr(other)

  /**
    * Conditions, lists, casts, and what is left, apart from `expr` for the size of its stack frame
    */
  private def compoundExpr(e: Expression)(using sc: SyntaxContext): Doc =
    e match
      case i: IfExpr =>
        wl("if", expr(i.cond), "then", block(expr(i.onTrue)), "else", block(expr(i.onFalse)))
      case n @ Not(_: Not, _) =>
        wl("not", paren(expr(n.child)))
      case n: Not =>
        wl("not", condition(n.child, SqlPrecedence.Not))
      case l: ListExpr =>
        cl(l.exprs.map(x => expr(x)))
      case d @ DotRef(qual: Expression, name: NameExpr, _, _) =>
        receiver(qual) + text(".") + memberName(name)
      case in: In =>
        val left  = operand(in.a)
        val right = cl(in.list.map(listItem))
        wl(left, "in", paren(right))
      case notIn: NotIn =>
        val left  = operand(notIn.a)
        val right = cl(notIn.list.map(listItem))
        wl(left, "not in", paren(right))
      case tupleIn: TupleIn =>
        val left  = expr(tupleIn.tuple)
        val right = cl(tupleIn.list.map(listItem))
        wl(left, "in", paren(right))
      case tupleNotIn: TupleNotIn =>
        val left  = expr(tupleNotIn.tuple)
        val right = cl(tupleNotIn.list.map(listItem))
        wl(left, "not in", paren(right))
      case tupleInRel: TupleInRelation =>
        val left  = expr(tupleInRel.tuple)
        val right = codeBlock(relation(tupleInRel.in)(using InStatement))
        wl(left, "in", right)
      case tupleNotInRel: TupleNotInRelation =>
        val left  = expr(tupleNotInRel.tuple)
        val right = codeBlock(relation(tupleNotInRel.in)(using InStatement))
        wl(left, "not in", right)
      case e: Exists =>
        wl("exists", expr(e.child))
      case a: ArrayConstructor =>
        bracket(cl(a.values.map(x => expr(x))))
      case r: RowBag =>
        text("{") + cl(r.rows.map(x => expr(x))) + text("}")
      case r: RowConstructor =>
        paren(cl(r.values.map(x => expr(x))))
      case a: ArrayAccess
          if ofSqlText && config.sqlDBType.countsArraysFromZero && !a
            .index
            .isInstanceOf[StringLiteral] =>
        // Wvlet counts from 1, and only the database knows an array from a map
        sqlTemplate(hole(a.arrayExpr), "[", hole(a.index), "]")
      case a: ArrayAccess =>
        receiver(a.arrayExpr) + text("[") + expr(a.index) + text("]")
      case c: CaseExpr =>
        wl(
          // A case has no end, so one inside would take the branches after it
          wl("case", c.target.map(operand)),
          c.whenClauses
            .map { w =>
              nest(newline + wl("when", operand(w.condition), "then", operand(w.result)))
            },
          c.elseClause
            .map { e =>
              nest(newline + wl("else", operand(e)))
            }
        )
      case l: LambdaExpr if l.args.isEmpty =>
        unsupportedNode("A lambda without parameters", l.span)
      case l: LambdaExpr =>
        val args = paren(cl(l.args.map(expr(_))))
        wl(args, "->", expr(l.body))
      case s: StructValue =>
        val fields = s
          .fields
          .map { f =>
            val name =
              if WvletToken.keywords.exists(_.str == f.name) then
                // `{count` starts a query
                text(quoted(f.name))
              else
                keyName(f.name)
            wl(name + ":", expr(f.value))
          }
        brace(cl(fields))
      case m: MapValue =>
        mapOf(m.entries.map(e => e.key -> e.value))
      case b: Between =>
        wl(operand(b.e), "between", operand(b.a), "and", operand(b.b))
      case b: NotBetween =>
        // Wvlet has no `not between`
        wl("not", paren(wl(operand(b.e), "between", operand(b.a), "and", operand(b.b))))
      // Wvlet has no type with both
      case Cast(child, t: DataType.TimestampType, false, _)
          if t.withTimeZone && t.precision.nonEmpty =>
        sqlTemplate("cast(", hole(child), s" as ${sqlTypeName(t)})")
      case c: Cast if c.tryCast && !ofSqlText =>
        text("try_cast") + paren(wl(expr(c.child), "as", typeAfterColon(c.castType)))
      case c: Cast if c.tryCast =>
        sqlTemplate("try_cast(", hole(c.child), s" as ${sqlTypeName(c.castType)})")
      case Cast(s: StringLiteral, DataType.DurationType, false, _) =>
        // INTERVAL '1 month 2 days'
        expr(GenericLiteral(DataType.DurationType, s, s.span))
      case c: Cast =>
        // `::` cast keeps type parameters (e.g. decimal[7,2]), which `.to_xxx` cannot express
        val value =
          c.child match
            // `*::` would read as one operator
            case _: Wildcard | DotRef(_, _: Wildcard, _, _) =>
              paren(expr(c.child))
            // Nothing may follow the window of a function
            case f: FunctionApply if f.window.nonEmpty =>
              paren(expr(f))
            case w: WindowApply =>
              paren(expr(w))
            case child =>
              tightOperand(child)
        value + text("::") + typeAfterColon(c.castType)
      case a: AtTimeZone =>
        receiver(a.expr) + text(".atTimeZone") + paren(expr(a.timezone))
      case c: Collate =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"Wvlet has no syntax for COLLATE ${c.collation}")
      case n: NativeExpression =>
        text(n.name)
      case u: UserFunctionCall =>
        text(u.name) + paren(cl(u.args.map(expr)))
      case p: PivotKey =>
        wl(
          expr(p.name),
          if p.values.isEmpty then
            None
          else
            Some(wl("in", paren(cl(p.values.map(expr)))))
        )
      case s: ShouldExpr =>
        val left  = expr(s.left)
        val right = expr(s.right)
        val op    = s.testType.expr
        wl(left, op, right)
      case s: SaveOption =>
        val key =
          s.key match
            case k: UnquotedIdentifier =>
              // A name such as $compression has no quoted form in the options of save
              code(k)(text(k.unquotedValue))
            case k =>
              expr(k)
        wl(key + ":", expr(s.value))
      case d: DefArg =>
        wl(
          fieldName(d.name.name) + ":" + typeAfterColon(d.givenDataType),
          d.defaultValue.map(x => wl("=", expr(x)))
        )
      case f: FieldDef =>
        group(
          wl(
            fieldName(f.name.name) + ":",
            expr(f.fieldType) +
              Option.when(f.params.nonEmpty)(
                bracket(cl(f.params.map(p => text(declarationOf(p)))))
              ),
            Option.when(f.primaryKey)(text("primary key")),
            Option.when(f.unique)(text("unique")),
            Option.when(f.notNull)(text("not null")),
            f.body.map(b => wl("=", expr(b)))
          )
        )
      case f: FunctionDef =>
        functionDef(f)
      case _: This =>
        text("this")
      case e: Extract =>
        // Convert EXTRACT(field FROM expr) to expr.extract(field)
        // The names that extract of the standard library takes for every engine
        val field =
          e.interval match
            case IntervalField.DayOfWeek =>
              "isodow"
            case IntervalField.DayOfYear =>
              "doy"
            case f =>
              f.name
        receiver(e.expr) + text(".extract") + paren(text(s"'${field}'"))
      case r: Rollup =>
        // Print as a function-style grouping key; SQL generators emit it back as ROLLUP(...)
        text("rollup") + paren(cl(r.groupingKeys.map(x => expr(x))))
      case c: Cube =>
        text("cube") + paren(cl(c.groupingKeys.map(x => expr(x))))
      case other =>
        unsupportedNode(other.nodeName, other.span)

  private def nameExpr(e: NameExpr)(using sc: SyntaxContext): Doc =
    e match
      case DotRef(qual, name, _, _) =>
        expr(qual) + text(".") + memberName(name)
      case b: BackquoteInterpolatedIdentifier =>
        expr(b)
      case other =>
        ownName(other)

  /**
    * A name where Wvlet reads one only as a word or in backquotes. The other quotes of a name with
    * a backquote, as in `t."a`b"`, would make it a text or a file here
    */
  private def ownName(e: NameExpr): Doc =
    val name =
      e match
        case b: BackQuotedIdentifier =>
          quoted(b.unquotedValue)
        case _ =>
          e.toWvletAttributeName
    if fromSQL && e.leafName.contains('`') then
      unsupportedNode(s"The name ${e.leafName}, which has a backquote,", e.span)
    text(name)

  /** A name after `as`, where Wvlet also accepts double quotes */
  private def aliasName(e: NameExpr): Doc =
    checkQuotes(e.leafName, e.span)
    text(e.toWvletAttributeName)

  /** The name in quotes, which don't exist for every name of SQL */
  private def quoted(name: String, span: Span = Span.NoSpan): String =
    checkQuotes(name, span)
    NameExpr.quotedInWvlet(name)

  // Wvlet reads a name in backquotes or double quotes, and neither can be written inside its own
  private def checkQuotes(name: String, span: Span): Unit =
    if fromSQL && name.contains('`') && name.contains('"') then
      unsupportedNode(s"The name ${name}, which has a backquote and a double quote,", span)

  /** A name in a list of names only, where Wvlet also accepts double quotes */
  private def listedName(e: NameExpr)(using sc: SyntaxContext): Doc =
    e match
      case i: Identifier if i.unquotedValue.contains('`') && !i.unquotedValue.contains('"') =>
        code(i)(text(quoted(i.unquotedValue)))
      case other =>
        expr(other)

  /** A name after a dot, where Wvlet accepts its keywords as they are */
  private def memberName(e: NameExpr)(using sc: SyntaxContext): Doc =
    e match
      case _: UnquotedIdentifier | _: DoubleQuotedIdentifier | _: ResolvedIdentifier =>
        checkQuotes(e.leafName, e.span)
        text(e.toWvletMemberName)
      case b: BackQuotedIdentifier if b.comments.isEmpty && b.postComments.isEmpty =>
        text(quoted(b.unquotedValue))
      case b: BackQuotedIdentifier =>
        // `.--` would read as an operator
        ws + code(b)(text(quoted(b.unquotedValue)))
      case other if other.comments.nonEmpty || other.postComments.nonEmpty =>
        // `.--` would read as an operator
        ws + expr(other)
      case other =>
        expr(other)

  private def functionDef(f: FunctionDef)(using sc: SyntaxContext): Doc =
    val name = functionName(f.name.name)
    val args =
      if f.args.isEmpty then
        empty
      else
        paren(cl(f.args.map(a => expr(a))))
    val returns = f
      .retType
      .map {
        case s: DataType.SchemaType =>
          val columns = s.columnTypes.map(c => columnType(c.name.name, c.dataType))
          text(":") + ws + paren(cl(columns))
        case t =>
          text(":") + ws + text(declarationOf(t))
      }
      .getOrElse(empty)
    val body = f
      .expr
      .map {
        case n: NativeExpression =>
          val script = n.script.map(p => expr(StringLiteral.fromString(scriptPath(p), n.span)))
          wl("=", code(n)(wl("native", script)))
        case e =>
          wl("=", expr(e))
      }
    val head = wl("def", name + args, contexts(f.defContexts))
    // `-:` would read as one operator
    val gap =
      if returns.nonEmpty && f.args.isEmpty && f.defContexts.isEmpty &&
        WvletToken.functionNameSymbols.exists(_.str == f.name.name)
      then
        ws
      else
        empty
    group(wl(head + gap + returns, body))

  end functionDef

  /** The name of a definition, which may be an operator or a keyword without quotes */
  private def functionName(name: String): Doc =
    if WvletGenerator.unquotedFunctionNames.contains(name) then
      text(name)
    else
      fieldName(name)

  private def contexts(defContexts: List[DefContext])(using sc: SyntaxContext): Option[Doc] =
    Option.when(defContexts.nonEmpty)(wl("in", cl(defContexts.map(c => expr(c.contextType)))))

  /** The path of a script as its file declares it: from the folder of the file */
  private def scriptPath(path: String): String =
    val file = ctx.compilationUnit.relativeFilePath
    path.stripPrefix(file.substring(0, file.lastIndexOf('/') + 1))

  private def declarationOf(t: DataType): String =
    def check(t: DataType): Unit =
      checkQuotes(t.typeName.name, Span.NoSpan)
      t.typeParams.foreach(check)
    check(t)
    DataType.declarationOf(t)

  private def typeAfterColon(t: DataType): Doc =
    val tpe = declarationOf(t)
    if tpe.startsWith("$") then
      // `:$` would read as one operator
      ws + text(tpe)
    else
      text(tpe)

  private def columnType(name: String, tpe: DataType): Doc =
    fieldName(name) + text(s": ${declarationOf(tpe)}")

  /** The name of a table's field or a definition, in quotes unless it reads as one word */
  private def fieldName(name: String): Doc =
    checkQuotes(name, Span.NoSpan)
    keyName(name)

  /** The key of a struct, which can also be in single quotes */
  private def keyName(name: String): Doc = text(NameExpr.inWvlet(name))

  /** A relation to print in braces, without those of its own */
  private def subquery(r: Relation): Doc =
    r match
      case b: BracedRelation =>
        code(b)(subquery(b.child))
      case _ =>
        relation(r)(using InStatement)

  /** Starts with `from`, as in `from { ... }`, where a brace or `select` can't start the query */
  private def relationWithFrom(r: Relation)(using sc: SyntaxContext): Doc =
    @scala.annotation.tailrec
    def lacksFrom(r: LogicalPlan): Boolean =
      r match
        case _: BracedRelation | _: EmptyRelation =>
          true
        case _: AliasedRelation =>
          false
        case r if readsOneRow(r) =>
          false
        case u: UnaryRelation =>
          lacksFrom(u.child)
        case q: Query =>
          lacksFrom(q.body)
        case s: SetOperation =>
          lacksFrom(s.children.head)
        case j: Join =>
          // The join prints it for other sources
          hasNoSource(j.left)
        case _ =>
          false
    if lacksFrom(r) then
      text("from") + ws + relation(r)
    else
      relation(r)

  private def unnest(u: Unnest)(using sc: SyntaxContext): Doc =
    text("unnest") + paren(cl(u.columns.map(notAssignment)))

  /** The name of a table, where a keyword such as `count` is in quotes, unlike in a column */
  private def sourceName(e: NameExpr)(using sc: SyntaxContext): Doc =
    e match
      case DotRef(qual: NameExpr, name, _, _) =>
        sourceName(qual) + text(".") + memberName(name)
      case i: Identifier if WvletToken.nonReservedKeywords.exists(_.str == i.unquotedValue) =>
        text(quoted(i.unquotedValue))
      case _ =>
        nameExpr(e)

  /** Whether Wvlet reads the call as one of the files of a workspace, such as `files(docs)` */
  private def readsWorkspace(t: TableFunctionCall): Boolean =
    WvletGenerator.workspaceFunctions.contains(t.name.fullName.toLowerCase) &&
      t.args.headOption.exists(a => a.name.isEmpty && a.value.isInstanceOf[QualifiedName])

  private def tableInput(e: TableInput)(using sc: SyntaxContext): Doc =
    e match
      case t: TableRef =>
        pinned(sourceName(t.name), t.pin)
      case t: TableScan =>
        pinned(sourceName(t.name.toExpr), t.pin)
      case t: TableFunctionCall if readsWorkspace(t) =>
        // Wvlet would read the files of a workspace with this name
        unsupportedNode(s"${t.name.fullName} of a column", t.span)
      case t: TableFunctionCall =>
        sourceName(t.name) + paren(cl(t.args.map(a => callArg(itemArg(a)))))
      case r: RawSQL =>
        expr(r.sqlExpr) + r.connector.map(c => ws + text("in") + ws + fieldName(c)).getOrElse(empty)
      case other =>
        expr(e.sqlExpr)

  // `changes(t, from: 120)` wraps the table; other pins follow it
  private def pinned(table: Doc, pin: Option[TablePin])(using sc: SyntaxContext): Doc =
    pin match
      case Some(c: TablePin.Changes) =>
        text("changes") + paren(table + text(", ") + text(c.args))
      case Some(f: TablePin.Files) =>
        text(f.function) +
          paren(
            table +
              f.glob.map(g => text(", ") + expr(SingleQuoteString(g, Span.NoSpan))).getOrElse(empty)
          )
      case _ =>
        table + pinDoc(pin)

  private def workspacePath(w: NameExpr, path: Option[StringLiteral])(using
      sc: SyntaxContext
  ): Doc = path.fold(expr(w))(p => expr(w) + text("/") + expr(p))

  private def withOptions(options: List[SaveOption])(using sc: SyntaxContext): Doc =
    if options.isEmpty then
      empty
    else
      ws + "with" + nest(wsOrNL + cl(options.map(o => expr(o))))

  private def pinDoc(pin: Option[TablePin]): Doc =
    pin match
      case Some(p) =>
        ws + text(p.wvlet)
      case None =>
        empty

  /**
    * Generate code for a list of config items.
    */
  private def configItems(items: List[ConfigItem])(using sc: SyntaxContext): Doc = lines(
    // Config keys parse as plain words (keywords included), so print them unquoted
    items.map(item => group(wl(text(item.key.unquotedValue) + ":", expr(item.value))))
  )

  /**
    * Generate code for a stage trigger expression.
    *
    * Handles operator precedence by wrapping TriggerOr in parentheses when inside TriggerAnd, since
    * 'and' has higher precedence than 'or'.
    */
  private def triggerExpr(t: StageTrigger)(using sc: SyntaxContext): Doc =
    t match
      case StatePredicate(stageName, stateName, _) =>
        expr(stageName) + text(".") + text(stateName)
      case TriggerAnd(left, right, _) =>
        // Wrap TriggerOr children in parentheses to preserve precedence
        def childDoc(c: StageTrigger): Doc =
          c match
            case _: TriggerOr =>
              paren(triggerExpr(c))
            case _ =>
              triggerExpr(c)
        childDoc(left) + text(" and ") + childDoc(right)
      case TriggerOr(left, right, _) =>
        triggerExpr(left) + text(" or ") + triggerExpr(right)

  // The text between the values of a "..." string with a prefix
  private def escapedPart(s: String): String =
    val b = StringBuilder()
    for i <- s.indices do
      val c = s(i)
      // The scanner drops the backslash of \$ too, so it needs one of its own
      if c == '"' || c == '$' && (s.startsWith("\\", i - 1) || s.startsWith("{", i + 1)) then
        b += '\\'
      b += c
    b.result()

end WvletGenerator

object WvletGenerator:
  /** Whether the text of an operand shows that it isn't an integer */
  private def isFraction(e: Expression): Boolean =
    e match
      case _: DoubleLiteral | _: DecimalLiteral =>
        true
      case c: Cast =>
        c.castType match
          case DataType.DoubleType | DataType.FloatType | _: DataType.DecimalType =>
            true
          case _ =>
            false
      case p: ParenthesizedExpression =>
        isFraction(p.child)
      case ArithmeticBinaryExpr(_, l, r, _) =>
        isFraction(l) || isFraction(r)
      case _ =>
        false

  /** Whether `e` is a `+` with a text, which adds numbers in SQL and joins texts in Wvlet */
  private[compiler] def isTextAddition(e: ArithmeticBinaryExpr): Boolean =
    e.exprType == BinaryExprType.Add &&
      (e.left.dataType.isText || e.right.dataType.isText)

  /**
    * Whether `e` is an integer in Wvlet too, where `/` keeps the fraction. The type of other
    * expressions, such as a call, may differ between SQL and Wvlet
    */
  private def isInteger(e: Expression): Boolean =
    def hasIntegerType = e.dataType == DataType.IntType || e.dataType == DataType.LongType
    e match
      case p: ParenthesizedExpression =>
        isInteger(p.child)
      case a: ArithmeticUnaryExpr =>
        isInteger(a.child)
      case a: ArithmeticBinaryExpr =>
        a.exprType != BinaryExprType.Divide && isInteger(a.left) && isInteger(a.right)
      case _: LongLiteral | _: NameExpr | _: Cast =>
        hasIntegerType
      case _ =>
        false

  private val workspaceFunctions = Set("files", "read_text", "read_bytes", "blame")

  /** The operators and keywords that a definition may use as its name without quotes */
  private val unquotedFunctionNames: Set[String] =
    (
      WvletToken.keywords ++ WvletToken.functionNameSymbols
    ).map(_.str).toSet

end WvletGenerator
