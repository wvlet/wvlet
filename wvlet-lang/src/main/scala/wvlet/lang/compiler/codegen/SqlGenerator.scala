package wvlet.lang.compiler.codegen

import wvlet.lang.compiler.analyzer.AggregationFunctions
import wvlet.lang.compiler.analyzer.GroupedRows
import wvlet.lang.compiler.analyzer.SelectOverGroups
import wvlet.lang.compiler.fusion.ExprKey
import wvlet.lang.api.Span
import wvlet.lang.api.Span.NoSpan
import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.transform.ExpressionEvaluator
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.ModelSymbolInfo
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.QueryLimits
import wvlet.lang.compiler.analyzer.FunctionInliner
import wvlet.lang.compiler.SQLDialect
import wvlet.lang.compiler.SQLDialect.MapSyntax
import wvlet.lang.compiler.WvletEngineFunctionNames
import wvlet.lang.compiler.typer.TyperRules
import wvlet.lang.model.DataType
import wvlet.lang.model.RelationType
import wvlet.lang.model.expr.*
import wvlet.lang.model.expr.NameExpr.EmptyName
import wvlet.lang.model.plan.JoinType.*
import wvlet.lang.model.plan.*
import wvlet.lang.model.plan.SamplingSize.Percentage
import wvlet.lang.model.plan.SamplingSize.PercentageExpr
import wvlet.lang.model.plan.SamplingSize.Rows
import wvlet.uni.log.LogSupport
import SyntaxContext.*
import wvlet.lang.compiler.DBType.Trino
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.codegen.CodeFormatter
import wvlet.lang.compiler.codegen.CodeFormatter.*
import wvlet.lang.compiler.codegen.CodeFormatterConfig
import wvlet.lang.compiler.parser.DataTypeParser
import wvlet.lang.model.DataType.EmptyRelationType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.model.plan.SamplingMethod.reservoir

import scala.collection.immutable.ListMap

object SqlGenerator:
  /**
    * The condition of the rows that `input` selects of its table, all its filters joined by `and`,
    * for an update or a delete. `unsupported` reports an operator that isn't a filter
    */
  private[codegen] def rowCondition(input: LogicalPlan)(
      unsupported: LogicalPlan => Nothing
  ): Option[Expression] =
    @scala.annotation.tailrec
    def loop(r: LogicalPlan, found: List[Expression]): List[Expression] =
      r match
        case f: Filter =>
          loop(f.child, f.filterExpr :: found)
        case q: Query =>
          loop(q.child, found)
        case b: BracedRelation =>
          loop(b.child, found)
        case _: TableInput =>
          found
        case other =>
          unsupported(other)
    val conditions = loop(input, Nil)
    Option.when(conditions.nonEmpty)(Expression.concatWithAnd(conditions))

  /** The name without quotes that is `word` in any case */
  private def isWord(e: Expression, word: String): Boolean =
    e match
      case u: UnquotedIdentifier =>
        u.unquotedValue.equalsIgnoreCase(word)
      case _ =>
        false

  /** Databases that set a table comment with a separate `COMMENT ON TABLE t IS '...'` */
  val commentOnDBTypes: Set[DBType] = Set(
    DBType.DuckDB,
    DBType.PostgreSQL,
    DBType.Redshift,
    DBType.Oracle
  )

  /**
    * Whether a cast to the plain name of `t` keeps every value: the name of a decimal, timestamp,
    * or list says too little
    */
  private def isNamedExactly(t: DataType): Boolean =
    t match
      case DataType.BooleanType | DataType.StringType | DataType.JsonType | DataType.DateType =>
        true
      case _: DataType.NumericType | _: DataType.VarcharType =>
        true
      case _ =>
        false

  /**
    * Whether `s` stays a type name in SQL: words, and a nested type as SqlParser keeps it, such as
    * `row(id bigint, name varchar)`, which can't close a parenthesis it didn't open
    */
  private def isTypeName(s: String): Boolean =
    var depth = 0
    // int[], int[3]
    s.replaceAll("\\[[0-9]*\\]", "")
      .forall {
        case '(' =>
          depth += 1
          true
        case ')' =>
          depth -= 1
          depth >= 0
        case ',' =>
          depth > 0
        case c =>
          c.isLetterOrDigit || "_ .<>?*:".contains(c)
      } && depth == 0

  private val layoutOptions = Set(
    "partition_by",
    "partitioned_by",
    "partitioning",
    "bucketed_by",
    "bucket_count",
    "sorted_by",
    "location"
  )

  /** `COMMENT ON TABLE t IS '...'` */
  def commentOnTableSQL(dbType: DBType, tableName: String, comment: String): String =
    s"comment on table ${tableName} is ${dbType.stringLiteral(comment)}"

  /**
    * The inline `COMMENT '...'` clause of CREATE TABLE in the given database, or None if it uses
    * COMMENT ON instead
    */
  def inlineTableCommentSQL(dbType: DBType, comment: String): Option[String] =
    val literal = dbType.stringLiteral(comment)
    if commentOnDBTypes.contains(dbType) then
      None
    else
      dbType match
        case DBType.Trino | DBType.Hive | DBType.MySQL | DBType.Generic =>
          Some(s"comment ${literal}")
        case DBType.Snowflake =>
          Some(s"comment = ${literal}")
        case _ =>
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(s"Table COMMENT is not supported for ${dbType}")

  /**
    * Stdlib member methods that lower to SQL operators (`x.like(p)` -> `x like p`) when the call
    * reaches codegen un-inlined. Kept in sync with the operator-shaped defs in
    * wvlet-stdlib/module/standard
    */
  private[codegen] val operatorMethods: Set[String] = Set(
    "like",
    "in",
    "not_in",
    "between",
    "extract"
  )

  private val identifierPattern = "^[_a-zA-Z][_a-zA-Z0-9]*$".r
  private def quoteIfNecessary(s: String, quote: IdentifierQuote): String =
    if identifierPattern.matches(s) && !quote.isRequiredFor(s) then
      s
    else
      quote(s)

  /**
    * What the SELECT-block folding decision observes of a plan node. Mirrors `Kind` in
    * formal/WvletFormal/SqlFold/Model.lean, which proves the decision sound.
    */
  enum FoldOp:
    /** A filter, rendered as WHERE */
    case Filter

    /**
      * A filter directly over a bare GroupBy, rendered as HAVING
      * @param scopeSafe
      *   As for the [[Group]] below it, which must join the same block
      */
    case Having(scopeSafe: Boolean)

    /**
      * A projection (`select` and other column-level operators)
      * @param scopeSafe
      *   No WHERE conjunct of the block names a column this projection computes or renames, nor
      *   does a sort key of a flow `order by` that SQL would read from the input
      */
    case Project(scopeSafe: Boolean)

    /** `select distinct`, with the same scope condition as [[Project]] */
    case Distinct(scopeSafe: Boolean)

    /**
      * A projection whose select list has window functions
      * @param partitioned
      *   Every WHERE conjunct of the block keeps or drops whole partitions of every window
      * @param inputOrderSafe
      *   No sort key of a flow `order by` that SQL reads from the input names a column the select
      *   list computes
      */
    case Window(partitioned: Boolean, inputOrderSafe: Boolean)

    /** `select distinct` whose select list has window functions, as [[Window]] */
    case DistinctWindow(partitioned: Boolean)

    /** Duplicate elimination over whole rows */
    case Dedup

    /**
      * A GroupBy without its own select list
      * @param scopeSafe
      *   No sort key of a flow `order by` that SQL reads from the input names a column computed
      *   here
      */
    case Group(scopeSafe: Boolean)

    /**
      * An aggregation with its select list: Agg, Count, or a selection over a GroupBy. It has the
      * same scope condition as [[Group]]
      */
    case Agg(scopeSafe: Boolean)

    /**
      * ORDER BY
      * @param scopeSafe
      *   No sort key names a column the block's select list computes or renames, and sorting the
      *   rows before the windows of that select list is the same as sorting them after
      */
    case Sort(scopeSafe: Boolean)

    /** ORDER BY a key that has window functions, with the same condition as [[Sort]] */
    case SortWindow(scopeSafe: Boolean)
    case Limit
    case Offset

  end FoldOp

  /**
    * A block corresponding to a single SQL SELECT statement. The relation walk visits plan nodes
    * from the last operator down to the source, so the block holds clauses of operators applied
    * after the node being visited.
    * @param selectItems
    * @param whereFilter
    * @param groupingKeys
    * @param aggregated
    *   The select list aggregates without grouping keys (a global Agg or Count)
    * @param having
    * @param orderBy
    * @param inputOrder
    *   SQL evaluates a sort key over the input of the select list, before DISTINCT: it has window
    *   functions, or is an expression over the columns in a flow `order by`
    * @param limit
    * @param offset
    */
  case class SQLBlock(
      child: Option[Relation] = None,
      selectItems: List[Attribute] =
        Nil, // SingleColumn(EmptyName, Wildcard(NoSpan), NoSpan) :: Nil,
      isDistinct: Boolean = false,
      whereFilter: List[Filter] = Nil,
      groupingKeys: List[GroupingKey] = Nil,
      groupByDistinct: Boolean = false,
      aggregated: Boolean = false,
      having: List[Filter] = Nil,
      qualify: Option[Expression] = None,
      orderBy: List[SortItem] = Nil,
      inputOrder: Boolean = false,
      orderReadsInput: Boolean = false,
      limit: Option[Expression] = None,
      offset: Option[Expression] = None,
      partitionOptions: List[PartitionWriteOption] = Nil
  ):
    private def hasWhere: Boolean   = whereFilter.nonEmpty
    private def hasGroup: Boolean   = groupingKeys.nonEmpty || aggregated
    private def hasHaving: Boolean  = having.nonEmpty
    private def hasSelect: Boolean  = selectItems.nonEmpty
    private def hasOrderBy: Boolean = orderBy.nonEmpty
    private def hasOffset: Boolean  = offset.nonEmpty
    private def hasLimit: Boolean   = limit.nonEmpty

    /** True if the select list has window functions, which read every row of their input */
    lazy val windowed: Boolean = qualify.nonEmpty || selectItems.exists(hasWindow)

    /** Whether a QUALIFY and the select list that it filters can join this block */
    def acceptsQualify: Boolean =
      !hasWhere && !hasGroup && !hasHaving && !hasSelect && !isDistinct && qualify.isEmpty &&
        (!hasOrderBy || orderReadsInput)

    /**
      * Whether an operator applied before every clause of this block can join it. It can when no
      * clause of the block sits in an earlier SQL slot (WHERE, GROUP BY, HAVING, SELECT, DISTINCT,
      * ORDER BY, OFFSET, LIMIT), unless the two commute. Otherwise the operator opens a nested
      * subquery.
      *
      * Must stay identical to `accepts` in formal/WvletFormal/SqlFold/Model.lean;
      * SqlFoldConformanceTest replays the proven decisions against this method.
      */
    def accepts(op: FoldOp): Boolean =
      op match
        case FoldOp.Filter =>
          true
        case FoldOp.Having(scopeSafe) =>
          !hasWhere && !hasGroup && scopeSafe
        case FoldOp.Group(scopeSafe) =>
          !hasWhere && !hasGroup && scopeSafe
        case FoldOp.Agg(scopeSafe) =>
          !hasWhere && !hasGroup && !hasSelect && scopeSafe
        case FoldOp.Project(scopeSafe) =>
          !hasSelect && !hasGroup && !hasHaving && scopeSafe
        case FoldOp.Distinct(scopeSafe) =>
          !hasSelect && !isDistinct && !hasGroup && !hasHaving && !inputOrder && scopeSafe
        case FoldOp.Window(partitioned, inputOrderSafe) =>
          !hasSelect && !hasGroup && !hasHaving &&
          (!hasWhere || partitioned) &&
          (!inputOrder || inputOrderSafe)
        case FoldOp.DistinctWindow(partitioned) =>
          !hasSelect && !isDistinct && !hasGroup && !hasHaving && !inputOrder &&
          (!hasWhere || partitioned)
        case FoldOp.Dedup =>
          !hasSelect && !isDistinct && !hasGroup && !hasHaving && !inputOrder
        case FoldOp.Sort(scopeSafe) =>
          !hasOrderBy && !hasGroup && !isDistinct && (!hasSelect || scopeSafe)
        case FoldOp.SortWindow(scopeSafe) =>
          !hasOrderBy && !hasGroup && !isDistinct && !hasHaving && !hasWhere &&
          (!hasSelect || scopeSafe)
        case FoldOp.Limit =>
          !hasWhere && !hasGroup && !hasHaving && !isDistinct && !hasOrderBy && !hasOffset &&
          !hasLimit && !windowed
        case FoldOp.Offset =>
          !hasWhere && !hasGroup && !hasHaving && !isDistinct && !hasOrderBy && !hasOffset &&
          !windowed

    /** The expressions of all clauses */
    def expressions: List[Expression] =
      selectItems ++ whereFilter.map(_.filterExpr) ++ groupingKeys ++ having.map(_.filterExpr) ++
        qualify ++ orderBy ++ partitionOptions.flatMap(o => o.expressions ++ o.sortItems)

    def isEmpty: Boolean =
      child.isEmpty && !isDistinct && selectItems.isEmpty && whereFilter.isEmpty &&
        groupingKeys.isEmpty && !aggregated && having.isEmpty && orderBy.isEmpty && limit.isEmpty &&
        offset.isEmpty

  end SQLBlock

  /** Whether `r` is printed in FROM as a list of joined tables, without parentheses */
  @scala.annotation.tailrec
  private def printsAsJoin(r: Relation): Boolean =
    r match
      case _: Join =>
        true
      case q: Query =>
        printsAsJoin(q.body)
      case t: TestRelation =>
        printsAsJoin(t.inputRelation)
      case s: SelectAsAlias =>
        printsAsJoin(s.child)
      case _ =>
        false

  /**
    * The name of the table that `r` reads if the clauses of `block` qualify columns with it, as in
    * `from orders as o | limit 10 | where o.price > 10`: SQL hides the name in the subquery of `r`
    */
  private def nameReadBy(r: Relation, block: SQLBlock): Option[NameExpr] =
    def isRead(name: String): Boolean = block
      .expressions
      .exists { e =>
        var found                                   = false
        val rule: PartialFunction[Expression, Unit] =
          case DotRef(q: Identifier, _, _, _) if q.leafName.equalsIgnoreCase(name) =>
            found = true
        e.traverseExpressions(rule)
        // A correlated subquery may read the name below its top operator
        e.traversePlan { case p =>
          p.childExpressions.foreach(_.traverseExpressions(rule))
        }
        found
      }
    @scala.annotation.tailrec
    def nameOf(x: Relation): Option[NameExpr] =
      x match
        case s: Sample =>
          JoinInput.visibleName(s.child) match
            case Some(n) =>
              Some(NameExpr.quotedName(n))
            case None =>
              nameOf(s.child)
        case _: Filter | _: Sort | _: Limit | _: Offset | _: Dedup
            if JoinInput.hiddenName(x).isEmpty =>
          x.children.head match
            case c: Relation =>
              nameOf(c)
            case _ =>
              None
        case _ =>
          JoinInput.hiddenName(x)
    nameOf(r).filter { n =>
      // A column of this name is read before the table
      isRead(n.leafName) && !r.relationType.fields.exists(_.name.name.equalsIgnoreCase(n.leafName))
    }

  end nameReadBy

  /** A window in SQL text, such as `sql"row_number() over (order by x)"` */
  private val sqlWindow = "(?i)\\bover\\s*(\\(|[a-z_\"`]|$)".r.unanchored

  private def isWindow(e: Expression): Boolean =
    e match
      case _: WindowApply =>
        true
      case f: FunctionApply =>
        f.window.nonEmpty
      case s: StringPart =>
        sqlWindow.matches(s.stringValue)
      case _ =>
        false

  /** The types whose `v[k]` takes a key. Snowflake's JSON values take an index from 0 too */
  private val keyedTypes = Set("map", "json", "variant", "object")

  /** Whether `e` has window functions, not counting those of its subqueries */
  private[compiler] def hasWindow(e: Expression): Boolean =
    isWindow(e) || operands(e).exists(hasWindow)

  /** The expressions `e` evaluates on each row, without those of its subqueries */
  private def operands(e: Expression): Seq[Expression] =
    e match
      case _: SubQueryExpression =>
        Nil
      case i: InRelation =>
        List(i.a)
      case i: NotInRelation =>
        List(i.a)
      case i: TupleInRelation =>
        List(i.tuple)
      case i: TupleNotInRelation =>
        List(i.tuple)
      case _ =>
        e.children

  /**
    * The columns that every window in `items` partitions by, or None if SQL text hides a window
    */
  private[codegen] def partitionColumns(items: List[Attribute]): Option[Set[String]] =
    def columns(w: Window): Set[String] =
      w.partitionBy
        .collect { case id: Identifier =>
          id.leafName.toLowerCase
        }
        .toSet
    def windows(e: Expression): List[Option[Set[String]]] =
      val own =
        e match
          case w: WindowApply =>
            List(Some(columns(w.window)))
          case f: FunctionApply =>
            f.window.map(w => Some(columns(w))).toList
          case _ if isWindow(e) =>
            List(None)
          case _ =>
            Nil
      own ++ operands(e).flatMap(windows)
    val found = items.flatMap(windows)
    Option.when(found.nonEmpty && found.forall(_.isDefined))(found.flatten.reduce(_ intersect _))

  /**
    * Whether the value of the predicate `e` depends only on `columns`. Subqueries and SQL text may
    * read other columns, and functions may be nondeterministic, so they count as reading more
    */
  private[codegen] def readsOnly(e: Expression, columns: Set[String]): Boolean =
    def plain(x: Expression): Boolean =
      x match
        case _: FunctionApply | _: WindowApply | _: InterpolatedString | _: NativeExpression |
            _: UserFunctionCall | _: SubQueryExpression | _: InRelation | _: NotInRelation |
            _: TupleInRelation | _: TupleNotInRelation | _: Exists =>
          false
        case _ =>
          x.children.forall(plain)
    val names = referencedNames(e)
    names.nonEmpty && names.subsetOf(columns) && plain(e)

  /** Aggregates of a whole partition that don't depend on the order of its rows */
  private val orderFreeAggregates = Set(
    "sum",
    "count",
    "avg",
    "min",
    "max",
    "stddev",
    "stddev_samp",
    "stddev_pop",
    "variance",
    "var_samp",
    "var_pop",
    "bool_and",
    "bool_or",
    "count_if",
    "approx_distinct",
    "approx_count_distinct",
    "median"
  )

  /**
    * Whether `e` has a window whose values follow the order of the input rows, such as
    * `row_number() over ()`: it has no ORDER BY of its own, and isn't a plain aggregate of the
    * whole partition. A window with its own ORDER BY never asks for the input's order
    */
  private[codegen] def hasInputOrderedWindow(e: Expression): Boolean =
    def ordered(base: Expression, w: Window): Boolean =
      w.orderBy.isEmpty &&
        (w.frame.nonEmpty || !aggregateNames(base).exists(orderFreeAggregates.contains))
    e match
      case w: WindowApply if ordered(w.base, w.window) =>
        true
      case f: FunctionApply if f.window.exists(ordered(f.base, _)) =>
        true
      case s: StringPart =>
        // SQL text doesn't tell which order the window follows
        isWindow(s)
      case _ =>
        operands(e).exists(hasInputOrderedWindow)

  /**
    * The sort keys of the rows that reach a selection: those of an `order by` below it, through
    * operators that keep the order of the rows
    */
  private[codegen] def sortKeysBelow(r: Relation): List[SortItem] =
    // Through a LIMIT or an OFFSET, the selection reads a subquery that has the keys as its
    // columns, but not their qualifiers
    def loop(r: Relation, nested: Boolean): List[SortItem] =
      r match
        case s: Sort if !nested || s.orderBy.forall(_.sortKey.isInstanceOf[Identifier]) =>
          s.orderBy
        case f: Filter =>
          loop(f.child, nested)
        case l: Limit =>
          loop(l.child, true)
        case o: Offset =>
          loop(o.child, true)
        case _ =>
          Nil
    loop(r, false)

  /** Windows whose values don't depend on the order of the rows when they have no ORDER BY */
  private val peerWindows = Set("rank", "dense_rank", "percent_rank", "cume_dist")

  /** Windows that take no frame */
  private val framelessWindows = Set("row_number", "ntile", "lag", "lead")

  /** Windows that read the rows in order, other than aggregates */
  private val valueWindows = framelessWindows ++ Set("first_value", "last_value", "nth_value")

  /**
    * Write the sort keys of the rows into the windows that follow the order of the input rows
    * (`row_number() over ()`), for a target that drops the ORDER BY of a subquery. A window that
    * reads a frame gets the whole partition as its frame, which is what it read without ORDER BY
    */
  private[codegen] def withSortedWindows(
      s: Selection,
      keys: List[SortItem],
      dbType: DBType
  ): Relation =
    def sorted(base: Expression, w: Window): Window =
      val name = aggregateNames(base).getOrElse("")
      if !w.orderBy.isEmpty || peerWindows.contains(name) ||
        (w.frame.isEmpty && orderFreeAggregates.contains(name)) ||
        // Without ORDER BY, a RANGE frame spans the peers, which are all the rows
        w.frame.exists(_.frameType == FrameType.RangeFrame) ||
        // Snowflake takes neither ORDER BY nor a frame in the window of ARRAY_AGG or LISTAGG
        (dbType == DBType.Snowflake && w.frame.isEmpty && !valueWindows.contains(name))
      then
        w
      else
        val frame =
          if w.frame.isEmpty && !framelessWindows.contains(name) then
            Some(
              WindowFrame(
                FrameType.RowsFrame,
                FrameBound.UnboundedPreceding,
                FrameBound.UnboundedFollowing,
                w.span
              )
            )
          else
            w.frame
        w.copy(orderBy = keys, frame = frame)
    val rule: PartialFunction[Expression, Expression] = {
      case w: WindowApply
          if !(
            sorted(w.base, w.window) eq w.window
          ) =>
        w.copy(window = sorted(w.base, w.window))
      case f: FunctionApply
          if f
            .window
            .exists(w =>
              !(
                sorted(f.base, w) eq w
              )
            ) =>
        f.copy(window = f.window.map(sorted(f.base, _)))
    }
    // Not into subqueries, whose windows read rows of their own
    def rewrite(e: Expression): Expression =
      if e.productIterator.exists(_.isInstanceOf[LogicalPlan]) then
        e
      else
        rule.applyOrElse(e.mapChildExpressions(rewrite), identity[Expression])
    s.transformChildExpressions { case e =>
        rewrite(e)
      }
      .asInstanceOf[Relation]

  end withSortedWindows

  private val calledName = """(\w+)\s*\(""".r

  /** The name of the function that `e`, the base of a window, calls */
  @scala.annotation.tailrec
  private def aggregateNames(e: Expression): Option[String] =
    e match
      case t: TypedExpression =>
        aggregateNames(t.child)
      case f: FunctionApply =>
        aggregateNames(f.base)
      case d: DotRef =>
        Some(d.name.leafName.toLowerCase)
      case i: Identifier =>
        Some(i.leafName.toLowerCase)
      case i: InterpolatedString =>
        // An inlined function, such as sql"sum(${x})"
        i.parts
          .headOption
          .collect { case s: StringPart =>
            s.stringValue.takeWhile(c => c != '(').trim.toLowerCase
          }
      case _ =>
        None

  /** Whether `e` aggregates rows, as a call or as an inlined function such as sql"sum(${x})" */
  private[lang] def isAggregateCall(e: Expression): Boolean =
    e match
      case i: InterpolatedString =>
        i.parts
          .exists {
            case s: StringPart =>
              calledName
                .findAllMatchIn(s.stringValue)
                .exists(m => AggregationFunctions.isAggregateCall(m.group(1)))
            case _ =>
              false
          }
      case other =>
        AggregationFunctions.operandsOf(other).isDefined

  /**
    * The words of SQL that a parenthesis may follow in an inlined function, which name no function
    */
  private val sqlForms: Set[String] = Set(
    "and",
    "between",
    "case",
    "cast",
    "else",
    "extract",
    "in",
    "is",
    "like",
    "not",
    "or",
    "then",
    "try_cast",
    "when"
  )

  /** Whether `e` calls a function that is neither an aggregate nor one that the engine has */
  private[lang] def callsUnknownFunction(e: Expression): Boolean =
    def isUnknown(name: String): Boolean =
      !WvletEngineFunctionNames.names.contains(name.toLowerCase) &&
        !sqlForms.contains(name.toLowerCase) && !AggregationFunctions.isAggregateCall(name)
    e match
      case f: FunctionApply =>
        f.base match
          case n: NameExpr =>
            isUnknown(n.leafName)
          case _ =>
            false
      case i: InterpolatedString =>
        i.parts
          .exists {
            case s: StringPart =>
              calledName.findAllMatchIn(s.stringValue).exists(m => isUnknown(m.group(1)))
            case _ =>
              false
          }
      case _ =>
        false

  /**
    * The sort key `e` of a flow `order by` with the columns that the select list `items` computes
    * or renames written out, so that it reads them where SQL would read the input columns: SQL
    * resolves the names inside an ORDER BY expression, such as a window, against the input of the
    * SELECT
    * @param isOwned
    *   the parts of `e` whose names already mean the input columns
    * @param readsWindows
    *   whether `e` may read window columns, which a window can't
    */
  def readComputedColumns(
      e: Expression,
      items: List[Attribute],
      isOwned: Expression => Boolean = _ => false,
      readsWindows: Boolean = false
  ): Expression =
    val computed: Map[String, Expression] =
      items
        .collect {
          case item: SingleColumn if !passesThrough(item) =>
            outputName(item).map(_.toLowerCase -> item.expr)
          case item: Alias =>
            outputName(item).map(_.toLowerCase -> item.expr)
        }
        .flatten
        .toMap
    if computed.isEmpty then
      e
    else
      // Names that don't read a column of the select list: a field name, a lambda's variables, or
      // a name inside a subquery
      val owned                    = java.util.IdentityHashMap[Expression, Unit]()
      def own(x: Expression): Unit = x
        .collectExpressions { case _: Identifier =>
          true
        }
        .foreach(owned.put(_, ()))
      def ownPlan(r: LogicalPlan): Unit = r.traverseExpressions { case id: Identifier =>
        owned.put(id, ())
      }
      e.traverseExpressions {
        case x if isOwned(x) =>
          own(x)
        case d: DotRef =>
          own(d.name)
        case FunctionApply(name: Identifier, _, _, _, _, _) =>
          own(name)
        case l: LambdaExpr =>
          val vars = l.args.map(_.leafName.toLowerCase).toSet
          l.args.foreach(owned.put(_, ()))
          l.body
            .collectExpressions { case id: Identifier =>
              vars.contains(id.leafName.toLowerCase)
            }
            .foreach(owned.put(_, ()))
        case q: SubQueryExpression =>
          ownPlan(q.query)
        case r: InRelation =>
          ownPlan(r.in)
        case r: NotInRelation =>
          ownPlan(r.in)
        case r: TupleInRelation =>
          ownPlan(r.in)
        case r: TupleNotInRelation =>
          ownPlan(r.in)
      }
      // Bottom-up, so that a written-out column isn't read again (`10 - v as v`)
      e.transformUpExpression {
        case id: Identifier
            if !owned.containsKey(id) && computed.contains(id.leafName.toLowerCase) =>
          val value = computed(id.leafName.toLowerCase)
          if !readsWindows && hasWindow(value) then
            throw StatusCode
              .NOT_IMPLEMENTED
              .newException(
                s"order by a window over the window column ${id.leafName}: compute the sort " +
                  "key in a select first"
              )
          ParenthesizedExpression(value, id.span)
      }
    end if

  end readComputedColumns

  /**
    * Whether `e` can move across the select list `items` without changing what its names refer to:
    * it names no column that `items` computes or renames. A name the select list does not output
    * still resolves to the input column in SQL, so it is safe. Names compare case-insensitively,
    * which can only make the check stricter.
    */
  private[codegen] def scopeSafe(e: Expression, items: List[Attribute]): Boolean =
    val shadowed: Set[String] =
      items
        .flatMap {
          case a: AllColumnsWithModifiers =>
            // `* rename (a as b)` outputs the new names
            (
              a.renames ++ a.replaces
            ).map(_.nameExpr.leafName.toLowerCase)
          case item =>
            if passesThrough(item) then
              None
            else
              outputName(item).map(_.toLowerCase)
        }
        .toSet
    // `sum` of `sum(x)` is no column
    def columns = e.transformExpression {
      case f: FunctionApply if f.base.isInstanceOf[Identifier] =>
        f.copy(base = Wildcard(f.span))
    }
    shadowed.isEmpty || referencedNames(columns).forall(n => !shadowed.contains(n))

  /** Whether `table` names all that `from` reads */
  private def isOnlyTable(from: Relation, table: Expression): Boolean =
    (from, table) match
      case (TableNamed(name), q: NameExpr) =>
        name.equalsIgnoreCase(q.leafName)
      case (_: Selection | _: SetOperation | _: WithQuery, _) =>
        false
      case (u: UnaryRelation, _) =>
        isOnlyTable(u.child, table)
      case _ =>
        false

  /** The name that qualifies the columns of an input in the FROM clause */
  private object TableNamed:
    def unapply(r: Relation): Option[String] =
      r match
        case a: AliasedRelation =>
          Some(a.alias.leafName)
        case t: TableRef =>
          Some(t.name.leafName)
        case t: HasTableName =>
          Some(t.name.name)
        case f: FileScan =>
          Some(f.tableName)
        case f: FileRef =>
          Some(FileScan.tableNameOf(f.filePath))
        case _ =>
          None

  /**
    * The names of the columns of `from` that `e` reads: on the left those with the name of their
    * table, on the right the others
    */
  private def columnsRead(e: Expression, from: Relation): List[Either[String, String]] =
    e match
      case d: DotRef =>
        d.qualifier match
          case q: QualifiedName if hasTable(from, q.leafName) =>
            List(Left(d.leafName))
          case q =>
            // A field or a method of a column
            columnsRead(q, from)
      case f: FunctionApply if f.base.isInstanceOf[Identifier] =>
        operands(f).filterNot(_ eq f.base).toList.flatMap(columnsRead(_, from))
      case _: Wildcard | _: ContextInputRef =>
        Nil
      case i: Identifier =>
        List(Right(i.leafName))
      case _ =>
        operands(e).toList.flatMap(columnsRead(_, from))

  /** Whether `name` is a key that a USING or NATURAL join in `from` merges, or may be one */
  private def isMergedKey(from: Relation, name: String): Boolean =
    from match
      case j: Join =>
        val isKey =
          j.cond match
            case u: JoinOnTheSameColumns =>
              u.columns.exists(_.leafName.equalsIgnoreCase(name))
            case _: NaturalJoin =>
              j.naturalKeys.forall(_.exists(_.equalsIgnoreCase(name)))
            case _ =>
              false
        isKey || isMergedKey(j.left, name) || isMergedKey(j.right, name)
      case _: AliasedRelation | _: Selection | _: SetOperation | _: WithQuery =>
        false
      case u: UnaryRelation =>
        isMergedKey(u.child, name)
      case _ =>
        false

  /**
    * `items` with the columns of `b` in place of a `b.*` that has a merged key of the join `j`.
    * Hive leaves the key out of the star of one input, and reads `b.id`
    */
  private def withListedStars(items: List[Attribute], j: Join): List[Attribute] = items.flatMap {
    case s @ SingleColumn(_, star @ DotRef(q: NameExpr, _: Wildcard, _, _), _) =>
      val names = RelationType
        .findRelation(j.relationType, q.leafName)
        .flatMap(GenSQL.columnNamesOf)
        .filterNot(_.exists(GenSQL.isUnnamed))
        .getOrElse(Nil)
      if names.exists(isMergedKey(j, _)) then
        names.map(n => s.copy(expr = star.copy(name = NameExpr.quotedName(n))))
      else
        List(s)
    case other =>
      List(other)
  }

  /**
    * The select items below `s` when its `key`, an expression of SQL's ORDER BY, reads an input
    * column that one of them redefines. Otherwise empty: the key means the same over the output
    */
  private[compiler] def itemsRedefining(s: Sort, key: Expression): List[Attribute] =
    // The tables that `key` names for a column, or None where it gives only the column
    def tablesOf(column: String): List[Option[String]] =
      def loop(e: Expression): List[Option[String]] =
        e match
          case DotRef(q: Identifier, c, _, _) if c.leafName.equalsIgnoreCase(column) =>
            List(Some(q.leafName))
          case i: Identifier if i.leafName.equalsIgnoreCase(column) =>
            List(None)
          case _ =>
            e.children.toList.flatMap(loop)
      loop(key)
    def isInputColumn(p: Project, item: Attribute): Boolean =
      item match
        case SingleColumn(name, DotRef(q: Identifier, column, _, _), _) =>
          (
            name.isEmpty || name.leafName.equalsIgnoreCase(column.leafName)
          ) &&
          hasTable(p.child, q.leafName) &&
          tablesOf(column.leafName).forall {
            case Some(table) =>
              table.equalsIgnoreCase(q.leafName)
            case None =>
              // The key of a USING join is a column of its own
              !joinsOnNames(p.child)
          }
        case _ =>
          false
    s.child match
      case SelectOf(p)
          if s.readsInput && !key.isInstanceOf[Identifier] &&
            !scopeSafe(key, p.selectItems.filterNot(isInputColumn(p, _))) =>
        p.selectItems
      case _ =>
        Nil

  end itemsRedefining

  /** Whether `name.x` is a column of a table in the FROM clause, and not a field of a struct */
  private def hasTable(from: Relation, name: String): Boolean =
    from match
      case TableNamed(table) =>
        table.equalsIgnoreCase(name)
      case _: Project | _: SetOperation | _: WithQuery =>
        false
      case r =>
        r.children
          .exists {
            case c: Relation =>
              hasTable(c, name)
            case _ =>
              false
          }

  private def joinsOnNames(r: Relation): Boolean =
    var found = false
    r.traverse {
      case j: Join if j.cond.isInstanceOf[NaturalJoin | JoinOnTheSameColumns] =>
        found = true
    }
    found

  private object SelectOf:
    def unapply(r: Relation): Option[Project] =
      r match
        case p: Project =>
          Some(p)
        case d: Distinct =>
          Some(d.child)
        case _ =>
          None

  /**
    * The column name a select item outputs: its alias, or the field of an unaliased reference such
    * as `s.y`
    */
  private[lang] def outputName(item: Attribute): Option[String] =
    item match
      case SingleColumn(name, q: QualifiedName, _) if name.isEmpty =>
        Some(q.leafName)
      case _ =>
        Option(item.nameExpr).filterNot(_.isEmpty).map(_.leafName)

  /** A query that is the only value of a list */
  private object OnlySubQuery:
    def unapply(e: Expression): Option[SubQueryExpression] =
      e match
        case q: SubQueryExpression =>
          Some(q)
        case ListExpr(List(only), _) =>
          unapply(only)
        case a: FunctionArg =>
          unapply(a.value)
        case _ =>
          None

  private def isInList(before: String, after: String): Boolean =
    before.matches("(?is).*\\bin\\s*\\(\\s*") && after.stripLeading.startsWith(")")

  private[lang] def passesThrough(item: Attribute): Boolean =
    item match
      case _: AllColumns | _: ResolvedAttribute | _: UnresolvedAttribute | _: AttributeRef =>
        true
      case SingleColumn(name, id: Identifier, _) =>
        name.isEmpty || name.leafName.equalsIgnoreCase(id.leafName)
      case SingleColumn(name, k: GroupingKey, span) =>
        passesThrough(SingleColumn(name, k.child, span))
      case _ =>
        false

  private def referencedNames(e: Expression): Set[String] =
    val names = Set.newBuilder[String]
    e.traverseExpressions {
      case _: Wildcard | _: ContextInputRef =>
      case id: Identifier                   =>
        names += id.leafName.toLowerCase
      case a: Attribute if !a.nameExpr.isEmpty =>
        names += a.nameExpr.leafName.toLowerCase
    }
    names.result()

  /**
    * The set operation, WITH, or ORDER BY / LIMIT that the text of `x` may end with or expose to a
    * set operation around it. Looks below the operators that fold into the same SELECT, or print
    * only their input. As an `input` of a set operation, `x` may also be raw SQL, which may end in
    * any of these clauses, or a sample of rows, which Trino has as an ORDER BY with a LIMIT
    */
  @scala.annotation.tailrec
  private def exposed(x: Relation, input: Boolean = false): Option[Relation] =
    x match
      case _: RawSQL if input =>
        Some(x)
      case s: Sample if input && s.size.isInstanceOf[SamplingSize.Rows] =>
        Some(x)
      case _: SetOperation | _: WithQuery | _: Sort | _: Limit | _: Offset | _: PartitioningHint =>
        Some(x)
      case _: BracedRelation | _: AliasedRelation =>
        None
      case u: UnaryRelation =>
        exposed(u.child, input)
      case _ =>
        None

  /**
    * `j` with the filters between its joins moved to where the names of their inputs stay visible:
    * `from a join b where p left join c` would print `a join b where p` as a subquery, which hides
    * the names a and b. A filter moves above a join that keeps or drops each left row as a whole,
    * or into the condition of the inner join below it
    */
  private def withoutFilteredJoins(j: Join): Relation =
    val left: Relation =
      j.left match
        case n: Join =>
          withoutFilteredJoins(n)
        case f: Filter =>
          val (conds, input) = filtersOf(f)
          input match
            case n: Join =>
              val moved = withoutFilteredJoins(n)
              if moved eq n then
                f
              else
                conds.foldRight(moved)((c, in) => c.copy(child = in))
            case _ =>
              f
        case other =>
          other

    val (filters, input) = filtersOf(left)
    val conds            = filters.map(_.filterExpr)
    def join: Relation   =
      if left eq j.left then
        j
      else
        j.copy(left = left)
    input match
      case n: Join
          if filters.nonEmpty && conds.forall(isMovable) &&
            namesIn(n).intersect(namesIn(j.right)).isEmpty =>
        val keepsLeftRows =
          j.joinType match
            case InnerJoin | LeftOuterJoin | CrossJoin | ImplicitJoin =>
              true
            case _ =>
              false
        // SQL merges the columns of USING, which `a.k` may not name above the join
        val mergesColumns =
          j.cond match
            case NoJoinCriteria | _: JoinOn | _: JoinOnEq =>
              false
            case _ =>
              true
        if keepsLeftRows && !mergesColumns && !conds.exists(isAmbiguousWith(_, n, j.right)) then
          filters.foldRight[Relation](j.copy(left = n))((f, in) => f.copy(child = in))
        else
          filteredInnerJoin(n, conds) match
            case Some(inner) =>
              j.copy(left = inner)
            case None =>
              join
      case _ =>
        join

  end withoutFilteredJoins

  /** Whether a condition reads the same names and values elsewhere: no subquery or volatile call */
  private def isMovable(cond: Expression): Boolean = !hasWindow(cond) && ExprKey.of(cond).isDefined

  /** The filters at the top of `x`, outermost first, and their input */
  private def filtersOf(x: Relation): (List[Filter], Relation) =
    x match
      case f: Filter =>
        val (filters, input) = filtersOf(f.child)
        (f :: filters, input)
      case other =>
        (Nil, other)

  /** The join `n` with `conds` in its condition, when that keeps the same rows */
  private def filteredInnerJoin(n: Join, conds: List[Expression]): Option[Join] =
    val on: Option[List[Expression]] =
      n.cond match
        case NoJoinCriteria =>
          Some(Nil)
        case JoinOn(e, _) =>
          Some(List(e))
        case JoinOnEq(keys, _) =>
          Some(List(Expression.concatWithEq(keys)))
        case _ =>
          None
    val isInner =
      n.joinType match
        case InnerJoin | CrossJoin | ImplicitJoin =>
          !n.asof
        case _ =>
          false
    on.filter(_ => isInner)
      .map { keys =>
        val all =
          (
            keys ++ conds
          ).map(e => ParenthesizedExpression(e, e.span))
        n.copy(joinType = InnerJoin, cond = JoinOn(Expression.concatWithAnd(all), n.cond.span))
      }

  end filteredInnerJoin

  /** Whether a name in `e`, which reads `input`, could also mean a column of `other` */
  private def isAmbiguousWith(e: Expression, input: Relation, other: Relation): Boolean =
    val tables    = namesIn(input)
    val qualified = java.util.IdentityHashMap[Expression, Unit]()
    e.traverseExpressions {
      case DotRef(q: Identifier, name, _, _) if tables.contains(q.leafName.toLowerCase) =>
        qualified.put(q, ())
        qualified.put(name, ())
    }
    val columns = other.relationType.fields.map(_.name.name.toLowerCase).toSet
    e.collectExpressions { case i: Identifier =>
        !qualified.containsKey(i)
      }
      .exists {
        case i: Identifier =>
          other.relationType.hasUnknownColumns || columns.contains(i.leafName.toLowerCase)
        case _ =>
          false
      }

  /** The names of the inputs of a join, in lower case */
  private[lang] def namesIn(x: Relation): Set[String] =
    x match
      case a: AliasedRelation =>
        Set(a.alias.leafName.toLowerCase)
      case j: Join =>
        namesIn(j.left) ++ namesIn(j.right)
      case t: TableRef =>
        Set(t.name.leafName.toLowerCase)
      case v: Values =>
        JoinInput.tableNameOf(v).map(_.leafName.toLowerCase).toSet
      case other =>
        JoinInput.hiddenName(other).map(_.leafName.toLowerCase).toSet

  /** The alias of the first branch of a set operation, `a` of `from x as a concat {...}` */
  @scala.annotation.tailrec
  private def leadingAlias(x: Relation): Option[NameExpr] =
    unbraced(x) match
      case s: SetOperation if s.children.nonEmpty =>
        leadingAlias(s.children.head)
      case a: AliasedRelation =>
        Some(a.alias)
      case _ =>
        None

  /** `x` without the braces or parentheses around it */
  @scala.annotation.tailrec
  private def unbraced(x: Relation): Relation =
    x match
      case b: BracedRelation =>
        unbraced(b.child)
      case _ =>
        x

  /** True if the text of `x` starts with a WITH clause */
  @scala.annotation.tailrec
  private def startsWithCTE(x: Relation): Boolean =
    x match
      case _: WithQuery =>
        true
      case _: BracedRelation | _: AliasedRelation =>
        false
      case u: UnaryRelation =>
        startsWithCTE(u.child)
      case _ =>
        false

  /**
    * The column positions of set operation branch `x` that `s` types as text while `x` doesn't, for
    * Trino; empty elsewhere and when the columns aren't all known
    */
  private def textCasts(dbType: DBType, s: SetOperation, x: Relation): Set[Int] =
    if dbType != DBType.Trino then
      Set.empty
    else
      val merged = s.relationType
      val own    = x.relationType
      if merged.hasUnknownColumns || own.hasUnknownColumns ||
        merged.fields.size != own.fields.size
      then
        Set.empty
      else
        merged
          .fields
          .zip(own.fields)
          .zipWithIndex
          .collect {
            case ((m, o), i) if m.dataType == DataType.StringType && !o.dataType.isText =>
              i
          }
          .toSet

  /** True if `x` can be the left input of `s` without parentheses */
  private def bindsFirst(x: Relation, s: SetOperation): Boolean =
    exposed(x, input = true) match
      case None =>
        true
      case Some(_: Intersect) =>
        true
      case Some(_: SetOperation) =>
        !s.isInstanceOf[Intersect]
      case _ =>
        false

  /** True if `x` can be the right input of `s` without parentheses */
  private def bindsAfter(x: Relation, s: SetOperation): Boolean =
    exposed(x, input = true) match
      case None =>
        true
      case Some(_: Intersect) =>
        !s.isInstanceOf[Intersect]
      // UNION ALL is associative, as long as the set operations it starts with are too
      case Some(u: SetOperation) =>
        isUnionAll(u) && isUnionAll(s) && bindsAfter(u.children.head, s)
      case _ =>
        false

  private def isUnionAll(x: SetOperation): Boolean =
    x match
      case u: Union =>
        !u.isDistinct
      case _: Concat =>
        true
      case _ =>
        false

end SqlGenerator

/**
  * SqlGenerator generates a SQL query from a given LogicalPlan for the target SQL engine.
  *
  * Algorithm:
  *   - As Wvlet's LogicalPlan may not have SELECT node (e.g., Project), complement the missing
  *     SELECT node (select *)
  *   - Then recursively traverse and generate SQL strings by tracking the indentation level and SQL
  *     syntax context in SyntaxContext
  *   - As SQL requires to have a rigit structure of SELECT ... FROM .. WHERE .. GROUP BY ... HAVING
  *     .. ORDER BY ... LIMIT, collect the clauses of the operators in a SQLBlock on the way down
  *   - Print the SQLBlock as one SELECT statement at the operator that it can't take in, which
  *     becomes its FROM clause
  *
  * @param dbType
  * @param ctx
  */
class SqlGenerator(config: CodeFormatterConfig)(using ctx: Context = Context.NoContext)
    extends QueryPrinter(CodeFormatter(config))
    with LogSupport:
  import SqlGenerator.*
  import CodeFormatter.*

  private def dbType: DBType = config.sqlDBType
  // The root context of a compiler has no unit of its own
  private lazy val ofSqlText =
    (
      ctx eq Context.NoContext
    ) ||
      ctx.global.getContextUnit.getOrElse(ctx.compilationUnit).isSQL

  /** Whether an interval has one unit, which follows its text: `interval '90' day` */
  private def takesSingleUnits: Boolean = dbType == DBType.Trino || isHive

  /**
    * Whether Trino would drop the fraction of a flow's division, which it does for integers. SQL
    * text keeps Trino's own division: the Typer gives it an integer type
    */
  private def dropsFraction(a: ArithmeticBinaryExpr): Boolean =
    dbType == DBType.Trino && a.exprType == BinaryExprType.Divide &&
      TyperRules.isInteger(a.left.dataType) && TyperRules.isInteger(a.right.dataType) &&
      !TyperRules.isInteger(a.tpe) && (a.tpe == DataType.DoubleType || !ofSqlText)

  /** A table of `information_schema`. In Trino it lists only the catalog that it is read from */
  private def informationSchema(table: String, catalog: Option[String]): String =
    val name = s"information_schema.${table}"
    catalog match
      case Some(c) if dbType == DBType.Trino =>
        s"${dbType.namePart(c)}.${name}"
      case _ =>
        name

  /** The catalog or schema of the session, if the SQL is printed within one */
  private def defaultOf(name: CompilerOptions => Option[String]): Option[String] =
    if ctx eq Context.NoContext then
      None
    else
      name(ctx.global.compilerOptions)

  def print(e: Expression): String = QueryLimits.withinStack("print")(formatter.render(0, expr(e)))

  /** The WITH clause of `q`, without its body */
  def printWithClause(q: WithQuery): String =
    QueryLimits.withinStack("print")(formatter.render(0, withClause(q)(using InStatement)))

  override def render(l: LogicalPlan): Doc =
    def iter(plan: LogicalPlan): Doc =
      plan match
        case d: DDL =>
          ddl(d)(using InStatement)
        case u: Update =>
          update(u)(using InStatement)
        case r: Relation =>
          query(r, SQLBlock())(using InStatement)
        case p: PackageDef =>
          val stmts = p.statements.map(stmt => iter(stmt))
          concat(stmts, text(";") + linebreak)
        case t: TransactionBlock =>
          val end =
            if t.rollback then
              "ROLLBACK"
            else
              "COMMIT"
          concat(
            (
              text("BEGIN TRANSACTION") :: t.body.map(iter)
            ) :+ text(end),
            text(";") + linebreak
          )
        case u: UseSchema if dbType == DBType.Snowflake =>
          group(wl("use", "schema", expr(u.schema)))
        case u: UseSchema =>
          group(wl("use", expr(u.schema)))
        case d: DescribeInput =>
          group(wl("describe", "input", expr(d.name)))
        case d: DescribeOutput =>
          group(wl("describe", "output", expr(d.name)))
        case e: ExplainPlan =>
          explain(e, iter(e.child))
        case d: DCL =>
          prepared(d)(using InStatement)
        case other =>
          unsupportedNode(other.nodeName, other.span)

    val sql = iter(l)
    trace(ctx.hideSecrets(l.pp))
    debug(ctx.hideSecrets(sql.toString))
    sql

  end render

  private def prepared(d: DCL)(using sc: SyntaxContext): Doc =
    d match
      case p: PrepareStatement =>
        group(
          wl(
            "prepare",
            expr(p.name),
            if dbType == DBType.Trino then
              "from"
            else
              "as"
            ,
            render(p.statement)
          )
        )
      case e: ExecuteStatement =>
        if dbType == DBType.Trino then
          // Trino: USING p1, p2, ...
          group(
            wl(
              "execute",
              expr(e.name),
              Option.when(e.parameters.nonEmpty)(wl("using", cl(e.parameters.map(expr))))
            )
          )
        else
          // DuckDB: execute func(p1, p2, ...)
          group(
            wl(
              "execute",
              cat(
                expr(e.name),
                Option.when(e.parameters.nonEmpty) {
                  paren(cl(e.parameters.map(expr)*))
                }
              )
            )
          )
      case d: DeallocateStatement =>
        group(wl("deallocate", "prepare", expr(d.name)))
      case other =>
        unsupportedNode(other.nodeName, other.span)

  private def explain(e: ExplainPlan, statement: Doc): Doc =
    val options = e
      .options
      .map {
        case ExplainFormat(format) =>
          wl("format", format.toLowerCase)
        case ExplainType(explainType) =>
          wl("type", explainType.toLowerCase)
      }
    wl(
      "explain",
      Option.when(e.analyze)("analyze"),
      Option.when(e.verbose)("verbose"),
      Option.when(options.nonEmpty)(paren(cl(options))),
      linebreak + statement
    )

  private def wrapWithParenIfNecessary(body: Doc)(using sc: SyntaxContext): Doc =
    if sc.isNested then
      indentedParen(body)
    else
      body

  /**
    * Connected components as DuckDB's min-label recursion: each node starts with the smallest of
    * itself and its neighbors, and each round gives a node the smallest label of its neighbors
    * changed in the last round when it is smaller than its own, until no label changes. `USING KEY`
    * keeps one row per node, so a round reads the current labels from `recurring`
    */
  private def connectedComponents(c: ConnectedComponents)(using sc: SyntaxContext): Doc =
    // The Wvlet dialect's SQL is DuckDB's: the engine runs the operator itself
    if !(
        dbType == DBType.DuckDB || dbType == DBType.InMemory || dbType == DBType.Wvlet
      )
    then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"${ConnectedComponents.name} needs recursion with aggregation, which ${dbType} " +
            "lacks: run the query on the Wvlet engine, or repeat a min-label pass query in a " +
            "`for ... until` loop",
          ctx.sourceLocationAt(c.span)
        )
    val src   = expr(c.src)
    val dst   = expr(c.dst)
    val child =
      if SqlGenerator.exposed(c.child).isDefined then
        indentedParen(query(c.child, SQLBlock())(using InStatement))
      else
        relation(c.child, SQLBlock())(using InFromClause)
    val edges = group(
      wl("select", cl(src, dst), "from", child, "where", src, "is not null and", dst, "is not null")
    )
    val arcs  = text("select a, b from __cc_edge union select b, a from __cc_edge")
    val start = text("select a, least(a, min(b)) from __cc_arc group by a")
    val round = text(
      "select arc.b, min(w.component) from __cc as w join __cc_arc as arc on w.node = arc.a " +
        "join recurring.__cc as r on r.node = arc.b " +
        "group by arc.b, r.component having min(w.component) < r.component"
    )
    val defs = List(
      wl("__cc_edge(a, b)", "as", indentedParen(edges)),
      wl("__cc_arc(a, b)", "as", indentedParen(arcs)),
      wl(
        "__cc(node, component)",
        "using key (node)",
        "as",
        indentedParen(start + linebreak + text("union") + linebreak + round)
      )
    )
    wl("with recursive", concat(defs, text(",") + linebreak)) + linebreak +
      text("select node, component from __cc")

  end connectedComponents

  /**
    * The walks of `reachable` as a recursive query: the seed rows are the edges (depth 1) whose
    * start the seed condition keeps, and each round extends the walks of the last round by one
    * edge. On DuckDB, `USING KEY (origin, node)` keeps one row per pair and a round adds only pairs
    * not found yet (from `recurring`), so cycles end and each depth is the shortest. Trino and
    * Snowflake have no keyed recursion: their rounds stop at `max_depth`, which they require, and
    * the result takes the smallest depth of each pair
    */
  private def reachable(r: Reachable)(using sc: SyntaxContext): Doc =
    val keyed = dbType == DBType.DuckDB || dbType == DBType.InMemory || dbType == DBType.Wvlet
    if !keyed && !(
        dbType == DBType.Trino || dbType == DBType.Snowflake
      )
    then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"${Reachable.name} needs recursive queries, which ${dbType} lacks: run the query on " +
            "the Wvlet engine, DuckDB, Trino, or Snowflake",
          ctx.sourceLocationAt(r.span)
        )
    if !keyed && r.maxDepth.isEmpty then
      val limit =
        if dbType == DBType.Trino then
          "the session property max_recursion_depth (default 10)"
        else
          "the parameter MAX_RECURSIONS (default 100)"
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"${Reachable.name} on ${dbType} needs ${Reachable.maxDepthArg}: " +
            s"${Reachable.name}(src, dst, ${Reachable.maxDepthArg} = n), as a cycle would " +
            s"otherwise repeat until ${limit} stops it",
          ctx.sourceLocationAt(r.span)
        )
    val src   = expr(r.src)
    val dst   = expr(r.dst)
    val child =
      if SqlGenerator.exposed(r.child).isDefined then
        indentedParen(query(r.child, SQLBlock())(using InStatement))
      else
        relation(r.child, SQLBlock())(using InFromClause)
    val edges = group(
      wl("select", cl(src, dst), "from", child, "where", src, "is not null and", dst, "is not null")
    )
    val seed = wl(
      "select",
      if keyed then
        "distinct"
      else
        empty
      ,
      "origin, node, cast(1 as bigint) from __rc_edge",
      r.seed.map(c => wl("where", expr(c)))
    )
    val bound = r.maxDepth.map(d => text(s"w.depth < ${d}"))
    val step  =
      if keyed then
        wl(
          "select distinct w.origin, e.node, w.depth + 1 from __rc as w",
          "join __rc_edge as e on w.node = e.origin",
          "left join recurring.__rc as r on r.origin = w.origin and r.node = e.node",
          "where r.node is null",
          bound.map(b => wl("and", b))
        )
      else
        wl(
          "select w.origin, e.node, w.depth + 1 from __rc as w",
          "join __rc_edge as e on w.node = e.origin",
          bound.map(b => wl("where", b))
        )
    val walks = wl(
      "__rc(origin, node, depth)",
      if keyed then
        "using key (origin, node)"
      else
        empty
      ,
      "as",
      indentedParen(
        seed + linebreak +
          text(
            if keyed then
              "union"
            else
              "union all"
          ) + linebreak + step
      )
    )
    val defs = List(wl("__rc_edge(origin, node)", "as", indentedParen(edges)), walks)
    val out  =
      if keyed then
        text("select origin, node, depth from __rc")
      else
        text("select origin, node, min(depth) as depth from __rc group by origin, node")
    wl("with recursive", concat(defs, text(",") + linebreak)) + linebreak + out

  end reachable

  // Has no information_schema unless an admin creates it, and its SHOW is no query
  private def isHive: Boolean = dbType == DBType.Hive

  private def notSupported(feature: String): Nothing =
    throw StatusCode.NOT_IMPLEMENTED.newException(s"$feature is not supported for ${dbType}")

  /** The `COMMENT '...'` clause of CREATE TABLE, for databases that write it inline */
  private def inlineTableComment(comment: Option[String]): Option[Doc] = comment.flatMap(c =>
    SqlGenerator.inlineTableCommentSQL(dbType, c).map(text)
  )

  /**
    * The CREATE TABLE statement followed by `COMMENT ON TABLE`, for databases without an inline
    * table comment
    */
  private def withCommentOn(create: Doc, table: Expression, comment: Option[String])(using
      sc: SyntaxContext
  ): Doc =
    comment match
      case Some(c) if SqlGenerator.commentOnDBTypes.contains(dbType) =>
        create + text(";") + linebreak +
          group(wl("comment on table", writtenName(table), "is", dbType.stringLiteral(c)))
      case _ =>
        create

  /**
    * Render `* exclude (...) replace (...) rename (...)` for a column operator that can't list its
    * input columns, or report that the target SQL has no such star modifier
    */
  private def allColumnsWithModifiers(a: AllColumnsWithModifiers)(using sc: SyntaxContext): Doc =
    def unknownColumns(modifier: String): Nothing =
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"${a.operatorName} needs the columns of ${a.sourceName}, which are unknown, " +
            s"and ${dbType} has no `* ${modifier}` syntax. " +
            s"Provide the table schema or select the columns explicitly",
          ctx.sourceLocationAt(a.span)
        )

    def checkQualified(names: List[Expression], modifier: String): Unit =
      if !dbType.supportQualifiedStarModifiers && names.exists(_.isInstanceOf[DotRef]) then
        unknownColumns(s"${modifier} (t.column)")

    val excludes: Option[Doc] =
      if a.excludes.isEmpty then
        None
      else
        checkQualified(a.excludes, "exclude")
        dbType.starExcludeKeyword match
          case Some(keyword) =>
            Some(wl(keyword, paren(cl(a.excludes.map(expr(_))))))
          case None =>
            unknownColumns("exclude")
    checkQualified(a.renames.map(_.expr), "rename")
    val renames: Option[Doc] =
      if a.renames.isEmpty then
        None
      else if dbType.supportStarRename then
        Some(
          wl("rename", paren(cl(a.renames.map(r => wl(expr(r.expr), "as", sqlName(r.nameExpr))))))
        )
      else
        unknownColumns("rename")
    val replaces: Option[Doc] =
      if a.replaces.isEmpty then
        None
      else if dbType.supportStarReplace then
        val items = a
          .replaces
          .map {
            case c: SingleColumn =>
              wl(expr(c.expr), "as", sqlName(c.nameExpr))
            case other =>
              expr(other)
          }
        Some(wl("replace", paren(cl(items))))
      else
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"${a.operatorName} replaces ${a.replaces.map(_.nameExpr.leafName).mkString(", ")}, " +
              s"but the columns of ${a
                  .sourceName} are unknown or share a name, and ${dbType} has " +
              "no `* replace` syntax. Select the columns explicitly",
            ctx.sourceLocationAt(a.span)
          )
    wl(text("*"), excludes, replaces, renames)

  end allColumnsWithModifiers

  private def syntaxError(message: String): Nothing =
    throw StatusCode.SYNTAX_ERROR.newException(message)

  /**
    * Lower an un-inlined operator-shaped member call (`x.like(p)`, `x.in(a, b)`, `x.not_in(...)`,
    * `x.between(a, b)`, `x.extract('year')`) to the expression node of its SQL operator form,
    * mirroring the stdlib definitions in wvlet-stdlib/module/standard
    */
  private def lowerOperatorMethodCall(
      f: FunctionApply,
      qual: Expression,
      method: String
  ): Expression =
    val args                     = f.args.map(_.value)
    def expectArgs(n: Int): Unit =
      if args.size != n then
        syntaxError(s"${qual}.${method} expects ${n} argument(s), but got ${args.size}")
    method match
      case "like" =>
        expectArgs(1)
        Like(qual, args.head, None, f.span)
      case "in" | "not_in" =>
        if args.isEmpty then
          syntaxError(s"${qual}.${method} expects at least one argument")
        if method == "in" then
          In(qual, args, f.span)
        else
          NotIn(qual, args, f.span)
      case "between" =>
        expectArgs(2)
        Between(qual, args(0), args(1), f.span)
      case "extract" =>
        expectArgs(1)
        args.head match
          case s: StringLiteral =>
            IntervalField.extractField(s.unquotedValue) match
              case Some(field) =>
                Extract(field, qual, f.span)
              case None =>
                syntaxError(s"Unknown extract field '${s.unquotedValue}' in ${qual}.extract")
          case other =>
            syntaxError(s"${qual}.extract expects a string literal field name, but got ${other}")
      case other =>
        syntaxError(s"Unsupported operator method: ${other}")
    end match

  end lowerOperatorMethodCall

  /**
    * EXTRACT with the field names of the target, or its function for a field that it doesn't have
    */
  private def extract(e: Extract)(using sc: SyntaxContext): Doc =
    import IntervalField.*
    val x                       = expr(e.expr)
    def field(name: String)     = wl("extract", paren(wl(name, "from", x)))
    def call(name: String): Doc = text(name) + paren(x)
    // The day of the week from a function or field that starts at 1 for Sunday
    def iso(fromSunday: Doc)  = text("(mod(") + fromSunday + text(" + 5, 7) + 1)")
    def minusOne(d: Doc): Doc = text("(") + d + text(" - 1)")
    def mod7(iso: Doc): Doc   = text("mod(") + iso + text(", 7)")
    (dbType, e.interval) match
      case (DBType.DuckDB | DBType.InMemory | DBType.PostgreSQL, f) =>
        f match
          case DayOfWeek =>
            field("ISODOW")
          case DayOfYear =>
            field("DOY")
          case YearOfWeek =>
            field("ISOYEAR")
          case _ =>
            field(f.name.toUpperCase)
      case (DBType.Trino, Epoch) =>
        call("to_unixtime")
      case (DBType.Trino, DayOfWeekFromSunday) =>
        mod7(call("day_of_week"))
      case (DBType.Snowflake, DayOfWeek) =>
        call("dayofweekiso")
      case (DBType.Snowflake, DayOfWeekFromSunday) =>
        mod7(call("dayofweekiso"))
      case (DBType.Snowflake, DayOfYear) =>
        call("dayofyear")
      case (DBType.Snowflake, YearOfWeek) =>
        call("yearofweekiso")
      case (DBType.Hive, DayOfWeek) =>
        iso(call("dayofweek"))
      case (DBType.Hive, DayOfWeekFromSunday) =>
        minusOne(call("dayofweek"))
      case (DBType.BigQuery, DayOfWeek) =>
        iso(field("DAYOFWEEK"))
      case (DBType.BigQuery, DayOfWeekFromSunday) =>
        minusOne(field("DAYOFWEEK"))
      case (DBType.Trino | DBType.Wvlet | DBType.Generic, f) if f != DayOfWeekFromSunday =>
        field(f.name.toUpperCase)
      case (_, f @ (DayOfWeek | DayOfWeekFromSunday)) =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"EXTRACT(${f.name} FROM ...) has no translation to ${dbType}",
            ctx.sourceLocationAt(e.span)
          )
      case (_, f) =>
        field(f.name.toUpperCase)
    end match

  end extract

  /**
    * Print a query matching with SELECT statement in SQL
    * @param r
    * @param block
    *   the clauses of the operators above `r` that the same SELECT statement takes
    * @param sc
    * @return
    */
  private def query(r: Relation, block: SQLBlock)(using sc: SyntaxContext): Doc = relation(r, block)

  def ddl(d: DDL)(using sc: SyntaxContext): Doc =
    d match
      case d: DropTable =>
        group(
          wl(
            "drop",
            "table",
            if d.ifExists then
              Some("if exists")
            else
              None
            ,
            writtenName(d.table)
          )
        )
      case c: CreateTable =>
        val columns =
          if c.tableElems.isEmpty then
            None
          else
            Some(paren(cl(c.tableElems.map(x => expr(x)))))
        val create = group(
          wl(
            "create",
            Option.when(c.replace)("or replace"),
            "table",
            if c.ifNotExists then
              Some("if not exists")
            else
              None
            ,
            writtenName(c.table) + columns,
            inlineTableComment(c.comment),
            tableProperties(c.properties)
          )
        )
        withCommentOn(create, c.table, c.comment)
      case d: DropView =>
        group(
          wl(
            "drop",
            "view",
            Option.when(d.ifExists) {
              "if exists"
            },
            writtenName(d.viewName)
          )
        )
      case c: CreateSchema =>
        // The `in '<uri>'` location and `with k: v` options render as schema properties
        // (Trino's WITH (...) spelling); engines without schema properties reject them in
        // GenSQL before printing
        val props =
          c.location.map(l => wl("location", "=", expr(l))).toList ++
            c.options.map(opt => wl(text(opt.key.leafName), "=", expr(opt.value)))
        val propsDoc =
          if props.isEmpty then
            None
          else
            Some(wl("with", paren(cl(props))))
        group(
          wl(
            "create",
            "schema",
            if c.ifNotExists then
              Some("if not exists")
            else
              None
            ,
            writtenName(c.schema, maxParts = 1),
            propsDoc
          )
        )
      case a: AttachDatabase =>
        // The database engine type is self-described by the path's URI scheme; explicit
        // options from `with k: v` ride along, with `k: true` printed as a bare flag.
        // `engine: '<name>'` overrides scheme inference (`type` is a hard Wvlet keyword)
        val path         = a.path.unquotedValue
        val inferredType =
          if a.options.exists(_.key.leafName.equalsIgnoreCase("engine")) then
            None
          else
            path.takeWhile(_ != ':') match
              case "postgres" | "postgresql" if path.contains("://") =>
                Some(text("TYPE postgres"))
              case "mysql" if path.contains("://") =>
                Some(text("TYPE mysql"))
              case _ =>
                None
        val userOpts = a
          .options
          .map { opt =>
            opt.value match
              case _: TrueLiteral =>
                text(opt.key.leafName.toUpperCase)
              case s: StringLiteral if opt.key.leafName.equalsIgnoreCase("engine") =>
                // The engine name maps to ATTACH's TYPE option, which takes an identifier
                if !NameExpr.isPlainName(s.unquotedValue) then
                  syntaxError(s"The engine of attach must be a plain name: '${s.unquotedValue}'")
                wl("TYPE", text(s.unquotedValue))
              case v =>
                wl(text(opt.key.leafName.toUpperCase), expr(v))
          }
        val allOpts = inferredType.toList ++ userOpts
        val optsDoc =
          if allOpts.isEmpty then
            None
          else
            Some(paren(cl(allOpts)))
        group(wl("attach", expr(a.path), "as", expr(a.alias), optsDoc))
      case d: DropSchema =>
        group(
          wl(
            "drop",
            "schema",
            if d.ifExists then
              Some("if exists")
            else
              None
            ,
            writtenName(d.schema, maxParts = 1),
            Option.when(d.cascade)("cascade")
          )
        )
      case r: RenameDatabase =>
        group(wl("alter", "schema", expr(r.database), "rename", "to", expr(r.renameTo)))
      case a: AlterTable =>
        def alterOp(op: AlterTableOps): Doc =
          op match
            case r: RenameTableOp =>
              wl("rename", "to", expr(r.newName))
            case c: AddColumnOp =>
              wl("add", "column", Option.when(c.ifNotExists)("if not exists"), expr(c.column))
            case d: DropColumnOp =>
              wl("drop", "column", Option.when(d.ifExists)("if exists"), expr(d.column))
            case r: RenameColumnOp =>
              wl(
                "rename",
                "column",
                Option.when(r.ifExists)("if exists"),
                expr(r.oldName),
                "to",
                expr(r.newName)
              )
            case c: AlterColumnSetDataTypeOp =>
              val setType =
                if dbType == DBType.Trino then
                  wl("alter", "column", expr(c.column), "set", "data")
                else
                  wl("alter", expr(c.column))
              wl(setType, "type", castTypeName(c.dataType), c.using.map(e => wl("using", expr(e))))
            case c: AlterColumnDropNotNullOp =>
              wl("alter", "column", expr(c.column), "drop", "not", "null")
            case c: AlterColumnSetDefaultOp =>
              wl("alter", "column", expr(c.column), "set", "default", expr(c.defaultValue))
            case c: AlterColumnDropDefaultOp =>
              wl("alter", "column", expr(c.column), "drop", "default")
            case c: AlterColumnSetNotNullOp =>
              wl("alter", "column", expr(c.column), "set", "not", "null")
            case s: SetAuthorizationOp =>
              val principalType = s.principalType.map(text).getOrElse(empty)
              val principal     = wl(principalType, expr(s.principal))
              wl(
                "set",
                "authorization",
                if dbType == DBType.Trino then
                  principal
                else
                  paren(principal)
              )
            case s: SetPropertiesOp =>
              val props = s
                .properties
                .map { case (k, v) =>
                  wl(expr(k), "=", expr(v))
                }
              wl("set", "properties", cl(props))
            case e: ExecuteOp =>
              val params =
                if e.parameters.nonEmpty then
                  // Trino reads `a = 1` as a comparison
                  val assign =
                    if dbType == DBType.Trino then
                      "=>"
                    else
                      "="
                  val paramList = e
                    .parameters
                    .map { case (k, v) =>
                      wl(expr(k), assign, expr(v))
                    }
                  Some(paren(cl(paramList)))
                else
                  None
              val whereClause = e.where.map(w => wl("where", expr(w)))
              wl("execute", expr(e.command), params, whereClause)
            case null =>
              unsupportedNode(s"alter table operation (null)", d.span)

        def alterStmt(op: AlterTableOps): Doc = group(
          wl(
            "alter",
            "table",
            Option.when(a.ifExists) {
              "if exists"
            },
            writtenName(a.table),
            group(alterOp(op))
          )
        )
        // One ALTER TABLE statement per operation (portable across engines)
        concat(a.operations.map(alterStmt), text(";") + linebreak)
      case a: AlterVariable =>
        val isSession   = a.alterType == AlterType.SESSION
        val isSnowflake = dbType == DBType.Snowflake
        val scope       =
          if a.alterType == AlterType.SYSTEM then
            Some("alter system")
          else
            Option.when(isSession && isSnowflake)("alter session")
        // DuckDB and Trino name the session after the verb
        val session = Option.when(isSession && !isSnowflake)("session")
        a.value match
          case Some(v) =>
            group(wl(scope, "set", session, expr(a.identifier), "=", expr(v)))
          case None if a.isReset && isSession =>
            notSupported("ALTER SESSION RESET ALL")
          case None if a.isReset =>
            wl(scope, "reset", "all")
          case None if isSession && isSnowflake =>
            group(wl(scope, "unset", expr(a.identifier)))
          case None =>
            group(wl(scope, "reset", session, expr(a.identifier)))
      // Snowflake's zero-copy clone; a pinned clone (AT ...) has no portable spelling
      case c: CloneTable if c.pin.isEmpty =>
        group(wl("create", "table", writtenName(c.table), "clone", writtenName(c.source)))

      case _ =>
        unsupportedNode(s"DDL ${d.nodeName}", d.span)

  def update(u: Update)(using sc: SyntaxContext): Doc =
    u match
      case c: CreateTableAs =>
        val sql =
          query(c.child, SQLBlock(partitionOptions = c.partitionWriteOptions))(using InStatement)
        val create = group(
          wl(
            "create",
            Option.when(c.createMode == CreateMode.Replace)("or replace"),
            "table",
            if c.createMode == CreateMode.IfNotExists then
              Some("if not exists")
            else
              None
            ,
            writtenName(c.target),
            inlineTableComment(c.comment),
            tableProperties(c.properties),
            "as",
            linebreak + sql
          )
        )
        withCommentOn(create, c.target, c.comment)
      case i: InsertInto =>
        val columns =
          if i.columns.isEmpty then
            empty
          else
            text(" ") + paren(cl(i.columns.map(c => expr(c))))
        // Handle VALUES specially for INSERT INTO
        val childSQL =
          i.child match
            case v: Values =>
              // For INSERT INTO, use VALUES directly without SELECT wrapper
              if dbType.requireParenForValues then
                paren(values(v))
              else
                values(v)
            case _ =>
              // For other expressions, use the regular query generation
              query(writtenRows(i.child), SQLBlock(partitionOptions = i.partitionWriteOptions))(
                using InStatement
              )
        val insert = group(
          wl("insert", "into", writtenName(i.target) + columns, linebreak + childSQL)
        )
        hiveWithClause(i.child).fold(insert)(_ + linebreak + insert)
      case i: InsertOverwrite =>
        val keywords =
          dbType match
            case DBType.Hive =>
              "insert overwrite table"
            case DBType.Snowflake =>
              "insert overwrite into"
            case _ =>
              notSupported("INSERT OVERWRITE")
        val rows =
          query(writtenRows(i.child), SQLBlock(partitionOptions = i.partitionWriteOptions))(using
            InStatement
          )
        val insert = group(wl(keywords, writtenName(i.target), linebreak + rows))
        hiveWithClause(i.child).fold(insert)(_ + linebreak + insert)
      case u: UpdateRows =>
        val sets = u.assignments.map(a => wl(expr(a.target), "=", writtenValue(a.expr)))
        group(
          wl(
            "update",
            writtenName(u.target),
            "set",
            cl(sets),
            u.cond.map(c => wl("where", expr(c)))
          )
        )
      case d: Delete =>
        // Without its condition, the statement would delete every row
        val cond =
          SqlGenerator.rowCondition(d.child)(other =>
            unsupportedNode(s"DELETE over ${other.nodeName}", other.span)
          )
        val filteringQuery = cond.map(c => wl(maybeNewline + "where", expr(c)))

        group(wl("delete", "from", writtenName(d.target), filteringQuery))

      case t: Truncate =>
        group(wl("truncate", "table", writtenName(t.target)))

      case c: CreateView =>
        val sql = query(c.child, SQLBlock())(using InStatement)
        group(
          wl(
            "create",
            Option.when(c.replace) {
              "or replace"
            },
            "view",
            writtenName(c.target),
            "as",
            linebreak + sql
          )
        )

      case _ =>
        unsupportedNode(s"Update ${u.nodeName}", u.span)

  /** Hive takes the WITH clause of the written rows before INSERT, and other databases after it */
  private def hiveWithClause(rows: Relation)(using sc: SyntaxContext): Option[Doc] =
    rows match
      case w: WithQuery if dbType == DBType.Hive =>
        Some(withClause(w))
      case _ =>
        None

  private def writtenRows(rows: Relation): Relation =
    rows match
      case w: WithQuery if dbType == DBType.Hive =>
        w.queryBody
      case _ =>
        rows

  private def withClause(q: WithQuery)(using sc: SyntaxContext): Doc =
    val subQueries: List[Doc] = q
      .queryDefs
      .map { w =>
        val subQuery = query(w.child, SQLBlock())(using InStatement)
        wl(tableAliasOf(w), "as", indentedParen(subQuery))
      }
    wl("with", Option.when(q.isRecursive)("recursive"), concat(subQueries, text(",") + linebreak))

  /** `d`, the SQL of `r`, in the block: nested, or below the clauses of the block */
  private def selectFrom(d: Doc, r: Relation, block: SQLBlock)(using sc: SyntaxContext): Doc =
    if block.isEmpty then
      if sc.isNested && !sc.inFromClause then
        indentedParen(d)
      else
        d
    else
      selectAll(derivedTable(indentedParen(d), r, block), block)

  /**
    * Print Relation nodes while tracking the parent nodes (e.g., filter, sort) for merging them
    * later into a single SELECT statement.
    * @param r
    * @param block
    *   the clauses of the operators above `r` that aren't printed yet
    * @param sc
    * @return
    */
  def relation(r: Relation, block: SQLBlock)(using sc: SyntaxContext): Doc =
    def selectExpr(d: Doc): Doc = selectFrom(d, r, block)

    r match
      case SelectOverGroupsAt(rewritten) =>
        relation(rewritten, block)
      case EditOverGroupsAt(select) =>
        relation(select, block)
      case q: Query =>
        relation(q.body, block)
      case u: Update =>
        // `WITH ... INSERT` is a query to the parser. An update has no rows to select from
        if block.isEmpty && !sc.isNested then
          update(u)
        else
          unsupportedNode(s"${u.nodeName} in a query", u.span)
      case e: EmptyRelation =>
        selectAll(empty, block)
      case q: WithQuery =>
        val body = query(q.queryBody, SQLBlock())
        selectExpr(withClause(q) + linebreak + body)
      // A node whose clause cannot join the block falls through to the nested-relation case below
      case o: Offset if block.accepts(FoldOp.Offset) =>
        relation(o.child, block.copy(offset = Some(o.rows)))
      case l: Limit if block.accepts(FoldOp.Limit) =>
        relation(l.child, block.copy(limit = Some(l.limit)))
      case s @ Sort(q: Qualify, _, _, _) if !dbType.supportQualify =>
        relation(QualifyRewrite(q, Some(s), sortsInside = false), block)
      case s: Sort if block.accepts(sortOp(s, block)) =>
        relation(
          s.child,
          block.copy(
            orderBy = s.orderBy,
            inputOrder = readsInputOrder(s),
            orderReadsInput = s.readsInput
          )
        )
      case q: Qualify if !dbType.supportQualify =>
        relation(QualifyRewrite(q, None, sortsInside = false), block)
      case q: Qualify if block.acceptsQualify =>
        relation(q.child, block.copy(qualify = Some(q.cond)))
      case q: Qualify =>
        nestedSelect(q, block)
      case h: PartitioningHint =>
        // Generate CLUSTER BY, DISTRIBUTE BY, SORT BY clauses only for Hive
        if dbType == DBType.Hive then
          relation(h.child, block.copy(partitionOptions = h.partitionWriteOptions))
        else
          // For other databases, ignore the hints and just process the child
          relation(h.child, block)
      case d: Distinct if isAggregation(d.child) =>
        // Both the DISTINCT and the aggregation must join the block
        aggregation(
          d.child,
          block.copy(isDistinct = true),
          d,
          block,
          accepted = block.accepts(aggOp(block, d.child)) && block.accepts(FoldOp.Dedup)
        )
      case d: Distinct =>
        val op =
          if d.child.selectItems.exists(hasWindow) then
            FoldOp.DistinctWindow(whereOnPartitions(block, d.child.selectItems, d.child.child))
          else
            FoldOp.Distinct(whereScopeSafe(block, d.child.selectItems, d.child.child))
        if block.accepts(op) then
          relation(d.child.child, block.copy(isDistinct = true, selectItems = d.child.selectItems))
        else
          nestedSelect(d, block)
      case f: Filter =>
        filterOf(f, block)
      case a: Agg if a.child.isPivot =>
        // pivot + agg combination
        val p: Pivot  = a.child.asInstanceOf[Pivot]
        val onExpr    = pivotOnExpr(p)
        val aggItems  = cl(a.selectItems.map(x => expr(x)))
        val pivotExpr =
          val child = relation(p.child, SQLBlock())(using InFromClause)
          group(
            group(text("pivot") + wsOrNL + child) + nest(wsOrNL + wl(text("on"), onExpr)) +
              nest(wsOrNL + wl(text("using"), aggItems))
          )
        selectExpr(groupedPivot(pivotExpr, p))
      case g: GroupBy =>
        groupBy(g, block)
      case c: Count =>
        // A count over a GroupBy counts the groups, so the GroupBy stays nested
        if block.accepts(aggOp(block, c)) then
          relation(c.child, block.copy(selectItems = c.selectItems, aggregated = true))
        else
          nestedSelect(c, block)
      case s: Selection if isAggregation(s) =>
        aggregation(s, block, s, block, accepted = block.accepts(aggOp(block, s)))
      case s: Selection
          if !(
            sortedWindows(s) eq s
          ) =>
        relation(sortedWindows(s), block)
      case s: Selection =>
        val items = selectItemsOf(s)
        val op    =
          if items.exists(hasWindow) then
            FoldOp.Window(
              whereOnPartitions(block, items, s.child),
              inputOrderScopeSafe(block, items, s.child)
            )
          else
            FoldOp.Project(
              whereScopeSafe(block, items, s.child) && inputOrderScopeSafe(block, items, s.child)
            )
        if block.accepts(op) then
          s.child match
            case g @ (_: GroupBy | Filter(_: GroupBy, _, _)) =>
              // The columns of the GroupBy are named by a select list of its own
              nestedSelect(g, block.copy(selectItems = items))
            case _ =>
              relation(s.child, block.copy(selectItems = items))
        else
          // Start a new SQLBlock with the given select items
          val r = relation(s, SQLBlock())(using InSubQuery)
          // Wrap with a SELECT statement
          selectAll(derivedTable(r, s, block), block)
      case r: RawSQL if block.isEmpty && sc == InNamedFromClause =>
        indentedParen(expr(r.sqlExpr))
      case r: RawSQL if block.isEmpty && sc.inFromClause =>
        derivedTable(indentedParen(expr(r.sqlExpr)))
      case r: RawSQL =>
        selectExpr(expr(r.sqlExpr))
      case f: FileScan if f.texts.nonEmpty =>
        checkRemoteAccess(f)
        val name = expr(NameExpr.quotedName(f.tableName))
        selectAll(group(wl(tableInput(f), "as", name)), block)
      case t: TableInput =>
        checkRemoteAccess(t)
        selectAll(tableInput(t), block)
      case u: Unnest =>
        selectAll(unnest(u), block)
      case v: Values =>
        // VALUES in FROM clause needs parentheses
        v.relationType match
          case s: SchemaType if s.isFullyNamed =>
            // VALUES with alias and schema
            val alias = NameExpr.fromString(s.typeName.name)
            selectAll(tableValue(v, Some(alias), Some(s.columnTypes)), block)
          case _ =>
            selectAll(tableValue(v, None, None), block)
      case other =>
        combinedRelation(other, block)
    end match

  end relation

  /**
    * Aliases, braces, joins, set operations, and pivots, apart from `relation` for the size of its
    * stack frame
    */
  private def combinedRelation(r: Relation, block: SQLBlock)(using sc: SyntaxContext): Doc =
    def selectExpr(d: Doc): Doc = selectFrom(d, r, block)

    r match
      case a: AliasedRelation =>
        val tableAlias: Doc = tableAliasOf(a)

        // The subquery brings its own parentheses, and Hive rejects `((select ...)) as t`
        SqlGenerator.unbraced(a.child) match
          case r: RawSQL =>
            selectAll(group(wl(indentedParen(expr(r.sqlExpr)), "as", tableAlias)), block)
          case t: TableInput =>
            checkRemoteAccess(t)
            selectAll(group(wl(tableInput(t), "as", tableAlias)), block)
          case u: Unnest =>
            selectAll(group(wl(unnest(u), "as", tableAlias)), block)
          case v: Values =>
            // VALUES with alias needs parentheses
            selectAll(tableValue(v, Some(a.alias), columnNamesOf(a)), block)
          case child =>
            selectAll(
              group(wl(relation(child, SQLBlock())(using InSubQuery), "as", tableAlias)),
              block
            )
      case p: BracedRelation =>
        p.child match
          case _: Values | AliasedRelation(_: Values, _, _, _) =>
            // VALUES brings its own parentheses, and joins the block
            val inner = relation(p.child, block)
            if block.isEmpty then
              selectExpr(inner)
            else
              inner
          case _ if isHive && !block.isEmpty =>
            // Hive rejects `((select ...)) as t`
            selectExpr(query(p.child, SQLBlock())(using InStatement))
          case _ if isHive && sc == InFromClause =>
            derivedTable(query(p.child, SQLBlock())(using InSubQuery))
          case _ =>
            val body = query(p.child, SQLBlock())(using InSubQuery)
            selectExpr(body)
      case j: Join =>
        SqlGenerator.withoutFilteredJoins(j) match
          case same if same eq j =>
            // Append select * from (left) join (right) where ...
            val items =
              if isHive then
                withListedStars(block.selectItems, j)
              else
                block.selectItems
            selectAll(joinedInputs(j, Set.empty), block.copy(selectItems = items))
          case moved =>
            relation(moved, block)
      case s: SetOperation =>
        def setOperand(x: Relation, needsParens: Boolean): Doc =
          // Only the rule below puts an operand in parentheses, not the context of the operation
          val d = query(x, SQLBlock())(using InStatement)
          // Also below a test, which prints only its input
          val isRaw    = SqlGenerator.exposed(x, input = true).exists(_.isInstanceOf[RawSQL])
          val inParens =
            if isRaw then
              // It may end in a comment, which would take a parenthesis on its line
              indentedParen(d)
            else
              paren(d)
          val casts = SqlGenerator.textCasts(dbType, s, x)
          if casts.nonEmpty then
            // Trino doesn't cast set operation branches to a common text type as DuckDB does
            // Columns by position: a branch's names may be missing or repeated
            val fields = x.relationType.fields
            val cols   = fields.indices.map(i => Expression.newIdentifier(s"_c${i}"))
            val items  = fields
              .zipWithIndex
              .map { (f, i) =>
                val out =
                  if f.name.isEmpty then
                    cols(i)
                  else
                    Expression.newIdentifier(f.name.name)
                val c =
                  if casts.contains(i) then
                    Cast(cols(i), DataType.StringType, false, NoSpan)
                  else
                    cols(i)
                wl(expr(c), "as", expr(out))
              }
            group(
              wl("select", cl(items), "from", inParens, "as", text("t") + paren(cl(cols.map(expr))))
            )
          else if !needsParens then
            d
          else if dbType == DBType.Hive || SqlGenerator.startsWithCTE(x) || isRaw then
            // Before Hive 4.0, an operand of a set operation can't be in parentheses (HIVE-27649),
            // and Trino's can't be a WITH query, which raw SQL may be
            group(wl("select", "*", "from", inParens, "as", "t"))
          else
            inParens
          end if
        end setOperand
        val rels: List[Doc] =
          s.children.map(SqlGenerator.unbraced) match
            case Nil =>
              Nil
            case head :: tail =>
              val hd = setOperand(head, needsParens = !SqlGenerator.bindsFirst(head, s))
              val tl = tail.map(x => setOperand(x, needsParens = !SqlGenerator.bindsAfter(x, s)))
              hd :: tl
        val op  = text(s.toSQLOp)
        val sql = verticalAppend(rels, op)
        if block.isEmpty && sc.inFromClause then
          // A join input: `from a union all b join c` would join c to b alone. The alias of the
          // first branch names the result, as the rows' columns are named by it
          val alias = SqlGenerator
            .leadingAlias(s)
            .map(a => expr(a))
            .orElse(Option.when(dbType == DBType.Hive)(text("t")))
          wl(indentedParen(sql), alias.map(a => wl("as", a)))
        else
          selectExpr(sql)
      case p: Pivot => // pivot without explicit aggregations
        val pivotExpr = group(
          text("pivot") + wsOrNL +
            wl(relation(p.child, SQLBlock())(using InFromClause), "on", pivotOnExpr(p))
        )
        selectExpr(groupedPivot(pivotExpr, p))
      case u: Unpivot =>
        // TODO This is a DuckDB unpivot syntax. Support other DBMS syntax
        def unpivotExpr(): Doc =
          nest(wsOrNL + group(wl("on", cl(u.unpivotKey.targetColumns.map(expr))))) +
            nest(
              wsOrNL +
                group(
                  wl(
                    "into",
                    "name",
                    expr(u.unpivotKey.unpivotColumnName),
                    "value",
                    expr(u.unpivotKey.getValueColumnName)
                  )
                )
            )

        selectExpr(
          group(wl("unpivot", relation(u.child, SQLBlock())(using InFromClause), unpivotExpr()))
        )
      case d: Debug =>
        // Skip debug expression
        relation(d.inputRelation, block)
      case d: Dedup =>
        if block.accepts(FoldOp.Dedup) then
          relation(d.child, block.copy(isDistinct = true))
        else
          nestedSelect(d, block)
      case other =>
        appliedRelation(other, block)
    end match

  end combinedRelation

  /**
    * Samples, table functions, and descriptions, apart from `relation` for the size of its stack
    * frame
    */
  private def appliedRelation(r: Relation, block: SQLBlock)(using sc: SyntaxContext): Doc =
    def selectExpr(d: Doc): Doc = selectFrom(d, r, block)

    r match
      case s: Sample if s.method.contains(SamplingMethod.rendezvous) =>
        // A filter on the key hash, which is a function of the key values only
        val child = relation(s.child, SQLBlock())(using InFromClause)
        val body  = group(wl("select", "*", "from", child, "where", rendezvousCondition(s)))
        if sc.inFromClause then
          indentedParen(body)
        else
          selectExpr(body)
      case r: Reachable =>
        val body = indentedParen(reachable(r))
        if sc.inFromClause then
          body
        else
          selectAll(body, block)
      case u: UserTableFunctionApply =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"User-defined table function ${u
                .name} runs only on the Wvlet engine, not on ${dbType}",
            ctx.sourceLocationAt(u.span)
          )
      case s: TextSearch =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"${TextSearch.name} runs only on the Wvlet engine, not on ${dbType}: run the query " +
              "with -t wvlet",
            ctx.sourceLocationAt(s.span)
          )
      case n: Nearest =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"${Nearest.name} runs only on the Wvlet engine, not on ${dbType}: run the query " +
              "with -t wvlet",
            ctx.sourceLocationAt(n.span)
          )
      case c: ConnectedComponents =>
        // Always parenthesized: a WITH may not follow another, as in the body of a `with` query
        val body = indentedParen(connectedComponents(c))
        if sc.inFromClause then
          body
        else
          selectAll(body, block)
      case s @ Sample(_, _, Rows(n), _, _, _) if dbType == DBType.Trino =>
        // Trino's TABLESAMPLE takes only a percentage, so draw the rows by a random order
        val child = relation(s.child, SQLBlock())(using InFromClause)
        val body  = group(
          wl("select", "*", "from", child, "order by", "random()", "limit", text(n.toString))
        )
        // Keep the input's name visible to the operators after the sample
        val alias =
          s.child match
            case a: AliasedRelation =>
              Some(expr(a.alias))
            case t: (TableRef | TableScan) if sc.inFromClause =>
              JoinInput.visibleName(t).map(n => text(sqlName(NameExpr.quotedName(n))))
            case _ =>
              None
        if sc.inFromClause then
          wl(indentedParen(body), alias.map(a => wl("as", a)))
        else if alias.nonEmpty && !block.isEmpty then
          selectAll(wl(indentedParen(body), "as", alias), block)
        else
          selectExpr(body)
      case s: Sample =>
        // TABLESAMPLE would apply to the last table of the join
        val samplesJoin   = SqlGenerator.printsAsJoin(s.child)
        val samplesSelect =
          dbType match
            case DBType.DuckDB | DBType.InMemory | DBType.Wvlet =>
              true
            case _ =>
              false
        val child =
          val c = relation(s.child, SQLBlock())(using InFromClause)
          if !samplesJoin || samplesSelect then
            c
          else if dbType == DBType.Trino then
            paren(c)
          else
            derivedTable(indentedParen(wl("select", "*", "from", c)))
        val samplingMethod =
          s.method.getOrElse(reservoir) match
            case SamplingMethod.reservoir if dbType == DBType.Trino =>
              // Trino has only bernoulli and system
              SamplingMethod.bernoulli
            case m =>
              m

        val body: Doc =
          // Both Trino and DuckDB support TABLESAMPLE in FROM clause, but with different percentage format
          val percentage =
            s.size match
              case Rows(n) if samplingMethod != SamplingMethod.reservoir =>
                // A number alone is a percentage for some readers
                text(s"${n} rows")
              case Rows(n) =>
                text(s"${n}")
              case Percentage(p) if dbType == DBType.DuckDB =>
                // DuckDB: TABLESAMPLE BERNOULLI(5%) - percentage with % sign
                text(s"${plainNumber(p)}%")
              case Percentage(p) =>
                // Default for other databases (including Trino) - percentage without % sign
                text(plainNumber(p))
              case PercentageExpr(e) =>
                expr(e)

          val sample = wl(text(samplingMethod.toString), paren(percentage))
          if samplesJoin && samplesSelect then
            // Applies to the rows of FROM, before WHERE, and keeps the names of the joined tables
            val size =
              s.size match
                case Rows(n) =>
                  text(s"${n} rows")
                case _ =>
                  percentage
            selectAll(
              child,
              block,
              sample = Some(wl("using sample", text(samplingMethod.toString), paren(size)))
            )
          else if sc.inFromClause then
            group(wl(child, "tablesample", sample))
          else
            // TODO: Use reservoir_sample in td-trino:
            //   group(wl("select", cl("*", s"reservoir_sample(${n}) over()"), "from", child))
            group(wl("select", "*", "from", child, "tablesample", sample))
        end body

        if sc.inFromClause || samplesJoin && samplesSelect then
          body
        else
          selectExpr(body)
      case t: TestRelation =>
        // Skip test expression
        relation(t.inputRelation, block)
      case s: SelectAsAlias =>
        // Just generate the inner bodSQL
        relation(s.child, block)
      case d: Describe =>
        // TODO: Compute schema only from local DataType information without using connectors
        // Trino doesn't support nesting describe statement, so we need to generate raw values as SQL
        val fields = d.child.relationType.fields

        val sql: Doc =
          if fields.isEmpty then
            wl(
              "select",
              cl(
                // empty values
                "'' as column_name",
                "'' as column_type"
              ),
              "limit 0"
            )
          else
            val values = cl(
              fields.map { f =>
                paren(
                  cl(
                    text(dbType.stringLiteral(f.name.name)),
                    text(dbType.stringLiteral(f.dataType.typeName.toString))
                  )
                )
              }
            )
            wl(
              "select * from",
              Option.when(isHive)("table"),
              paren(wl("values", values)),
              "as table_schema(column_name, column_type)"
            )
        selectExpr(sql)
      case other =>
        catalogRelation(other, block)
    end match

  end appliedRelation

  /** SHOW statements and what is left, apart from `relation` for the size of its stack frame */
  private def catalogRelation(r: Relation, block: SQLBlock)(using sc: SyntaxContext): Doc =
    def selectExpr(d: Doc): Doc = selectFrom(d, r, block)

    r match
      case r: RelationInspector =>
        // Skip relation inspector
        // TODO Dump output to the file logger
        relation(r.child, block)
      case s: Show if s.showType == ShowType.tables && !isHive =>
        val cond = List.newBuilder[Expression]

        var inCatalog: Option[String] = None
        var schema: Option[String]    = defaultOf(_.schema)

        s.inExpr match
          case i: Identifier if i.nonEmpty =>
            schema = Some(i.leafName)
          case DotRef(q: Identifier, name, _, _) =>
            inCatalog = Some(q.leafName)
            schema = Some(name.leafName)
          case _ =>

        val baseSql: Doc = wl(
          "select",
          "table_name as name",
          "from",
          informationSchema("tables", inCatalog)
        )
        inCatalog
          .orElse(defaultOf(_.catalog))
          .foreach { c =>
            cond +=
              Eq(
                UnquotedIdentifier("table_catalog", NoSpan),
                StringLiteral.fromString(c, NoSpan),
                NoSpan
              )
          }
        schema.foreach { s =>
          cond +=
            Eq(
              UnquotedIdentifier("table_schema", NoSpan),
              StringLiteral.fromString(s, NoSpan),
              NoSpan
            )
        }
        s.likePattern
          .foreach { p =>
            cond += Like(UnquotedIdentifier("table_name", NoSpan), p, None, NoSpan)
          }

        val conds = cond.result()
        val body  =
          if conds.size == 0 then
            baseSql
          else
            wl(baseSql, "where", expr(Expression.concatWithAnd(conds)))

        val sql = wl(body, "order by name")

        selectExpr(sql)
      case s: Show if s.showType == ShowType.schemas && !isHive =>
        val inCatalog: Option[String] =
          s.inExpr match
            case i: Identifier if i.nonEmpty =>
              Some(i.leafName)
            case _ =>
              None
        val baseSql: Doc = wl(
          "select",
          cl(s"catalog_name as ${dbType.identifierQuote("catalog")}", "schema_name as name"),
          "from",
          informationSchema("schemata", inCatalog)
        )
        val cond = List.newBuilder[Expression]

        inCatalog
          .orElse(defaultOf(_.catalog))
          .foreach { c =>
            cond +=
              Eq(
                UnquotedIdentifier("catalog_name", NoSpan),
                StringLiteral.fromString(c, NoSpan),
                NoSpan
              )
          }
        s.likePattern
          .foreach { p =>
            cond += Like(UnquotedIdentifier("schema_name", NoSpan), p, None, NoSpan)
          }
        val conds = cond.result()
        val body  =
          if conds.size == 0 then
            baseSql
          else
            wl(baseSql, "where", expr(Expression.concatWithAnd(conds)))

        val sql = wl(body, "order by name")
        selectExpr(sql)
      case s: Show
          if (
            s.showType == ShowType.catalogs || s.showType == ShowType.databases
          ) && !isHive =>
        val baseQuery = List(
          group(wl("select distinct", "catalog_name as name")),
          // Each catalog of Trino has its own information_schema, which lists only that one
          group(
            wl(
              "from",
              if dbType == DBType.Trino then
                "system.metadata.catalogs"
              else
                "information_schema.schemata"
            )
          )
        )
        val queryWithFilter =
          baseQuery ++
            s.likePattern
              .map { pattern =>
                group(wl("where", "catalog_name", "like", expr(pattern)))
              }
        val sql = lines(queryWithFilter :+ group(wl("order by", "name")))
        selectExpr(sql)
      case s: Show if s.showType == ShowType.columns && !isHive =>
        val parts       = s.inExpr.nameParts.reverse
        val tableName   = parts.headOption
        val schemaName  = parts.lift(1)
        val catalogName = parts.lift(2)

        val cond = List.newBuilder[Expression]
        tableName.foreach(t =>
          cond +=
            Eq(
              UnquotedIdentifier("table_name", NoSpan),
              StringLiteral.fromString(t, NoSpan),
              NoSpan
            )
        )
        schemaName.foreach(s =>
          cond +=
            Eq(
              UnquotedIdentifier("table_schema", NoSpan),
              StringLiteral.fromString(s, NoSpan),
              NoSpan
            )
        )
        catalogName.foreach(c =>
          cond +=
            Eq(
              UnquotedIdentifier("table_catalog", NoSpan),
              StringLiteral.fromString(c, NoSpan),
              NoSpan
            )
        )
        s.likePattern
          .foreach { p =>
            cond += Like(UnquotedIdentifier("column_name", NoSpan), p, None, NoSpan)
          }

        // The parts that the name leaves out are those of the connection, which the access check
        // takes too: other schemas and databases may have a table of this name
        def sameName(column: String, value: String): Doc = text(
          s"lower(${column}) = lower(${value})"
        )
        val connectionSchema =
          Option.when(
            tableName.isDefined && schemaName.isEmpty && !(
              ctx eq Context.NoContext
            )
          ) {
            val schema =
              if ctx.isConnectionSchemaKnown then
                dbType.stringLiteral(ctx.connectionSchema)
              else if dbType == DBType.Trino then
                "current_schema"
              else
                "current_schema()"
            sameName("table_schema", schema)
          }
        // In any case: DuckDB gives the name as `use` wrote it
        val connectionDatabase =
          Option.when(tableName.isDefined && catalogName.isEmpty && dbType == DBType.DuckDB)(
            text("lower(table_catalog) in (lower(current_database()), 'temp')")
          )

        val conds = cond.result()
        val all   =
          Option.when(conds.nonEmpty)(expr(Expression.concatWithAnd(conds))).toList ++
            connectionSchema ++ connectionDatabase
        val wherePart =
          if all.isEmpty then
            empty
          else
            group(wl("where", all.reduceLeft((a, b) => wl(a, "and", b))))

        val sql = lines(
          List(
            group(wl("select", cl("column_name", "data_type", "is_nullable", "column_default"))),
            group(wl("from", informationSchema("columns", catalogName))),
            wherePart,
            group(wl("order by", "ordinal_position"))
          )
        )
        selectExpr(sql)
      case s: Show if s.showType == ShowType.models =>
        // TODO: Show models should be handled outside of GenSQL
        val noText =
          if isHive then
            "cast(null as string)"
          else
            "cast(null as varchar)"
        // Collect all models from all contexts, then deduplicate by name (keeping the most recent)
        val allModels = ctx
          .global
          .getAllContexts
          .flatMap { ctx =>
            ctx
              .compilationUnit
              .knownSymbols
              .map(_.symbolInfo)
              .collect { case m: ModelSymbolInfo =>
                m
              }
          }

        // Of the definitions of a name, show the one that a query finds
        val modelsByName                      = allModels.groupBy(_.name.name)
        val models: Seq[ListMap[String, Any]] = modelsByName
          .values
          .map(ms =>
            ctx
              .global
              .symbolIndex
              .findFirstAnywhere(ms.head.name)
              .flatMap(e => ms.find(_.symbol eq e.symbol))
              .getOrElse(ms.head)
          )
          .toSeq
          .map { m =>
            val e = ListMap.newBuilder[String, Any]
            e += "name" -> dbType.stringLiteral(m.name.name)

            // model argument types
            val t                   = m.symbol.tree
            val description: String =
              if t.comments.isEmpty then
                "''"
              else
                val desc: String =
                  t.comments
                    .map(
                      // Exclude comments
                      _.str
                        .trim
                        .stripPrefix("---")
                        .stripPrefix("--")
                        .stripSuffix("---")
                        .stripSuffix("--")
                    )
                    .mkString("\n")
                    .trim
                stringLiteral(StringLiteral.fromString(desc, NoSpan))

            m.symbol.tree match
              case md: ModelDef if md.params.nonEmpty =>
                val args: String = md
                  .params
                  .map(arg => s"${arg.name}:${arg.dataType.typeDescription}")
                  .mkString(", ")
                e += "args" -> dbType.stringLiteral(args)
              case _ =>
                e += "args" -> noText

            e += "description" -> description

            // package_name
            if !m.owner.isNoSymbol && m.owner != ctx.global.defs.RootPackage &&
              !m.owner.name.isEmpty
            then
              e += "package_name" -> dbType.stringLiteral(m.owner.name.toString)
            else
              e += "package_name" -> noText

            e.result()
          }

        val modelValues = cl(
          models.map { x =>
            group(
              paren(
                cl(
                  x("name"),
                  x.getOrElse("args", ""),
                  x.getOrElse("description", ""),
                  x.getOrElse("package_name", "")
                )
              )
            )
          }
        )

        val sql =
          if modelValues.isEmpty then
            wl(
              "select",
              cl(
                s"${noText} as name",
                s"${noText} as args",
                s"${noText} as description",
                s"${noText} as package_name"
              ),
              "limit 0"
            )
          else
            wl(
              "select",
              "*",
              "from",
              Option.when(isHive)("table"),
              paren(wl("values", cl(modelValues))),
              "as",
              s"${dbType.namePart("__models")}(name, args, description, package_name)"
            )

        selectExpr(sql)
      case s: Show if s.showType == ShowType.functions =>
        // SHOW FUNCTIONS - database-specific implementation
        dbType match
          case DBType.DuckDB =>
            // DuckDB uses duckdb_functions() function
            val sql = wl(
              "select",
              cl("function_name as name", "description"),
              "from",
              "duckdb_functions()",
              s.likePattern.map(p => wl("where", "function_name", "like", expr(p))),
              "order by name"
            )
            selectExpr(sql)
          case DBType.Trino =>
            // Trino supports SHOW FUNCTIONS directly
            val sql = wl("show functions", s.likePattern.map(p => wl("like", expr(p))))
            selectExpr(sql)
          case _ =>
            // Fallback for other databases - return empty result with proper schema
            val sql = wl(
              "select",
              "cast(null as varchar) as name,",
              "cast(null as varchar) as description",
              "where false"
            )
            selectExpr(sql)
      case s: Show if s.showType == ShowType.createView =>
        wl("show", "create", "view", expr(s.inExpr))
      case s: Show if s.showType == ShowType.createTable =>
        dbType match
          case DBType.Trino =>
            val tableName = sqlName(s.inExpr)
            selectExpr(wl("show create table", tableName))
          case _ =>
            notSupported("SHOW CREATE TABLE")
      case s: Show if s.showType == ShowType.createSchema =>
        dbType match
          case DBType.Trino =>
            val schemaName = sqlName(s.inExpr)
            selectExpr(wl("show create schema", schemaName))
          case _ =>
            notSupported("SHOW CREATE SCHEMA")
      case s: Show if s.showType == ShowType.createMaterializedView =>
        dbType match
          case DBType.Trino =>
            val viewName = sqlName(s.inExpr)
            selectExpr(wl("show create materialized view", viewName))
          case _ =>
            notSupported("SHOW CREATE MATERIALIZED VIEW")
      case s: Show if s.showType == ShowType.createFunction =>
        dbType match
          case DBType.Trino =>
            val functionName = sqlName(s.inExpr)
            selectExpr(wl("show create function", functionName))
          case _ =>
            notSupported("SHOW CREATE FUNCTION")
      case s: Show if s.showType == ShowType.grants =>
        dbType match
          case DBType.Trino =>
            val sql =
              if s.inExpr != EmptyName then
                val objectName = sqlName(s.inExpr)
                wl("show grants on", objectName)
              else
                wl("show grants")
            selectExpr(sql)
          case _ =>
            notSupported("SHOW GRANTS")
      case s: Show if s.showType == ShowType.stats =>
        dbType match
          case DBType.Trino =>
            val tableName = sqlName(s.inExpr)
            selectExpr(wl("show stats for", tableName))
          case _ =>
            notSupported("SHOW STATS FOR")
      case s: Show if s.showType == ShowType.versions =>
        notSupported("SHOW VERSIONS")
      case s: Show if s.showType == ShowType.log =>
        notSupported("SHOW LOG")
      case s: Show if s.showType == ShowType.subscriptions =>
        notSupported("SHOW SUBSCRIPTIONS")
      case s: Show if s.showType == ShowType.branches =>
        dbType match
          case DBType.Trino =>
            val sql =
              if s.inExpr != EmptyName then
                val tableName = sqlName(s.inExpr)
                wl("show branches from table", tableName)
              else
                wl("show branches")
            selectExpr(sql)
          case _ =>
            notSupported("SHOW BRANCHES")
      case s: Show if s.showType == ShowType.currentRoles =>
        dbType match
          case DBType.Trino =>
            val sql =
              if s.inExpr != EmptyName then
                val catalog = sqlName(s.inExpr)
                wl("show current roles from", catalog)
              else
                wl("show current roles")
            selectExpr(sql)
          case _ =>
            notSupported("SHOW CURRENT ROLES")
      case s: Show if s.showType == ShowType.roleGrants =>
        dbType match
          case DBType.Trino =>
            val sql =
              if s.inExpr != EmptyName then
                val catalog = sqlName(s.inExpr)
                wl("show role grants from", catalog)
              else
                wl("show role grants")
            selectExpr(sql)
          case _ =>
            notSupported("SHOW ROLE GRANTS")
      case s: Show if s.showType == ShowType.session =>
        dbType match
          case DBType.Trino =>
            selectExpr(wl("show session"))
          case _ =>
            notSupported("SHOW SESSION")
      case lv: LateralView =>
        // Hive LATERAL VIEW syntax
        val child               = relation(lv.child, SQLBlock())(using InFromClause)
        val lateralViewKeywords =
          if lv.isOuter then
            "lateral view outer"
          else
            "lateral view"
        val lateralViewExpr = group(
          wl(
            child,
            lateralViewKeywords,
            cl(lv.exprs.map(expr)),
            expr(lv.tableAlias),
            Option.when(lv.columnAliases.nonEmpty)(wl("as", cl(lv.columnAliases.map(expr))))
          )
        )
        selectAll(lateralViewExpr, block)
      case m: ModelScan =>
        // An unexpanded model reference must not reach the generic fallback below, which would
        // re-dispatch the same leaf node forever. Print the model name as a table reference;
        // executing the SQL then reports a clear missing-table error
        warn(s"Unexpanded model reference in SQL generation: ${m.name.fullName}")
        selectAll(text(m.name.fullName), block)
      case p: PartialQueryApply =>
        // The Typer inlines every partial query or reports it as missing, so reaching here is a
        // compiler bug. Fail instead of re-dispatching the same leaf node forever below
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(
            s"Unresolved partial query: ${p.partialQueryRef.leafName}",
            ctx.sourceLocationAt(p.span)
          )
      case s: Show =>
        notSupported(s"SHOW ${s.showType}")
      case r: Relation if block.isEmpty =>
        // Rendering it again as a nested relation would come back here forever
        unsupportedNode(r.nodeName, r.span)
      case r: Relation if isHive || SqlGenerator.nameReadBy(r, block).nonEmpty =>
        // Hive rejects `((select ...)) as t`
        selectExpr(relation(r, SQLBlock())(using InStatement))
      case r: Relation =>
        selectExpr(
          // Start a new nested SQLBlock
          indentedParen(relation(r, SQLBlock())(using InStatement))
        )
//      case other =>
//        unsupportedNode(s"relation ${other.nodeName}", other.span)
    end match

  end catalogRelation

  /**
    * Fold an aggregation into `merged` (the block with any DISTINCT of `node` applied) when
    * `accepted`, or render `node` as a nested SELECT of `block`. The select list must stay in the
    * block of its GROUP BY, so the aggregation, its GroupBy, and a HAVING filter in between join a
    * block together
    */
  private def aggregation(
      s: Selection,
      merged: SQLBlock,
      node: Relation,
      block: SQLBlock,
      accepted: Boolean
  )(using sc: SyntaxContext): Doc =
    if accepted then
      val (items, input)                        = aggregationItems(s, merged.orderBy)
      def keysOf(g: GroupBy): List[GroupingKey] = g
        .groupingKeys
        .map(writeOutSelectedKey(_, s.selectItems, g.child))
      s.child match
        case g: GroupBy =>
          relation(
            input,
            merged.copy(
              selectItems = items,
              orderBy = groupSortKeys(merged.orderBy, g, items),
              groupingKeys = keysOf(g),
              groupByDistinct = g.distinct
            )
          )
        case Filter(g: GroupBy, cond, span) =>
          val h = sortedHaving(Filter(g, havingOver(cond, g, s.selectItems), span), g)
          relation(
            input,
            merged.copy(
              selectItems = items,
              orderBy = groupSortKeys(merged.orderBy, g, items),
              groupingKeys = keysOf(g),
              groupByDistinct = g.distinct,
              having = h :: merged.having
            )
          )
        case _ =>
          relation(input, merged.copy(selectItems = items, aggregated = true))
    else
      nestedSelect(node, block)

  end aggregation

  /**
    * `e` over the groups of `g`, with the named keys that it reads written out: SQL can't read the
    * name of `group by <expr> as <name>`
    */
  private def readGroupingKeys(
      e: Expression,
      g: GroupBy,
      isReadable: SingleColumn => Boolean = _ => false
  ): Expression = readComputedColumns(
    e,
    namedKeys(g.groupingKeys).filterNot(isReadable),
    isOwned = isAggregateCall
  )

  /**
    * A key that names a column of the select list, `group by k select k = f(x)`, as its expression.
    * Trino and Hive read only the columns of the input in GROUP BY
    */
  private def writeOutSelectedKey(
      key: GroupingKey,
      items: List[Attribute],
      input: Relation
  ): GroupingKey =
    key match
      case k @ UnresolvedGroupingKey(_, id: Identifier, _)
          if (
            dbType == DBType.Trino || dbType == DBType.Hive
          ) && isUnknownTo(id, input) =>
        items.filter(SqlGenerator.outputName(_).exists(_.equalsIgnoreCase(id.leafName))) match
          case List(item @ SingleColumn(_, e, _)) if !SqlGenerator.passesThrough(item) =>
            k.copy(child = e)
          case _ =>
            k
      case other =>
        other

  private def isUnknownTo(id: Identifier, input: Relation): Boolean =
    val columns = input.relationType
    columns.isResolved && columns.fields.nonEmpty &&
    !columns.fields.exists(_.name.name.equalsIgnoreCase(id.leafName))

  /** `keys` over the groups of `g`, except for the names of the select list `items` */
  private def groupSortKeys(keys: List[SortItem], g: GroupBy, items: List[Attribute])(using
      SyntaxContext
  ): List[SortItem] =
    if g.isSql || keys.isEmpty then
      keys
    else
      val names = items.flatMap(SqlGenerator.outputName(_)).map(_.toLowerCase).toSet
      keys.map { k =>
        k.sortKey match
          case i: Identifier if names.contains(i.leafName.toLowerCase) =>
            k
          case key =>
            k.copy(sortKey = sortedHaving(Filter(g, key, NoSpan), g).filterExpr)
      }

  /** `having` with the order of a sorted input in its aggregates that depend on it */
  private def sortedHaving(having: Filter, g: GroupBy)(using SyntaxContext): Filter =
    if g.isSql then
      having
    else
      val cond = having.filterExpr
      if readsGroup(cond, g) then
        val (rows, input) = groupedRows(g.child)
        having.copy(filterExpr = groupValue(cond, g, rows, input.order))
      else if OrderedAggregates.isIn(cond) then
        having.copy(filterExpr = OrderedAggregates.sorted(cond, rowsBelow(g.child).order, dbType))
      else
        having

  /**
    * `selected` over the groups of `g`, and the input that they and the conditions `having` read:
    * `_` is the rows of the group, and `price`, a column that isn't a key, the list of its values.
    * The lists, and the aggregates that depend on it, keep the order of a sorted input
    */
  private def groupedItems(selected: List[Attribute], g: GroupBy, having: List[Expression])(using
      sc: SyntaxContext
  ): (List[Attribute], Relation) =
    val items     = GroupedRows.expandStars(selected, g, textOf(_))
    val values    = items ++ having
    val readsRows = !g.isSql && values.exists(readsGroup(_, g))
    if readsRows && !returnsGroupedRows then
      groupedRowsNotSupported(g)
    if g.isSql || (!readsRows && !values.exists(OrderedAggregates.isIn)) then
      (items, g.child)
    else
      val (rows, input) =
        if values.exists(GroupedRows.readsRowList) then
          groupedRows(g.child)
        else
          (NullLiteral(NoSpan), rowsBelow(g.child))
      if !readsRows && input.order.isEmpty then
        (items, g.child)
      else
        val lists = items.map {
          case c: SingleColumn if readsGroup(c, g) =>
            val value = groupValue(c.expr, g, rows, input.order)
            if c.nameExpr.nonEmpty then
              c.copy(expr = value)
            else
              val name =
                c.expr match
                  case _: ContextInputRef =>
                    GroupedRows.ColumnName
                  case column: (Identifier | DotRef) =>
                    column.leafName
                  case e =>
                    textOf(e)
              c.copy(nameExpr = NameExpr.fromString(name), expr = value)
          case item =>
            OrderedAggregates.sorted(item, input.order, dbType)
        }
        (lists, input.child)
    end if

  end groupedItems

  /** The rows below a `group by`, with the columns that carry their structs and their order */
  private def rowsBelow(child: Relation)(using sc: SyntaxContext): GroupedRows.Source = GroupedRows
    .sourceOf(
      child,
      new GroupedRows.SqlColumns:
        override def selectWith(s: Selection, in: Relation, columns: List[Attribute]): Relation =
          Project(in, GroupedRows.selectAlso(selectItemsOf(s), columns), s.span)
        override def structOf(in: JoinRow.Input, columns: List[JoinRow.Column]): Expression =
          structOfInput(in, columns)
    )

  private def aggregateCall(
      name: String,
      arg: Expression,
      order: List[SortItem] = Nil
  ): Expression = FunctionApply(
    NameExpr.fromString(name),
    List(FunctionArg(None, arg, false, order, NoSpan)),
    None,
    None,
    None,
    NoSpan
  )

  /** Whether `e` over the groups of `g` reads more than keys and aggregates */
  private def readsGroup(e: Expression, g: GroupBy)(using SyntaxContext): Boolean =
    var reads = false
    val value =
      e match
        case c: SingleColumn =>
          c.expr
        case other =>
          other
    val found = NullLiteral(NoSpan)
    readGroup(
      value,
      g,
      () =>
        reads = true
        found
      ,
      _ =>
        reads = true
        found
      ,
      identity
    )
    // `group by x select x = n` names a column that the key reads
    val isKeyColumn =
      e match
        case c: SingleColumn if reads =>
          val keys = GroupedRows.GroupKeys(g, textOf(_))
          SqlGenerator.outputName(c).exists(keys.isSelectAlias)
        case _ =>
          false
    reads && !isKeyColumn

  end readsGroup

  /** The value of `e` in each group of `g`, whose rows are `rows` in the order of `order` */
  private def groupValue(e: Expression, g: GroupBy, rows: Expression, order: List[SortItem])(using
      SyntaxContext
  ): Expression = readGroup(
    e,
    g,
    () => aggregateCall(listFunction, rows, order),
    c => aggregateCall(listFunction, c, order),
    a => OrderedAggregates.sorted(a, order, dbType)
  )

  private def readGroup(
      e: Expression,
      g: GroupBy,
      rowsOf: () => Expression,
      listOf: Expression => Expression,
      aggregateOf: Expression => Expression
  )(using SyntaxContext): Expression =
    lazy val keys    = GroupedRows.GroupKeys(g, textOf(_))
    lazy val columns = g.child.relationType.fields.map(_.name.name.toLowerCase).toSet
    GroupedRows.readGroup(
      e,
      keys.nameOf(_).isDefined,
      c => columns.contains(c.leafName.toLowerCase),
      rowsOf,
      listOf,
      aggregateOf
    )

  /** The keys whose names are not those of the columns they read */
  private def namedKeys(groupingKeys: List[GroupingKey]): List[SingleColumn] = groupingKeys
    .collect {
      case k: UnresolvedGroupingKey if k.name.nonEmpty =>
        SingleColumn(k.name, k.child, k.span)
    }
    .filterNot(passesThrough)

  /**
    * A HAVING condition over the groups of `g`, in a SELECT with `items` (empty for all columns).
    * DuckDB reads `n` of `select n + 1 as n ... having n > 1` from the select list, also when an
    * input column has the name
    */
  private def havingOver(cond: Expression, g: GroupBy, items: List[Attribute]): Expression =
    if dbType != DBType.DuckDB then
      readGroupingKeys(cond, g)
    else
      def isOutput(key: SingleColumn): Boolean =
        items.isEmpty ||
          items.exists {
            case item @ SingleColumn(_, e, _) =>
              SqlGenerator.outputName(item).exists(_.equalsIgnoreCase(key.nameExpr.leafName)) && (
                e match
                  case id: Identifier =>
                    id.leafName.equalsIgnoreCase(key.nameExpr.leafName)
                  case k: GroupingKey =>
                    k.child == key.expr
                  case other =>
                    other == key.expr
              )
            case _ =>
              false
          }
      val aliases =
        items.filterNot(passesThrough).flatMap(SqlGenerator.outputName).map(_.toLowerCase).toSet
      val read = referencedNames(cond)
      namedKeys(g.groupingKeys)
        .filter(k => read.contains(k.nameExpr.leafName.toLowerCase) && !isOutput(k))
        .flatMap(k => referencedNames(k.expr).intersect(aliases))
        .headOption
        .foreach { name =>
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"DuckDB can't filter groups by a key that reads the column ${name}, since the " +
                s"select list has another ${name}: use a different name in the select",
              ctx.sourceLocationAt(cond.span)
            )
        }
      readGroupingKeys(cond, g, isReadable = isOutput)

  /**
    * The names of the columns of `r` when it is the rows of a `group by` without a select, or an
    * operator that keeps their columns: the type of `r` doesn't list what [[defaultGroupItems]]
    * carries
    */
  private def groupColumns(r: Relation)(using sc: SyntaxContext): Option[List[String]] =
    r match
      case g: GroupBy if returnsGroupedRows || !g.inputRelationType.hasUnknownColumns =>
        Some(defaultGroupItems(g)._1.map(_.nameExpr.leafName))
      case f: FilteringRelation if !f.isInstanceOf[Selection] =>
        groupColumns(f.child)
      case a: AddColumnsToRelation =>
        groupColumns(a.child).map { names =>
          val (existing, added) = AddedColumns.names(a.child.relationType, names, a.newColumns)
          existing ++ added
        }
      case p: PrependColumnsToRelation =>
        groupColumns(p.child).map { names =>
          val (existing, added) = AddedColumns.names(p.child.relationType, names, p.newColumns)
          added ++ existing
        }
      case s @ (_: ExcludeColumnsFromRelation | _: RenameColumnsFromRelation | _: ShiftColumns) =>
        groupColumns(s.children.head.asInstanceOf[Relation]).map(names =>
          editedColumns(s, names.map(InputColumn(_))).map((c, to) => to.fold(c.name)(_.leafName))
        )
      case _ =>
        None

  private def hasOpenAliases(r: Relation): Boolean = GenSQL.hasOpenAliases(r, dbType)(using ctx)

  /** The columns that exclude, rename, or shift keeps of `columns`, in order, with new names */
  private def editedColumns(
      s: Relation,
      columns: List[InputColumn]
  ): List[(InputColumn, Option[NameExpr])] =
    s match
      case e: ExcludeColumnsFromRelation =>
        e.keep(columns)(_.name).map(_ -> None)
      case r: RenameColumnsFromRelation =>
        val newNames = r.newNames(columns)
        columns.zipWithIndex.map((c, i) => c -> newNames.get(i))
      case m: ShiftColumns =>
        m.shift(columns).map(columns(_) -> None)
      case _ =>
        columns.map(_ -> None)

  /** The columns that a rename or a shift names, which have to be found and unambiguous */
  private def editedNames(s: Selection): List[NameExpr] =
    s match
      case r: RenameColumnsFromRelation =>
        r.renames.map(_._1)
      case m: ShiftColumns =>
        m.shiftItems
      case _ =>
        Nil

  private def checkEditedNames(s: Selection, columns: List[InputColumn]): Unit =
    val names = editedNames(s)
    InputColumn.checkAmbiguity(names, columns, ctx.sourceLocationAt(_))
    InputColumn.checkQualifiedNames(names, columns, ctx.sourceLocationAt(_))

  /**
    * The items of exclude, rename, or shift, when a column it keeps can't be read by its name:
    * another one has the same name, or only the target names it, such as a value of a pivot. They
    * use star modifiers, or qualified names if the dialect has no such modifier. None if all
    * columns can be read by name, or neither form works
    *
    * @param isGrouped
    *   whether `columns` are those of a `group by`, whose column `_` has the rows
    */
  private def starItems(
      s: Selection,
      child: Relation,
      columns: List[InputColumn],
      kept: List[(InputColumn, Option[NameExpr])],
      isGrouped: Boolean
  ): Option[List[Attribute]] =
    val isPivoted              = AddedColumns.isPivoted(child)
    def isRows(c: InputColumn) = isGrouped && c.name == GroupedRows.ColumnName
    val hasNames               =
      !isPivoted && !columns.exists(c => AddedColumns.isPlaceholder(c.name) && !isRows(c))
    val items = editedNames(s)
    // DuckDB ignores a name in `* rename` that isn't there, or that a subquery hides
    if hasNames then
      InputColumn.checkQualifiedNames(items, columns, ctx.sourceLocationAt(_))
    val listable = hasNames && kept.map(_._1.name.toLowerCase).distinct.size == kept.size
    // The target rejects a modifier for a column that isn't there
    def isKnown(i: NameExpr) = !hasNames || columns.exists(_.hasName(i.leafName))
    // A qualified name is only needed, and may only be visible, when another column has the name
    def reference(i: NameExpr): NameExpr =
      i match
        case d @ DotRef(_, name: NameExpr, _, _) if columns.count(_.hasName(d.leafName)) == 1 =>
          name
        case _ =>
          i
    def isQualified = items.exists(i => InputColumn.qualifierOf(reference(i)).isDefined)
    // For the target, the qualified name of a key that a join merged is the column of one input
    def readsMergedKey = items.exists(i =>
      InputColumn.qualifierOf(reference(i)).isDefined &&
        InputColumn.positionsOf(i, columns).exists(columns(_).isMerged)
    )
    def hasQualifiedModifier = dbType.supportQualifiedStarModifiers && !readsMergedKey
    def star(operator: String, excludes: List[NameExpr], renames: List[Alias]) =
      AllColumnsWithModifiers(operator, "the input", excludes, renames, s.span)
    s match
      case _ if listable =>
        None
      case e: ExcludeColumnsFromRelation if dbType.starExcludeKeyword.isDefined =>
        val excluded = e.columnNames.distinctBy(_.leafName.toLowerCase).filter(isKnown)
        Some(List(star("exclude", excluded, Nil)))
      case r: RenameColumnsFromRelation
          if dbType.supportStarRename &&
            (!hasNames || !isQualified || (hasQualifiedModifier && child.isInstanceOf[Join])) =>
        val renames = r
          .renames
          .collect {
            case (from, to) if isKnown(from) =>
              Alias(to, reference(from), s.span)
          }
        Some(List(star("rename", Nil, renames)))
      case m: ShiftColumns
          if dbType.starExcludeKeyword.isDefined && (!isQualified || hasQualifiedModifier) =>
        val shifted = m.shiftItems.filter(isKnown).map(reference).distinctBy(_.fullName.toLowerCase)
        val moved   = shifted.map(SingleColumn(NameExpr.EmptyName, _, s.span))
        val others  = star("shift", shifted, Nil)
        Some(
          if m.isLeftShift then
            moved :+ others
          else
            others :: moved
        )
      case _ =>
        val listed = Option.when(hasNames)(qualifiedItems(s, columns, kept)).flatten
        if listed.isEmpty && hasNames && isQualified then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              "Several columns share a name, and not all of them can be qualified. " +
                "Give them different names before the join",
              ctx.sourceLocationAt(s.span)
            )
        listed
    end match

  end starItems

  /** `kept` with a qualified name for each column that shares its name, if all have one */
  private def qualifiedItems(
      s: Selection,
      columns: List[InputColumn],
      kept: List[(InputColumn, Option[NameExpr])]
  ): Option[List[Attribute]] =
    val items = kept.map { (c, to) =>
      val sameNames = columns.filter(_.hasName(c.name))
      val name      = NameExpr.quotedName(c.name, s.span)
      val reference =
        // DuckDB reads a bare name as the key that a join merged. Others report that it's ambiguous
        if sameNames.size == 1 || (c.source.isEmpty && c.isMerged) then
          Some(name)
        else
          c.source
            .filter(r => sameNames.count(_.isColumnOf(r)) == 1)
            .map(r => DotRef(NameExpr.quotedName(r, s.span), name, DataType.UnknownType, s.span))
      reference.map(SingleColumn(to.getOrElse(NameExpr.EmptyName), _, s.span))
    }
    Option.when(items.forall(_.isDefined))(items.flatten)

  /** The select list of `s`, with the columns of a `group by` below it listed by name */
  private def selectItemsOf(s: Selection)(using sc: SyntaxContext): List[Attribute] =
    // The items of exclude, rename, and shift
    def edited(child: Relation): List[Attribute] =
      val group  = groupColumns(child)
      val isOpen = group.isEmpty && child.relationType.hasOpenColumns
      // Without star modifiers, the names have to be listed, such as those of a list of aliases
      val names =
        if isOpen && dbType.starExcludeKeyword.isEmpty && !hasOpenAliases(child) then
          GenSQL.outputColumnNamesOf(child)(using ctx)
        else
          group
      val own   = InputColumn.of(child)
      val input = names
        .filterNot(ns => group.isEmpty && ns == own.map(_.name))
        .map(_.map(InputColumn(_)))
        .getOrElse(own)
      InputColumn.checkAmbiguity(editedNames(s), input, ctx.sourceLocationAt(_))
      if child.relationType.hasUnknownColumns && names.isEmpty then
        s.selectItems
      else
        val columns = editedColumns(s, input)
        starItems(s, child, input, columns, isGrouped = group.isDefined).getOrElse {
          if names.isEmpty then
            s.selectItems
          else
            columns.map((c, to) =>
              SingleColumn(to.getOrElse(NameExpr.EmptyName), NameExpr.quotedName(c.name), s.span)
            )
        }
    def placed(child: Relation, newColumns: List[Attribute]) = AddedColumns.selectItems(
      child,
      newColumns,
      columnNames = groupColumns(child).orElse(
        GenSQL.outputColumnNamesOf(child)(using ctx).filterNot(_ => hasOpenAliases(child))
      ),
      // `* replace` can't lose a column that the compiler doesn't know
      listsNames = !dbType.supportStarReplace,
      s.span
    )
    s match
      case a: AddColumnsToRelation =>
        val (existing, added) = placed(a.child, a.newColumns)
        existing ++ added
      case p: PrependColumnsToRelation =>
        val (existing, added) = placed(p.child, p.newColumns)
        added ++ existing
      case e: ExcludeColumnsFromRelation =>
        edited(e.child)
      case r: RenameColumnsFromRelation =>
        edited(r.child)
      case m: ShiftColumns =>
        edited(m.child)
      case _ =>
        s.selectItems
    end match

  end selectItemsOf

  private def readGroupingKeys(item: Attribute, g: GroupBy): Attribute =
    item match
      case c @ SingleColumn(_, _: GroupingKey, _) =>
        // `select _1`, which is the key itself
        c
      case c: SingleColumn =>
        val read = readGroupingKeys(c.expr, g)
        if read eq c.expr then
          c
        else
          c.copy(
            nameExpr =
              c.expr match
                case id: Identifier if c.nameExpr.isEmpty =>
                  id
                case _ =>
                  c.nameExpr
            ,
            expr = read
          )
      case other =>
        other

  /**
    * The condition of a rendezvous sample: non-null keys whose 64-bit hash, seeded with the
    * sample's seed, has its top [[RendezvousSampling.HashBits]] bits under the threshold of the
    * sampling rate. DuckDB (and the wvlet engine's dialect, which follows DuckDB) uses hash(seed,
    * keys...), which the engine computes the same way; Trino uses xxhash64 over the keys' text
    */
  private def rendezvousCondition(s: Sample)(using sc: SyntaxContext): Doc =
    val percentage =
      s.size match
        case SamplingSize.Percentage(p) =>
          p
        case other =>
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"rendezvous sampling of ${other} per key runs only in the wvlet engine",
              s.sourceLocation
            )
    val threshold     = RendezvousSampling.threshold(percentage)
    val keys          = s.keys.map(expr)
    val shift         = 64 - RendezvousSampling.HashBits
    val hashBits: Doc =
      dbType match
        case DBType.DuckDB | DBType.Wvlet =>
          paren(
            wl(text("hash") + paren(cl(text(s.seed.toString) :: keys)), ">>", text(s"${shift}"))
          )
        case DBType.Trino =>
          val strs =
            text(s"cast(${s.seed} as varchar)") ::
              keys.map(k => text("cast") + paren(wl(k, "as", "varchar")))
          text("bitwise_right_shift") +
            paren(
              cl(
                text("from_big_endian_64") +
                  paren(
                    text("xxhash64") +
                      paren(
                        text("to_utf8") +
                          paren(text("concat_ws") + paren(cl(text("chr(1)") :: strs)))
                      )
                  ),
                text(s"${shift}")
              )
            )
        case other =>
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(s"rendezvous sampling is not supported for ${other}", s.sourceLocation)
    val notNull = keys.map(k => wl(k, "is not null"))
    val conds   =
      if threshold <= 0 then
        List(text("false"))
      else if threshold >= (1L << RendezvousSampling.HashBits) then
        notNull
      else
        notNull :+ wl(hashBits, "<", text(threshold.toString))
    wl(conds.head :: conds.tail.flatMap(c => List(text("and"), c)))

  end rendezvousCondition

  private def filterOf(f: Filter, block: SQLBlock)(using sc: SyntaxContext): Doc =
    def addHaving(in: Relation): Doc =
      val scopeSafe =
        in match
          case g: GroupBy =>
            inputOrderScopeSafe(block, groupItems(g, block)._1, g.child)
          case _ =>
            true
      if block.accepts(FoldOp.Having(scopeSafe)) then
        val having =
          in match
            case g: GroupBy =>
              f.copy(filterExpr = havingOver(f.filterExpr, g, block.selectItems))
            case _ =>
              f
        relation(in, block.copy(having = having :: block.having))
      else
        nestedSelect(f, block)

    f.child match
      case g: GroupBy =>
        // Filter(GroupBy(...)) => Having condition
        addHaving(g)
      case _ =>
        // A filter over an aggregation stays in WHERE, and the aggregation nests:
        // `agg v.max as vmax where vmax > 10` -> select * from (select max(v) as vmax) where ...
        // As a loop, since a query may have more filters than the stack has room for
        @scala.annotation.tailrec
        def foldFilters(x: Relation, filters: List[Filter]): Doc =
          x match
            case next: Filter if !next.child.isInstanceOf[GroupBy] =>
              foldFilters(next.child, next :: filters)
            case input =>
              relation(input, block.copy(whereFilter = filters))
        foldFilters(f, block.whereFilter)

  end filterOf

  /**
    * Render `r` as a nested SELECT that becomes the FROM source of `block`
    */
  private def nestedSelect(r: Relation, block: SQLBlock)(using sc: SyntaxContext): Doc = selectAll(
    derivedTable(relation(r, SQLBlock())(using InSubQuery), r, block),
    block
  )

  /**
    * The subquery of `r` in the FROM of `block`, with the name of its table if the block reads it
    */
  private def derivedTable(subquery: Doc, r: Relation, block: SQLBlock)(using
      sc: SyntaxContext
  ): Doc =
    SqlGenerator.nameReadBy(r, block) match
      case Some(n) =>
        wl(subquery, "as", expr(n))
      case None =>
        derivedTable(subquery)

  /** A subquery in FROM, which has to have an alias in Hive */
  private def derivedTable(subquery: Doc): Doc =
    if dbType == DBType.Hive then
      wl(subquery, "as", nextSubqueryAlias())
    else
      subquery

  /**
    * A selection whose select list aggregates: Agg, or a `select` directly over a GroupBy (with or
    * without a HAVING filter in between). Others, such as `add`, keep the columns of the GroupBy
    */
  private def isAggregation(s: Selection): Boolean =
    s match
      case _: Agg =>
        true
      case _: Project =>
        s.child match
          case _: GroupBy | Filter(_: GroupBy, _, _) =>
            true
          case _ =>
            false
      case _ =>
        false

  /**
    * Whether every WHERE conjunct of `block` can move below a projection of `input` with `items`
    */
  private def whereScopeSafe(block: SQLBlock, items: List[Attribute], input: Relation): Boolean =
    block.whereFilter.forall(f => scopeSafe(f.filterExpr, items)) && starScopeSafe(
      block,
      items,
      input
    )

  /**
    * Whether the names that `block` reads from the output of `items` over `input` mean the same
    * over `input`, as far as a star such as `c.*` in `items` goes. Above the select, `id` is the
    * column of `c`. In the input it may be a column of several tables, or the merged key of a USING
    * join
    */
  private def starScopeSafe(block: SQLBlock, items: List[Attribute], input: Relation): Boolean =
    val isStarOfOne = items.exists {
      case SingleColumn(_, DotRef(q, _: Wildcard, _, _), _) =>
        !isOnlyTable(input, q)
      case _ =>
        false
    }
    def inputType = input.relationType
    // A subquery would lose the order of the input, and the engine reports a name of two tables
    def mayNest = dbType.keepsSubqueryOrder || rowsBelow(input)(using InStatement).order.isEmpty
    def isAmbiguous(name: String): Boolean =
      isMergedKey(input, name) ||
        (
          !inputType.isResolved || inputType.hasUnknownColumns ||
            inputType.fields.count(_.name.name.equalsIgnoreCase(name)) > 1
        ) && mayNest
    !isStarOfOne || {
      val sortKeys          = block.orderBy.map(_.sortKey).filterNot(isColumnName)
      val (qualified, bare) =
        (
          block.whereFilter.map(_.filterExpr) ++ sortKeys
        ).flatMap(columnsRead(_, input)).partitionMap(identity)
      // A subquery would hide the tables that the block names
      qualified.nonEmpty || !bare.exists(isAmbiguous)
    }

  /**
    * Whether a select list with `items` may join `block` under its flow `order by`: SQL reads the
    * names inside an expression or a window of a sort key from the input of the SELECT, while the
    * flow reads the output of the select list. SQL's own ORDER BY means the input
    */
  private def inputOrderScopeSafe(
      block: SQLBlock,
      items: List[Attribute],
      input: Relation
  ): Boolean =
    block.orderReadsInput || !block.inputOrder ||
      block
        .orderBy
        .forall(k =>
          isColumnName(k.sortKey) ||
            scopeSafe(k.sortKey, items)
        ) && starScopeSafe(block, items, input)

  private def aggOp(block: SQLBlock, s: Selection)(using SyntaxContext): FoldOp = FoldOp.Agg(
    inputOrderScopeSafe(block, aggregationItems(s)._1, s.child)
  )

  /**
    * The select list of the aggregation `s`, with the named keys of its GroupBy written out, and
    * the input that it reads
    */
  private def aggregationItems(s: Selection, order: List[SortItem] = Nil)(using
      SyntaxContext
  ): (List[Attribute], Relation) =
    def itemsOver(g: GroupBy, having: List[Expression]): (List[Attribute], Relation) =
      def over(keys: List[Attribute], items: List[Attribute]): (List[Attribute], Relation) =
        val (lists, input) = groupedItems(items, g, having ++ order.map(_.sortKey))
        (keys ++ lists.map(readGroupingKeys(_, g)), input)
      s match
        case p: Project =>
          over(Nil, p.selectItems)
        case a: Agg =>
          over(a.keys, a.aggExprs)
        case _ =>
          (s.selectItems, g.child)
    s.child match
      case g: GroupBy =>
        itemsOver(g, Nil)
      case Filter(g: GroupBy, cond, _) =>
        itemsOver(g, List(cond))
      case child if s.selectItems.exists(OrderedAggregates.isIn) =>
        val rows = rowsBelow(child)
        if rows.order.isEmpty then
          (s.selectItems, child)
        else
          (s.selectItems.map(OrderedAggregates.sorted(_, rows.order, dbType)), rows.child)
      case child =>
        (s.selectItems, child)

  /**
    * Whether every WHERE conjunct of `block` can move below a projection with `items`, because it
    * keeps or drops whole partitions of every window in them
    */
  private def whereOnPartitions(block: SQLBlock, items: List[Attribute], input: Relation): Boolean =
    whereScopeSafe(block, items, input) &&
      partitionColumns(items).exists { columns =>
        block.whereFilter.forall(f => readsOnly(f.filterExpr, columns))
      }

  /**
    * The selection with the sort keys of its rows in the windows that follow the order of the input
    * rows, for a target that drops the ORDER BY of a subquery
    */
  private def sortedWindows(s: Selection): Relation =
    lazy val keys = sortKeysBelow(s.child)
    // A window in a sort key can't be in the ORDER BY of another window
    if dbType.keepsSubqueryOrder || !s.selectItems.exists(hasInputOrderedWindow) || keys.isEmpty ||
      keys.exists(k => hasWindow(k.sortKey))
    then
      s
    else
      withSortedWindows(s, keys, dbType)

  /**
    * A new ULID for every row and every lambda element: 10 Crockford base32 characters of the
    * query's Unix time in milliseconds, then 16 random ones
    */
  private def ulidSql(n: NativeExpression): String =
    def drawn(millis: String, div: String): String =
      // Lower case, as the engine writes ULIDs
      val alphabet                    = "'0123456789abcdefghjkmnpqrstvwxyz'"
      def char(index: String): String = s"substr(${alphabet}, ${index} + 1, 1)"
      val time                        =
        (
          9 to 0 by -1
        ).map { k =>
          char(s"cast((${millis} ${div} ${BigInt(32).pow(k)}) % 32 as integer)")
        }
      val random =
        (
          1 to 16
        ).map(_ => char("cast(floor(random() * 32) as integer)"))
      (
        time ++ random
      ).mkString("(", " || ", ")")

    dbType match
      case DBType.Wvlet | DBType.InMemory =>
        // The Wvlet engine has the function
        "ulid_string()"
      case DBType.DuckDB =>
        drawn("epoch_ms(current_timestamp)", "//")
      case DBType.Trino =>
        drawn("cast(floor(to_unixtime(current_timestamp) * 1000) as bigint)", "/")
      case other =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"ulid_string has no per-row form on ${other}",
            ctx.sourceLocationAt(n.span)
          )

  end ulidSql

  private def sortOp(s: Sort, block: SQLBlock): FoldOp =
    // Only DuckDB keeps the order of a subquery. Elsewhere a nested ORDER BY would give the windows
    // no order either, and lose the order of the result
    val windowsKeepOrder =
      !dbType.keepsSubqueryOrder || !block.selectItems.exists(hasInputOrderedWindow)
    val safe = windowsKeepOrder && s.orderBy.forall(k => scopeSafe(k.sortKey, block.selectItems))
    if s.orderBy.exists(hasWindow) then
      FoldOp.SortWindow(safe)
    else
      FoldOp.Sort(safe)

  /** Whether `e` is a bare column name, which ORDER BY reads from the output of the select list */
  private def isColumnName(e: Expression): Boolean =
    e match
      case p: ParenthesizedExpression =>
        isColumnName(p.child)
      case _ =>
        e.isInstanceOf[Identifier]

  /** Whether SQL evaluates a sort key of `s` over the input of the select list */
  private def readsInputOrder(s: Sort)(using SyntaxContext): Boolean =
    // `t.k` means the input's column in a flow too, unless `t` is a column with a field `k`
    def isInputColumn(e: Expression): Boolean =
      e match
        case p: ParenthesizedExpression =>
          isInputColumn(p.child)
        case DotRef(t: Identifier, _, _, _) =>
          !s.child.relationType.fields.exists(_.name.name.equalsIgnoreCase(t.leafName))
        case _ =>
          false
    computesWindows(s) ||
    !s.readsInput &&
    s.orderBy
      .map(_.sortKey)
      .exists(k =>
        !hasWindow(k) && !isColumnName(k) && !isInputColumn(k) && referencedNames(k).nonEmpty
      )

  /**
    * True if a sort key has window functions that `s` computes itself. A key that repeats a select
    * item, as SQL requires over SELECT DISTINCT, only reads that column
    */
  private def computesWindows(s: Sort)(using SyntaxContext): Boolean =
    def render(e: Expression): String = textOf(e)
    lazy val items: Set[String]       =
      s.child match
        case c: Distinct =>
          c.child
            .selectItems
            .collect { case SingleColumn(_, e, _) =>
              render(e)
            }
            .toSet
        case _ =>
          Set.empty
    s.orderBy.exists(k => hasWindow(k.sortKey) && !items.contains(render(k.sortKey)))

  /** The name in the dialect's quotes */
  private def sqlName(name: NameExpr): String = name.toSQLAttributeName(dbType.identifierQuote)

  private def tableAliasOf(alias: NameExpr, columnNames: Option[List[NamedType]])(using
      sc: SyntaxContext
  ): Doc =
    val name = expr(alias)
    columnNames match
      case Some(columns) =>
        val cols = cl(
          columns.map { c =>
            text(sqlName(NameExpr.quotedName(c.name.name)))
          }
        )
        name + paren(cols)
      case None =>
        name

  private def tableAliasOf(a: AliasedRelation)(using sc: SyntaxContext): Doc = tableAliasOf(
    a.alias,
    columnNamesOf(a)
  )

  private def columnNamesOf(a: AliasedRelation): Option[List[NamedType]] = a
    .columnNames
    .orElse(
      // A table val has column names, which its values alone don't
      a.child match
        case v: Values =>
          v.relationType match
            case s: SchemaType if s.isFullyNamed =>
              Some(s.columnTypes)
            case _ =>
              None
        case _ =>
          None
    )

  private def indented(d: Doc): Doc = nest(maybeNewline + d)

  /** Text of several lines is one literal per line, glued with chr(10), as SQL has no such text */
  private def stringLiteral(s: StringLiteral): String =
    s match
      case t: TripleQuoteString =>
        t.unquotedValue.split("\n", -1).map(dbType.stringLiteral).mkString(" || chr(10) || ")
      case _ =>
        dbType.stringLiteral(s.unquotedValue)

  private def genericLiteral(g: GenericLiteral): String =
    val name =
      if g.literalType == DataType.DurationType then
        g.literalType.sqlExpr
      else
        g.literalType.typeName.name
    // Words before a value outside parentheses could be any clause
    if !NameExpr.isPlainName(name) then
      syntaxError(s"Invalid type name: ${name}")
    g.value match
      case s: StringLiteral =>
        s"${name} ${stringLiteral(s)}"
      case v =>
        s"${name} ${v.sqlExpr}"

  /** The type in SQL. Its name can be any text in backquotes, which must not run as SQL */
  private def typeName(t: DataType): String = checkedType(t).sqlExpr

  /** Without an exponent, which databases don't read in every place */
  private def plainNumber(d: Double): String =
    BigDecimal(d).bigDecimal.stripTrailingZeros.toPlainString

  private def isStructType(t: DataType): Boolean =
    t.typeName.name.equalsIgnoreCase("row") || t.typeName.name.equalsIgnoreCase("struct")

  /** The fields of a struct type. SqlParser keeps `a int` of `row(a int)` as text */
  private def structFields(t: DataType): List[DataType] =
    if t.typeParams.exists(_.isInstanceOf[DataType.UnresolvedTypeParameter]) then
      val fields = t.typeParams.map(_.typeName.name).mkString(", ")
      DataTypeParser
        .parseWhole(s"row(${fields})")
        .getOrElse(syntaxError(s"Invalid type: ${t.typeName.name}(${fields})"))
        .typeParams
    else
      t.typeParams

  /** The clause of `properties` with a space before it, or nothing */
  def printTableProperties(properties: List[(NameExpr, Expression)]): String = tableProperties(
    properties
  )(using InStatement).map(d => s" ${formatter.render(0, d)}").getOrElse("")

  private def tableProperties(
      properties: List[(NameExpr, Expression)]
  )(using sc: SyntaxContext): Option[Doc] =
    Option.when(properties.nonEmpty) {
      if dbType == DBType.Snowflake then
        notSupported("CREATE TABLE with properties")
      if dbType == DBType.Hive then
        hiveTableProperties(properties)
      else
        // DuckDB reads the clause and tells which catalogs support it
        wl("with", paren(cl(properties.map((k, v) => wl(expr(k), "=", expr(v))))))
    }

  /** Hive has a clause of its own for the file format, and other properties are strings */
  private def hiveTableProperties(properties: List[(NameExpr, Expression)]): Doc =
    def valueOf(k: NameExpr, v: Expression): String =
      v match
        case l: Literal =>
          l.unquotedValue
        case _ =>
          notSupported(s"A table property that is no literal (${k.fullName})")
    // Hive takes any name as a property, and would ignore these without an error
    properties
      .find((k, _) => SqlGenerator.layoutOptions.contains(k.fullName.toLowerCase))
      .foreach((k, _) => notSupported(s"The table option '${k.fullName}'"))
    val (formats, others) = properties.partition(_._1.fullName.equalsIgnoreCase("format"))
    val storedAs          = formats.map { (k, v) =>
      val format = valueOf(k, v)
      if !format.matches("[A-Za-z]+") then
        notSupported(s"The table format '${format}'")
      text(s"stored as ${format.toLowerCase}")
    }
    val tblProperties =
      Option.when(others.nonEmpty) {
        val settings = others.map { (k, v) =>
          text(s"${dbType.stringLiteral(k.fullName)} = ${dbType.stringLiteral(valueOf(k, v))}")
        }
        wl("tblproperties", paren(cl(settings)))
      }
    wl(storedAs ++ tblProperties)

  /** The type in the words of the database, at every level of a nested type */
  private def castTypeName(t: DataType): String =
    // The wvlet engine and the in-memory catalog follow DuckDB, which runs their SQL
    val duckTypes = dbType == DBType.DuckDB || dbType == DBType.InMemory || dbType == DBType.Wvlet
    lazy val generic = typeName(t)
    t match
      // The generic form drops the time zone. DuckDB takes no precision with one
      case ts: DataType.TimestampType if ts.withTimeZone && duckTypes =>
        s"${ts.field.toString.toLowerCase} with time zone"
      case ts: DataType.TimestampType if ts.withTimeZone =>
        t.toString
      // The parser keeps a nested type as text
      case p: DataType.UnresolvedTypeParameter if p.typeName.name.exists("(<[ ".contains(_)) =>
        DataTypeParser.parseWhole(p.typeName.name).map(castTypeName).getOrElse(generic)
      case p: DataType.UnresolvedTypeParameter if dbType == DBType.Trino =>
        DataTypeParser.parseWhole(p.typeName.name) match
          case Some(named @ (DataType.StringType | DataType.FloatType)) =>
            castTypeName(named)
          case _ =>
            generic
      // DuckDB's list and array types, nested ones too: INT[], VARCHAR[3], INT[][]
      case a: DataType.FixedSizeArrayType if duckTypes =>
        s"${castTypeName(a.elemType)}[${a.size}]"
      case a: DataType.ArrayType if duckTypes =>
        s"${castTypeName(a.elemType)}[]"
      case a: DataType.ArrayType if dbType == DBType.Hive =>
        s"array<${castTypeName(a.elemType)}>"
      case a: DataType.ArrayType if dbType == DBType.Trino =>
        s"array(${castTypeName(a.elemType)})"
      case m: DataType.MapType if dbType == DBType.Hive =>
        s"map<${castTypeName(m.keyType)},${castTypeName(m.valueType)}>"
      case m: DataType.MapType if duckTypes || dbType == DBType.Trino =>
        s"map(${castTypeName(m.keyType)},${castTypeName(m.valueType)})"
      case g: DataType.GenericType
          if dbType == DBType.Hive && isStructType(g) &&
            g.typeParams.nonEmpty && structFields(g).forall(_.isInstanceOf[DataType.NamedType]) =>
        val fields = structFields(g).collect { case f: DataType.NamedType =>
          s"${sqlName(NameExpr.fromString(f.name.name))}:${castTypeName(f.dataType)}"
        }
        s"struct<${fields.mkString(",")}>"
      case g: DataType.GenericType if isStructType(g) && g.typeParams.nonEmpty =>
        val fields = structFields(g).map {
          case f: DataType.NamedType =>
            s"${sqlName(NameExpr.fromString(f.name.name))} ${castTypeName(f.dataType)}"
          case f =>
            castTypeName(f)
        }
        s"${
            if duckTypes then
              "struct"
            else
              "row"
          }(${fields.mkString(", ")})"
      case g: DataType.GenericType if g.typeParams.exists(isStructType) =>
        checkedType(g)
        s"${g.typeName.name}(${g.typeParams.map(castTypeName).mkString(",")})"
      case DataType.StringType if dbType == DBType.Trino =>
        // Trino has no string type
        "varchar"
      case DataType.FloatType if dbType == DBType.Trino =>
        // Trino's name of a 32-bit float
        "real"
      case _ =>
        generic
    end match
  end castTypeName

  private def checkedType(t: DataType): DataType =
    // A number is only a parameter, as in decimal(10,2)
    val name    = t.typeName.name
    val isValid = name
      .dropWhile(_ == '_')
      .headOption
      .exists(c => c.isLetter || c.isDigit && name.startsWith("_"))
    if !isValid && !t.isUnknownType then
      syntaxError(s"Invalid type name: '${t.typeName.name}'")
    checkedNames(t)

  private def checkedNames(t: DataType): DataType =
    if !SqlGenerator.isTypeName(t.typeName.name) then
      syntaxError(s"Invalid type name: ${t.typeName.name}")
    val isEnum = t.typeName.name.equalsIgnoreCase("enum")
    t.typeParams
      .filterNot(p => isEnum && p.typeName.name.matches("'([^']|'')*'"))
      .foreach(checkedNames)
    t

  private def intervalLiteral(i: IntervalLiteral): String =
    val sign = Option.when(i.sign != Sign.NoSign)(s"${i.sign.symbol} ").getOrElse("")
    val end  = i.end.map(e => s" to ${e}").getOrElse("")
    s"interval ${sign}${dbType.stringLiteral(i.value)} ${i.startField}${end}"

  // The SQL engine opens the path itself. A quoted name can be one too: DuckDB reads
  // `from "https://host/x.parquet"` as a file
  private def checkRemoteAccess(t: TableInput): Unit =
    t match
      case f: FileRef =>
        RemoteAccess.checkOpenedByEngine(f.filePath)
      case f: FileScan =>
        RemoteAccess.checkOpenedByEngine(f.filePath)
      case r: TableRef =>
        RemoteAccess.checkOpenedByEngine(r.name.leafName)
        RemoteAccess.checkOpenedByEngine(r.name.fullName)
      case _ =>

  /**
    * The name of a table, or of a schema with one part at most, without its catalog for databases
    * that have none
    */
  private def writtenName(name: Expression, maxParts: Int = 2)(using sc: SyntaxContext): Doc =
    name match
      case n: NameExpr if !dbType.supportCatalogNames && n.nameParts.size > maxParts =>
        text(n.nameParts.takeRight(maxParts).map(dbType.namePart).mkString("."))
      case _ =>
        expr(name)

  /**
    * The rows of a CSV file with the text of some columns. A second read of the file gives the text
    * of columns that aren't text, so that the types that DuckDB infers, and the values, stay the
    * same
    */
  private def textScan(f: FileScan, path: Doc): Doc =
    def quoted(name: String)           = NameExpr.quotedName(name)
    def isRead(t: FileScan.TextColumn) = f
      .columns
      .exists(c => c.name.name == t.column && c.dataType == DataType.StringType)
    val texts = f
      .texts
      .map { t =>
        val from =
          if isRead(t) then
            "vals."
          else
            "texts."
        wl(text(from) + expr(quoted(t.column)), "as", expr(NameExpr.fromString(t.name)))
      }
    val select = wl("select", cl(text("vals.*") :: texts)) / wl("from", path, "as", "vals")
    indentedParen(
      if f.texts.forall(isRead) then
        select
      else
        select / text("positional join") /
          wl(text("read_csv(") + path + text(", all_varchar = true, header = true)"), "as", "texts")
    )

  // A pinned read (`from t at version 120`) is Trino's FOR VERSION AS OF; other engines have no
  // catalog versions
  private def tableInput(t: TableInput)(using sc: SyntaxContext): Doc =
    val pin =
      t match
        case r: TableRef =>
          r.pin
        case s: TableScan =>
          s.pin
        case _ =>
          None
    def projectFile(path: String): Doc = expr(SingleQuoteString(ctx.projectPath(path), t.span))
    pin match
      case None =>
        t match
          case f: FileScan if f.texts.nonEmpty =>
            textScan(f, tableInput(f.copy(texts = Nil)))
          case f: FileRef if ctx.printsProjectPaths =>
            projectFile(f.filePath)
          case f: FileScan if ctx.printsProjectPaths =>
            projectFile(f.writtenPath)
          case TableFunctionCall(d @ DotRef(_, n: UnquotedIdentifier, _, _), _, _)
              if SqlGenerator.operatorMethods.contains(n.unquotedValue) =>
            // A function of a schema, not the operator of a value
            val name = d.copy(name = NameExpr.quotedName(n.unquotedValue, n.span))
            expr(t.asInstanceOf[TableFunctionCall].copy(name = name).sqlExpr)
          case s: TableScan =>
            expr(s.copy(name = s.name.in(dbType)).sqlExpr)
          case r: TableRef =>
            writtenName(r.name)
          case _ =>
            expr(t.sqlExpr)
      case Some(TablePin.AtVersion(v)) if dbType == DBType.Trino || dbType == DBType.Generic =>
        wl(expr(t.sqlExpr), "FOR VERSION AS OF", v.toString)
      case Some(_: TablePin.Changes) =>
        notSupported("changes() of an L-Store table")
      case Some(f: TablePin.Files) =>
        notSupported(s"${f.function}() of an L-Store workspace")
      case Some(p) =>
        notSupported(s"Reading a table ${p.wvlet}")

  end tableInput

  private def unnest(u: Unnest)(using sc: SyntaxContext): Doc =
    val call = text("unnest") + paren(cl(u.columns.map(c => expr(c))))
    if u.withOrdinality then
      wl(call, "with ordinality")
    else
      call

  /**
    * The inputs of a join in a FROM clause. `outerNames` are the names, in lower case, of the
    * inputs that the join itself is joined to
    */
  private def joinedInputs(j: Join, outerNames: Set[String])(using sc: SyntaxContext): Doc =
    val asof: Option[Doc] =
      if j.asof then
        if dbType.supportAsOfJoin then
          Some(text("asof") + ws)
        else
          syntaxError(s"AsOf join is not supported in ${dbType}")
      else
        None

    val isNatural = j.cond.isInstanceOf[NaturalJoin] && dbType.supportNaturalJoin
    val modifier  =
      if isNatural then
        Some(text("natural") + ws)
      else
        asof

    val joinType: Doc =
      j.joinType match
        case InnerJoin =>
          wsOrNL + modifier + text("join")
        case LeftOuterJoin =>
          wsOrNL + modifier + text("left join")
        case RightOuterJoin =>
          wsOrNL + modifier + text("right join")
        case FullOuterJoin =>
          wsOrNL + modifier + text("full outer join")
        case CrossJoin =>
          wsOrNL + asof + text("cross join")
        case ImplicitJoin =>
          text(",")

    // Generate SQL for left and right relations in a flat structure
    def input(side: Relation, other: Relation): Doc =
      val names = outerNames ++ SqlGenerator.namesIn(other)
      side match
        case c: Join if c.joinType == ImplicitJoin && j.joinType != ImplicitJoin =>
          // `a, b right join c` would join b and c first
          val cross = c.copy(joinType = CrossJoin)
          cross.copyMetadataFrom(c)
          input(cross, other)
        case nested: Join =>
          selectAll(joinedInputs(nested, names), SQLBlock())(using InFromClause)
        case _ =>
          JoinInput.addedName(side, names) match
            case Some(n) =>
              val d = relation(side, SQLBlock())(using InNamedFromClause)
              group(wl(d, "as", expr(n)))
            case None =>
              relation(side, SQLBlock())(using InFromClause)
    val l          = input(j.left, j.right)
    val rightInput = input(j.right, j.left)
    // Only a comma binds looser than the joins of its right side
    val r =
      if j.joinType != ImplicitJoin && j.right.isInstanceOf[Join] then
        paren(rightInput)
      else
        rightInput
    val c: Option[Doc] =
      j.cond match
        case NoJoinCriteria =>
          None
        case NaturalJoin(_) if isNatural =>
          None
        case NaturalJoin(_) =>
          j.naturalKeys match
            case Some(keys) if keys.nonEmpty =>
              val names = keys.map(k => text(sqlName(NameExpr.quotedName(k))))
              Some(wsOrNL + text("using") + ws + paren(cl(names)))
            case Some(_) =>
              syntaxError("A NATURAL join needs a column that both inputs have")
            case None =>
              notSupported("A NATURAL join of tables with unknown columns")
        case u: JoinOnTheSameColumns =>
          Some(wsOrNL + text("using") + ws + paren(cl(u.columns.map(expr))))
        case JoinOn(e, _) =>
          Some(wsOrNL + wl("on", expr(e)))
        case JoinOnEq(keys, _) =>
          Some(wsOrNL + wl("on", expr(Expression.concatWithEq(keys))))
    group(l + joinType + ws + r + c)

  end joinedInputs

  /**
    * The index in Hive and Snowflake, whose arrays start at 0. Hive takes only an int. Maps,
    * objects, and JSON values take a key as it is
    */
  private def zeroBasedIndex(a: ArrayAccess)(using sc: SyntaxContext): Doc =
    if isArray(a.arrayExpr) then
      a.index match
        case l: LongLiteral =>
          text(
            (
              l.value - 1
            ).toString
          )
        case i if !isHive || i.dataType == DataType.IntType =>
          wl(operand(i, SqlPrecedence.Additive), "- 1")
        case i =>
          wl(text("cast") + paren(wl(expr(i), "as int")), "- 1")
    else if a.index.isInstanceOf[StringLiteral] || takesKey(a.arrayExpr) then
      expr(a.index)
    else
      notSupported("[...] on a value of unknown type, which may be an array or a map,")

  private def typeNameOf(e: Expression): String =
    // The type of an array with elements of an unknown type counts as unresolved
    e.tpe match
      case t: DataType =>
        t.typeName.name.toLowerCase
      case _ =>
        e.dataType.typeName.name.toLowerCase

  private def isArray(e: Expression): Boolean = typeNameOf(e) == "array"

  /** Whether `e` is a map, an object, or a JSON value, or an element of a JSON value */
  private def takesKey(e: Expression): Boolean =
    SqlGenerator.keyedTypes.contains(typeNameOf(e)) || {
      e match
        case a: ArrayAccess =>
          // An array without a type of its elements has JSON values in Snowflake
          a.dataType == DataType.UnknownType && (isArray(a.arrayExpr) || takesKey(a.arrayExpr))
        case p: ParenthesizedExpression =>
          takesKey(p.child)
        case _ =>
          false
    }

  /** The keys of an ORDER BY. Hive sorts by the last direction of a repeated key, not the first */
  private def sortKeys(items: List[SortItem])(using sc: SyntaxContext): Doc =
    val keys =
      if isHive then
        items.distinctBy(k => textOf(k.sortKey))
      else
        items
    cl(keys.map(x => expr(x)))

  /** @param sample a clause that samples the rows of `fromStmt` */
  private def selectAll(fromStmt: Doc, block: SQLBlock, sample: Option[Doc] = None)(using
      sc: SyntaxContext
  ): Doc =
    def renderSelect(input: Doc): Doc =
      val selectItems =
        if block.selectItems.isEmpty then
          text("*")
        else
          cl(
            block
              .selectItems
              .map { x =>
                expr(x)
              }
          )
      val selectExpr =
        wl(
          text("select"),
          if block.isDistinct then
            Some("distinct")
          else
            None
        ) + nest(wsOrNL + selectItems)

      val s = List.newBuilder[Doc]
      s += group(selectExpr)
      if !input.isEmpty then
        s += wl("from", input)

      if block.whereFilter.nonEmpty then
        val cond = Expression.concatWithAnd(block.whereFilter.map(_.filterExpr))
        s += group(wl("where", indented(expr(cond))))
      if block.groupingKeys.nonEmpty then
        val distinct =
          if !block.groupByDistinct then
            None
          else if dbType == DBType.Trino then
            Some("distinct")
          else
            notSupported("GROUP BY DISTINCT over grouping sets")
        s += group(wl("group by", distinct, indented(cl(block.groupingKeys.map(x => expr(x))))))
      if block.having.nonEmpty then
        val cond = Expression.concatWithAnd(block.having.map(_.filterExpr))
        s += group(wl("having", indented(expr(cond))))
      block.qualify.foreach(cond => s += group(wl("qualify", indented(expr(cond)))))
      s ++= sample
      if block.orderBy.nonEmpty then
        s += group(wl("order by", indented(sortKeys(block.orderBy))))
      val limit  = block.limit.map(x => group(wl("limit", indented(expr(x)))))
      val offset = block.offset.map(x => group(wl("offset", indented(expr(x)))))
      if dbType == DBType.Trino then
        // Trino reads the two only in this order
        s ++= offset ++ limit
      else
        s ++= limit ++ offset

      // Add Hive partition clauses
      if block.partitionOptions.nonEmpty then
        for option <- block.partitionOptions do
          option.mode match
            case PartitionWriteMode.HIVE_CLUSTER_BY =>
              s += group(wl("cluster by", indented(cl(option.expressions.map(x => expr(x))))))
            case PartitionWriteMode.HIVE_DISTRIBUTE_BY =>
              s += group(wl("distribute by", indented(cl(option.expressions.map(x => expr(x))))))
            case PartitionWriteMode.HIVE_SORT_BY =>
              s += group(wl("sort by", indented(cl(option.sortItems.map(x => expr(x))))))

      val sql = lines(s.result())
      if sc.isNested then
        indentedParen(sql)
      else
        sql
    end renderSelect

    if block.isEmpty && sample.isEmpty && sc.inFromClause then
      fromStmt
    else if sc == InNamedFromClause then
      indentedParen(renderSelect(fromStmt))
    else if sc.inFromClause then
      derivedTable(indentedParen(renderSelect(fromStmt)))
    else
      renderSelect(fromStmt)

  end selectAll

  /** Whether a `group by` without a select returns the rows of each group in this dialect */
  private def returnsGroupedRows: Boolean =
    dbType match
      case DBType.DuckDB | DBType.InMemory | DBType.Wvlet | DBType.Trino =>
        true
      case _ =>
        false

  /** Fail where a query reads the rows of a group, or the list of a column, in this dialect */
  private def groupedRowsNotSupported(g: GroupBy): Nothing =
    throw StatusCode
      .NOT_IMPLEMENTED
      .newException(
        s"${dbType} can't return the rows of each group: add agg after the group by with the " +
          "values to compute, such as `agg _.count`, or select only the keys",
        ctx.sourceLocationAt(g.span)
      )

  /**
    * The columns of a `group by` without a select, and the input they read: the keys and the rows
    * of each group
    */
  private def defaultGroupItems(g: GroupBy)(using sc: SyntaxContext): (List[Attribute], Relation) =
    if !returnsGroupedRows then
      groupedRowsNotSupported(g)
    else if g.isPreview then
      val (columns, input) = groupedColumns(g.child)
      val names            = columns.map(_.name.toLowerCase)
      val shown            = columns.map { c =>
        val isUnique = names.count(_ == c.name.toLowerCase) == 1
        val label    = c.input.filterNot(_ => isUnique).fold(c.name)(in => s"${in}.${c.name}")
        SingleColumn(
          NameExpr.fromString(s"arbitrary(${label})"),
          aggregateCall(anyValueFunction, c.value),
          NoSpan
        )
      }
      (groupKeyItems(g) ++ shown, input.child)
    else
      val (rows, input) = groupedRows(g.child)
      val rowsColumn    = SingleColumn(
        NameExpr.fromString(GroupedRows.ColumnName),
        aggregateCall(listFunction, rows, input.order),
        NoSpan
      )
      (groupKeyItems(g) :+ rowsColumn, input.child)

  private def listFunction: String =
    if dbType == DBType.Trino then
      "array_agg"
    else
      "list"

  // DuckDB's arbitrary is first(), which keeps a NULL
  private def anyValueFunction: String =
    if dbType == DBType.Trino then
      "arbitrary"
    else
      "any_value"

  private object SelectOverGroupsAt:
    def unapply(s: Relation)(using SyntaxContext): Option[Relation] = SelectOverGroups.rewrite(
      s,
      textOf(_),
      returnsGroupedRows
    )

  /**
    * An exclude, rename, or shift over the sorted or limited groups of a `group by`, as a select of
    * the columns that it returns
    */
  private object EditOverGroupsAt:
    def unapply(s: Selection)(using SyntaxContext): Option[Project] =
      s match
        case _: ExcludeColumnsFromRelation | _: RenameColumnsFromRelation | _: ShiftColumns =>
          val child = s.children.head.asInstanceOf[Relation]
          SelectOverGroups.selectColumns(child, textOf(_), returnsGroupedRows, s.span) { names =>
            val columns = names.map(n => InputColumn(n.leafName))
            checkEditedNames(s, columns)
            editedColumns(s, columns).map((c, to) => columns.indexWhere(_ eq c) -> to)
          }
        case _ =>
          None

  end EditOverGroupsAt

  /** The keys of `g`, named as an aggregation names them */
  private def groupKeyItems(g: GroupBy)(using sc: SyntaxContext): List[Attribute] = GroupedRows
    .keyItems(
      g,
      k =>
        val text = textOf(k)
        // Each query around this one writes the key two or three times
        if text.length > maxKeyTextWithQuery && hasQuery(k) then
          throw FunctionInliner.tooLarge("The key of a group by", g, "the queries in it are")
        text
    )

  /**
    * A column of the rows below a `group by`, as `value` reads it, or a whole row of an input whose
    * columns don't each have a name (`isRow`)
    */
  private case class GroupedColumn(
      input: Option[String],
      name: String,
      value: Expression,
      isRow: Boolean = false
  )

  /**
    * The columns of `child`, below a `group by`, and `child` with the names that they are read with
    */
  private def groupedColumns(child: Relation)(using
      sc: SyntaxContext
  ): (List[GroupedColumn], GroupedRows.Source) =
    def columnsOf(r: RelationType, input: Option[String]): Option[List[GroupedColumn]] = GroupedRows
      .namedColumns(r)
      .map {
        _.map { c =>
          val column = NameExpr.fromString(c)
          val value  =
            input.fold[Expression](column) { in =>
              DotRef(NameExpr.fromString(in), column, DataType.UnknownType, NoSpan)
            }
          GroupedColumn(input, c, value)
        }
      }

    // DuckDB's row variable (`list(t)`)
    def wholeRow(input: Option[String], name: NameExpr): GroupedColumn =
      if dbType == DBType.Trino then
        unknownColumns(name.leafName)
      GroupedColumn(input, name.leafName, name, isRow = true)

    // The name of the rows in the SELECT that groups them, which WHERE keeps
    @scala.annotation.tailrec
    def rowName(r: Relation): Option[NameExpr] =
      r match
        case f: Filter =>
          rowName(f.child)
        case a: AliasedRelation =>
          Some(a.alias)
        case _: TableRef | _: TableScan =>
          JoinInput.visibleName(r).map(NameExpr.fromString(_))
        case _ =>
          None

    // Below the filters, which stay in the WHERE clause of the same SELECT
    def aliased(r: Relation, name: NameExpr): Relation =
      r match
        case f: Filter if !f.child.isInstanceOf[GroupBy] =>
          f.copy(child = aliased(f.child, name))
        case _ =>
          AliasedRelation(r, name, None, r.span)

    val source = rowsBelow(child)
    source.joinRow match
      case None =>
        // The type of a select with a star doesn't list its columns
        val listed = columnsOf(child.relationType, None).orElse {
          GenSQL
            .outputColumnNamesOf(child)(using ctx)
            .filter(names =>
              names.nonEmpty && names.forall(n => n.nonEmpty && !n.startsWith("<")) &&
                names.map(_.toLowerCase).distinct.size == names.size
            )
            .map(_.map(c => GroupedColumn(None, c, NameExpr.fromString(c))))
        }
        if listed.isEmpty && source.hasHiddenColumns then
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              "Can't keep the order of the rows in each group, since the columns between the order by " +
                "and the group by don't all have a name of their own: name them with select",
              ctx.sourceLocationAt(child.span)
            )
        listed
          .orElse(rowName(source.child).map(n => List(wholeRow(None, n))))
          .map(_ -> source)
          .getOrElse {
            val name = NameExpr.fromString("input1")
            List(wholeRow(None, name)) -> source.copy(child = aliased(source.child, name))
          }
      case Some(row) =>
        GroupedRows.checkFieldNames(row, ctx.sourceLocationAt(child.span))
        val columns = row
          .inputs
          .flatMap { in =>
            val name = NameExpr.fromString(source.carried.getOrElse(in.name, in.name))
            def field(c: JoinRow.Column) = DotRef(
              name,
              NameExpr.fromString(c.name),
              DataType.UnknownType,
              NoSpan
            )
            if canList(in) then
              row.columnsOf(in).map(c => GroupedColumn(Some(in.name), c.name, field(c)))
            else
              List(wholeRow(Some(in.name), name))
          }
        val added = row.added.map(c => GroupedColumn(None, c.name, NameExpr.fromString(c.name)))
        (
          columns ++ added
        ) -> source
    end match

  end groupedColumns

  private def structOf(fields: List[(String, Expression)]): Expression =
    if dbType == DBType.Trino then
      // Named fields need Trino 479. A cast to a named row type would have to repeat the types
      val parts = fields
        .zipWithIndex
        .flatMap { case ((name, value), i) =>
          val separator =
            if i == 0 then
              "row("
            else
              ", "
          List(
            StringPart(separator, NoSpan),
            value,
            StringPart(s" as ${KeyFilterSQL.quoted(name)}", NoSpan)
          )
        }
      InterpolatedString(
        NameExpr.fromString("sql"),
        parts :+ StringPart(")", NoSpan),
        DataType.UnknownType,
        false,
        NoSpan
      )
    else
      // Not the literal `{k: k}`, which Wvlet's SQL parser doesn't read
      FunctionApply(
        NameExpr.fromString("struct_pack"),
        fields.map((name, value) =>
          FunctionArg(Some(Name.termName(name)), value, false, Nil, NoSpan)
        ),
        None,
        None,
        None,
        NoSpan
      )

  private def unknownColumns(input: String): Nothing =
    throw StatusCode
      .NOT_IMPLEMENTED
      .newException(
        s"Can't return the rows of ${input} in each group, since not all of its columns are " +
          "known: select the columns before the group by"
      )

  /** Whether each column of a join input has a name of its own, so that a struct can list them */
  private def canList(in: JoinRow.Input): Boolean =
    GroupedRows.namedColumns(in.relationType).isDefined

  /** A row of an input of a join, in the SELECT of the join */
  private def structOfInput(in: JoinRow.Input, columns: List[JoinRow.Column]): Expression =
    val input = NameExpr.fromString(in.name)
    if canList(in) then
      structOf(
        columns.map(c =>
          c.name -> DotRef(input, NameExpr.fromString(c.source), DataType.UnknownType, NoSpan)
        )
      )
    else if dbType != DBType.Trino && columns.forall(c => c.name == c.source) then
      input
    else
      unknownColumns(in.name)

  /** A row of `child`, below a `group by`, as an expression over the source */
  private def groupedRows(child: Relation)(using
      sc: SyntaxContext
  ): (Expression, GroupedRows.Source) =
    def row(columns: List[GroupedColumn]): Expression =
      columns match
        case List(c) if c.isRow =>
          c.value
        case _ =>
          structOf(columns.map(c => c.name -> c.value))
    val (columns, source) = groupedColumns(child)
    val value             =
      source.joinRow match
        case None =>
          row(columns)
        case Some(join) =>
          val structs = join
            .inputs
            .map { in =>
              in.name -> source
                .carried
                .get(in.name)
                .fold(row(columns.filter(_.input.contains(in.name))))(NameExpr.fromString(_))
            }
          structOf(structs ++ columns.filter(_.input.isEmpty).map(c => c.name -> c.value))
    (value, source)

  /** The select list of `g` in `block`, and the input that it reads */
  private def groupItems(g: GroupBy, block: SQLBlock)(using
      SyntaxContext
  ): (List[Attribute], Relation) =
    if block.selectItems.isEmpty then
      defaultGroupItems(g)
    else
      groupedItems(
        block.selectItems,
        g,
        block.having.map(_.filterExpr) ++ block.orderBy.map(_.sortKey)
      )

  private def groupBy(g: GroupBy, block: SQLBlock)(using sc: SyntaxContext): Doc =
    // Translate GroupBy node without any projection (select) to Agg node
    val (items, input) = groupItems(g, block)
    if block.accepts(FoldOp.Group(inputOrderScopeSafe(block, items, g.child))) then
      val newBlock = block.copy(
        selectItems = items,
        orderBy = groupSortKeys(block.orderBy, g, items),
        groupingKeys = g.groupingKeys,
        groupByDistinct = g.distinct,
        having = block.having.map(sortedHaving(_, g))
      )
      relation(input, newBlock)
    else
      // Start a new SELECT block, which fills in the default select items
      nestedSelect(g, block)

  end groupBy

  private val maxKeyTextWithQuery = 200000

  private def hasQuery(e: Expression): Boolean =
    var found = false
    e.traversePlanOnce { case _ =>
      found = true
    }
    found

  private val textsOfQueries = scala
    .collection
    .mutable
    .Map
    .empty[SyntaxContext, java.util.IdentityHashMap[Expression, String]]

  /**
    * The SQL of `e`, to compare it with other expressions. The text of one with a query in it is
    * kept: rendering it again at each level around it would take exponential time
    */
  private def textOf(e: Expression)(using sc: SyntaxContext): String =
    def render: String = formatter.render(0, expr(e))
    if hasQuery(e) then
      val texts = textsOfQueries.getOrElseUpdate(sc, java.util.IdentityHashMap())
      Option(texts.get(e)).getOrElse {
        val text = render
        texts.put(e, text)
        text
      }
    else
      render

  private var unnamedValues     = 0
  private var unnamedSubqueries = 0

  private def nextSubqueryAlias(): String =
    unnamedSubqueries += 1
    if unnamedSubqueries == 1 then
      "wv_query"
    else
      s"wv_query${unnamedSubqueries}"

  // Table values joined in one FROM need different aliases
  private def nextValuesAlias(): String =
    unnamedValues += 1
    if unnamedValues == 1 then
      "wv_values"
    else
      s"wv_values${unnamedValues}"

  /** A table value in FROM, with its alias and the names of its columns */
  private def tableValue(v: Values, alias: Option[NameExpr], columns: Option[List[NamedType]])(using
      sc: SyntaxContext
  ): Doc =
    val rows = paren(values(v, columns))
    dbType match
      case DBType.Hive if columns.isEmpty || v.rows.isEmpty =>
        // Hive requires an alias, and rejects one that starts with an underscore
        group(wl(rows, "as", alias.map(expr).getOrElse(text(nextValuesAlias()))))
      case DBType.Hive =>
        // The alias of a table function can name the columns, that of a subquery can't
        group(wl(text("table") + rows, "as", alias.map(tableAliasOf(_, columns))))
      case _ =>
        alias.fold(rows)(a => group(wl(rows, "as", tableAliasOf(a, columns))))

  private def mapEntry(key: Expression, value: Expression)(using sc: SyntaxContext): Doc =
    // `?:` is one operator to a scanner
    val hasParameter =
      (
        key :: key.collectSubExpressions
      ).exists(_.isInstanceOf[Parameter])
    val k =
      if hasParameter then
        paren(expr(key))
      else
        expr(key)
    group(wl(k + ":", expr(value)))

  /** A map of the keys and values in the form of the database */
  private def mapOf(entries: List[(Expression, Expression)], span: Span)(using
      sc: SyntaxContext
  ): Doc =
    dbType.mapConstructorSyntax match
      case MapSyntax.KeyValue =>
        wl("MAP", brace(cl(entries.map((k, v) => mapEntry(k, v)))))
      case MapSyntax.ArrayPair =>
        val (keys, values) = entries.unzip
        text("MAP") +
          paren(cl(expr(ArrayConstructor(keys, span)), expr(ArrayConstructor(values, span))))
      case MapSyntax.Pairs =>
        text("map") + paren(cl(entries.flatMap((k, v) => List(expr(k), expr(v)))))

  /** A value to write, where the word DEFAULT is the default of the column, not a name */
  private def writtenValue(e: Expression)(using sc: SyntaxContext): Doc =
    e match
      case u: UnquotedIdentifier if isWord(u, "default") =>
        text(u.unquotedValue)
      case _ =>
        expr(e)

  /** The rows of a table value, whose alias has the column names `aliased` */
  private def values(values: Values, aliased: Option[List[NamedType]] = None)(using
      sc: SyntaxContext
  ): Doc =
    val columns =
      values.schema match
        case s: SchemaType if s.columnTypes.nonEmpty =>
          aliased match
            case Some(names) if names.size == s.columnTypes.size =>
              s.columnTypes.zip(names).map((c, n) => c.copy(name = n.name))
            case _ =>
              s.columnTypes
        case _ =>
          aliased.getOrElse(Nil)
    if values.rows.isEmpty && columns.nonEmpty then
      noRows(columns)
    else
      val rows: List[Doc] = values
        .rows
        .map {
          case a: ArrayConstructor =>
            paren(cl(a.values.map(writtenValue)))
          case r: RowConstructor if dbType != DBType.Hive =>
            expr(r)
          case other =>
            paren(expr(other))
        }
      text("values") + nest(wsOrNL + cl(rows))

  // SQL has no VALUES without rows
  private def noRows(columns: List[NamedType])(using sc: SyntaxContext): Doc =
    val nulls = columns.map { c =>
      val n     = NullLiteral(NoSpan)
      val value = expr(
        if c.dataType.isResolved then
          Cast(n, c.dataType, span = NoSpan)
        else
          n
      )
      // The alias of a subquery has no column names in Hive
      if dbType == DBType.Hive && !c.name.isEmpty then
        wl(value, "as", sqlName(NameExpr.quotedName(c.name.name)))
      else
        value
    }
    wl("select", cl(nulls), "where", "1 = 0")

  /**
    * `pivotExpr` with the grouping keys of `p`. The GROUP BY of a DuckDB pivot takes no aliases, so
    * a select around it names the keys
    */
  private def groupedPivot(pivotExpr: Doc, p: Pivot)(using sc: SyntaxContext): Doc =
    if p.groupingKeys.isEmpty then
      pivotExpr
    else
      val keys    = cl(p.groupingKeys.map(x => expr(x)))
      val grouped = pivotExpr + wsOrNL + group(text("group by") + nest(wsOrNL + keys))
      namedKeys(p.groupingKeys).map(k => wl(expr(k.expr), "as", sqlName(k.nameExpr))) match
        case Nil =>
          grouped
        case renames =>
          group(wl("select", "*", "rename", paren(cl(renames)), "from", indentedParen(grouped)))

  private def pivotOnExpr(p: Pivot)(using sc: SyntaxContext): Doc = cl(
    p.pivotKeys
      .map { k =>
        val values = cl(k.values.map(v => expr(v)))
        if k.values.isEmpty && dbType == DBType.Trino then
          val name = k.name.fullName
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"pivot on ${name} needs its values on ${dbType}, which can't find them itself: " +
                s"list them, as in pivot on ${name} in ('a', 'b')",
              ctx.sourceLocationAt(p.span)
            )
        else if dbType == DBType.Trino && p.groupingKeys.isEmpty then
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"pivot needs a group by on ${dbType} when the columns of its input are unknown, " +
                "since it groups by the others: add group by with the columns to keep",
              ctx.sourceLocationAt(p.span)
            )
        else if k.values.isEmpty then
          expr(k.name)
        else
          wl(expr(k.name), "in", paren(values))
      }
  )
  end pivotOnExpr

  def expr(expression: Expression)(using sc: SyntaxContext = InStatement): Doc =
    expression match
      case g: UnresolvedGroupingKey =>
        expr(g.child)
      case gs: GroupingSets =>
        val sets = gs
          .groupingSets
          .map { set =>
            if set.isEmpty then
              text("()")
            else
              paren(cl(set.map(k => expr(k))))
          }
        wl(text("grouping sets"), paren(cl(sets)))
      case c: Cube =>
        if c.groupingKeys.isEmpty then
          text("cube ()")
        else
          wl(text("cube"), paren(cl(c.groupingKeys.map(k => expr(k)))))
      case r: Rollup =>
        if r.groupingKeys.isEmpty then
          text("rollup ()")
        else
          wl(text("rollup"), paren(cl(r.groupingKeys.map(k => expr(k)))))
      case f: FunctionApply =>
        // Special handling for specific functions
        f.base match
          case id: UnquotedIdentifier
              if id.unquotedValue.toLowerCase == "trim" && f.args.size == 2 &&
                f.args.forall(_.isPlainArg) && dbType != DBType.Trino =>
            // Snowflake and BigQuery have no trim(chars from string)
            val stem       = text("trim") + paren(cl(f.args.map(x => expr(x))))
            val withFilter = f
              .filter
              .map(c => stem + wl("filter", paren(wl("where", expr(c)))))
              .getOrElse(stem)
            wl(withFilter, f.window.map(x => expr(x)))
          case id: UnquotedIdentifier if id.unquotedValue.toLowerCase == "trim" =>
            // Generate special TRIM syntax
            val parts = List.newBuilder[Doc]
            parts += text("trim")
            parts += text("(")

            // Parse the arguments to reconstruct TRIM syntax
            var trimType: Option[String]      = None
            var trimChars: Option[Expression] = None
            var fromExpr: Option[Expression]  = None

            // Without `from`, `leading` is a column
            val hasFrom = f.args.exists(_.name.exists(_.name == "from"))

            f.args
              .foreach { arg =>
                arg.name match
                  case Some(name) if name.name == "from" =>
                    fromExpr = Some(arg.value)
                  case _ =>
                    arg.value match
                      case id: UnquotedIdentifier
                          if hasFrom && trimType.isEmpty && id
                            .unquotedValue
                            .toUpperCase == "LEADING" =>
                        trimType = Some("LEADING")
                      case id: UnquotedIdentifier
                          if hasFrom && trimType.isEmpty && id
                            .unquotedValue
                            .toUpperCase == "TRAILING" =>
                        trimType = Some("TRAILING")
                      case id: UnquotedIdentifier
                          if hasFrom && trimType.isEmpty && id
                            .unquotedValue
                            .toUpperCase == "BOTH" =>
                        trimType = Some("BOTH")
                      case _ =>
                        if trimChars.isEmpty && fromExpr.isEmpty then
                          // First non-keyword argument is either trimChars or the string to trim
                          if hasFrom then
                            trimChars = Some(arg.value)
                          else
                            fromExpr = Some(arg.value)
                        else if trimChars.isEmpty then
                          trimChars = Some(arg.value)
              }

            // Build the TRIM expression
            val trimParts = List.newBuilder[Doc]
            trimType.foreach(t => trimParts += text(t))
            trimChars.foreach(chars => trimParts += expr(chars))
            if trimType.isDefined || trimChars.isDefined then
              trimParts += text("from")

            fromExpr.foreach(e => trimParts += expr(e))

            parts += wl(trimParts.result()*)
            parts += text(")")

            val baseResult = group(concat(parts.result()))
            // Add FILTER clause if present for TRIM
            val result = f
              .filter
              .map(filterExpr => baseResult + wl("filter", paren(wl("where", expr(filterExpr)))))
              .getOrElse(baseResult)
            f.window.map(w => wl(result, expr(w))).getOrElse(result)

          case baseId: Identifier if baseId.unquotedValue.toLowerCase == "map" =>
            if f.window.nonEmpty || f.filter.nonEmpty then
              syntaxError("map takes no OVER or FILTER")
            MapArguments.of(f.args.map(_.value)) match
              case MapArguments.Entries(entries) =>
                mapOf(entries, f.span)
              case _: MapArguments.Lists if dbType.mapConstructorSyntax == MapSyntax.Pairs =>
                throw StatusCode
                  .NOT_IMPLEMENTED
                  .newException(
                    s"${dbType} has no map of a list of keys and a list of values. Write each key with its value: map(key1, value1, key2, value2, ...)",
                    ctx.sourceLocationAt(f.span)
                  )
              case MapArguments.Lists(keys, values) =>
                text("map") + paren(cl(expr(keys), expr(values)))
              case MapArguments.Undecided(first, second) =>
                text("map") + paren(cl(expr(first), expr(second)))
              case MapArguments.Unpaired(size) =>
                throw StatusCode
                  .INVALID_ARGUMENT
                  .newException(
                    s"map takes pairs of a key and a value, but has ${size} argument(s)",
                    ctx.sourceLocationAt(f.span)
                  )

          case DotRef(qual, method: UnquotedIdentifier, _, _)
              if SqlGenerator.operatorMethods.contains(method.unquotedValue) && f.window.isEmpty &&
                f.filter.isEmpty && f.args.forall(_.isPlainArg) =>
            // A member call that survived the analyzer un-inlined (the qualifier's type is
            // unknown, e.g. when compiling without a table schema) would print as
            // `x."like"(...)`, which no engine accepts. Lower the operator-shaped stdlib
            // methods to the SQL their stdlib definitions inline to. The method name is
            // matched exactly, as the typed resolution path does, and calls carrying a
            // window, filter or argument modifiers are left to the regular path
            expr(lowerOperatorMethodCall(f, qual, method.unquotedValue))
          case id: Identifier
              if (
                dbType == DBType.DuckDB || isHive
              ) && !ofSqlText &&
                Set("count_if", "countif").contains(id.unquotedValue.toLowerCase) && f
                  .args
                  .size == 1 &&
                f.args.forall(_.isPlainArg) =>
            // DuckDB's count_if over no rows is NULL, and a flow's is 0. Hive has none
            val one   = LongLiteral(1, "1", f.span)
            val value = CaseExpr(
              None,
              List(WhenClause(f.args.head.value, one, f.span)),
              None,
              f.span
            )
            expr(
              f.copy(
                base = UnquotedIdentifier("count", id.span),
                args = List(f.args.head.copy(value = value))
              )
            )
          case _ =>
            // Regular function handling
            val base =
              f.base match
                case d: DoubleQuoteString =>
                  // Handle double-quoted strings as identifiers when used as function names
                  text(quoteIfNecessary(d.unquotedValue, dbType.identifierQuote))
                case id: UnquotedIdentifier =>
                  // Output unquoted identifiers as-is for function names
                  text(id.unquotedValue)
                case other =>
                  expr(other)
            val sortsWithinGroup =
              f.base match
                case id: Identifier =>
                  id.unquotedValue.toLowerCase match
                    case "listagg" =>
                      dbType == DBType.Trino || dbType == DBType.Snowflake
                    case "array_agg" | "string_agg" =>
                      dbType == DBType.Snowflake
                    case _ =>
                      false
                case _ =>
                  false
            val stem =
              if sortsWithinGroup && f.args.exists(_.orderBy.nonEmpty) then
                val ordering = f.args.flatMap(_.orderBy)
                val args     = paren(cl(f.args.map(a => expr(a.copy(orderBy = Nil)))))
                wl(
                  base + args,
                  "within group",
                  paren(wl("order by", cl(ordering.map(x => expr(x)))))
                )
              else
                base + paren(cl(f.args.map(x => expr(x))))
            // Add FILTER clause if present
            val withFilter = f
              .filter
              .map(filterExpr => stem + wl("filter", paren(wl("where", expr(filterExpr)))))
              .getOrElse(stem)
            wl(
              withFilter,
              f.window.map(x => expr(x)),
              // The columns of a table function of Hive
              f.columnAliases.map(names => wl("as", paren(cl(names.map(expr)))))
            )
      case w: WindowApply =>
        val base   = expr(w.base)
        val window = expr(w.window)
        w.nullTreatment match
          case Some(nullTreatment) =>
            dbType match
              case DBType.Trino =>
                // Trino style: function(...) IGNORE NULLS OVER (...)
                wl(base, text(nullTreatment.expr), window)
              case DBType.DuckDB =>
                // DuckDB style: function(... IGNORE NULLS) OVER (...)
                // Modify the function to include null treatment inside the parentheses
                w.base match
                  case f: FunctionApply if f.args.forall(_.name.isEmpty) =>
                    val functionName          = expr(f.base)
                    val argsWithNullTreatment =
                      if f.args.nonEmpty then
                        // Apply null treatment to the last argument
                        val regularArgs              = f.args.init.map(expr).toList
                        val lastArgWithNullTreatment =
                          expr(f.args.last) + ws + text(nullTreatment.expr)
                        cl(regularArgs :+ lastArgWithNullTreatment)
                      else
                        notSupported(s"${functionName}() with ${nullTreatment.expr}")
                    val funcCall = wl(
                      functionName + paren(argsWithNullTreatment),
                      f.filter.map(c => wl("filter", paren(wl("where", expr(c)))))
                    )
                    wl(funcCall, window)
                  case other =>
                    // Fall back to Trino-style for non-FunctionApply expressions
                    // to ensure null treatment is not silently dropped
                    wl(base, text(nullTreatment.expr), window)
              case _ =>
                // Default to Trino style for other databases
                wl(base, text(nullTreatment.expr), window)
          case None =>
            wl(base, window)
        end match
      case other =>
        operatorExpr(other)

  /** Operators, literals, and names, apart from `expr` for the size of its stack frame */
  private def operatorExpr(expression: Expression)(using sc: SyntaxContext): Doc =
    expression match
      case f: FunctionArg =>
        val parts = List.newBuilder[Doc]

        // `=` would be a comparison in a scalar function
        f.name
          .foreach(n => parts += wl(text(quoteIfNecessary(n.name, dbType.identifierQuote)), "=>"))

        // Add DISTINCT if present
        if f.isDistinct then
          parts += text("distinct")

        // Add the main expression
        parts += expr(f.value)

        // Add ORDER BY if present
        if f.orderBy.nonEmpty then
          parts += text("order by")
          parts += sortKeys(f.orderBy)

        wl(parts.result()*)
      case w: Window =>
        val s = List.newBuilder[Doc]
        if w.partitionBy.nonEmpty then
          s += wl("partition by", cl(w.partitionBy.map(x => expr(x))))
        if w.orderBy.nonEmpty then
          s += wl("order by", sortKeys(w.orderBy))
        w.frame
          .foreach { f =>
            s += wl(text(f.frameType.expr), "between", f.start.expr, "and", f.end.expr)
          }
        wl("over", paren(wl(s.result())))
      case Eq(left, n: NullLiteral, _) =>
        wl(operand(left, SqlPrecedence.Other), "is null")
      case NotEq(left, n: NullLiteral, _) =>
        wl(operand(left, SqlPrecedence.Other), "is not null")
      case IsNull(child, _) =>
        wl(operand(child, SqlPrecedence.Other), "is null")
      case IsNotNull(child, _) =>
        wl(operand(child, SqlPrecedence.Other), "is not null")
      case DistinctFrom(left, right, _) =>
        wl(
          operand(left, SqlPrecedence.Other),
          "is distinct from",
          operand(right, SqlPrecedence.Other)
        )
      case NotDistinctFrom(left, right, _) =>
        wl(
          operand(left, SqlPrecedence.Other),
          "is not distinct from",
          operand(right, SqlPrecedence.Other)
        )
      case a: ArithmeticUnaryExpr =>
        a.sign match
          case Sign.NoSign =>
            expr(a.child)
          case sign =>
            val symbol =
              if sign == Sign.Positive then
                "+"
              else
                "-"
            a.child match
              case _: Parameter =>
                // `-?` is one operator to a scanner
                text(s"${symbol} ") + expr(a.child)
              case _ =>
                text(symbol) + operand(a.child, SqlPrecedence.Atom)
      case l: LikeExpression =>
        val escapeClause = l
          .escape
          .map(e => ws + text("ESCAPE") + ws + operand(e, SqlPrecedence.Other))
          .getOrElse(empty)
        operand(l.left, SqlPrecedence.Other) + ws + text(l.operatorName) + ws +
          operand(l.right, SqlPrecedence.Other) + escapeClause
      case r: RLikeExpression =>
        // Handle RLIKE based on database support
        if dbType.supportRLike then
          operand(r.left, SqlPrecedence.Other) + ws + text(r.operatorName) + ws +
            operand(r.right, SqlPrecedence.Other)
        else
          // For databases that don't support RLIKE (e.g., DuckDB), use regexp_matches
          r match
            case _: RLike =>
              text("regexp_matches") + paren(cl(expr(r.left), expr(r.right)))
            case _: NotRLike =>
              text("NOT") + ws + text("regexp_matches") + paren(cl(expr(r.left), expr(r.right)))
      case c: LogicalConditionalExpression =>
        logicalChain(c)
      case a: ArithmeticBinaryExpr if dropsFraction(a) =>
        val left = text("CAST") + paren(wl(expr(a.left), "AS", "double"))
        wl(left, a.operatorName, operand(a.right, SqlPrecedence.of(a) + 1))
      case a: ArithmeticBinaryExpr =>
        // Operators of the same level associate to the left
        val p = SqlPrecedence.of(a)
        if a.exprType != BinaryExprType.DivideWhole then
          wl(operand(a.left, p), a.operatorName, operand(a.right, p + 1))
        else if dbType == DBType.Hive then
          wl(operand(a.left, p), "DIV", operand(a.right, p + 1))
        else
          val (l, r) = a.wholeOperands
          wl(operand(l, p), a.operatorName, operand(r, p + 1))
      case b: BinaryExpression =>
        wl(
          operand(b.left, SqlPrecedence.Other),
          b.operatorName,
          operand(b.right, SqlPrecedence.Other)
        )
      case s: StringPart =>
        text(s.stringValue)
      case j: JsonLiteral =>
        dbType match
          case DBType.Trino =>
            text(s"json ${dbType.stringLiteral(j.value)}")
          case DBType.DuckDB =>
            text(s"${dbType.stringLiteral(j.value)}::JSON")
          case _ =>
            // Default to Trino syntax for other databases
            text(s"json ${dbType.stringLiteral(j.value)}")
      case i: IntervalLiteral =>
        dbType match
          case DBType.DuckDB =>
            // DuckDB reads neither `interval - '1' day` nor `year to month`
            text(DurationText.of(i).map(d => s"interval '${d}'").getOrElse(intervalLiteral(i)))
          case _ =>
            // Trino and others use INTERVAL '1' DAY (with quotes)
            text(intervalLiteral(i))
      case l @ (_: DecimalLiteral | _: DoubleLiteral) if l.sqlExpr.startsWith(".") =>
        // Hive has no `.06`
        text(s"0${l.sqlExpr}")
      case d: DecimalLiteral if d.stringValue.startsWith("DECIMAL ") =>
        text(s"DECIMAL ${dbType.stringLiteral(d.value)}")
      case g: GenericLiteral if g.literalType == DataType.DurationType =>
        text(
          DurationText
            .parse(g.value.unquotedValue)
            .flatMap(_.toSql(dbType))
            .getOrElse {
              if takesSingleUnits then
                throw StatusCode
                  .NOT_IMPLEMENTED
                  .newException(
                    s"${dbType} has no single interval for ${g
                        .value
                        .sqlExpr}. Write whole months, " +
                      "or days and smaller units, and add several durations one by one: " +
                      "d + '1 month':duration + '2 days':duration",
                    ctx.sourceLocationAt(g.span)
                  )
              genericLiteral(g)
            }
        )
      case g: GenericLiteral =>
        text(genericLiteral(g))
      case s: StringLiteral =>
        text(stringLiteral(s))
      case b: BinaryLiteral if dbType == DBType.Hive =>
        text(s"unhex('${b.hex}')")
      case l: Literal =>
        text(l.sqlExpr)
      case bq: BackQuotedIdentifier =>
        text(dbType.identifierQuote(bq.unquotedValue))
      case i: Identifier =>
        text(sqlName(i))
      case s: SortItem =>
        val key: Doc =
          s.sortKey match
            case u: UnquotedIdentifier
                if (
                  dbType == DBType.DuckDB || dbType == DBType.Snowflake
                ) &&
                  isWord(u, "all") =>
              // All columns. Wvlet reserves the word, so it isn't a column
              text(u.unquotedValue)
            case k =>
              expr(k)
        val nulls =
          s.nullOrdering match
            case None
                if dbType.sortsNullsHigh && !ofSqlText && s
                  .ordering
                  .contains(SortOrdering.Descending) =>
              // A flow sorts NULLs last, while SQL text means what its engine does
              Some(NullOrdering.NullIsLast)
            case other =>
              other
        key + s.ordering.map(x => ws + text(x.expr)) + nulls.map(x => ws + text(x.expr))
      case s: SingleColumn =>
        expr(s.expr) match
          case left if s.nameExpr.isEmpty =>
            // no alias
            left
          case t @ Text(str) if str == sqlName(s.nameExpr) =>
            // alias is the same with the expression
            t
          case left =>
            wl(left, "as", sqlName(s.nameExpr))
      case a: AllColumnsWithModifiers =>
        allColumnsWithModifiers(a)
      case a: Attribute =>
        text(a.fullName)
      case t: TypedExpression =>
        expr(t.child)
      case p: ParenthesizedExpression =>
        paren(expr(p.child))
      case other =>
        compoundExpr(other)

  /** Subqueries, lists, conditions, and JSON, apart from `expr` for the size of its stack frame */
  private def compoundExpr(expression: Expression)(using sc: SyntaxContext): Doc =
    expression match
      case i: InterpolatedString =>
        def textAt(k: Int): String =
          i.parts.lift(k) match
            case Some(s: StringPart) =>
              s.value
            case None =>
              ""
            case Some(_) =>
              // Two values next to each other
              "x"
        concat(
          i.parts
            .zipWithIndex
            .map { (part, k) =>
              part match
                case SqlGenerator.OnlySubQuery(q)
                    if SqlGenerator.isInList(textAt(k - 1), textAt(k + 1)) =>
                  // In parentheses of its own, the query would be a single value
                  query(q.query, SQLBlock())(using InStatement)
                case _
                    if part.isInstanceOf[StringPart] ||
                      SqlPrecedence.isBounded(textAt(k - 1), textAt(k + 1)) =>
                  expr(part)
                case _ =>
                  operand(part, SqlPrecedence.neededBetween(textAt(k - 1), textAt(k + 1)))
            }
        )
      case s: SubQueryExpression =>
        // Generate the sub query as a top-level statement and wrap it later
        val sql = query(s.query, SQLBlock())(using InStatement)
        parenBlock(sql)
      case i: IfExpr =>
        if dbType.supportIfFunction then
          text("if") + paren(cl(expr(i.cond), expr(i.onTrue), expr(i.onFalse)))
        else
          expr(CaseExpr(None, List(WhenClause(i.cond, i.onTrue, i.span)), Some(i.onFalse), i.span))
      case n: Not =>
        // Parenthesize and/or children: `not a or b` binds as `(not a) or b` in SQL
        wl("not", operand(n.child, SqlPrecedence.Not))
      case l: ListExpr =>
        cl(l.exprs.map(x => expr(x)))
      case d @ DotRef(qual: Expression, name: NameExpr, _, _) =>
        val base =
          qual match
            case l: Literal =>
              paren(expr(l))
            case _ =>
              operand(qual, SqlPrecedence.Atom)
        base + "." + expr(name)
      case in: In =>
        val left  = operand(in.a, SqlPrecedence.Other)
        val right =
          in.list match
            case (s: SubQueryExpression) :: Nil =>
              expr(s)
            case _ =>
              paren(cl(in.list.map(x => expr(x))))
        wl(left, "in", right)
      case notIn: NotIn =>
        val left  = operand(notIn.a, SqlPrecedence.Other)
        val right =
          notIn.list match
            case (s: SubQueryExpression) :: Nil =>
              expr(s)
            case _ =>
              paren(cl(notIn.list.map(x => expr(x))))
        wl(left, "not in", right)
      case tupleIn: TupleIn =>
        generateTupleInExpression(tupleIn.tuple, tupleIn.list, "in")
      case tupleNotIn: TupleNotIn =>
        generateTupleInExpression(tupleNotIn.tuple, tupleNotIn.list, "not in")
      case a: ArrayConstructor =>
        dbType.arrayConstructorSyntax match
          case SQLDialect.ArraySyntax.ArrayPrefix =>
            text("ARRAY") + bracket(cl(a.values.map(expr(_))))
          case SQLDialect.ArraySyntax.ArrayLiteral =>
            bracket(cl(a.values.map(expr(_))))
          case SQLDialect.ArraySyntax.ArrayFunction =>
            text("array") + paren(cl(a.values.map(expr(_))))
      case r: RowConstructor =>
        paren(cl(r.values.map(expr(_))))
      case l: ListAggOverflowTruncate =>
        if dbType != DBType.Trino then
          notSupported("LISTAGG ... ON OVERFLOW TRUNCATE")
        val countDoc =
          if l.withCount then
            "with count"
          else
            "without count"
        wl(expr(l.separator), "on overflow truncate", l.filler.map(x => expr(x)), countDoc)
      case j: JsonPathFunction =>
        if dbType != DBType.Trino then
          notSupported(s"${j.functionName.toUpperCase} with non-default SQL/JSON clauses")
        def behavior(b: JsonBehavior, default: Option[Expression], on: String): Option[Doc] =
          if b == JsonBehavior.Null then
            None
          else
            Some(wl(b.sqlExpr, default.map(x => expr(x)), "on", on))
        val clauses =
          List(
            j.returning
              .map { r =>
                wl("returning", castTypeName(r))
              },
            Option.when(j.wrapper != JsonWrapper.Without)(text(j.wrapper.sqlExpr)),
            Option.when(j.omitQuotes)(text("omit quotes")),
            behavior(j.onEmpty, j.onEmptyDefault, "empty"),
            behavior(j.onError, j.onErrorDefault, "error")
          ).flatten
        text(j.functionName) + paren(wl(expr(j.input) + ",", expr(j.path), clauses))
      case j: JsonObjectConstructor =>
        // Special handling for JSON_OBJECT based on database type
        dbType match
          case DBType.DuckDB =>
            // DuckDB always uses: json_object('key1', value1, 'key2', value2), which keeps nulls
            // and repeated keys
            j.jsonObjectModifiers
              .foreach {
                case m @ (
                      JsonObjectModifier.ABSENT_ON_NULL | JsonObjectModifier.WITH_UNIQUE_KEYS
                    ) =>
                  notSupported(s"JSON_OBJECT with ${m.expr}")
                case _ =>
              }
            val params = j
              .jsonParams
              .map { p =>
                group(cl(expr(p.key), expr(p.value)))
              }
            text("json_object") + paren(cl(params*))
          case _ =>
            val params = j
              .jsonParams
              .map { p =>
                group(
                  wl(group(wl(text("KEY"), expr(p.key))), group(wl(text("VALUE"), expr(p.value))))
                )
              }
            val modifiers = wl(
              j.jsonObjectModifiers
                .map { m =>
                  text(m.expr)
                }
            )
            text("json_object") + paren(wl(cl(params), modifiers))
      case a: ArrayAccess =>
        val array =
          a.arrayExpr match
            case j: JsonLiteral if dbType == DBType.DuckDB =>
              // `'...'::JSON[1]` would be an array type
              paren(expr(j))
            case e =>
              operand(e, SqlPrecedence.Atom)
        val index =
          if dbType.countsArraysFromZero && !ofSqlText then
            zeroBasedIndex(a)
          else
            expr(a.index)
        array + text("[") + index + text("]")
      case c: CaseExpr =>
        wl(
          wl("case", c.target.map(expr)),
          c.whenClauses
            .map { w =>
              nest(newline + wl("when", group(expr(w.condition)), "then", expr(w.result)))
            },
          c.elseClause
            .map { e =>
              nest(newline + wl("else", group(expr(e))))
            },
          maybeNewline + "end"
        )
      case l: LambdaExpr =>
        val args = cl(l.args.map(expr(_)))
        if dbType == DBType.DuckDB && l.args.isEmpty then
          notSupported("A lambda without arguments")
        else if dbType == DBType.DuckDB then
          // DuckDB 2.0 rejects the deprecated arrow syntax (x -> body) in favor of `lambda x: body`
          text("lambda") + ws + args + ":" + wsOrNL + expr(l.body)
        else if l.args.size == 1 then
          args + ws + "->" + wsOrNL + expr(l.body)
        else
          paren(args) + ws + "->" + wsOrNL + expr(l.body)
      case other =>
        valueExpr(other)

  /** Structs, maps, casts, and what is left, apart from `expr` for the size of its stack frame */
  private def valueExpr(expression: Expression)(using sc: SyntaxContext): Doc =
    expression match
      case s: StructValue
          if dbType == DBType.Trino &&
            !s.fields.forall(f => SqlGenerator.isNamedExactly(f.value.dataType)) =>
        // Quotes keep the case of a name. The cast below has none, so Trino reads it in lower case
        def nameOf(f: StructField): String =
          if NameExpr.isPlainName(f.name) then
            f.name.toLowerCase
          else
            f.name
        expr(structOf(s.fields.map(f => nameOf(f) -> f.value)))
      case s: StructValue if dbType.supportRowExpr =>
        // For Trino
        val fields = s
          .fields
          .map { f =>
            expr(f.value)
          }
        val schema = s
          .fields
          .map { f =>
            val sqlType = DataType.toSQLType(checkedType(f.value.dataType), dbType)
            val name    =
              if NameExpr.isPlainName(f.name) then
                f.name
              else
                dbType.identifierQuote(f.name)
            group(text(name) + ws + sqlType)
          }
        text("cast") +
          paren(
            text("row") + paren(cl(fields)) + wsOrNL + text("as") + ws + text("row") +
              paren(cl(schema))
          )
      case s: StructValue if dbType == DBType.Hive =>
        val fields = s.fields.flatMap(f => List(text(dbType.stringLiteral(f.name)), expr(f.value)))
        text("named_struct") + paren(cl(fields))
      case s: StructValue =>
        val fields = s
          .fields
          .map { f =>
            // DuckDB and Snowflake take a string as the name of a field
            val name =
              if NameExpr.isPlainName(f.name) then
                f.name
              else
                dbType.stringLiteral(f.name)
            group(text(name) + ":" + ws + expr(f.value))
          }
        brace(cl(fields))
      case m: MapValue =>
        def keyExpr(e: Expression): Expression =
          e match
            case d: DoubleQuotedIdentifier =>
              // Wvlet may produce DoubleQuotedIdentifier, which is not supported in SQL
              SingleQuoteString(d.unquotedValue, NoSpan)
            case _ =>
              e

        mapOf(m.entries.map(e => keyExpr(e.key) -> e.value), m.span)
      case b: Between =>
        wl(
          operand(b.e, SqlPrecedence.Other),
          "between",
          operand(b.a, SqlPrecedence.Other),
          "and",
          operand(b.b, SqlPrecedence.Other)
        )
      case b: NotBetween =>
        wl(
          operand(b.e, SqlPrecedence.Other),
          "not between",
          operand(b.a, SqlPrecedence.Other),
          "and",
          operand(b.b, SqlPrecedence.Other)
        )
      case e: Extract =>
        extract(e)
      case Cast(s: StringLiteral, DataType.DurationType, _, span)
          if takesSingleUnits && !ofSqlText =>
        expr(GenericLiteral(DataType.DurationType, s, span))
      case c: Cast if c.castType == DataType.DurationType && takesSingleUnits && !ofSqlText =>
        // Hive multiplies only numbers
        val hint =
          if isHive then
            ""
          else
            ". Multiply a literal instead: n * '1 day':duration"
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"${dbType} can't cast a value to a duration${hint}",
            ctx.sourceLocationAt(c.span)
          )
      case c: Cast =>
        val castKeyword =
          if c.tryCast then
            "try_cast"
          else
            "cast"

        group(
          wl(text(castKeyword) + paren(wl(expr(c.child), "as", text(castTypeName(c.castType)))))
        )
      case c: Collate =>
        if !(
            dbType == DBType.DuckDB || dbType == DBType.InMemory || dbType == DBType.Wvlet
          )
        then
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"COLLATE ${c.collation} has no translation to ${dbType}",
              ctx.sourceLocationAt(c.span)
            )
        operand(c.child, SqlPrecedence.Atom) + ws + text("COLLATE") + ws + text(
          dbType.qualifiedName(c.collation)
        )
      case a: AtTimeZone =>
        operand(a.expr, SqlPrecedence.Atom) + ws + text("AT") + ws + text("TIME") + ws +
          text("ZONE") + ws + operand(a.timezone, SqlPrecedence.Atom)
      case n: NativeExpression if n.name == "ulid_string" =>
        text(ulidSql(n))
      case n: NativeExpression =>
        expr(ExpressionEvaluator.eval(n))
      case u: UserFunctionCall =>
        // Only the Wvlet engine runs user-defined functions; its SQL is for display
        if dbType != DBType.Wvlet then
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"User-defined function ${u.name} runs only on the Wvlet engine, not on ${dbType}",
              ctx.sourceLocationAt(u.span)
            )
        text(u.name) + paren(cl(u.args.map(expr)))
      case e: Exists =>
        wl(text("exists"), expr(e.child))
      case c: ColumnDef =>
        val baseColumn       = wl(expr(c.columnName), text(castTypeName(c.columnType)))
        val columnAttributes =
          List(
            // Add key constraints
            Option.when(c.primaryKey)(text("primary key")),
            Option.when(c.unique)(text("unique")),
            // Add NOT NULL constraint
            Option.when(c.notNull)(text("not null")),
            // Add COMMENT attribute
            c.comment.map(comment => wl(text("comment"), text(dbType.stringLiteral(comment)))),
            // Add DEFAULT value
            c.defaultValue.map(default => wl(text("default"), expr(default))),
            // Add WITH properties
            Option.when(c.properties.nonEmpty)(
              wl(
                text("with"),
                paren(
                  cl(
                    c.properties
                      .map { case (key, value) =>
                        wl(expr(key), text("="), expr(value))
                      }
                  )
                )
              )
            ),
            c.position
              .map { p =>
                if dbType == DBType.DuckDB then
                  notSupported("The position of a column")
                p match
                  case ColumnPosition.First =>
                    text("first")
                  case ColumnPosition.Last =>
                    text("last")
                  case ColumnPosition.After(column) =>
                    wl("after", expr(column))
              }
          ).flatten

        if columnAttributes.nonEmpty then
          wl(baseColumn +: columnAttributes)
        else
          baseColumn
      case l: LikeTableDef =>
        if l.includeProperties then
          wl("like", expr(l.tableName), "including", "properties")
        else
          // Default is EXCLUDING PROPERTIES, so we can omit it for cleaner output
          wl("like", expr(l.tableName))
      case p: NoNameParameter =>
        text("?")
      case i: IndexedParameter =>
        text(s"$$${i.index}")
      case n: NamedParameter =>
        text(s"$$${n.name}")
      case w: WhenClause =>
        // Without its CASE, in the names of columns
        wl("when", expr(w.condition), "then", expr(w.result))
      case other =>
        unsupportedNode(s"Expression ${other.nodeName}", other.span)

  private def logicalChain(c: LogicalConditionalExpression)(using sc: SyntaxContext): Doc =
    // For adding optional newlines for AND/OR
    val p = SqlPrecedence.of(c)
    // As a loop over `a and b and c`, which can have more operands than the stack has room for
    @scala.annotation.tailrec
    def chain(
        x: LogicalConditionalExpression,
        rights: List[Expression]
    ): (Expression, List[Expression]) =
      x.left match
        case l: LogicalConditionalExpression if l.operatorName == c.operatorName =>
          chain(l, x.right :: rights)
        case first =>
          (first, x.right :: rights)
    val (first, others) = chain(c, Nil)
    concat(
      operand(first, p) ::
        others.map(right => wsOrNL + text(c.operatorName) + ws + operand(right, p))
    )

  /** An operand of an operator, parenthesized if it binds more loosely than the operator needs */
  private def operand(e: Expression, precedence: Int)(using sc: SyntaxContext): Doc =
    if SqlPrecedence.of(e) < precedence then
      paren(expr(e))
    else
      expr(e)

  private def generateTupleInExpression(
      tuple: Expression,
      list: List[Expression],
      operator: String
  ): Doc =
    val left  = expr(tuple)
    val right =
      list match
        case (s: SubQueryExpression) :: Nil =>
          expr(s)
        case _ =>
          paren(cl(list.map(x => expr(x))))
    wl(left, operator, right)

  /** A comment in its place would run as a statement that does nothing, or as another query */
  private def unsupportedNode(nodeType: String, span: Span): Nothing =
    throw StatusCode
      .NOT_IMPLEMENTED
      .newException(s"No SQL for ${nodeType} on ${dbType}", ctx.sourceLocationAt(span))

end SqlGenerator
