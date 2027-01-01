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
package wvlet.lang.engine.plan

import wvlet.lang.compiler.analyzer.AggregationFunctions.followsOrder
import wvlet.lang.api.Span
import wvlet.lang.api.Span.NoSpan
import wvlet.lang.api.StatusCode
import wvlet.lang.api.TracedError
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.SourceLocator
import wvlet.lang.compiler.parser.SqlParser
import wvlet.lang.compiler.udf.UdfCalls
import wvlet.lang.engine.exec.*
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.runtime.FoldConstants
import wvlet.lang.engine.udf.*
import wvlet.lang.engine.vector.*
import wvlet.lang.ext.NativeFunction
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.InputColumn
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.Relation

import java.math.BigDecimal as JBigDecimal
import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * Columns visible to an expression. Column indexes resolve to `offset + i`; when a name is not
  * found here, the parent scope (an enclosing query) is searched
  */
case class BindScope(schema: Schema, offset: Int = 0, parent: Option[BindScope] = None):
  def width: Int = schema.size

  private def matches(f: Field, qualifier: Option[String], name: String, exact: Boolean): Boolean =
    val nameOk =
      if exact then
        f.name == name
      else
        f.name.equalsIgnoreCase(name)
    nameOk && qualifier.forall(q => f.qualifiers.exists(_.equalsIgnoreCase(q)))

  /**
    * The inputs (their qualifiers) whose columns `name` matches in the nearest scope that has it,
    * when there is more than one, which is ambiguous; empty otherwise. Names match ignoring case,
    * as in SQL; one input's duplicate names are not ambiguous, nor columns that `equated` says a
    * join condition made equal (by a qualifier of each)
    */
  def ambiguousInputs(
      qualifier: Option[String],
      name: String,
      equated: (String, String) => Boolean = (_, _) => false
  ): Seq[Set[String]] =
    val found = schema
      .fields
      .filter(f => matches(f, qualifier, name, exact = false) && !f.name.startsWith("__wv_"))
    if found.size == 1 then
      Nil
    else if found.nonEmpty then
      val inputs = found.map(_.qualifiers.map(_.toLowerCase).toSet).distinct
      def linked(a: Set[String], b: Set[String]): Boolean = a.exists(x => b.exists(equated(x, _)))
      // The inputs reachable from the first through equated columns read as one column
      var one  = Set(inputs.head)
      var more = true
      while more do
        val next = inputs.filter(g => !one.contains(g) && one.exists(linked(_, g)))
        one ++= next
        more = next.nonEmpty
      if one.size == inputs.size then
        Nil
      else
        inputs
    else
      parent.map(_.ambiguousInputs(qualifier, name, equated)).getOrElse(Nil)

  def find(qualifier: Option[String], name: String): Option[(Int, Field)] =
    def matches(f: Field, exact: Boolean): Boolean = this.matches(f, qualifier, name, exact)
    val fields                                     = schema.fields
    var i = fields.indexWhere(f => matches(f, exact = true))
    if i < 0 then
      i = fields.indexWhere(f => matches(f, exact = false))
    if i < 0 then
      i = usingKey(qualifier, name)
    if i >= 0 then
      Some((offset + i, fields(i)))
    else
      parent.flatMap(_.find(qualifier, name))

  /** The position of an input's own key under an outer USING join, or -1 */
  private def usingKey(qualifier: Option[String], name: String): Int =
    if qualifier.isEmpty then
      -1
    else
      schema
        .fields
        .indexWhere(matches(_, qualifier, s"${BindScope.UsingKeyPrefix}${name}", exact = false))

  def hasQualifier(q: String): Boolean =
    schema.fields.exists(_.qualifiers.exists(_.equalsIgnoreCase(q))) ||
      parent.exists(_.hasQualifier(q))

end BindScope

object BindScope:
  /** The name prefix of an input's own key under an outer USING join, which `u.b` reads */
  val UsingKeyPrefix = "__wv_using_"

/**
  * A column that doesn't resolve in the binding scope. Planning also binds expressions to test
  * where they resolve (`Planner.bindsIn`, `isCorrelated`) and catches this, so without `stackTrace`
  * it is thrown without filling in one
  */
class ColumnNotFound(
    msg: String,
    stackTrace: Boolean = true,
    // The qualifier and name that didn't resolve
    val column: Option[(Option[String], String)] = None
) extends Exception(msg, null, true, stackTrace)
    with TracedError

/**
  * A scalar subquery that reads the outer row in a way the engine doesn't support. A
  * [[ColumnNotFound]], since the callers that try other plans handle it in the same way
  */
class UnsupportedCorrelation(msg: String) extends ColumnNotFound(msg)

/** A subquery used as a value that returns `n` columns instead of one */
class SubqueryColumnCount(n: Int)
    extends WvletLangException(
      StatusCode.INVALID_ARGUMENT,
      s"The subquery returns ${n} columns, where one is expected"
    )

/** A column of the scope that has no such field */
class FieldNotFound(error: WvletLangException) extends ColumnNotFound(error.getMessage)

/**
  * Aggregation context: grouping keys (bound over the input) and the aggregate calls collected
  * while binding select items. Post-aggregation column layout: keys, then aggregates
  */
class AggContext(
    val input: BindScope,
    val keyNames: IndexedSeq[String],
    val keys: IndexedSeq[VExpr],
    val groupingId: Option[Int] = None,
    // Reject a column outside aggregates, as SQL does, instead of reading it as a list
    val strict: Boolean = false,
    // The text of each key (SourceKey), with grouping sets, whose keys stay apart when they bind
    // to the same expression (x and x::INTEGER)
    val keySources: IndexedSeq[String] = IndexedSeq.empty,
    // The rows of a group (`_`), and the sort keys that its lists are in the order of
    groupedRow: => Option[VExpr] = None,
    listOrder: => Seq[SortKey] = Nil,
    // Read a column that isn't a key as its value in the only row of each group, not as a list
    val singleRow: Boolean = false
):
  val calls = mutable.ArrayBuffer.empty[AggCall]

  private var aggregated = false

  /**
    * Whether an expression bound here calls an aggregate function. `calls` can't tell: it also has
    * the implicit lists and values of columns that aren't grouping keys
    */
  def callsAggregate: Boolean = aggregated

  private val columnLists = mutable.Set.empty[VExpr]

  /** What `c`, a column that isn't a grouping key, reads in each group: the list of its values */
  def groupColumn(c: ColRef): VExpr =
    if singleRow then
      addCall(AggCall("arbitrary", Seq(c), distinct = false, filter = None, c.ptype))
    else
      val list = listOf(c)
      columnLists += list
      list

  /** The rows of each group, over the input of a grouping */
  def rows: Option[VExpr] = groupedRow.map(listOf)

  private def listOf(value: VExpr): VExpr =
    val keys = listOrder
    addCall(
      AggCall(
        "array_agg",
        value +: keys.map(_.expr),
        distinct = false,
        filter = None,
        PType.ListT(value.ptype),
        keys.map(k => SortDir(k.ascending, k.nullsFirst))
      )
    )

  def isColumnList(e: VExpr): Boolean = columnLists.contains(e)

  /** Add an aggregate call of the query's text */
  def addAggregate(c: AggCall): VExpr =
    aggregated = true
    if !followsOrder(c.name) || c.distinct || c.order.nonEmpty then
      addCall(c)
    else
      val keys = listOrder
      addCall(
        c.copy(
          args = c.args ++ keys.map(_.expr),
          order = keys.map(k => SortDir(k.ascending, k.nullsFirst))
        )
      )

  def addCall(c: AggCall): VExpr =
    val id = c.id
    val i  =
      calls.indexWhere(_.id == id) match
        case -1 =>
          calls += c
          calls.size - 1
        case existing =>
          existing
    ColRef(keys.size + i, c.ptype, c.name)

  def keyRef(i: Int): VExpr = ColRef(i, keys(i).ptype, keyNames(i))

  /** A context with the same keys and rules and no calls yet */
  def fresh: AggContext = AggContext(
    input,
    keyNames,
    keys,
    groupingId,
    strict,
    keySources,
    groupedRow,
    listOrder,
    singleRow
  )

  def outputSchema: Schema = Schema(
    keys
      .indices
      .map(i =>
        Field(
          keyNames(i),
          keys(i).ptype,
          variant = variantInput(keys(i)),
          narrow = inputField(keys(i)).flatMap(_.narrow)
        )
      ) ++
      calls.map { c =>
        val passed = c.args.headOption.filter(_ => AggContext.passThrough.contains(c.name))
        val passes = passed.exists(variantInput)
        Field(c.display, c.ptype, variant = passes).copy(narrow =
          passed.flatMap(inputField).flatMap(_.narrow)
        )
      }
  )

  /** Whether `e`, bound over the aggregated rows, reads a key or call of VARIANT values */
  def variantAt(e: VExpr): Boolean =
    e match
      case ColRef(i, _, _) =>
        outputSchema.fields.lift(i).exists(_.variant)
      case _ =>
        false

  /** Whether `e` reads an input column of VARIANT values as is */
  private def variantInput(e: VExpr): Boolean = inputField(e).exists(_.variant)

  private def inputField(e: VExpr): Option[Field] =
    e match
      case ColRef(i, _, _) if i - input.offset >= 0 && i - input.offset < input.width =>
        Some(input.schema(i - input.offset))
      case _ =>
        None

  /** [[Field.narrow]] of the key or call that `e`, bound over the aggregated rows, reads as is */
  def narrowAt(e: VExpr): Option[String] =
    e match
      case ColRef(i, _, _) =>
        outputSchema.fields.lift(i).flatMap(_.narrow)
      case _ =>
        None

end AggContext

object AggContext:
  /** Aggregates whose result is one of their argument's values */
  val passThrough: Set[String] = Set("arbitrary", "any_value", "first", "last", "min", "max")

object Binder:
  /**
    * The element types for which the body of a lambda over lists of unknown element types is bound
    * to key the call, the first that binds
    */
  val lambdaKeyTypes: Seq[PType] = Seq(
    PType.AnyT,
    PType.Int64,
    PType.Float64,
    PType.Str,
    PType.Bool
  )

  /** The engine compares strings in DuckDB's default (binary) order only */
  def checkCollation(c: Collate): Unit =
    if !Set("binary", "c").contains(c.collation.toLowerCase) then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"The Wvlet engine applies only the binary collation, not COLLATE ${c.collation}"
        )

  /**
    * Drop the binary collations, which are the default, before planning, so that `order by 1
    * collate c` stays a position, and reject the others
    */
  def withoutCollations(r: Relation): Relation = r
    .transformUpExpressions { case c: Collate =>
      checkCollation(c)
      c.child
    }
    .asInstanceOf[Relation]

  /** Up to how many templates stay parsed, for a process that runs ever new queries */
  private[plan] val MaxTemplates: Int = 1024

  // Parsed templates by their text, the least recently used first
  private val templateCache =
    new java.util.LinkedHashMap[String, Expression](64, 0.75f, true):
      override def removeEldestEntry(e: java.util.Map.Entry[String, Expression]): Boolean =
        size() > MaxTemplates

  private[plan] def cachedTemplates: Int = templateCache.synchronized(templateCache.size())

  private[plan] def parsedTemplate(text: String): Expression = templateCache.synchronized(
    templateCache.computeIfAbsent(text, parseTemplateText(_))
  )

  private val PlaceholderPrefix = "__wv_p"

  val IntervalFunction = "__wv_interval"

  /** List functions that take a lambda argument, bound by `bindLambdaCall` */
  val LambdaFunctions: Set[String] = Set(
    "list_transform",
    "array_transform",
    "list_apply",
    "array_apply",
    "apply",
    "list_filter",
    "array_filter",
    "filter",
    "list_reduce",
    "array_reduce",
    "reduce",
    "zip_with"
  )

  private val IntervalPattern = """(?i)\binterval\s*\(([^()]*)\)\s*([a-z]+)""".r

  val ConcatFunction = "__wv_concat"

  // Operands of a `||` chain: placeholders, string literals, calls without nested parens, and
  // (qualified) column names
  private val ConcatOperand =
    s"""(?:${PlaceholderPrefix}[0-9]+|'(?:[^']|'')*'|[A-Za-z_][A-Za-z_0-9]*\\([^()]*\\)|[A-Za-z_][A-Za-z_0-9]*(?:\\.[A-Za-z_][A-Za-z_0-9]*)*)"""

  private val ConcatOperandPattern = ConcatOperand.r
  private val ConcatKeywords       = Set(
    "case",
    "when",
    "then",
    "else",
    "end",
    "and",
    "or",
    "not",
    "is",
    "in",
    "like",
    "between"
  )

  // A string literal outside a chain matches alone, so that a `||` inside it stays as it is
  private val ConcatChainPattern =
    s"""(${ConcatOperand}(?:\\s*\\|\\|\\s*${ConcatOperand})+)|'(?:[^']|'')*'""".r

  /**
    * The SQL parser has no `||` operator: rewrite chains `a || b || f(x)` over simple operands into
    * an engine-internal n-ary concat function with the same NULL semantics
    */
  def rewriteConcat(sql: String): String = ConcatChainPattern.replaceAllIn(
    sql,
    m =>
      val chain    = m.group(1)
      val operands =
        if chain == null then
          Nil
        else
          ConcatOperandPattern.findAllIn(chain).toList
      scala
        .util
        .matching
        .Regex
        .quoteReplacement(
          // A keyword (`case x when ... end || y`) is not an operand: the parser reports the chain
          if operands.isEmpty || operands.exists(o => ConcatKeywords.contains(o.toLowerCase)) then
            m.matched
          else if takesOperandOf(m) then
            throw StatusCode
              .NOT_IMPLEMENTED
              .newException(
                "Arithmetic beside || isn't supported in SQL text by the wvlet engine. " +
                  "Use concat(...), as in concat(a + b, 'x')"
              )
          else
            operands.mkString(s"${ConcatFunction}(", ", ", ")")
        )
  )

  // Whether an arithmetic operator, which binds tighter than `||`, is beside the chain. Not a comment
  private def takesOperandOf(chain: scala.util.matching.Regex.Match): Boolean =
    val before = chain.before.toString.stripTrailing
    val after  = chain.after.toString.stripLeading
    before.lastOption.exists("+-*/%".contains(_)) && !before.endsWith("*/") ||
    after.headOption.exists("+-*/%".contains(_)) &&
    !after.startsWith("--") && !after.startsWith("/*")

  private val ExtractPattern = """(?i)\bextract\s*\(\s*([a-z_]+)\s+from\s+""".r

  private val ExtractPrefix = """(?i)\bextract\(\s*$""".r

  /** IN-list items with list arguments expanded in place */
  private def flattenList(list: List[Expression]): List[Expression] = list.flatMap { x =>
    unwrapArg(x) match
      case l: ListExpr =>
        flattenList(l.exprs)
      case other =>
        List(other)
  }

  private def unwrapArg(e: Expression): Expression =
    e match
      case f: FunctionArg =>
        unwrapArg(f.value)
      case t: TypedExpression =>
        unwrapArg(t.child)
      case other =>
        other

  /** Parse a `sql"..."` template into an expression whose `${...}` parts are placeholder names */
  def parseTemplate(parts: List[Expression]): (Expression, Map[String, Expression]) =
    val sb   = StringBuilder()
    val args = mutable.LinkedHashMap.empty[String, Expression]
    parts.foreach {
      case s: StringPart =>
        sb.append(s.value)
      case e =>
        unwrapArg(e) match
          // A field name of extract(<field> from ...) must be inlined as a keyword
          // (not the first argument of regexp_extract)
          case lit: StringLiteral if ExtractPrefix.findFirstIn(sb.toString).isDefined =>
            sb.append(lit.unquotedValue)
          case _ =>
            val name = s"${PlaceholderPrefix}${args.size}"
            args(name) = e
            sb.append(name)
    }
    val text   = sb.toString
    val parsed = parsedTemplate(text)
    (parsed, args.toMap)

  end parseTemplate

  private def parseTemplateText(text: String): Expression =
    // extract(<field> from x) becomes date_part('<field>', x) so that engine-specific fields (e.g.,
    // isodow) need no SQL-parser support
    // INTERVAL (n) unit becomes an engine-internal function for non-literal amounts
    val sql = IntervalPattern.replaceAllIn(
      ExtractPattern.replaceAllIn(text, m => s"date_part('${m.group(1)}', "),
      m => s"${IntervalFunction}(${m.group(1)}, '${m.group(2)}')"
    )
    parsingSqlText {
      SqlParser(CompilationUnit.fromSqlString(rewriteConcat(sql))).wholeExpression().markInSqlText()
    }

  /**
    * Parse SQL text of a query. A syntax error has no file: the location of the text's own unit is
    * dropped, and the error is at the node that holds the text
    */
  def parsingSqlText[A](body: => A): A =
    try
      body
    catch
      case e: WvletLangException if !e.sourceLocation.position.isEmpty =>
        val msg = e
          .getMessage
          .replace(s" (${e.sourceLocation.locationString})", "")
          .replaceAll("\n  --> .*", "")
        throw e.statusCode.newException(msg, e)

  /**
    * Replace `sql"..."` templates with the parsed SQL expression, arguments substituted. `x in
    * (${v})` expands list arguments in place and becomes an IN-subquery for a subquery argument
    */
  def expandTemplates(e: Expression): Expression = e.transformUpExpression(expandRule)

  /**
    * A plan with the templates in its expressions expanded, as [[expandTemplates]] expands a
    * subquery's plan: equal to the copy of `p` in a condition expanded around it
    */
  def expandTemplatesIn(p: LogicalPlan): LogicalPlan = p.transformUpExpressions(expandRule)

  /**
    * Whether `e` calls a function that returns a new value on every call (`random()`), or a native
    * function, anywhere: in lambda bodies, subqueries, and `sql"..."` templates too. It reads the
    * unbound expression, as a lambda body may be bound only when its list is evaluated
    */
  def callsVolatile(e: Expression): Boolean =
    def calls(x: Any): Boolean =
      x match
        case f: FunctionApply
            if ScalarFunctions.volatileFunctions.contains(functionName(f).toLowerCase) =>
          true
        case n: NativeExpression =>
          NativeFunction.isImplemented(n.name)
        case _: Span =>
          false
        case xs: Iterable[?] =>
          xs.exists(calls)
        case p: Product =>
          p.productIterator.exists(calls)
        case _ =>
          false
    calls(expandTemplates(e))

  /**
    * Whether `e` reads, anywhere, what its text doesn't identify: the rows of a subquery, or the
    * query's clock
    */
  def readsContext(e: Expression): Boolean =
    def reads(x: Any): Boolean =
      x match
        case _: LogicalPlan | _: CurrentTimeBase =>
          true
        case f: FunctionApply if functionName(f).equalsIgnoreCase("now") =>
          true
        case _: Span =>
          false
        case xs: Iterable[?] =>
          xs.exists(reads)
        case p: Product =>
          p.productIterator.exists(reads)
        case _ =>
          false
    reads(expandTemplates(e))

  private lazy val expandRule: PartialFunction[Expression, Expression] = {
    case s: InterpolatedString if isSqlTemplate(s) =>
      val (parsed, args) = parseTemplate(s.parts)
      val expandedArgs   = args.map((k, v) => k -> expandTemplates(unwrapArg(v)))
      substitute(parsed, expandedArgs)
    case t: TypedExpression =>
      t.child
    case in: In =>
      val items = flattenList(in.list)
      items match
        case List(s: SubQueryExpression) =>
          InRelation(in.a, s.query, in.span).withSqlTextMarkOf(in)
        case _ =>
          in.copy(list = items).withSqlTextMarkOf(in)
    case in: NotIn =>
      val items = flattenList(in.list)
      items match
        case List(s: SubQueryExpression) =>
          NotInRelation(in.a, s.query, in.span).withSqlTextMarkOf(in)
        case _ =>
          in.copy(list = items).withSqlTextMarkOf(in)
  }

  private def substitute(e: Expression, args: Map[String, Expression]): Expression =
    def listItems(list: List[Expression]): List[Expression] = flattenList(
      list.map {
        case i: Identifier if args.contains(i.leafName) =>
          args(i.leafName)
        case other =>
          other
      }
    )
    def subqueryOf(items: List[Expression]): Option[Relation] =
      items.map(unwrapArg) match
        case List(s: SubQueryExpression) =>
          Some(s.query)
        case _ =>
          None
    e.transformUpExpression {
      case i: Identifier if args.contains(i.leafName) =>
        args(i.leafName)
      case in: In =>
        val items = listItems(in.list)
        subqueryOf(items) match
          case Some(q) =>
            InRelation(in.a, q, in.span).withSqlTextMarkOf(in)
          case None =>
            in.copy(list = items).withSqlTextMarkOf(in)
      case in: NotIn =>
        val items = listItems(in.list)
        subqueryOf(items) match
          case Some(q) =>
            NotInRelation(in.a, q, in.span).withSqlTextMarkOf(in)
          case None =>
            in.copy(list = items).withSqlTextMarkOf(in)
    } match
      case i: Identifier if args.contains(i.leafName) =>
        args(i.leafName)
      case other =>
        other

  end substitute

  def isSqlTemplate(e: InterpolatedString): Boolean =
    e.prefix.leafName == "sql" || e.prefix.leafName == "expr"

  /** The element type of lists produced by a constant expression, or Any */
  def listElementType(e: VExpr): PType =
    e match
      case _ if e.ptype.isInstanceOf[PType.ListT] && e.ptype != PType.ListT(PType.Null) =>
        e.ptype.asInstanceOf[PType.ListT].element
      // A list of values that aren't constant, or a function keeping its lists' elements, isn't
      // evaluated: one draw may be all NULL
      case RowFn("list" | "array", args, _, _, _, _) if !e.isConstant =>
        commonElementType(args.map(_.ptype))
      case RowFn(
            "list_sort" | "list_reverse_sort" | "list_reverse" | "list_distinct" | "list_slice" |
            "list_exclude",
            args,
            _,
            _,
            _,
            _
          ) if !e.isConstant && args.nonEmpty =>
        listElementType(args.head)
      case RowFn("list_concat", args, _, _, _, _) if !e.isConstant =>
        commonElementType(args.map(listElementType))
      case RowFn(_, _, _, k: KeyedFn, _, _) if !e.isConstant =>
        k.elementType
      case _ if !e.isConstant && !e.isInstanceOf[Const] =>
        PType.AnyT
      case _ =>
        e.eval(Batch.ofRows(1)).get(0) match
          case s: Seq[?] =>
            elementTypeOf(s)
          case _ =>
            PType.AnyT

  /** The common type of element types: Any when one is unknown or the kinds are mixed */
  private def commonElementType(ts: Seq[PType]): PType =
    ts.filter(_ != PType.Null).distinct match
      case Seq() =>
        PType.AnyT
      case Seq(t) =>
        t
      case many if many.forall(_.isNumeric) =>
        many.reduce(PType.common)
      case _ =>
        PType.AnyT

  /** The common type of list element values: Int32 for an empty list, Any for mixed kinds */
  def elementTypeOf(s: Seq[?]): PType =
    val ts =
      s.filter(_ != null)
        .map {
          case _: Int =>
            PType.Int32
          case _: Long =>
            PType.Int64
          case _: Double =>
            PType.Float64
          case d: java.math.BigDecimal =>
            PType.decimalOf(d)
          case _: String =>
            PType.Str
          case _: Boolean =>
            PType.Bool
          case _ =>
            PType.AnyT
        }
        .distinct
    ts match
      case Seq() =>
        PType.Int32
      case Seq(t) =>
        t
      case many if many.forall(_.isNumeric) =>
        many.reduce(PType.commonValue)
      case _ =>
        PType.AnyT

  end elementTypeOf

  /** True when the expression has an aggregate call outside subqueries and window functions */
  def containsAggregate(e: Expression): Boolean =
    e match
      case f: FunctionApply
          if f.window.isEmpty &&
            (Aggregates.isAggregate(functionName(f)) || functionName(f) == "grouping") =>
        // grouping() reads the grouping id of aggregated rows
        true
      case f: FunctionApply if f.window.isDefined =>
        // Window arguments may still contain aggregates (e.g. sum(sum(x)) over ...)
        f.args.exists(a => containsAggregate(a.value))
      case w: WindowApply =>
        w.base match
          case f: FunctionApply =>
            f.args.exists(a => containsAggregate(a.value))
          case _ =>
            false
      case s: InterpolatedString if isSqlTemplate(s) =>
        val (parsed, args) = parseTemplate(s.parts)
        containsAggregate(parsed) || args.values.exists(containsAggregate)
      case in: InRelation =>
        // Of the compared value, not of the subquery
        containsAggregate(in.a)
      case in: NotInRelation =>
        containsAggregate(in.a)
      case _: SubQueryExpression | _: Exists =>
        false
      case a: AllColumns =>
        false
      case other =>
        other.children.exists(containsAggregate)

  def containsWindow(e: Expression): Boolean =
    e match
      case f: FunctionApply if f.window.isDefined =>
        true
      case _: WindowApply =>
        true
      case s: InterpolatedString if isSqlTemplate(s) =>
        val (parsed, args) = parseTemplate(s.parts)
        containsWindow(parsed) || args.values.exists(containsWindow)
      case _: SubQueryExpression | _: Exists | _: InRelation | _: NotInRelation =>
        false
      case other =>
        other.children.exists(containsWindow)

  /** The sides of trim(side from s), which the SQL parser passes as an argument */
  private val TrimSides = Set("leading", "trailing", "both")

  /**
    * The value of an argument. The engine's functions have no parameter names
    */
  def argOf(a: FunctionArg): Expression =
    a.name match
      case Some(n) =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"The engine's functions have no argument named ${n.name}")
      case None =>
        a.value

  /** The first DISTINCT, ORDER BY, or FILTER of a call */
  def modifierOf(f: FunctionApply): Option[String] =
    if f.args.exists(_.isDistinct) then
      Some("DISTINCT")
    else if f.args.exists(_.orderBy.nonEmpty) then
      Some("ORDER BY")
    else
      f.filter.map(_ => "FILTER")

  /** The arguments of an aggregate or window call; `count(*)` has none */
  def callArgs(f: FunctionApply): List[Expression] =
    def isStar(a: FunctionArg): Boolean =
      a.value match
        case _: AllColumns | _: Wildcard =>
          true
        case _ =>
          false
    if f.args.exists(a => isStar(a) && a.isDistinct) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"${functionName(f)}(DISTINCT *) is not supported; list the columns")
    if f.args.exists(isStar) && (f.args.size > 1 || functionName(f) != "count") then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"${functionName(f)} doesn't take * as an argument; only count(*) does")
    f.args.filterNot(isStar).map(argOf)

  def functionName(f: FunctionApply): String =
    f.base match
      case i: Identifier =>
        i.leafName.toLowerCase
      case d: DotRef =>
        d.name.leafName.toLowerCase
      case other =>
        other.toString.toLowerCase

  def intervalOf(i: IntervalLiteral): Interval =
    // As in DuckDB, which reads no `X TO Y` range (Trino's `'1-2' YEAR TO MONTH` runs on Trino)
    i.end
      .foreach { e =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"${i.startField.name.toUpperCase} TO ${e.name.toUpperCase} is not supported"
          )
      }
    val raw = i.value.trim
    val v   =
      raw.toDoubleOption match
        case Some(n) =>
          // As in DuckDB, `interval '1.5' day` is 1 day: only seconds keep a literal's fraction
          val amount =
            if i.startField == IntervalField.Second then
              n
            else
              n.toLong.toDouble
          intervalOf(i.startField.name, amount)
        case None =>
          Interval
            .tryParse(raw)
            .getOrElse(
              throw StatusCode.INVALID_ARGUMENT.newException(s"Invalid interval: ${i.value}")
            )
    if i.sign == Sign.Negative then
      v.negate
    else
      v

  end intervalOf

  /** An interval of `n` units */
  def intervalOf(unit: String, n: Double): Interval = Interval.of(unit, n)

end Binder

/**
  * Binds wvlet expressions to vectorized expressions over a [[BindScope]].
  *
  * @param subst
  *   placeholder names of a `sql"..."` template being bound, mapped to their argument expressions
  * @param agg
  *   when set, bind in post-aggregation mode: aggregate calls are collected into the context and
  *   other references must be grouping keys
  */
class Binder(
    planner: Planner,
    val scope: BindScope,
    agg: Option[AggContext] = None,
    subst: Map[String, Expression] = Map.empty
):
  import Binder.*

  def plannerRef: Planner = planner

  /** The aggregation context when binding over aggregated rows */
  def aggContext: Option[AggContext] = agg

  private def withSubst(m: Map[String, Expression]): Binder = Binder(
    planner,
    scope,
    agg,
    subst ++ m
  )

  /** A binder over the aggregation input, for aggregate arguments and grouping keys */
  private def inputBinder: Binder =
    agg match
      case Some(a) =>
        Binder(planner, a.input, None, subst)
      case None =>
        this

  private def unsupported(e: Expression): Nothing = error(
    s"Unsupported expression in the engine: ${e.nodeName} (${e})",
    e
  )

  private def error(msg: String, e: Expression): Nothing =
    throw StatusCode.INVALID_ARGUMENT.newException(msg)

  // Record the failing expressions on the error, innermost first, to find its place in the sources
  private inline def traced[A](e: Expression)(inline body: A): A =
    try
      body
    catch
      case x: TracedError =>
        SourceLocator.trace(x, e)
        throw x

  def bind(e: Expression): VExpr =
    agg match
      case Some(a) =>
        asFloat32(e, traced(e)(bindInAgg(e, a)))
      case None =>
        bindExpr(e)

  /** Whether the compiler types `e` FLOAT (REAL): a 32-bit value, held in a double */
  private def isFloat32(e: Expression): Boolean =
    try
      e.dataType == DataType.FloatType || e.dataType == DataType.RealType
    catch
      case NonFatal(_) =>
        false

  /** `v`, the value of `e`, rounded to 32 bits when `e` is FLOAT, as DuckDB computes FLOAT */
  private def asFloat32(e: Expression, v: VExpr): VExpr =
    v match
      // A column holds rounded values already; a cast to FLOAT of a DOUBLE column doesn't
      case _: ColRef if e.isInstanceOf[Identifier] || e.isInstanceOf[DotRef] =>
        v
      case f: RowFn if f.name == "float32" =>
        v
      // SUM and AVG of FLOAT are DOUBLE in DuckDB; MIN and MAX keep values already rounded
      case _ if isAggregateCall(e) =>
        v
      case _ if v.ptype != PType.Float64 || !isFloat32(e) =>
        v
      case _ =>
        float32(v)

  private def isAggregateCall(e: Expression): Boolean =
    e match
      case f: FunctionApply =>
        Aggregates.isAggregate(functionName(f))
      case s: SingleColumn =>
        isAggregateCall(s.expr)
      case a: Alias =>
        isAggregateCall(a.expr)
      case p: ParenthesizedExpression =>
        isAggregateCall(p.child)
      case _ =>
        false

  /** `v` rounded to 32 bits; constants fold, unless out of the FLOAT range (an error per row) */
  private def float32(v: VExpr): VExpr =
    val r = RowFns("float32", Seq(v), PType.Float64)("float32")
    v match
      case Const(null, _) =>
        Const(null, PType.Float64)
      case Const(x: Number, _) =>
        try
          Const(r.f(Array(x)), PType.Float64)
        catch
          case NonFatal(_) =>
            r
      case _ =>
        r

  // --- aggregation mode -------------------------------------------------------------------

  private def bindInAgg(e: Expression, a: AggContext): VExpr =
    e match
      case f: FunctionApply if f.window.isEmpty && functionName(f) == "grouping" =>
        bindGrouping(f, a)
      case f: FunctionApply if f.window.isEmpty && Aggregates.isAggregate(functionName(f)) =>
        temporalAggregate(aggCall(f), a)
      case s: InterpolatedString if isSqlTemplate(s) =>
        bindInAgg(expandTemplates(s), a)
      case t: TypedExpression =>
        bindInAgg(t.child, a)
      case p: ParenthesizedExpression =>
        bindInAgg(p.child, a)
      case s: SingleColumn =>
        bindInAgg(s.expr, a)
      case al: Alias =>
        bindInAgg(al.expr, a)
      case g: GroupingKey =>
        bindInAgg(g.child, a)
      case i: Identifier if subst.contains(i.leafName) =>
        bindInAgg(subst(i.leafName), a)
      case r: ContextInputRef =>
        a.rows.getOrElse(bindExpr(r))
      case _ =>
        // A grouping key, referenced by its text, by name, or by the same expression
        val bySource =
          if a.keySources.isEmpty then
            None
          else
            Option(a.keySources.indexOf(SourceKey.of(e))).filter(_ >= 0)
        val byName: Option[Int] = bySource.orElse {
          e match
            case i: Identifier =>
              val n = a.keyNames.indexWhere(_.equalsIgnoreCase(i.leafName))
              Option.when(n >= 0)(n)
            case _ =>
              None
        }
        byName match
          case Some(k) =>
            a.keyRef(k)
          case None =>
            val asInput: Option[VExpr] =
              if containsAggregate(e) || containsWindow(e) then
                None
              else
                try
                  Some(inputBinder.bindExpr(e))
                catch
                  // `array_length(price)` takes the list of the group's prices, not a price
                  case _: ColumnNotFound | _: WvletLangException =>
                    None
            asInput.flatMap(x => matchKey(a, x)) match
              case Some(k) =>
                a.keyRef(k)
              case None =>
                asInput match
                  case Some(c) if c.isConstant =>
                    c
                  case Some(c: ColRef) if a.strict =>
                    error(
                      s"Column ${c
                          .name} must appear in the GROUP BY clause or be used in an aggregate function",
                      e
                    )
                  case Some(c: ColRef) =>
                    a.groupColumn(c)
                  case _ =>
                    rejectColumnLists(e, a)
                    bindExpr(e)
        end match

  /** `price > 1` after `group by`, where `price` is the list of the group's prices */
  private def rejectColumnLists(e: Expression, a: AggContext): Unit =
    val operands =
      e match
        case _: LogicalConditionalExpression | _: Contains =>
          Nil
        case b: BinaryExpression =>
          List(b.left, b.right)
        case b: (Between | NotBetween | In | NotIn) =>
          b.children.toList
        case _ =>
          Nil
    operands.foreach {
      case c: (Identifier | DotRef) if !containsAggregate(c) =>
        val isList = a.isColumnList(bindInAgg(c, a))
        if isList && !operands.exists(o => !(o eq c) && bindInAgg(o, a).ptype.isNested) then
          val name = c.leafName
          error(
            s"${name} is the list of values of each group after group by: aggregate it first " +
              s"(e.g. ${name}.max), or filter the rows before group by",
            e
          )
      case _ =>
    }

  /**
    * grouping(k1, ..., kn) over grouping sets: a bit per argument, most significant first, set when
    * the row does not group by that key
    */
  private def bindGrouping(f: FunctionApply, a: AggContext): VExpr =
    Binder.modifierOf(f).foreach(m => error(s"${m} is not supported in grouping()", f))
    val gid = a
      .groupingId
      .getOrElse(error("grouping() needs GROUP BY ROLLUP, CUBE, or GROUPING SETS", f))
    val bits = (receiver(f) ++ f.args.map(Binder.argOf))
      .map { arg =>
        bindInAgg(arg, a) match
          case ColRef(i, _, _) if i < gid =>
            i
          case _ =>
            error(s"grouping() argument is not a grouping key: ${arg}", f)
      }
      .toIndexedSeq
    RowFns("grouping", Seq(a.keyRef(gid)), PType.Int64)("grouping", bits)

  private def matchKey(a: AggContext, x: VExpr): Option[Int] =
    val i = a.keys.indexWhere(_.id == x.id)
    Option.when(i >= 0)(i)

  /**
    * AVG, MEDIAN, and QUANTILE_CONT of dates and timestamps give a timestamp, and of times a time,
    * as in DuckDB: AVG as an exact sum of micros over the count, the others interpolating micros
    */
  private def temporalAggregate(c: AggCall, a: AggContext): VExpr =
    val name = c.name.toLowerCase
    c.args.headOption.map(_.ptype) match
      case Some(t @ (PType.Date | PType.Timestamp | PType.TimestampTz | PType.TimeT))
          if Set("avg", "mean", "median", "quantile_cont").contains(name) =>
        val out =
          if t == PType.TimestampTz || t == PType.TimeT then
            t
          else
            PType.Timestamp
        val arg = c.args.head
        if name == "avg" || name == "mean" then
          val micros =
            RowFns("temporal_micros", Seq(arg), PType.decimal(38, 0))("temporal_micros", t, true)
          val sum = a.addAggregate(
            // ORDER BY inside the call doesn't change an average
            c.copy(
              name = "sum",
              args = Seq(micros),
              order = Nil,
              ptype = Aggregates.resultType("sum", Seq(micros.ptype))
            )
          )
          val count = a.addAggregate(
            c.copy(
              name = "count",
              args = Seq(arg),
              order = Nil,
              ptype = Aggregates.resultType("count", Seq(t))
            )
          )
          RowFns("micros_timestamp", Seq(sum, count), out)("micros_timestamp")
        else
          val micros = RowFns("temporal_micros", Seq(arg), out)("temporal_micros", t, false)
          a.addAggregate(c.copy(args = micros +: c.args.tail, ptype = out))
      case _ =>
        a.addAggregate(c)
    end match

  end temporalAggregate

  /** Bind an aggregate function call (arguments over the aggregation input) */
  def aggCall(f: FunctionApply): AggCall =
    val name  = functionName(f)
    val input = inputBinder
    val args0 = Binder.callArgs(f)
    if (receiver(f) ++ f.args ++ f.filter).exists(Binder.containsWindow) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"The aggregate function ${name} can't take the result of a window function: compute " +
            "the window function in a query below the aggregation"
        )
    val distinct = f.args.exists(_.isDistinct)
    val bound    = (receiver(f) ++ args0).map(input.bindExpr)
    Aggregates.checkArgCount(name, bound.size)
    val checked = ArgumentRules.check(name, bound)
    val args    =
      if distinct && Aggregates.isStringAgg(name) then
        // DISTINCT compares the texts, as DuckDB does: 0.0 and -0.0 are two values
        castTo(checked.head, PType.Str) +: checked.tail
      else
        checked
    val fname =
      if (name == "count") && args.isEmpty then
        "count_star"
      else
        name
    val filter = f.filter.map(x => input.bindExpr(x))
    // ORDER BY inside the call (array_agg(x ORDER BY y)): the keys follow the values in args
    val keys = f.args.flatMap(_.orderBy).map(s => planner.sortKey(s, input.bindExpr(s.sortKey)))
    AggCall(
      fname,
      args ++ keys.map(_.expr),
      distinct,
      filter,
      Aggregates.resultType(fname, args.map(_.ptype)),
      keys.map(k => SortDir(k.ascending, k.nullsFirst))
    )

  end aggCall

  // --- plain expressions ------------------------------------------------------------------

  private def column(qualifier: Option[String], name: String, e: Expression): VExpr =
    if e.isInstanceOf[Wildcard] then
      throw StatusCode
        .SYNTAX_ERROR
        .newException("* is a list of columns, not a value: it can't be used in an expression")
    scope.find(qualifier, name) match
      case Some((idx, f)) =>
        val inputs = scope.ambiguousInputs(qualifier, name, planner.equatedKeys(name))
        if inputs.nonEmpty then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(InputColumn.ambiguous(qualifier, name, inputs))
        ColRef(idx, f.ptype, f.name)
      case None =>
        throw ColumnNotFound(
          s"Column not found: ${qualifier
              .map(q => s"${q}.")
              .getOrElse("")}${name} (available: ${scope.schema.names.mkString(", ")})",
          stackTrace = !planner.enabled(Optimization.PlanningMemo),
          column = Some((qualifier, name))
        )

  // `e` in the type PType.compared gave: a boolean beside a number is an integer first
  private def comparedIn(e: VExpr, t: PType): VExpr =
    if e.ptype == PType.Bool && t.isNumeric then
      castTo(castTo(e, PType.Int32), t)
    else
      castTo(e, t)

  /**
    * A cast to a list type (`INT[]`, `INT[][]`) casts each element. A cast to a fixed-size ARRAY
    * type (`VARCHAR[3]`) or of text to a list isn't supported yet, and fails
    */
  private def listCast(c: Cast): VExpr =
    val levels = TypeCasts.listLevels(c.castType)
    if levels.exists(_ >= 0) then
      // DuckDB's ARRAY type keeps its size through functions, which lists don't
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"The wvlet engine does not support fixed-size ARRAY types yet: ${c.castType}. " +
            "Use a list type, such as INTEGER[]"
        )
    val elem = TypeCasts.listElement(c.castType)
    TypeCasts.checkSupported(elem, planner.otherEngineHint)
    val range  = TypeCasts.integerRange(elem)
    val target = range
      .map(_.ptype)
      .orElse(TypeCasts.elementType(elem, planner.otherEngineHint))
      .getOrElse(PType.fromDataType(elem))
    val child = bind(c.expr)
    // The type of the elements as bound, as a DATE element is held as an Int
    def common(ts: Seq[PType]): PType =
      ts.filter(_ != PType.Null).distinct match
        case Seq(t) =>
          t
        case _ =>
          PType.AnyT
    // A list literal folds to a constant of raw values: read its innermost elements' types
    def literalType(e: Expression, depth: Int): PType =
      val elems =
        e match
          case l: ListExpr =>
            Some(l.exprs)
          case a: ArrayConstructor =>
            Some(a.values)
          case _ =>
            None
      elems match
        case Some(xs) if depth == 1 =>
          common(xs.map(bind(_).ptype))
        case Some(xs) =>
          common(xs.map(literalType(_, depth - 1)))
        case None =>
          PType.AnyT
    def innermost(t: PType, n: Int): PType =
      (t, n) match
        case (_, 0) =>
          t
        case (PType.ListT(e), _) =>
          innermost(e, n - 1)
        case _ =>
          PType.AnyT
    val typed = innermost(child.ptype, levels.size)
    val from  =
      child match
        case _ if typed != PType.AnyT && typed != PType.Null =>
          typed
        case _: Const =>
          literalType(c.expr, levels.size)
        case RowFn("list" | "array", args, _, _, _, _) if levels.size == 1 =>
          common(args.map(_.ptype))
        case _ if levels.size == 1 =>
          Binder.listElementType(child)
        case _ =>
          PType.AnyT
    val listType =
      if target == PType.AnyT then
        PType.AnyT
      else
        levels.foldLeft(target)((t, _) => PType.ListT(t))
    val cast =
      RowFns("list_cast", Seq(child), listType)(
        "list_cast",
        levels.map(_.toLong),
        from,
        target,
        range.map(_.name).getOrElse(""),
        c.tryCast,
        isVariant(c.expr)
      )
    // Text elements cast to JSON are kept once they parse, as DuckDB
    if elem == DataType.JsonType && from == PType.Str then
      RowFns("json_list_cast", Seq(cast), listType)("json_list_cast", c.tryCast)
    else if elem == DataType.JsonType && from == PType.BinaryT then
      RowFns("json_list_cast", Seq(child), listType)("json_list_cast", c.tryCast)
    else
      cast

  end listCast

  /** Whether `e` is a MAP, or a list of them, cast to a STRUCT, or a list of them */
  private def isMapToStruct(e: Expression, shape: NestedCasts.Shape): Boolean =
    def levels(t: DataType, s: NestedCasts.Shape): Boolean =
      (t, s) match
        case (n: DataType.NamedType, _) =>
          levels(n.dataType, s)
        case (a: DataType.ArrayType, NestedCasts.Shape.ListOf(x)) =>
          levels(a.elemType, x)
        case (_: DataType.MapType, _: NestedCasts.Shape.StructOf) =>
          true
        case _ =>
          false
    try
      levels(e.dataType, shape)
    catch
      case NonFatal(_) =>
        false

  /**
    * The kind of a VARIANT value of type `t`, when known: DuckDB compares VARIANT values of
    * different kinds (an integer or decimal, a FLOAT or DOUBLE, a string, ...) as unequal
    */
  private def variantKind(t: PType): Option[String] =
    t match
      case PType.Int32 | PType.Int64 | _: PType.Decimal =>
        Some("exact number")
      case PType.ListT(e) =>
        variantKind(e).map(k => s"${k}[]")
      case PType.Null | PType.AnyT | _: PType.StructT | _: PType.MapT =>
        None
      case other =>
        Some(other.name)

  /** `v` when no argument is NULL, else NULL */
  private def unlessNull(v: Any, ptype: PType, args: VExpr*): VExpr =
    RowFns("variant_mismatch", args, ptype)("constant", v)

  private def variantMismatch(list: Expression, needle: Expression): Boolean =
    (variantElementKind(list), variantSourceKind(needle)) match
      case (Some(a), Some(b)) =>
        a != b
      case _ =>
        false

  private val variantKinds = java.util.IdentityHashMap[Expression, Option[String]]()

  /** The kind of the value that `e` casts to VARIANT, when known */
  private def variantSourceKind(e: Expression): Option[String] =
    e match
      case p: ParenthesizedExpression =>
        variantSourceKind(p.child)
      case c: Cast if isVariant(c) && !isVariant(c.expr) =>
        variantKinds.computeIfAbsent(c, _ => variantKind(bind(c.expr).ptype))
      case c: Cast if isVariant(c) =>
        variantSourceKind(c.expr)
      case _ =>
        None

  /** The one kind of the elements of a list literal of VARIANT values, when known */
  private def variantElementKind(e: Expression): Option[String] =
    val elems =
      e match
        case a: ArrayConstructor =>
          a.values
        case l: ListExpr =>
          l.exprs
        case _ =>
          Nil
    elems.filterNot(_.isInstanceOf[NullLiteral]).map(variantSourceKind).distinct match
      case List(k @ Some(_)) =>
        k
      case _ =>
        None

  private def variantCompare(op: CmpOp, left: Expression, right: Expression): VExpr =
    (variantSourceKind(left), variantSourceKind(right)) match
      case (Some(a), Some(b)) if a != b =>
        unlessNull(op == CmpOp.Ne, PType.Bool, bind(left), bind(right))
      case _ =>
        compare(op, left, right)

  /** Whether `e` names a column of `in` that holds VARIANT values */
  private def variantColumn(in: BindScope, e: Expression): Boolean = columnField(in, e).exists(
    _.variant
  )

  /** The column of `in` that `e` names */
  private def columnField(in: BindScope, e: Expression): Option[Field] =
    e match
      case i: Identifier if !subst.contains(i.leafName) =>
        in.find(None, i.leafName).map(_._2)
      case d: DotRef =>
        d.qualifier match
          case q: Identifier if !subst.contains(q.leafName) =>
            in.find(Some(q.leafName), d.name.leafName).map(_._2)
          case _ =>
            None
      case _ =>
        None

  /** [[Field.narrow]] of an output column */
  def narrowTypeOf(e: Expression): Option[String] =
    e match
      case s: SingleColumn =>
        narrowTypeOf(s.expr)
      case _ =>
        narrowRange(e).map(_.name)

  /** Whether `e` is a VARIANT value, whose TRY_CAST to a nested type is NULL when any part fails */
  private def isVariant(e: Expression): Boolean =
    def variant(t: DataType): Boolean = t.typeName.name.equalsIgnoreCase("variant")
    e match
      case c: Cast =>
        variant(c.castType)
      case p: ParenthesizedExpression =>
        isVariant(p.child)
      case _ if variantColumn(scope, e) =>
        true
      case f: FunctionApply
          if f.args.size == 1 && AggContext.passThrough.contains(functionName(f)) &&
            agg.exists(a => variantColumn(a.input, f.args.head.value)) =>
        true
      case _ =>
        try
          variant(e.dataType)
        catch
          case NonFatal(_) =>
            false

  /** The unsigned type (UTINYINT to UHUGEINT) of `e`, which DuckDB's arithmetic keeps */
  private def unsignedRange(e: Expression): Option[TypeCasts.IntegerRange] = narrowRange(e).filter(
    _.min.signum == 0
  )

  /**
    * The integer type narrower than the engine computes in (TINYINT, SMALLINT, UTINYINT to
    * UHUGEINT) of `e`, which DuckDB's arithmetic keeps: of two operands of one signedness the
    * wider, and of one with an integer literal that fits, its type
    */
  private def narrowRange(e: Expression): Option[TypeCasts.IntegerRange] = narrowRanges
    .computeIfAbsent(e, _ => narrowRangeOf(e))

  private val narrowRanges = java.util.IdentityHashMap[Expression, Option[TypeCasts.IntegerRange]]()

  private def narrowRangeOf(e: Expression): Option[TypeCasts.IntegerRange] =
    e match
      case p: ParenthesizedExpression =>
        narrowRange(p.child)
      case c: Cast =>
        TypeCasts.narrowRange(c.castType)
      case a: ArithmeticBinaryExpr if a.exprType != BinaryExprType.Divide =>
        (narrowRange(a.left), narrowRange(a.right)) match
          case (Some(l), Some(r)) if l.min.signum == r.min.signum =>
            Some(
              if l.max.compareTo(r.max) >= 0 then
                l
              else
                r
            )
          case (Some(l), Some(r)) =>
            // A signed type keeps an unsigned one only if it holds all of its values
            val (s, u) =
              if l.min.signum < 0 then
                (l, r)
              else
                (r, l)
            Option.when(s.max.compareTo(u.max) > 0)(s)
          case (Some(u), None) if literalFits(a.right, u) =>
            Some(u)
          case (None, Some(u)) if literalFits(a.left, u) =>
            Some(u)
          case _ =>
            None
      case u: ArithmeticUnaryExpr =>
        narrowRange(u.child)
      case _: Identifier | _: DotRef =>
        columnField(scope, e).flatMap(_.narrow).flatMap(TypeCasts.narrowRangeOf)
      case _ =>
        None

  private def literalFits(e: Expression, u: TypeCasts.IntegerRange): Boolean =
    def value(e: Expression): Option[JBigDecimal] =
      e match
        case p: ParenthesizedExpression =>
          value(p.child)
        case ArithmeticUnaryExpr(Sign.Negative, c, _) =>
          value(c).map(_.negate())
        case l: LongLiteral =>
          Some(JBigDecimal.valueOf(l.value))
        case d: DecimalLiteral if d.value.nonEmpty && d.value.forall(_.isDigit) =>
          Some(JBigDecimal(d.value))
        case _ =>
          None
    value(e).exists(v => v.compareTo(u.min) >= 0 && v.compareTo(u.max) <= 0)

  /** A UHUGEINT with a signed integer, which DuckDB computes in DOUBLE */
  private def isUhugeintWithSigned(a: ArithmeticBinaryExpr, l: VExpr, r: VExpr): Boolean =
    def uhugeint(e: Expression)             = unsignedRange(e).exists(_.name == "uhugeint")
    def wideLiteral(e: Expression): Boolean =
      e match
        case p: ParenthesizedExpression =>
          wideLiteral(p.child)
        case u: ArithmeticUnaryExpr =>
          wideLiteral(u.child)
        case d: DecimalLiteral =>
          d.value.forall(_.isDigit)
        case _ =>
          false
    def signed(e: Expression, v: VExpr) =
      unsignedRange(e).isEmpty &&
        (v.ptype == PType.Int32 || v.ptype == PType.Int64 || wideLiteral(e))
    (uhugeint(a.left) && signed(a.right, r)) || (uhugeint(a.right) && signed(a.left, l))

  /** `v` failing past the narrow integer type `u`, as DuckDB's arithmetic does */
  private def rangeChecked(v: VExpr, u: TypeCasts.IntegerRange): VExpr =
    RowFns(s"narrow_${u.name}", Seq(v), u.ptype)(
      "integer_range_cast",
      u.name,
      v.ptype,
      false,
      vectorRanges
    )

  private def castTo(e: VExpr, t: PType): VExpr =
    if e.ptype == t then
      e
    else
      e match
        case Const(v, from) =>
          // Unlike an explicit cast, it keeps a DECIMAL past the precision, to compare with
          try
            Const(ValueOps.cast(v, from, t), t)
          catch
            case NonFatal(_) =>
              CastExpr(e, t)
        case _ =>
          CastExpr(e, t)

  private val foldBoundConstants = planner.enabled(Optimization.FoldBoundConstants)
  private val unwrapCasts        = planner.enabled(Optimization.UnwrapCasts)
  private val vectorRanges       = planner.enabled(Optimization.VectorIntegerRange)
  private val roundLiterals      = planner.enabled(Optimization.RoundUnwrappedLiterals)
  private val unwrapDateCasts    = planner.enabled(Optimization.UnwrapDateCasts)

  /** Bind an expression, folded by [[BoundExprSimplifier]] when `fold_bound_constants` is on */
  def bindExpr(e: Expression): VExpr =
    val x = traced(e)(bindPlain(e))
    val y =
      if foldBoundConstants then
        BoundExprSimplifier.fold(x)
      else
        x
    asFloat32(e, y)

  private def bindPlain(e: Expression): VExpr =
    e match
      case i: Identifier =>
        bindIdentifier(i)
      case p: ParenthesizedExpression =>
        bind(p.child)
      case t: TypedExpression =>
        bind(t.child)
      case a: SingleColumn =>
        bind(a.expr)
      case a: Alias =>
        bind(a.expr)
      case m: MultiSourceColumn =>
        bindMultiSource(m)
      case d: DotRef =>
        bindDotRef(d)
      case e: Literal =>
        bindLiteral(e)
      case e: Cast =>
        bindCast(e)
      case a: ArithmeticBinaryExpr =>
        bindArithmetic(a)
      case u: ArithmeticUnaryExpr =>
        bindUnary(u)
      case e: ConditionalExpression =>
        bindCondition(e)
      case ex: Exists =>
        planner.bindExists(this, ex)
      case s: SubQueryExpression =>
        planner.bindScalarSubquery(this, s.query)
      case i: IfExpr =>
        bindIf(i)
      case c: CaseExpr =>
        bindCase(c)
      case s: InterpolatedString =>
        bindInterpolation(s)
      case g: GroupingKey =>
        bind(g.child)
      case f: FunctionArg =>
        bind(f.value)
      // DuckDB's struct_pack(k => a, n => b)
      case f: FunctionApply
          if functionName(f) == "struct_pack" && f.args.nonEmpty &&
            f.args.forall(_.name.isDefined) =>
        bindStruct(
          StructValue(f.args.map(a => StructField(a.name.get.name, a.value, a.span)), f.span)
        )
      case e: FunctionApply =>
        bindFunctionApply(e)
      case w: WindowApply =>
        planner.windowRef(this, w)
      case a: ArrayConstructor =>
        ScalarFunctions.typedList("array", a.values.map(bind))
      case l: ListExpr =>
        ScalarFunctions.typedList("list", l.exprs.map(bind))
      case a: ArrayAccess =>
        bindArrayAccess(a)
      case s: StructValue =>
        bindStruct(s)
      case m: MapValue =>
        bindMap(m)
      case x: Extract =>
        bindExtract(x)
      case _: CurrentDate =>
        Const((currentMicros() / ValueOps.MicrosPerDay).toInt, PType.Date)
      case _: CurrentTimestamp =>
        Const(currentMicros(), PType.TimestampTz)
      case _: CurrentLocalTimeStamp =>
        Const(currentMicros(), PType.Timestamp)
      case c: Collate =>
        Binder.checkCollation(c)
        bind(c.child)
      case a: AtTimeZone =>
        atTimeZone(bind(a.expr), bind(a.timezone))
      case n: NativeExpression =>
        bindNative(n)
      case u: UserFunctionCall =>
        bindUserFunction(u)
      case _ =>
        unsupported(e)

  end bindPlain

  private def bindIdentifier(i: Identifier): VExpr =
    i match
      case _ if subst.contains(i.leafName) =>
        bind(subst(i.leafName))
      case _ =>
        column(None, i.leafName, i)

  private def bindNative(n: NativeExpression): VExpr =
    n match
      case n: NativeExpression if n.name == "ulid_string" =>
        ScalarFunctions.lookup(n.name, Nil).get
      case n: NativeExpression if NativeFunction.isImplemented(n.name) =>
        // Functions evaluated inside the compiler
        NativeFunction.callByName(n.name) match
          case s: String =>
            Const(s, PType.Str)
          case i: Int =>
            Const(i, PType.Int32)
          case l: Long =>
            Const(l, PType.Int64)
          case d: Double =>
            Const(d, PType.Float64)
          case b: Boolean =>
            Const(b, PType.Bool)
          case other =>
            error(s"Unsupported native value: ${other}", n)
      case n: NativeExpression =>
        error(s"Native expression ${n.name} is not supported by the engine", n)

  private def bindLiteral(e: Literal): VExpr =
    e match
      case _: NullLiteral =>
        Const(null, PType.Null)
      case _: TrueLiteral =>
        Const(true, PType.Bool)
      case _: FalseLiteral =>
        Const(false, PType.Bool)
      case l: LongLiteral =>
        if l.value >= Int.MinValue && l.value <= Int.MaxValue then
          Const(l.value.toInt, PType.Int32)
        else
          Const(l.value, PType.Int64)
      case d: DoubleLiteral =>
        Const(d.value, PType.Float64)
      case d: DecimalLiteral =>
        decimalConst(d)
      case s: StringLiteral =>
        Const(s.unquotedValue, PType.Str)
      case s: StringPart =>
        Const(s.value, PType.Str)
      case g: GenericLiteral =>
        genericConst(g)
      case b: BinaryLiteral =>
        Const(Blob.wrap(Encoding.unhex(b.hex)), PType.BinaryT)
      case t: TimestampLiteral =>
        Const(ValueOps.parseTimestamp(t.value), PType.Timestamp)
      case i: IntervalLiteral =>
        Const(intervalOf(i), PType.IntervalT)
      case j: JsonLiteral =>
        Const(j.value, PType.Str)
      case _ =>
        unsupported(e)

  private def bindCast(e: Cast): VExpr =
    e match
      case c: Cast if NestedCasts.hasMapOrStruct(c.castType) =>
        val shape = NestedCasts.shapeOf(c.castType, planner.otherEngineHint)
        // Map and struct values look alike at run time: DuckDB has no cast of a MAP to a STRUCT
        if isMapToStruct(c.expr, shape) then
          if c.tryCast then
            Const(null, shape.ptype)
          else
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"A value of type ${c.expr.dataType.typeDescription} can't be cast to " +
                  c.castType.typeDescription
              )
        else
          RowFns("nested_cast", Seq(bind(c.expr)), shape.ptype)(
            "nested_cast",
            shape.param,
            c.tryCast,
            isVariant(c.expr)
          )
      case c: Cast if TypeCasts.listLevels(c.castType).nonEmpty =>
        listCast(c)
      case c: Cast if isFloat32(c.expr) && PType.fromDataType(c.castType) == PType.Str =>
        RowFns("float32_text", Seq(bind(c.expr)), PType.Str)("float32_text")
      case c: Cast =>
        bindPlainCast(c)

  private def bindCondition(e: ConditionalExpression): VExpr =
    e match
      case n: Not =>
        NotExpr(bind(n.child))
      case a: And =>
        AndExpr(bind(a.left), bind(a.right))
      case o: Or =>
        OrExpr(bind(o.left), bind(o.right))
      // Wvlet's `x = null` and `x != null` are null checks
      case Eq(l, _: NullLiteral, _) =>
        IsNullExpr(bind(l), negate = false)
      case NotEq(l, _: NullLiteral, _) =>
        IsNullExpr(bind(l), negate = true)
      case c: Eq if isVariant(c.left) && isVariant(c.right) =>
        variantCompare(CmpOp.Eq, c.left, c.right)
      case c: NotEq if isVariant(c.left) && isVariant(c.right) =>
        variantCompare(CmpOp.Ne, c.left, c.right)
      case c: Eq =>
        compare(CmpOp.Eq, c.left, c.right)
      case c: NotEq =>
        compare(CmpOp.Ne, c.left, c.right)
      case c: LessThan =>
        compare(CmpOp.Lt, c.left, c.right)
      case c: LessThanOrEq =>
        compare(CmpOp.Le, c.left, c.right)
      case c: GreaterThan =>
        compare(CmpOp.Gt, c.left, c.right)
      case c: GreaterThanOrEq =>
        compare(CmpOp.Ge, c.left, c.right)
      case b: Between if bindsOnce(b.e) =>
        between(b.e, b.a, b.b, negate = false)
      case b: NotBetween if bindsOnce(b.e) =>
        between(b.e, b.a, b.b, negate = true)
      case b: Between =>
        AndExpr(compare(CmpOp.Ge, b.e, b.a), compare(CmpOp.Le, b.e, b.b))
      case b: NotBetween =>
        NotExpr(AndExpr(compare(CmpOp.Ge, b.e, b.a), compare(CmpOp.Le, b.e, b.b)))
      case d: DistinctFrom =>
        val (l, r) = distinctOperands(d.left, d.right)
        NullSafeDistinct(l, r, negate = false)
      case d: NotDistinctFrom =>
        val (l, r) = distinctOperands(d.left, d.right)
        NullSafeDistinct(l, r, negate = true)
      case n: IsNull =>
        IsNullExpr(bind(n.child), negate = false)
      case n: IsNotNull =>
        IsNullExpr(bind(n.child), negate = true)
      case in: In =>
        bindIn(in.a, in.list, negate = false)
      case in: NotIn =>
        bindIn(in.a, in.list, negate = true)
      case t: TupleIn =>
        bindTupleIn(t.tuple, t.list, negate = false)
      case t: TupleNotIn =>
        bindTupleIn(t.tuple, t.list, negate = true)
      case t: TupleInRelation =>
        planner.bindTupleInSubquery(this, tupleElements(t.tuple), t.in, negate = false)
      case t: TupleNotInRelation =>
        planner.bindTupleInSubquery(this, tupleElements(t.tuple), t.in, negate = true)
      case in: InRelation =>
        planner.bindInSubquery(this, in.a, in.in, negate = false)
      case in: NotInRelation =>
        planner.bindInSubquery(this, in.a, in.in, negate = true)
      case l: Like =>
        bindLike(l.left, l.right, l.escape, negate = false)
      case l: NotLike =>
        bindLike(l.left, l.right, l.escape, negate = true)
      case r: RLike =>
        ScalarFunctions.lookup("regexp_matches", Seq(bind(r.left), bind(r.right))).get
      case r: NotRLike =>
        NotExpr(ScalarFunctions.lookup("regexp_matches", Seq(bind(r.left), bind(r.right))).get)
      case c: Contains =>
        ScalarFunctions.lookup("contains", Seq(bind(c.left), bind(c.right))).get
      case _ =>
        unsupported(e)

  private def bindFunctionApply(e: FunctionApply): VExpr =
    e match
      case f: FunctionApply if f.window.isDefined =>
        planner.windowRef(this, f)
      case f: FunctionApply
          if functionName(f) == "typeof" && f.args.size == 1 && isFloat32(f.args.head.value) =>
        Const("FLOAT", PType.Str)
      case f: FunctionApply
          if Set("round", "floor", "ceil", "ceiling").contains(functionName(f).toLowerCase) &&
            f.args.nonEmpty && unsignedRange(f.args.head.value).exists(_.name == "uhugeint") =>
        // DuckDB rounds a UHUGEINT as a DOUBLE
        val x = f.args.head
        bindFunction(
          f.copy(args =
            x.copy(value = Cast(x.value, DataType.DoubleType, span = x.span)) :: f.args.tail
          )
        )
      case f: FunctionApply
          if Set("round", "round_even", "roundbankers", "floor", "ceil", "ceiling").contains(
            functionName(f)
          ) && f.args.nonEmpty && declaredDecimal(f.args.head.value) =>
        decimal38Checked(bindFunction(f))
      case f: FunctionApply =>
        bindFunction(f)

  private def bindMultiSource(m: MultiSourceColumn): VExpr =
    val bound = m.inputs.map(bindExpr)
    Coalesce(bound, ScalarFunctions.valueType(bound.map(_.ptype)))

  private def decimalConst(d: DecimalLiteral): VExpr =
    try
      decimalConst(JBigDecimal(d.value), d)
    catch
      case _: NumberFormatException =>
        // Other text fails like a cast of it, when a row reaches it
        CastExpr(Const(d.value, PType.Str), PType.Decimal(18, 3), checked = true)

  private def decimalConst(v: JBigDecimal, d: DecimalLiteral): VExpr =
    if v.precision() > 38 && d.value.forall(_.isDigit) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"The number ${d.value} has more than 38 digits")
    PType.decimalOf(v) match
      case PType.Float64 =>
        Const(v.doubleValue, PType.Float64)
      case t =>
        Const(v, t)

  private def genericConst(g: GenericLiteral): VExpr =
    TypeCasts.checkSupported(g.literalType, planner.otherEngineHint, literal = true)
    TypeCasts.timestampUnit(g.literalType) match
      case Some(_) =>
        bindPlainCast(Cast(g.value, g.literalType, span = g.span))
      case None =>
        val t = PType.fromDataType(g.literalType)
        val v = g.value.unquotedValue
        castConst(v, PType.Str, t).getOrElse(
          CastExpr(Const(v, PType.Str), t, checked = mayNarrow(PType.Str, t))
        )

  private def bindPlainCast(c: Cast): VExpr =
    val child = bind(c.expr)
    val range = TypeCasts.integerRange(c.castType)
    val unit  = TypeCasts.timestampUnit(c.castType)
    TypeCasts.checkSupported(c.castType, planner.otherEngineHint)
    val t = range.map(_.ptype).orElse(unit.map(_.ptype)).getOrElse(PType.fromDataType(c.castType))
    if t == PType.Null && child.ptype != PType.Null then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"A value of type ${child.ptype.name} can't be cast to the NULL type")
    child match
      case _ if c.castType == DataType.JsonType && child.ptype == PType.Str =>
        RowFns("json_cast", Seq(child), PType.Str)("json_cast", c.tryCast)
      // A list, struct, map, DECIMAL, or binary cast to JSON is its JSON text, as to_json
      case _
          if c.castType == DataType.JsonType &&
            (child.ptype.isNested || child.ptype.isDecimal || child.ptype == PType.BinaryT) =>
        RowFns("nested_json", Seq(child), PType.Str)("nested_json", child.ptype)
      case _ if range.nonEmpty =>
        val r = range.get
        // The whole cast is one call, so that nothing unwraps it without its range check
        val f =
          RowFns(
            s"${
                if c.tryCast then
                  "try_"
                else
                  ""
              }cast_${r.name}",
            Seq(child),
            t
          )("integer_range_cast", r.name, child.ptype, c.tryCast, vectorRanges)
        child match
          case Const(null, _) =>
            Const(null, t)
          case Const(v, from) =>
            // A value out of the range fails only when a row evaluates the cast
            try
              Const(r.cast(v, from, c.tryCast), t)
            catch
              case _: WvletLangException | _: ArithmeticException =>
                f
          case _ =>
            f
      case _ if unit.nonEmpty =>
        val u = unit.get
        val f =
          RowFns(
            s"${
                if c.tryCast then
                  "try_"
                else
                  ""
              }cast_${u.name}",
            Seq(child),
            t
          )("timestamp_unit_cast", u.name, child.ptype, c.tryCast)
        child match
          case Const(null, _) =>
            Const(null, t)
          case Const(v, from) =>
            try
              Const(u.cast(v, from, c.tryCast), t)
            catch
              case _: WvletLangException =>
                f
          case _ =>
            f
      case _ =>
        def cast =
          if child.ptype == t then
            child
          else
            CastExpr(child, t, c.tryCast, checked = mayNarrow(child.ptype, t))
        child match
          case Const(v, from) if !c.tryCast =>
            castConst(v, from, t).getOrElse(cast)
          case _ =>
            cast
    end match

  end bindPlainCast

  private def bindArithmetic(a: ArithmeticBinaryExpr): VExpr =
    val l                                   = bind(a.left)
    val r                                   = bind(a.right)
    def isFraction(e: Expression, t: PType) =
      t match
        case PType.Float64 =>
          true
        // The engine holds integers past BIGINT as decimals of these two types
        case PType.Decimal(20, 0) =>
          declaredDecimal(e)
        case PType.Decimal(38, 0) =>
          declaredDecimal(e) || isDecimalType(e.dataType)
        case t =>
          t.isDecimal
    a.exprType match
      case BinaryExprType.DivideInt
          if isFraction(a.left, l.ptype) || isFraction(a.right, r.ptype) =>
        // DuckDB divides fractions, where its // of integers truncates
        return bindArith(a.exprType, castTo(l, PType.Float64), castTo(r, PType.Float64))
      case BinaryExprType.DivideWhole if Seq(l.ptype, r.ptype).exists {
            case d: PType.Decimal =>
              d.scale > 0
            case t =>
              t == PType.Float64
          } =>
        throw ArithmeticBinaryExpr.divOfFraction
      case _ =>
    narrowRange(a) match
      case Some(u) =>
        rangeChecked(bindArith(a.exprType, l, r), u)
      case None if isUhugeintWithSigned(a, l, r) =>
        // No integer type holds both: DuckDB computes in DOUBLE
        bindArith(a.exprType, castTo(l, PType.Float64), castTo(r, PType.Float64))
      case None if declaredDecimal(a.left) || declaredDecimal(a.right) =>
        decimal38Checked(bindArith(a.exprType, l, r))
      case None =>
        bindArith(a.exprType, l, r)

  end bindArithmetic

  /**
    * Whether `e` is a DECIMAL by its own type (a cast, or a literal with a fraction), not an
    * integer past BIGINT that the engine also holds as DECIMAL(38, 0)
    */
  private def declaredDecimal(e: Expression): Boolean =
    e match
      case p: ParenthesizedExpression =>
        declaredDecimal(p.child)
      case c: Cast =>
        c.castType.isInstanceOf[DataType.DecimalType]
      case d: DecimalLiteral =>
        d.value.contains('.') && !d.value.exists(c => c == 'e' || c == 'E')
      case a: ArithmeticBinaryExpr =>
        declaredDecimal(a.left) || declaredDecimal(a.right)
      case u: ArithmeticUnaryExpr =>
        declaredDecimal(u.child)
      case _ =>
        false

  /**
    * Whether this type comes from a DECIMAL. Integers past BIGINT are also typed as decimals: a
    * UBIGINT column of 20 digits, and a literal of 19 or more
    */
  private def isDecimalType(t: DataType): Boolean =
    t match
      case DataType.DecimalType(DataType.IntConstant(p), _) =>
        p < 19 || p == 38
      case _ =>
        false

  /** `v` failing past 38 digits when it is a DECIMAL(38, 0), as DuckDB's decimals do */
  private def decimal38Checked(v: VExpr): VExpr =
    if v.ptype == TypeCasts.decimal38.ptype then
      rangeChecked(v, TypeCasts.decimal38)
    else
      v

  private def bindUnary(u: ArithmeticUnaryExpr): VExpr =
    if u.sign == Sign.Negative && narrowRange(u).nonEmpty then
      rangeChecked(Negate(bind(u.child)), narrowRange(u).get)
    else
      val child = bind(u.child)
      u.sign match
        case Sign.Negative =>
          child match
            case Const(v: Interval, t) =>
              Const(v.negate, t)
            case Const(v, t) if v != null =>
              Const(Kernels.negate(Vec.constant(t, v, 1)).get(0), t)
            case _ if child.ptype == PType.IntervalT =>
              RowFns("interval_negate", Seq(child), PType.IntervalT)("interval_negate")
            case _ =>
              Negate(child)
        case _ =>
          child.ptype match
            case t
                if t == PType.Str || t == PType.Bool || t == PType.Date || t.isTimestamp ||
                  t == PType.TimeT =>
              throw StatusCode
                .INVALID_ARGUMENT
                .newException(s"Unary + is not defined for a value of type ${t.name}")
            case _ =>
              child

  private def bindIf(i: IfExpr): VExpr =
    val onTrue  = bind(i.onTrue)
    val onFalse = bind(i.onFalse)
    val t       = ScalarFunctions.valueType(Seq(onTrue.ptype, onFalse.ptype))
    CaseWhen(Seq(bind(i.cond) -> onTrue), Some(onFalse), resultType(t))

  private def bindInterpolation(s: InterpolatedString): VExpr =
    if isSqlTemplate(s) then
      bind(expandTemplates(s))
    else
      // A string interpolation s"...": concatenation with NULL as an empty string
      val parts = s.parts.map(bind)
      RowFns("string_interpolation", parts, PType.Str, nullSafe = true)(
        "concat_strings",
        parts.map(_.ptype)
      )

  /** Whether `e` is JSON, which the engine holds as text; a subscript of JSON is JSON again */
  private def isJson(e: Expression): Boolean =
    e match
      case a: ArrayAccess =>
        a.dataType == DataType.JsonType || isJson(a.arrayExpr)
      case p: ParenthesizedExpression =>
        isJson(p.child)
      case _ =>
        e.dataType == DataType.JsonType

  private def bindArrayAccess(a: ArrayAccess): VExpr =
    val arr = bind(a.arrayExpr)
    val idx = bind(a.index)
    if arr.ptype == PType.Str && isJson(a.arrayExpr) then
      // A literal names a key, also one that reads like a path
      val key =
        idx match
          case Const(k: String, t) if k.startsWith("$") || k.startsWith("/") =>
            Const(s"$$.\"${k}\"", t)
          case _ if idx.ptype.isNumeric =>
            castTo(idx, PType.Int64)
          case _ =>
            idx
      ScalarFunctions.lookup("json_extract", Seq(arr, key)).get
    else if arr.ptype == PType.Str then
      RowFns("string_at", Seq(arr, castTo(idx, PType.Int64)), PType.Str)("string_at")
    else
      val element =
        arr.ptype match
          // A NULL index reads nothing, as DuckDB's NULL-typed result
          case _: PType.ListT if idx.ptype == PType.Null =>
            PType.Null
          case PType.ListT(e) if e != PType.Null =>
            e
          case PType.MapT(_, v) =>
            v
          case _ =>
            PType.AnyT
      (arr.ptype, idx) match
        // A struct field by name: the field's type, and its name as the struct has it
        case (_: PType.StructT, Const(k: String, _)) =>
          structField(arr, k)
        case _ =>
          val (map, key) = CollectionArguments.mapKey(arr, idx)
          RowFns("array_access", Seq(map, key), element)("element_at")
    end if

  end bindArrayAccess

  private def bindStruct(s: StructValue): VExpr =
    val names = s.fields.map(_.name)
    val vs    = s.fields.map(f => bind(f.value))
    RowFns("struct", vs, PType.StructT(names.zip(vs.map(_.ptype))), nullSafe = true)(
      "struct",
      names
    )

  private def bindMap(m: MapValue): VExpr =
    val ks = m
      .entries
      .map { e =>
        e.key match
          // map {"a": 1} keys are strings
          case d: DoubleQuotedIdentifier =>
            Const(d.unquotedValue, PType.Str)
          // The Wvlet parser reads a bare word as a name, also map {true: 1}
          case UnquotedIdentifier("true", _) =>
            Const(true, PType.Bool)
          case UnquotedIdentifier("false", _) =>
            Const(false, PType.Bool)
          case k =>
            bind(k)
      }
    val vs = m.entries.map(e => bind(e.value))
    ScalarFunctions.typedMap(ks, vs)

  private def bindExtract(x: Extract): VExpr =
    def call(function: String): VExpr = bind(
      FunctionApply(
        UnquotedIdentifier(function, x.span),
        List(FunctionArg(None, x.expr, isDistinct = false, orderBy = Nil, x.expr.span)),
        None,
        None,
        None,
        x.span
      )
    )
    x.interval match
      case IntervalField.Epoch =>
        call("epoch")
      case IntervalField.DayOfYear =>
        call("dayofyear")
      case IntervalField.DayOfWeek =>
        call("isodow")
      case IntervalField.DayOfWeekFromSunday =>
        call("dayofweek")
      case IntervalField.YearOfWeek =>
        call("isoyear")
      case field @ (IntervalField.TimezoneHour | IntervalField.TimezoneMinute) =>
        error(s"Unsupported extract field in the engine: ${field.name}", x)
      case field =>
        val child = bind(x.expr)
        RowFns(s"extract_${field.name}", Seq(child), PType.Int64)(
          "extract",
          field.name,
          child.ptype,
          field == IntervalField.Year
        )

  end bindExtract

  /** A call of a user-defined scalar function, with its arguments cast to the parameter types */
  private def bindUserFunction(u: UserFunctionCall): VExpr =
    planner.userFunction(u.name, u.script, u.returnType.typeName.name) match
      case f: UserScalarFunction =>
        if f.params.size != u.args.size then
          error(s"${u.name} takes ${f.params.size} arguments, but ${u.args.size} were given", u)
        val args = u.args.lazyZip(f.params).map((a, p) => castTo(bind(a), p.ptype))
        UserFunctionExpr(f, args, UserFunctionParam(u.name, f.returnType).ptype)
      case _: UserTableFunction =>
        error(s"${u.name} is a table function: call it with `apply ${u.name}(...)`", u)

  private def currentMicros(): Long = planner.queryMicros

  /**
    * `x AT TIME ZONE zone`, as in DuckDB: a plain timestamp is read as wall-clock time in the zone
    * and becomes an instant (TIMESTAMPTZ); an instant becomes its wall-clock time in the zone
    */
  private def atTimeZone(x: VExpr, zone: VExpr): VExpr =
    val z = castTo(zone, PType.Str)
    x.ptype match
      case PType.TimestampTz =>
        RowFns("timezone", Seq(x, z), PType.Timestamp)("to_local")
      case PType.Null =>
        Const(null, PType.TimestampTz)
      case _ =>
        RowFns("timezone", Seq(castTo(x, PType.Timestamp), z), PType.TimestampTz)("to_instant")

  private def resultType(t: PType): PType =
    if t == PType.Null then
      PType.Str
    else
      t

  private def bindDotRef(d: DotRef): VExpr =
    val name = d.name.leafName
    d.qualifier match
      case q: Identifier if subst.contains(q.leafName) =>
        structField(bind(subst(q.leafName)), name)
      case q: Identifier if scope.find(Some(q.leafName), name).isDefined =>
        column(Some(q.leafName), name, d)
      case q: DotRef =>
        // catalog.schema.table.column or struct.field.field
        val full = qualifiedName(d)
        val qual = full.dropRight(1)
        scope.find(Some(qual.last), name) match
          case Some((idx, f)) =>
            ColRef(idx, f.ptype, f.name)
          case None =>
            structField(bind(q), name)
      case q: Identifier =>
        // A struct column or a qualifier unknown to this scope
        scope.find(None, q.leafName) match
          case Some((idx, f)) =>
            try
              structField(ColRef(idx, f.ptype, f.name), name)
            catch
              case ex: WvletLangException =>
                // The qualifier may be a relation of an enclosing query with the name of a column
                throw FieldNotFound(ex)
          case None =>
            column(Some(q.leafName), name, d)
      case other =>
        structField(bind(other), name)

  end bindDotRef

  /**
    * The receiver of a method-style call of an aggregate or window function, `x.f(y)`, which is its
    * first argument. `_` stands for the rows
    */
  def receiver(f: FunctionApply): List[Expression] =
    f.base match
      case d: DotRef =>
        d.qualifier match
          case _: ContextInputRef =>
            Nil
          case i: Identifier if i.leafName == "_" =>
            Nil
          case q =>
            List(q)
      case _ =>
        Nil

  private def isNamePath(e: Expression): Boolean =
    e match
      case _: Identifier =>
        true
      case d: DotRef =>
        isNamePath(d.qualifier)
      case _ =>
        false

  private def qualifiedName(e: Expression): List[String] =
    e match
      case d: DotRef =>
        qualifiedName(d.qualifier) :+ d.name.leafName
      case i: Identifier =>
        List(i.leafName)
      case _ =>
        Nil

  /** A field the struct type doesn't have, as DuckDB reports it */
  private def missingStructField(name: String, t: PType.StructT): Exception = StatusCode
    .INVALID_ARGUMENT
    .newException(
      s"""Could not find key "${name}" in struct. Candidate entries: """ +
        t.fields.map((n, _) => s""""${n}"""").mkString(", ")
    )

  /**
    * The field of a struct (or the value of a map key). A value of another type has no fields, e.g.
    * a call of an unknown method `s.foo` that the compiler left as is
    */
  private def structField(e: VExpr, name: String): VExpr =
    def fail(typeName: String) = throw RowFns.fieldError(name, typeName)
    e.ptype match
      case t: PType.StructT if t.field(name).isDefined =>
        val (n, ft) = t.field(name).get
        RowFns(s"field_${n}", Seq(e), ft)("struct_field", n)
      case t: PType.StructT =>
        throw missingStructField(name, t)
      case PType.MapT(_, v) =>
        RowFns(s"field_${name}", Seq(e), v)("struct_field", name)
      case PType.AnyT | PType.Null | _: PType.ListT =>
        RowFns(s"field_${name}", Seq(e), PType.AnyT)("struct_field", name)
      case t =>
        fail(t.toDataType.typeName.name)

  /**
    * The operands of IS [NOT] DISTINCT FROM. Against TRUE or FALSE, as SQL's `x IS TRUE` reads, `x`
    * is cast to a boolean: `42 IS TRUE` is true, as in DuckDB
    */
  private def distinctOperands(left: Expression, right: Expression): (VExpr, VExpr) =
    val l = bind(left)
    right match
      case b: BooleanLiteral if l.ptype != PType.Bool && l.ptype != PType.Null =>
        (CastExpr(l, PType.Bool), bind(b))
      case _ =>
        unifyPair(l, bind(right))

  private def unifyPair(l: VExpr, r: VExpr): (VExpr, VExpr) =
    val t = PType.compared(l.ptype, r.ptype)
    (comparedIn(l, t), comparedIn(r, t))

  /**
    * Whether a BETWEEN needs its operand `e` bound once: `e` holds another BETWEEN, or two calls of
    * its functions may return different values
    */
  private def bindsOnce(e: Expression): Boolean =
    var found = false
    e.traverseExpressions { case _: Between | _: NotBetween =>
      found = true
    }
    found || UdfCalls.in(e) || Binder.callsVolatile(e)

  /**
    * A BETWEEN that binds its operand once ([[BetweenExpr]]), except for nested types and an
    * operand that only one of the bounds rounds to FLOAT
    */
  private def between(e: Expression, lo: Expression, hi: Expression, negate: Boolean): VExpr =
    val l                                   = comparedWith(bind(lo), lo, e)
    val h                                   = comparedWith(bind(hi), hi, e)
    val once                                = bind(e)
    val v                                   = comparedWith(once, e, lo)
    val vh                                  = comparedWith(once, e, hi)
    def typeOf(bound: VExpr): Option[PType] =
      if v.ptype == PType.Null || bound.ptype == PType.Null then
        None
      else
        Some(PType.compared(v.ptype, bound.ptype)).filter(!_.isNested)
    (typeOf(l), typeOf(h)) match
      case (Some(lt), Some(ht)) if !v.ptype.isNested && isFloat32(lo) == isFloat32(hi) =>
        BetweenExpr(v, comparedIn(l, lt), comparedIn(h, ht), lt, ht, negate)
      case _ =>
        val inside = AndExpr(compareBound(CmpOp.Ge, v, l), compareBound(CmpOp.Le, vh, h))
        if negate then
          NotExpr(inside)
        else
          inside

  private def compare(op: CmpOp, left: Expression, right: Expression): VExpr = compareBound(
    op,
    comparedWith(bind(left), left, right),
    comparedWith(bind(right), right, left)
  )

  /** `v`, bound of `e`, compared with `other`: DuckDB casts an exact number to FLOAT beside one */
  private def comparedWith(v: VExpr, e: Expression, other: Expression): VExpr =
    if isFloat32(other) && !isFloat32(e) && v.ptype.isNumeric && v.ptype != PType.Float64 then
      float32(v)
    else
      v

  private def compareBound(op: CmpOp, l: VExpr, r: VExpr): VExpr =
    if l.ptype == PType.Null || r.ptype == PType.Null then
      return Const(null, PType.Bool)
    val t =
      (l.ptype, r.ptype) match
        case (a: (PType.StructT | PType.ListT), b: (PType.StructT | PType.ListT)) if a != b =>
          PType.compared(a, b)
        case (a, b) if a.isNested || b.isNested =>
          PType.AnyT
        case (a, b) =>
          PType.compared(a, b)
    if t == PType.AnyT then
      Compare(op, l, r)
    else
      val cl            = comparedIn(l, t)
      val cr            = comparedIn(r, t)
      val dateUnwrapped =
        if unwrapDateCasts then
          BoundExprSimplifier.unwrapDateCompare(op, cl, cr)
        else
          None
      dateUnwrapped.getOrElse {
        if unwrapCasts then
          BoundExprSimplifier.unwrapCompare(op, cl, cr, roundLiterals)
        else
          Compare(op, cl, cr)
      }

  def bindArith(op: BinaryExprType, l: VExpr, r: VExpr): VExpr =
    val aop =
      op match
        case BinaryExprType.Add =>
          ArithOp.Add
        case BinaryExprType.Subtract =>
          ArithOp.Sub
        case BinaryExprType.Multiply =>
          ArithOp.Mul
        case BinaryExprType.Divide =>
          ArithOp.Div
        case BinaryExprType.DivideInt | BinaryExprType.DivideWhole =>
          ArithOp.IntDiv
        case BinaryExprType.Modulus =>
          ArithOp.Mod
    val addOrSub = aop == ArithOp.Add || aop == ArithOp.Sub
    (l.ptype, r.ptype) match
      case (PType.TimeT, PType.IntervalT) if addOrSub =>
        RowFns("time_add_interval", Seq(l, r), PType.TimeT)("time_add_interval", aop == ArithOp.Sub)
      case (PType.IntervalT, PType.TimeT) if aop == ArithOp.Add =>
        RowFns("time_add_interval", Seq(r, l), PType.TimeT)("time_add_interval", false)
      case (PType.Date, PType.TimeT) if aop == ArithOp.Add =>
        RowFns("date_add_time", Seq(l, r), PType.Timestamp)("date_add_time")
      case (PType.TimeT, PType.Date) if aop == ArithOp.Add =>
        RowFns("date_add_time", Seq(r, l), PType.Timestamp)("date_add_time")
      case (PType.IntervalT, PType.IntervalT) if addOrSub =>
        val sub = aop == ArithOp.Sub
        RowFns("interval_add", Seq(l, r), PType.IntervalT)("interval_add", sub)
      // date/timestamp +- interval
      case (t, PType.IntervalT) if addOrSub && isIntervalBase(t) =>
        r match
          case Const(iv: Interval, _) =>
            addInterval(
              l,
              if aop == ArithOp.Sub then
                iv.negate
              else
                iv
            )
          case _ =>
            addDynamicInterval(l, r, negate = aop == ArithOp.Sub)
      case (PType.IntervalT, t) if aop == ArithOp.Add && isIntervalBase(t) =>
        l match
          case Const(iv: Interval, _) =>
            addInterval(r, iv)
          case _ =>
            addDynamicInterval(r, l, negate = false)
      case (PType.IntervalT, t) if t.isNumeric && (aop == ArithOp.Mul || aop == ArithOp.Div) =>
        scaleInterval(l, r, divide = aop == ArithOp.Div)
      case (t, PType.IntervalT) if t.isNumeric && aop == ArithOp.Mul =>
        scaleInterval(r, l, divide = false)
      case _ =>
        (l.ptype, r.ptype) match
          case (PType.Null, _) | (_, PType.Null) =>
            Const(
              null,
              if l.ptype == PType.Null then
                r.ptype
              else
                l.ptype
            )
          case (PType.Str, _) | (_, PType.Str) if aop == ArithOp.Add && planner.sqlNames =>
            throw StatusCode
              .TYPE_ERROR
              .newException(
                s"No operator + for ${l.ptype.name} and ${r.ptype.name} in SQL: " +
                  "cast the text, or concatenate with concat()"
              )
          case (PType.Str, _) | (_, PType.Str) if aop == ArithOp.Add =>
            // Wvlet string concatenation: NULL is an empty string
            RowFns("string_concat", Seq(l, r), PType.Str, nullSafe = true)(
              "concat_strings",
              Seq(l.ptype, r.ptype)
            )
          case (PType.Date, t) if t.isIntegral && (aop == ArithOp.Add || aop == ArithOp.Sub) =>
            val sign =
              if aop == ArithOp.Add then
                1
              else
                -1
            RowFns("date_add_days", Seq(l, r), PType.Date)("date_add_days", sign)
          case (t, PType.Date) if t.isIntegral && aop == ArithOp.Add =>
            RowFns("date_add_days", Seq(r, l), PType.Date)("date_add_days", 1)
          case (PType.Date, PType.Date) if aop == ArithOp.Sub =>
            RowFns("date_diff_days", Seq(l, r), PType.Int64)("date_diff_days")
          case (a, b)
              if (a.isTimestamp || a == PType.Date) &&
                (b.isTimestamp || b == PType.Date) && aop == ArithOp.Sub =>
            RowFns("timestamp_diff", Seq(l, r), PType.IntervalT)("timestamp_diff", l.ptype, r.ptype)
          case (a, b) if a.isNumeric && b.isNumeric =>
            Arith(aop, l, r, arithType(aop, a, b))
          case (a, b) =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"Unsupported arithmetic: ${a} ${aop.symbol} ${b}")
    end match

  end bindArith

  /** Whether an interval is added to values of this type (as a timestamp, for a string) */
  private def isIntervalBase(t: PType): Boolean = t == PType.Date || t.isTimestamp || t == PType.Str

  /** interval * n, or interval / n, as DuckDB: exact per field for an integer factor */
  private def scaleInterval(interval: VExpr, n: VExpr, divide: Boolean): VExpr =
    if !divide && n.ptype.isIntegral then
      RowFns("interval_mul", Seq(interval, castTo(n, PType.Int64)), PType.IntervalT)("interval_mul")
    else
      RowFns("interval_mul_double", Seq(interval, castTo(n, PType.Float64)), PType.IntervalT)(
        "interval_mul_double",
        divide
      )

  /** The type of `base + interval`, as in DuckDB: a date or a string is added as a timestamp */
  private def intervalBaseType(t: PType): PType =
    t match
      case PType.Date | PType.Str =>
        PType.Timestamp
      case other =>
        other

  private def addInterval(base: VExpr, iv: Interval): VExpr =
    val t = intervalBaseType(base.ptype)
    RowFns("add_interval", Seq(castTo(base, t)), t)("add_interval", iv)

  /** base +- an interval computed per row */
  private def addDynamicInterval(base: VExpr, interval: VExpr, negate: Boolean): VExpr =
    val t = intervalBaseType(base.ptype)
    val b = castTo(base, t)
    RowFns("add_interval", Seq(b, interval), t)("add_dynamic_interval", negate)

  /** Whether a value of type `from` may not fit the precision of `to`, a DECIMAL */
  private def mayNarrow(from: PType, to: PType): Boolean =
    to match
      case d: PType.Decimal =>
        val digits =
          from match
            case PType.Bool =>
              1
            case PType.Int32 =>
              10
            case PType.Int64 =>
              19
            case PType.Decimal(p, s) =>
              p - s
            case _ =>
              Int.MaxValue
        // Rounding to fewer fraction digits may carry into one more integer digit
        val carry =
          from match
            case PType.Decimal(_, s) if s > d.scale =>
              1
            case _ =>
              0
        digits + carry > d.precision - d.scale
      case _ =>
        false

  /**
    * The value of an explicit cast of a constant, or None when the cast fails: it fails only when a
    * row evaluates it
    */
  private def castConst(v: Any, from: PType, t: PType): Option[Const] =
    try
      (ValueOps.cast(v, from, t), t) match
        case (x: java.math.BigDecimal, d: PType.Decimal) if Kernels.decimalOutOfRange(x, d) =>
          None
        case (x, _) =>
          Some(Const(x, t))
    catch
      case NonFatal(_) =>
        None

  private def decimalOf(t: PType): PType.Decimal =
    t match
      case d: PType.Decimal =>
        d
      case PType.Int32 =>
        PType.Decimal(10, 0)
      case _ =>
        PType.Decimal(19, 0)

  private def arithType(op: ArithOp, a: PType, b: PType): PType =
    if a == PType.Float64 || b == PType.Float64 then
      PType.Float64
    else if a.isIntegral && b.isIntegral then
      op match
        case ArithOp.Div =>
          PType.Float64
        // INTEGER with INTEGER stays INTEGER and fails past 32 bits, as in DuckDB
        case _ if a == PType.Int32 && b == PType.Int32 =>
          PType.Int32
        case _ =>
          PType.Int64
    else
      // At least one decimal
      val x = decimalOf(a)
      val y = decimalOf(b)
      op match
        case ArithOp.Add | ArithOp.Sub =>
          val scale = math.max(x.scale, y.scale)
          val ints  = math.max(x.precision - x.scale, y.precision - y.scale)
          PType.decimal(ints + scale + 1, scale)
        case ArithOp.Mul =>
          PType.decimal(x.precision + y.precision, x.scale + y.scale)
        case ArithOp.Div =>
          PType.Float64
        // A quotient of integers past 64 bits, such as sums of unsigned longs, may not fit in a long
        case ArithOp.IntDiv if x.precision > 19 && x.scale == 0 && y.scale == 0 =>
          x
        case ArithOp.IntDiv =>
          PType.Int64
        case ArithOp.Mod =>
          PType.decimalUnion(x, y)

  private def bindIn(a: Expression, list: List[Expression], negate: Boolean): VExpr =
    // `${v}` placeholders bound to list expressions expand in place
    val items = list.flatMap {
      case i: Identifier if subst.contains(i.leafName) =>
        subst(i.leafName) match
          case l: ListExpr =>
            l.exprs
          case other =>
            List(other)
      case l: ListExpr =>
        l.exprs
      case other =>
        List(other)
    }
    items.map(unwrapArg) match
      case List(s: SubQueryExpression) =>
        // x [NOT] IN (subquery) outside a filter conjunct: the subquery's values, not a scalar
        planner.bindInSubquery(this, a, s.query, negate)
      case Nil =>
        // `x IN ()` is NULL for a NULL x, as in DuckDB; InList gives false for an empty subquery
        val target = bind(a)
        CaseWhen(
          Seq(IsNullExpr(target, negate = false) -> Const(null, PType.Bool)),
          Some(Const(negate, PType.Bool)),
          PType.Bool
        )
      case _ =>
        bindInItems(bind(a), items, negate)

  private def bindInItems(target: VExpr, items: List[Expression], negate: Boolean): VExpr =
    val bound = items.map(bind)
    val t     = PType.comparedOf(target.ptype +: bound.map(_.ptype))
    val tgt   = comparedIn(target, t)
    val cast  = bound.map(comparedIn(_, t))
    val const = cast.collect { case c: Const =>
      c
    }
    if const.size == cast.size then
      val values    = const.map(_.value)
      val hasNull   = values.contains(null)
      val set       = values.filter(_ != null).toSet
      val unwrapped =
        if unwrapCasts then
          BoundExprSimplifier.unwrapInList(tgt, set, hasNull, negate)
        else
          None
      val dateUnwrapped =
        if unwrapDateCasts then
          unwrapped.orElse(BoundExprSimplifier.unwrapDateInList(tgt, set, hasNull, negate))
        else
          unwrapped
      dateUnwrapped.getOrElse(InList(tgt, set, hasNull, negate))
    else if bound.forall(_.isInstanceOf[Const]) then
      // A constant that can't be cast comes first, so that it fails also for a row that matches
      InExprs(tgt, cast.filterNot(_.isInstanceOf[Const]) ++ const, negate)
    else
      InExprs(tgt, cast, negate)

  private def tupleElements(e: Expression): List[Expression] =
    unwrapArg(e) match
      case r: RowConstructor =>
        r.values
      case p: ParenthesizedExpression =>
        tupleElements(p.child)
      case other =>
        List(other)

  /** (a, b) [NOT] IN ((1, 'x'), ...): a disjunction of conjunctions, keeping SQL NULL semantics */
  private def bindTupleIn(tuple: Expression, list: List[Expression], negate: Boolean): VExpr =
    val target = tupleElements(tuple)
    list.map(unwrapArg) match
      case List(s: SubQueryExpression) =>
        planner.bindTupleInSubquery(this, target, s.query, negate)
      case items0 =>
        // `${v}` placeholders bound to lists expand in place, as in bindIn
        val items = items0.flatMap {
          case i: Identifier if subst.contains(i.leafName) =>
            subst(i.leafName) match
              case l: ListExpr =>
                l.exprs
              case other =>
                List(other)
          case l: ListExpr =>
            l.exprs
          case other =>
            List(other)
        }
        val disjuncts = items.map { item =>
          val values = tupleElements(item)
          if values.size != target.size then
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"Tuple size mismatch: ${target.size} vs ${values.size}")
          target
            .zip(values)
            .map((t, v) => Eq(t, v, NoSpan): Expression)
            .reduce((a, b) => And(a, b, NoSpan))
        }
        val cond =
          disjuncts match
            case Nil =>
              Const(false, PType.Bool)
            case _ =>
              // A balanced OR tree keeps long tuple lists from building deep recursion
              def balanced(xs: IndexedSeq[Expression]): Expression =
                if xs.size == 1 then
                  xs.head
                else
                  val (l, r) = xs.splitAt(xs.size / 2)
                  Or(balanced(l), balanced(r), NoSpan)
              bind(balanced(disjuncts.toIndexedSeq))
        if negate then
          NotExpr(cond)
        else
          cond
    end match

  end bindTupleIn

  /**
    * list_transform / list_filter / list_reduce with a lambda. The lambda body is bound over its
    * parameters, typed by the list elements, and evaluated over all elements of a list at once
    * (sequentially for reduce). A constant list gives the element type at plan time; for other
    * lists (e.g. a column) the body is bound on first use from the element values, once per element
    * type
    */
  private def bindLambdaCall(name: String, f: FunctionApply, callArgs: List[Expression]): VExpr =
    val isReduce =
      name match
        case "list_reduce" | "array_reduce" | "reduce" =>
          true
        case _ =>
          false
    val (listArg, lambda, initArg) =
      // The list may be the receiver of a method call: xs.list_transform(x -> x + 1). A reduce
      // may take an initial value last, as DuckDB's list_reduce(xs, f, init)
      callArgs match
        case List(l, lam: LambdaExpr) =>
          (l, lam, None)
        case List(l, lam: LambdaExpr, init) if isReduce =>
          (l, lam, Some(init))
        case _ =>
          error(s"${name} expects a list and a lambda", f)
    val arity =
      if isReduce then
        2
      else
        1
    if lambda.args.size != arity then
      error(s"${name} expects a lambda with ${arity} parameter(s)", f)
    val list                               = bind(listArg)
    val init                               = initArg.map(bind)
    def bodyOver(types: Seq[PType]): VExpr =
      val schema = Schema(lambda.args.zip(types).map((p, t) => Field(p.leafName, t)).toIndexedSeq)
      Binder(planner, BindScope(schema)).bind(lambda.body)

    // The result type, the registry entry, and its parameters after the common ones, for lists of
    // the given element type
    def compile(elemType: PType): (PType, String, Seq[Any]) =
      name match
        case _ if isReduce =>
          // The accumulator takes the common type of the seed (the initial value, or the first
          // element) and the body result
          val seedType = init.map(_.ptype).getOrElse(elemType)
          val accType  = PType.common(seedType, bodyOver(Seq(seedType, elemType)).ptype)
          val body     = bodyOver(Seq(accType, elemType))
          (accType, "list_reduce_lambda", Seq(body, seedType, accType, elemType, init.isDefined))
        case _ =>
          val body = bodyOver(Seq(elemType))
          val out  =
            name match
              case "list_filter" | "array_filter" | "filter" =>
                elemType
              case _ =>
                body.ptype
          val listType =
            if elemType == PType.AnyT || out == PType.AnyT then
              PType.AnyT
            else
              PType.ListT(out)
          (listType, "list_lambda", Seq(body, elemType))

    val inputs       = list +: init.toSeq
    val lambdaText   = KeyedFn.textOf(lambda)
    val isVolatile   = Binder.callsVolatile(lambda.body) || UdfCalls.in(lambda.body)
    val readsContext = Binder.readsContext(lambda.body)
    val common       = Seq(name, list.ptype, lambdaText, isVolatile, readsContext)
    listElementType(list) match
      case PType.AnyT if !list.isConstant && !list.isInstanceOf[Const] =>
        LambdaFns.perElementType(name, inputs, lambdaText, isVolatile, readsContext)(
          a => elementTypeOf(CollectionArguments.list(name, list, a(0))),
          Binder.lambdaKeyTypes
        ) { t =>
          val (_, entry, params) = compile(t)
          (entry, common ++ params)
        }
      case elemType =>
        val (ptype, entry, params) = compile(elemType)
        RowFns(name, inputs, ptype)(entry, (common ++ params)*)
    end match

  end bindLambdaCall

  /**
    * zip_with(xs, ys, (x, y) -> ...): the lambda over the elements at the same position, with the
    * shorter list padded with NULL. As in bindLambdaCall, a list whose element type is unknown at
    * plan time (e.g. a column) has the body bound on first use, once per pair of element types
    */
  private def bindZipWith(f: FunctionApply, callArgs: List[Expression]): VExpr =
    val (xsArg, ysArg, lambda) =
      callArgs match
        case List(xs, ys, lam: LambdaExpr) =>
          (xs, ys, lam)
        case _ =>
          error("zip_with expects two lists and a lambda", f)
    if lambda.args.size != 2 then
      error("zip_with expects a lambda with 2 parameter(s)", f)
    val xs                                            = bind(xsArg)
    val ys                                            = bind(ysArg)
    def compile(xType: PType, yType: PType): Seq[Any] =
      val schema = Schema(
        IndexedSeq(Field(lambda.args(0).leafName, xType), Field(lambda.args(1).leafName, yType))
      )
      Seq(Binder(planner, BindScope(schema)).bind(lambda.body), xType, yType)

    val lambdaText   = KeyedFn.textOf(lambda)
    val isVolatile   = Binder.callsVolatile(lambda.body) || UdfCalls.in(lambda.body)
    val readsContext = Binder.readsContext(lambda.body)
    val common       = Seq(xs.ptype, ys.ptype, lambdaText, isVolatile, readsContext)
    val xStatic      = listElementType(xs)
    val yStatic      = listElementType(ys)
    def isDynamic(e: VExpr, t: PType): Boolean =
      t == PType.AnyT && !e.isConstant && !e.isInstanceOf[Const]
    val xDynamic = isDynamic(xs, xStatic)
    val yDynamic = isDynamic(ys, yStatic)
    if xDynamic || yDynamic then
      LambdaFns.perElementType("zip_with", Seq(xs, ys), lambdaText, isVolatile, readsContext)(
        a =>
          (
            if xDynamic then
              elementTypeOf(CollectionArguments.list("zip_with", xs, a(0)))
            else
              xStatic
            ,
            if yDynamic then
              elementTypeOf(CollectionArguments.list("zip_with", ys, a(1)))
            else
              yStatic
          ),
        Binder
          .lambdaKeyTypes
          .map(k =>
            (
              if xDynamic then
                k
              else
                xStatic
              ,
              if yDynamic then
                k
              else
                yStatic
            )
          )
      )(t => ("zip_with_lambda", common ++ compile(t._1, t._2)))
    else
      RowFns("zip_with", Seq(xs, ys), PType.AnyT)(
        "zip_with_lambda",
        (common ++ compile(xStatic, yStatic))*
      )
    end if

  end bindZipWith

  private def bindLike(
      left: Expression,
      right: Expression,
      escape: Option[Expression],
      negate: Boolean
  ): VExpr =
    // As DuckDB: LIKE takes text, and casts nothing to it
    def requireText(v: VExpr): VExpr =
      v.ptype match
        case PType.Str | PType.AnyT | PType.Null =>
          v
        case t =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"LIKE needs text, but got a value of type ${t.name}. Cast it to varchar")
    val l = requireText(bind(left))
    // None for a NULL escape, which makes every result NULL
    val esc: Option[String] =
      escape.map(bindExpr) match
        case None =>
          Some("")
        case Some(Const(null, _)) =>
          None
        // One byte at most, as DuckDB counts
        case Some(Const(e: String, _))
            if e.getBytes(java.nio.charset.StandardCharsets.UTF_8).length <= 1 =>
          Some(e)
        case Some(Const(_: String, _)) =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException("Invalid escape string. Escape string must be empty or one character")
        case Some(_) =>
          throw StatusCode.NOT_IMPLEMENTED.newException("The escape of LIKE must be a constant")
    (requireText(bind(right)), esc) match
      case (Const(null, _), _) | (_, None) =>
        Const(null, PType.Bool)
      case (Const(p: String, _), Some(e)) =>
        LikeExpr(l, p, negate, escape = e.headOption)
      case (r, Some(e)) =>
        RowFns("like", Seq(l, r), PType.Bool)("like", negate, e)

  end bindLike

  private def bindCase(c: CaseExpr): VExpr =
    val whens = c
      .whenClauses
      .map { w =>
        val cond =
          c.target match
            case Some(t) =>
              compare(CmpOp.Eq, t, w.condition)
            case None =>
              bind(w.condition)
        cond -> bind(w.result)
      }
    val elseExpr = c.elseClause.map(bind)
    val t        = ScalarFunctions.valueType(whens.map(_._2.ptype) ++ elseExpr.map(_.ptype))
    CaseWhen(whens, elseExpr, resultType(t))

  private def bindFunction(f: FunctionApply): VExpr =
    val name = functionName(f)
    if Aggregates.isAggregate(name) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Aggregate function ${name} is not allowed here")
    Binder
      .modifierOf(f)
      .foreach(m => error(s"${m} is not supported in the scalar function ${name}", f))
    // Method-style call on a receiver: x.fn(args) when fn is not a qualified column
    val receiverArgs: List[Expression] =
      f.base match
        case d: DotRef
            if isNamePath(d.qualifier) &&
              ScalarFunctions.isDefined(qualifiedName(d).mkString(".")) =>
          // A function with a dotted name
          Nil
        case d: DotRef =>
          List(d.qualifier)
        case _ =>
          Nil
    val argList =
      f.args match
        // The SQL parser passes trim(chars from s) as trim(chars, from = s)
        case List(chars, s) if name == "trim" && s.name.exists(_.name == "from") =>
          chars.value match
            case i: Identifier if TrimSides.contains(i.leafName.toLowerCase) =>
              error(s"trim(${i.leafName} from ...) is not supported in the engine", f)
            case c =>
              List(s.value, c)
        case args =>
          args.map(Binder.argOf)
    name match
      case "cast" | "try_cast" =>
        error(s"Unexpected cast function call", f)
      case _ =>
    // bind (not bindExpr): arguments may be aggregates in aggregation mode, e.g., x.sum.round(1)
    lazy val args = (receiverArgs ++ argList).map(bind)
    name match
      case "count_star" =>
        error("count(*) is only allowed in aggregations", f)
      case "date_sub" if args.size == 3 =>
        // DuckDB's date_sub(part, start, end): the number of complete parts between the two
        val part = Const.textOf(args.head).getOrElse(error("date_sub requires a constant part", f))
        RowFns("date_sub", Seq(args(1), args(2)), PType.Int64)(
          "date_sub",
          part,
          args(1).ptype,
          args(2).ptype
        )
      case "date_add"
          if args.size == 3 && args(2).ptype == PType.TimeT &&
            Const.textOf(args.head).exists(!DateTimeFunctions.isDateUnit(_)) =>
        // As Trino, a TIME starts again at midnight
        val amount =
          RowFns("interval", Seq(castTo(args(1), PType.Float64)), PType.IntervalT)(
            "interval_of",
            Const.textOf(args.head).get
          )
        bindArith(BinaryExprType.Add, args(2), amount)
      case "date_add" if args.size == 3 =>
        // Trino-style date_add(unit, n, date)
        val unit = Const.textOf(args.head).getOrElse(error("date_add requires a constant unit", f))
        // As Trino, whole days keep a DATE; other units give a TIMESTAMP
        val t =
          args(2).ptype match
            case PType.Date if DateTimeFunctions.isDateUnit(unit) =>
              PType.Date
            case t @ (PType.Date | PType.Str | PType.Null | PType.AnyT) =>
              intervalBaseType(t)
            case t if t.isTimestamp =>
              t
            case other =>
              throw StatusCode
                .INVALID_ARGUMENT
                .newException(s"date_add needs a date or timestamp, but got a ${other.name}")
        RowFns("date_add", Seq(args(1), castTo(args(2), t)), t)("date_add_unit", unit, t)
      case IntervalFunction =>
        val unit = Const.textOf(args(1)).getOrElse(error("interval requires a constant unit", f))
        // Validate the unit at bind time, also for per-row amounts
        intervalOf(unit, 0)
        args(0) match
          case Const(null, _) =>
            Const(null, PType.IntervalT)
          case Const(v, t) =>
            Const(
              intervalOf(unit, ValueOps.toDouble(ValueOps.cast(v, t, PType.Float64))),
              PType.IntervalT
            )
          case n =>
            RowFns("interval", Seq(castTo(n, PType.Float64)), PType.IntervalT)("interval_of", unit)
      case "zip_with" if f.args.exists(_.value.isInstanceOf[LambdaExpr]) =>
        bindZipWith(f, receiverArgs ++ argList)
      case _ if LambdaFunctions.contains(name) && f.args.exists(_.value.isInstanceOf[LambdaExpr]) =>
        bindLambdaCall(name, f, receiverArgs ++ argList)
      case "list_contains" | "array_contains" | "list_has" | "array_has"
          if (receiverArgs ++ argList).size == 2 &&
            variantMismatch((receiverArgs ++ argList)(0), (receiverArgs ++ argList)(1)) =>
        // No element of the list is of the needle's kind
        unlessNull(false, PType.Bool, args*)
      case "now" if args.isEmpty =>
        Const(currentMicros(), PType.TimestampTz)
      case "date_add" if args.size == 2 =>
        args(1) match
          case Const(iv: Interval, _) =>
            addInterval(args(0), iv)
          case _ =>
            bindArith(BinaryExprType.Add, args(0), args(1))
      case _ =>
        ScalarFunctions.lookup(name, args) match
          case Some(x) =>
            if args.nonEmpty && args.forall(_.isConstant) && x.isInstanceOf[RowFn] &&
              !ScalarFunctions.volatileFunctions.contains(name)
            then
              FoldConstants.evaluated(x).getOrElse(x)
            else
              x
          case None =>
            throw StatusCode
              .NOT_IMPLEMENTED
              .newException(s"Unsupported function in the engine: ${name}")
    end match

  end bindFunction

end Binder
