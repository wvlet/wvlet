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
package wvlet.lang.model.expr

import wvlet.lang.api.Span
import wvlet.lang.api.Span.NoSpan
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.parser.SqlToken
import wvlet.lang.compiler.parser.WvletToken
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.TermName
import wvlet.lang.compiler.TypeName
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.*
import wvlet.lang.model.SyntaxTreeNode
import wvlet.lang.model.expr.NameExpr.requiresQuotation
import wvlet.lang.model.plan.*

/**
  * The body of a `def … = native` definition: a function evaluated by the compiler (e.g.
  * `ulid_string`), a function of the target database, or a user-defined function: one that a host
  * application registered on its session (`hostFunction`), or an executable script (`= native
  * '<path>'`, `script`)
  *
  * @param script
  *   the script's path, resolved against the folder of the file declaring it
  */
case class NativeExpression(
    name: String,
    retType: Option[DataType],
    span: Span,
    hostFunction: Boolean = false,
    script: Option[String] = None
) extends LeafExpression:
  override protected def structuralType: DataType = retType.getOrElse(DataType.UnknownType)

  /** Whether this is the body of a user-defined function, run only on the Wvlet engine */
  def isUserFunction: Boolean = hostFunction || script.isDefined

/**
  * The executable script a user-defined function runs, declared with `def f(...): T = native
  * '<path>'`
  *
  * @param path
  *   the script's path, absolute or relative to the working folder
  * @param params
  *   the function's parameters, in order: the keys of the rows the script reads
  */
case class UdfScript(path: String, params: List[NamedType])

/**
  * A call of a user-defined scalar function that a host application registered. It runs only on the
  * Wvlet engine, and optimizers treat it as opaque: it is never folded or moved
  *
  * @param name
  *   the function's name
  * @param args
  *   the arguments, in the order of the function's parameters
  * @param returnType
  *   the declared return type
  * @param script
  *   the script running the function, or None for a function the host registered
  */
case class UserFunctionCall(
    name: String,
    args: List[Expression],
    returnType: DataType,
    span: Span,
    script: Option[UdfScript] = None
) extends Expression:
  override def children: Seq[Expression]          = args
  override protected def structuralType: DataType = returnType

/**
  */
case class ParenthesizedExpression(child: Expression, span: Span) extends UnaryExpression:
  override protected def structuralType: DataType = child.dataType

case class TypedExpression(
    child: Expression,
    targetType: DataType,
    span: Span,
    // The call of a def written as sql"...", which returns what its SQL gives, without a cast
    isTemplate: Boolean = false
) extends UnaryExpression:
  override protected def structuralType: DataType = targetType

case class TableAlias(name: NameExpr, alias: NameExpr, span: Span) extends LeafExpression

/**
  * variable name, function name, type name, etc. The name might have a qualifier.
  */
sealed trait NameExpr extends Expression:
  // name parts
  def nameParts: List[String] = List(leafName)
  def leafName: String        = nameParts.last
  def fullName: String        = nameParts.mkString(".")

  def nonLeafName: String = fullName.stripSuffix(s".${leafName}")
  def nonEmpty: Boolean   = !isEmpty
  def isEmpty: Boolean    =
    // TODO: This part is a bit ad-hoc as EmptyName can be copied during the tree transformation, so
    // we can't use the object equality like this eq EmptyName
    this.leafName == "<empty>"

  def isGroupingKeyIndex: Boolean = "_[0-9]+".r.matches(fullName)

  def toTermName: TermName = Name.termName(leafName)
  def toTypeName: TypeName = Name.typeName(leafName)

  def map[A](f: Expression => A): Option[A] =
    if this.isEmpty then
      None
    else
      Some(f(this))

  def toSQLAttributeName: String = toSQLAttributeName(IdentifierQuote.DoubleQuote)

  /**
    * The name in SQL, with the parts that need it in `quote`, the identifier quote of the dialect
    */
  def toSQLAttributeName(quote: IdentifierQuote): String = nameParts
    .map { s =>
      if NameExpr.isQuotedName(s) then
        if quote == IdentifierQuote.DoubleQuote then
          s
        else
          quote(s.substring(1, s.length - 1).replace("\"\"", "\""))
      else if requiresQuotation(s) || quote.isRequiredFor(s) then
        quote(s)
      else
        s
    }
    .mkString(".")

  /** The name in Wvlet, with the parts that need it in backquotes */
  def toWvletAttributeName: String =
    // Only a leading name can be confused with a keyword: `agg` starts an operator, x.agg doesn't
    val head = nameParts.head
    val name =
      if NameExpr.isWvletReserved(head) then
        s"`${head}`"
      else
        wvletMemberName(head)
    (name :: nameParts.tail.map(wvletMemberName)).mkString(".")

  /** The name in Wvlet as it is written after a dot */
  def toWvletMemberName: String = nameParts.map(wvletMemberName).mkString(".")

  private def wvletMemberName(s: String): String =
    if s.startsWith("`") && s.endsWith("`") then
      s
    else if requiresQuotation(s) then
      s"`${s}`"
    else
      s

end NameExpr

/** How a SQL dialect quotes identifiers */
enum IdentifierQuote:
  /** `my"col` as "my""col" */
  case DoubleQuote

  /** Backquotes, doubling those in the name */
  case BackQuote

  /** Backquotes, with the escape sequences of string literals in them */
  case BackQuoteWithEscapes

  /** `name` in quotes */
  def apply(name: String): String =
    this match
      case DoubleQuote =>
        s"\"${name.replace("\"", "\"\"")}\""
      case BackQuote =>
        s"`${name.replace("`", "``")}`"
      case BackQuoteWithEscapes =>
        s"`${name.replace("\\", "\\\\").replace("`", "\\`")}`"

  /** Hive reads no plain name that starts with an underscore */
  def isRequiredFor(name: String): Boolean = this == BackQuote && name.startsWith("_")

end IdentifierQuote

object NameExpr:
  val EmptyName: Identifier                                = UnquotedIdentifier("<empty>", NoSpan)
  def fromString(s: String, span: Span = NoSpan): NameExpr = UnquotedIdentifier(s, span)

  // Grouping-operation names must stay unquoted: engines recognize grouping(...) or
  // rollup(...) only as bare keywords, and a quoted "grouping"(...) is looked up (and fails)
  // as a regular scalar function. Other non-reserved keywords keep their quotes, as engines
  // like Trino still reject them as bare identifiers in expressions (e.g. a column named
  // `table`)
  private val groupingOperationNames = Set("grouping", "rollup", "cube")
  private val sqlKeywords            = SqlToken.keywords.map(_.str).toSet -- groupingOperationNames

  private val sqlUpperKeywords = sqlKeywords.map(_.toUpperCase)

  private val wvletReservedWords =
    WvletToken.keywords.filter(_.isReservedKeyword).map(_.str).toSet + WvletToken.UNDERSCORE.str

  /** Whether the name is `_` or a reserved word of Wvlet, which are all in lower case */
  def isWvletReserved(s: String): Boolean = wvletReservedWords.contains(s)

  /** Whether the name is made only of letters, digits, and underscores */
  def isPlainName(s: String): Boolean = s.matches("[_a-zA-Z][_a-zA-Z0-9]*")

  /** The name as it is written in Wvlet, in quotes unless it reads as one word */
  def inWvlet(s: String): String =
    if isPlainName(s) && !isWvletReserved(s) then
      s
    else
      quotedInWvlet(s)

  /** The name in the first kind of quotes that it doesn't have in it */
  def quotedInWvlet(s: String): String =
    val quote = "`\"'".find(q => !s.contains(q)).getOrElse('`')
    s"${quote}${s}${quote}"

  /** Whether the name is written in double quotes, with those inside it doubled */
  def isQuotedName(s: String): Boolean =
    s.length >= 2 && s.startsWith("\"") && s.endsWith("\"") &&
      !s.substring(1, s.length - 1).replace("\"\"", "").contains('"')

  /** Whether the name is a SQL keyword in any case, as in `Order` */
  def isKeyword(s: String): Boolean = sqlKeywords.contains(s.toLowerCase)

  /** A name taken from quotes, which keeps them when it isn't a plain one */
  def quotedName(s: String, span: Span = NoSpan): Identifier =
    if isPlainName(s) then
      DoubleQuotedIdentifier(s, span)
    else
      BackQuotedIdentifier(s, DataType.UnknownType, span)

  def requiresQuotation(s: String): Boolean =
    !s.matches("^[\\*_a-zA-Z][_a-zA-Z0-9\\*\\.]*$") || sqlKeywords.contains(s) || s == "_" ||
      sqlUpperKeywords.contains(s)

end NameExpr

case class Wildcard(span: Span) extends LeafExpression with Identifier:
  override def unquotedValue: String = "*"

  override def qualifier: Expression = NameExpr.EmptyName

/**
  * Reference to the current input, denoted by '_'
  *
  * @param dataType
  * @param nodeLocation
  */
case class ContextInputRef(givenDataType: DataType, span: Span)
    extends LeafExpression
    with Identifier:
  override protected def structuralType: DataType = givenDataType
  override def unquotedValue: String              = "_"
  override def toWvletAttributeName: String       = unquotedValue

/**
  * Name with qualifier
  */
abstract trait QualifiedName extends NameExpr:
  def qualifier: Expression

/**
  * Refer to the name that can be from the base expression: (qualifier).(name)
  * @param qualifier
  * @param name
  * @param dataType
  * @param nodeLocation
  */
case class DotRef(qualifier: Expression, name: NameExpr, givenDataType: DataType, span: Span)
    extends QualifiedName:
  override protected def structuralType: DataType = givenDataType

  // Loops, since names can have thousands of parts: see SyntaxTreeNode.foreachNode
  /** The first reference of `a.b.c.d`, which is `a.b`, and the names after it */
  private def firstRef: (DotRef, List[NameExpr]) =
    var ref: DotRef           = this
    var names: List[NameExpr] = Nil
    var isFirst               = false
    while !isFirst do
      ref.qualifier match
        case q: DotRef =>
          names = ref.name :: names
          ref = q
        case _ =>
          isFirst = true
    (ref, names)

  override def leafName: String = name.leafName

  override def nameParts: List[String] =
    val (ref, names) = firstRef
    val first        =
      ref.qualifier match
        case q: NameExpr =>
          q.nameParts
        case q =>
          List(q.toString)
    first ++ (ref.name :: names).flatMap(_.nameParts)

  override def toWvletAttributeName: String =
    val (ref, names) = firstRef
    val first        =
      ref.qualifier match
        case q: NameExpr =>
          s"${q.toWvletAttributeName}.${ref.name.toWvletMemberName}"
        case _ =>
          ref.ownWvletName
    (first :: names.map(_.toWvletMemberName)).mkString(".")

  override def toSQLAttributeName(quote: IdentifierQuote): String =
    val (ref, names) = firstRef
    val first        =
      ref.qualifier match
        case q: NameExpr =>
          s"${q.toSQLAttributeName(quote)}.${ref.name.toSQLAttributeName(quote)}"
        case _ =>
          ref.ownSqlName(quote)
    (first :: names.map(_.toSQLAttributeName(quote))).mkString(".")

  private def ownWvletName: String                       = super.toWvletAttributeName
  private def ownSqlName(quote: IdentifierQuote): String = super.toSQLAttributeName(quote)

  override def toString: String          = s"DotRef(${qualifier}:${qualifier.dataType},${name})"
  override def children: Seq[Expression] = Seq(qualifier)

end DotRef

sealed trait Identifier extends QualifiedName with LeafExpression:
  override def qualifier: Expression   = NameExpr.EmptyName
  override def nameParts: List[String] = List(unquotedValue)
  override def fullName: String        = unquotedValue

  // Unquoted value
  def unquotedValue: String

  override def attributeName: String = leafName

  override lazy val resolved: Boolean            = false
  def toResolved(dataType: DataType): Identifier = ResolvedIdentifier(
    this.unquotedValue,
    dataType,
    span
  )

case class ResolvedIdentifier(
    override val unquotedValue: String,
    givenDataType: DataType,
    span: Span
) extends Identifier:
  override protected def structuralType: DataType = givenDataType

  override def toResolved(dataType: DataType) =
    if this.dataType == dataType then
      this
    else
      this.copy(givenDataType = dataType)

  override lazy val resolved: Boolean = dataType.isResolved

// Used for group by 1, 2, 3 ...
case class DigitIdentifier(override val unquotedValue: String, span: Span) extends Identifier

case class UnquotedIdentifier(override val unquotedValue: String, span: Span) extends Identifier

/**
  * Double quoted indentifier like "(column name)" for SQL. In Wvlet, use BackQuotedIdentifier
  * @param unquotedValue
  * @param span
  */
case class DoubleQuotedIdentifier(override val unquotedValue: String, span: Span)
    extends Identifier:
  override def toSQLAttributeName(quote: IdentifierQuote): String =
    if NameExpr.isKeyword(unquotedValue) then
      quote(unquotedValue)
    else
      super.toSQLAttributeName(quote)

  // `a.b` in quotes is one name, not the field b of a
  override def toWvletAttributeName: String =
    if NameExpr.isPlainName(unquotedValue) then
      super.toWvletAttributeName
    else
      NameExpr.quotedInWvlet(unquotedValue)

  override def toWvletMemberName: String =
    if NameExpr.isPlainName(unquotedValue) then
      super.toWvletMemberName
    else
      NameExpr.quotedInWvlet(unquotedValue)

/**
  * Backquote is used for table or column names that conflicts with reserved words
  * @param unquotedValue
  * @param nodeLocation
  */
case class BackQuotedIdentifier(
    override val unquotedValue: String,
    givenDataType: DataType,
    span: Span
) extends Identifier:
  override protected def structuralType: DataType                   = givenDataType
  override def leafName: String                                     = unquotedValue
  override def fullName: String                                     = unquotedValue
  override def toResolved(dataType: DataType): BackQuotedIdentifier = this.copy(givenDataType =
    dataType
  )

  // `a.b` in quotes is one name, not the field b of a
  override def toSQLAttributeName(quote: IdentifierQuote): String =
    if NameExpr.isPlainName(unquotedValue) && !NameExpr.isKeyword(unquotedValue) then
      super.toSQLAttributeName(quote)
    else
      quote(unquotedValue)

  override def toWvletAttributeName: String =
    if NameExpr.isPlainName(unquotedValue) then
      super.toWvletAttributeName
    else
      NameExpr.quotedInWvlet(unquotedValue)

case class BackquoteInterpolatedIdentifier(
    prefix: NameExpr,
    parts: List[Expression],
    givenDataType: DataType,
    span: Span
) extends Identifier:
  override protected def structuralType: DataType = givenDataType
  override def children: Seq[Expression]          = parts
  override def fullName: String                   = "<backquote interpolation>"
  override def unquotedValue: String              = "<backquote interpolation>"

sealed trait JoinCriteria  extends Expression
case object NoJoinCriteria extends JoinCriteria with LeafExpression:
  override def span: Span = NoSpan

case class NaturalJoin(span: Span) extends JoinCriteria with LeafExpression:
  override def toString: String = "NaturalJoin"

sealed trait JoinOnTheSameColumns extends JoinCriteria:
  def columns: List[NameExpr]

case class JoinUsing(columns: List[NameExpr], span: Span) extends JoinOnTheSameColumns:
  override def children: Seq[Expression] = columns

case class ResolvedJoinUsing(keys: List[MultiSourceColumn], span: Span)
    extends JoinOnTheSameColumns:
  override def columns: List[NameExpr] = keys.map { k =>
    k.nameExpr
  }

  override def children: Seq[Expression] = columns
  override lazy val resolved: Boolean    = true

case class JoinOn(expr: Expression, span: Span) extends JoinCriteria with UnaryExpression:
  override def child: Expression = expr
  override def toString: String  = s"JoinOn(${expr})"

/**
  * Join condition used only when join keys are resolved
  */
case class JoinOnEq(keys: Seq[Expression], span: Span) extends JoinCriteria with LeafExpression:
  // require(keys.forall(_.resolved), s"all keys of JoinOnEq must be resolved: ${keys}", nodeLocation)

  override def children: Seq[Expression] = keys

case class SortItem(
    sortKey: Expression,
    ordering: Option[SortOrdering] = None,
    nullOrdering: Option[NullOrdering],
    span: Span
) extends Expression
    with UnaryExpression:
  override protected def structuralType: DataType = sortKey.dataType
  override def child: Expression                  = sortKey

// Sort ordering
enum SortOrdering(val expr: String):
  case Ascending  extends SortOrdering("asc")
  case Descending extends SortOrdering("desc")

enum NullOrdering(val expr: String):
  case NullIsFirst    extends NullOrdering("nulls first")
  case NullIsLast     extends NullOrdering("nulls last")
  case UndefinedOrder extends NullOrdering("")

enum NullTreatment(val expr: String):
  case IgnoreNulls  extends NullTreatment("ignore nulls")
  case RespectNulls extends NullTreatment("respect nulls")

/**
  * The window of a window function.
  * @param base
  *   A window of SQL's WINDOW clause that this one extends, or with `isReference` stands for.
  *   SqlParser replaces it with its definition, so a parsed plan has none
  */
case class Window(
    partitionBy: List[Expression],
    orderBy: List[SortItem],
    frame: Option[WindowFrame],
    span: Span,
    base: Option[NameExpr] = None,
    isReference: Boolean = false
) extends Expression:
  override def children: Seq[Expression] = partitionBy ++ orderBy ++ frame.toSeq

enum FrameType(val expr: String):
  case RangeFrame extends FrameType("range")
  case RowsFrame  extends FrameType("rows")

enum FrameBound(val expr: String, val wvExpr: String):
  case UnboundedPreceding extends FrameBound("unbounded preceding", "")
  case UnboundedFollowing extends FrameBound("unbounded following", "")
  case Preceding(n: Long) extends FrameBound(s"${n} preceding", s"-${n}")
  case Following(n: Long) extends FrameBound(s"${n} following", s"${n}")
  case CurrentRow         extends FrameBound("current row", "0")

case class WindowFrame(frameType: FrameType, start: FrameBound, end: FrameBound, span: Span)
    extends Expression
    with LeafExpression:

  override def toString: String =
    val s = Seq.newBuilder[String]
    s += frameType.toString
    s += "BETWEEN"
    s += start.toString
    s += "AND"
    s += end.toString
    s.result().mkString(" ")

// Function
case class FunctionApply(
    base: Expression,
    args: List[FunctionArg],
    window: Option[Window],
    filter: Option[Expression] = None,
    columnAliases: Option[List[Identifier]] = None,
    span: Span
) extends Expression:
  override def children: Seq[Expression] =
    Seq(base) ++ args ++ window.toSeq ++ filter.toSeq ++ columnAliases.getOrElse(Nil)

  override protected def structuralType: DataType = base.dataType

case class WindowApply(
    base: Expression,
    window: Window,
    nullTreatment: Option[NullTreatment] = None,
    span: Span
) extends Expression:
  override def children: Seq[Expression]          = Seq(base, window)
  override protected def structuralType: DataType = base.dataType

/**
  * An argument of a call.
  *
  * @param name
  *   the name of the argument, when the syntax makes it one (e.g. table functions, `run flow`)
  * @param paramName
  *   set for `x = v` in a call that may or may not declare a parameter x. The value is the
  *   comparison `x = v`, and only the code that binds arguments to declared parameters reads this,
  *   through [[bindTo]]
  */
case class FunctionArg(
    name: Option[TermName] = None,
    value: Expression,
    isDistinct: Boolean = false,
    orderBy: List[SortItem] = Nil,
    span: Span,
    paramName: Option[TermName] = None
) extends Expression:
  /**
    * This argument for a definition with the given parameters: `x = v` names the argument if x is a
    * parameter, and is a comparison otherwise
    */
  def bindTo(params: Seq[TermName]): FunctionArg =
    (paramName, value) match
      case (Some(n), eq: Eq) if params.contains(n) =>
        copy(name = paramName, value = eq.right, paramName = None)
      case _ =>
        this

  /** The argument as a positional one */
  def withoutName: FunctionArg =
    if name.isEmpty then
      this
    else
      copy(name = None)

  /** True when the argument is a bare value: no name, no DISTINCT and no ORDER BY */
  def isPlainArg: Boolean = name.isEmpty && !isDistinct && orderBy.isEmpty

  override def children: Seq[Expression]          = value +: orderBy
  override protected def structuralType: DataType = value.dataType

end FunctionArg

case class ArrayAccess(arrayExpr: Expression, index: Expression, span: Span) extends Expression:
  override def children: Seq[Expression] = Seq(arrayExpr, index)

case class LambdaExpr(args: List[Identifier], body: Expression, span: Span)
    extends Expression
    with UnaryExpression:
  def child = body

  /**
    * The defs whose inlining this lambda comes from, innermost first, while its call waits for the
    * lambda to be typed
    */
  var inlinePath: List[Symbol] = Nil

  override def copyMetadataFrom(t: SyntaxTreeNode): Unit =
    super.copyMetadataFrom(t)
    t match
      case l: LambdaExpr =>
        inlinePath = l.inlinePath
      case _ =>

case class ListExpr(exprs: List[Expression], span: Span) extends Expression:
  override def children: Seq[Expression] = exprs

//case class Ref(name: QName, nodeLocation: Option[NodeLocation]) extends Expression with LeafExpression

// Conditional expression
sealed trait ConditionalExpression extends Expression:
  // Statically known type, assigned at construction (issue #71)
  this.tpe = DataType.BooleanType

case class NoOp(span: Span) extends ConditionalExpression with LeafExpression

case class Eq(left: Expression, right: Expression, span: Span)
    extends ConditionalExpression
    with BinaryExpression:
  override def operatorName: String = "="

case class NotEq(left: Expression, right: Expression, span: Span)
    extends ConditionalExpression
    with BinaryExpression:
  override def operatorName: String = "!="
  // require(operatorName == "<>" || operatorName == "!=", "NotEq.operatorName must be either <> or !=", nodeLocation)

sealed trait LogicalConditionalExpression extends ConditionalExpression with BinaryExpression

case class And(left: Expression, right: Expression, span: Span)
    extends LogicalConditionalExpression:
  override def operatorName: String = "and"

case class Or(left: Expression, right: Expression, span: Span) extends LogicalConditionalExpression:
  override def operatorName: String = "or"

case class Not(child: Expression, span: Span) extends ConditionalExpression with UnaryExpression

case class LessThan(left: Expression, right: Expression, span: Span)
    extends ConditionalExpression
    with BinaryExpression:
  override def operatorName: String = "<"

case class LessThanOrEq(left: Expression, right: Expression, span: Span)
    extends ConditionalExpression
    with BinaryExpression:
  override def operatorName: String = "<="

case class GreaterThan(left: Expression, right: Expression, span: Span)
    extends ConditionalExpression
    with BinaryExpression:
  override def operatorName: String = ">"

case class GreaterThanOrEq(left: Expression, right: Expression, span: Span)
    extends ConditionalExpression
    with BinaryExpression:
  override def operatorName: String = ">="

case class Between(e: Expression, a: Expression, b: Expression, span: Span)
    extends ConditionalExpression:
  override def children: Seq[Expression] = Seq(e, a, b)

case class NotBetween(e: Expression, a: Expression, b: Expression, span: Span)
    extends ConditionalExpression:
  override def children: Seq[Expression] = Seq(e, a, b)

case class IsNull(child: Expression, span: Span) extends ConditionalExpression with UnaryExpression:
  override def toString: String = s"IsNull(${child})"

case class IsNotNull(child: Expression, span: Span)
    extends ConditionalExpression
    with UnaryExpression:
  override def toString: String = s"IsNotNull(${child})"

case class In(a: Expression, list: List[Expression], span: Span) extends ConditionalExpression:
  override def children: Seq[Expression] = Seq(a) ++ list

case class NotIn(a: Expression, list: List[Expression], span: Span) extends ConditionalExpression:
  override def children: Seq[Expression] = Seq(a) ++ list

case class InRelation(a: Expression, in: Relation, span: Span) extends ConditionalExpression:
  override def children: Seq[Expression] = Seq(a) ++ in.childExpressions

case class NotInRelation(a: Expression, in: Relation, span: Span) extends ConditionalExpression:
  override def children: Seq[Expression] = Seq(a) ++ in.childExpressions

case class TupleIn(tuple: Expression, list: List[Expression], span: Span)
    extends ConditionalExpression:
  override def children: Seq[Expression] = Seq(tuple) ++ list

case class TupleNotIn(tuple: Expression, list: List[Expression], span: Span)
    extends ConditionalExpression:
  override def children: Seq[Expression] = Seq(tuple) ++ list

case class TupleInRelation(tuple: Expression, in: Relation, span: Span)
    extends ConditionalExpression:
  override def children: Seq[Expression] = Seq(tuple) ++ in.childExpressions

case class TupleNotInRelation(tuple: Expression, in: Relation, span: Span)
    extends ConditionalExpression:
  override def children: Seq[Expression] = Seq(tuple) ++ in.childExpressions

sealed trait LikeExpression extends ConditionalExpression:
  def left: Expression
  def right: Expression
  def escape: Option[Expression]
  def operatorName: String
  override def children: Seq[Expression] = Seq(left, right) ++ escape.toSeq

case class Like(left: Expression, right: Expression, escape: Option[Expression] = None, span: Span)
    extends LikeExpression:
  override def operatorName: String = "like"

case class NotLike(
    left: Expression,
    right: Expression,
    escape: Option[Expression] = None,
    span: Span
) extends LikeExpression:
  override def operatorName: String = "not like"

sealed trait RLikeExpression extends ConditionalExpression with BinaryExpression

case class RLike(left: Expression, right: Expression, span: Span) extends RLikeExpression:
  override def operatorName: String = "rlike"

case class NotRLike(left: Expression, right: Expression, span: Span) extends RLikeExpression:
  override def operatorName: String = "not rlike"

case class Contains(left: Expression, right: Expression, span: Span)
    extends ConditionalExpression
    with BinaryExpression:
  override def operatorName: String = "contains"

case class DistinctFrom(left: Expression, right: Expression, span: Span)
    extends ConditionalExpression
    with BinaryExpression:
  override def operatorName: String = "is distinct from"

case class NotDistinctFrom(left: Expression, right: Expression, span: Span)
    extends ConditionalExpression
    with BinaryExpression:
  override def operatorName: String = "is not distinct from"

case class AtTimeZone(expr: Expression, timezone: Expression, span: Span) extends Expression:
  override def children: Seq[Expression]          = Seq(expr, timezone)
  override protected def structuralType: DataType = DataType.TimestampType(
    DataType.TimestampField.TIMESTAMP,
    withTimeZone = true
  )

/**
  * `child COLLATE name` of SQL: compares, sorts, and groups the strings of `child` by the collation
  * `name`, e.g. `nocase` or `nocase.noaccent`
  */
case class Collate(child: Expression, collation: String, span: Span)
    extends Expression
    with UnaryExpression:
  override protected def structuralType: DataType = child.dataType

case class IfExpr(cond: Expression, onTrue: Expression, onFalse: Expression, span: Span)
    extends Expression:
  override def children: Seq[Expression] = Seq(cond, onTrue, onFalse)

case class CaseExpr(
    target: Option[Expression],
    whenClauses: List[WhenClause],
    elseClause: Option[Expression],
    span: Span
) extends Expression:

  override def children: Seq[Expression] =
    val b = Seq.newBuilder[Expression]
    target.foreach(b += _)
    b ++= whenClauses
    elseClause.foreach(b += _)
    b.result()

case class WhenClause(condition: Expression, result: Expression, span: Span) extends Expression:
  override def children: Seq[Expression] = Seq(condition, result)

case class Exists(child: Expression, span: Span) extends Expression with UnaryExpression:
  // Statically known type, assigned at construction (issue #71): EXISTS is never NULL
  this.tpe = DataType.BooleanType

enum TestType(val expr: String):
  case ShouldBe           extends TestType("should be")
  case ShouldNotBe        extends TestType("should not be")
  case ShouldBeExactly    extends TestType("should be exactly")
  case ShouldNotBeExactly extends TestType("should not be exactly")
  case ShouldContain      extends TestType("should contain")
  case ShouldNotContain   extends TestType("should not contain")

/**
  * The rows that a test expects in any order, `{[1, 'a'], [2, 'b']}`. Duplicates count. It appears
  * only on the right side of `should be` and its variants
  */
case class RowBag(rows: List[ArrayConstructor], span: Span) extends Expression:
  override def children: Seq[Expression] = rows

case class ShouldExpr(testType: TestType, left: Expression, right: Expression, span: Span)
    extends Expression:
  // Statically known type, assigned at construction (issue #71)
  this.tpe = DataType.BooleanType
  override def children: Seq[Expression] = Seq(left, right)

// Arithmetic expr
enum BinaryExprType(val expr: String):
  case Add       extends BinaryExprType("+")
  case Subtract  extends BinaryExprType("-")
  case Multiply  extends BinaryExprType("*")
  case Divide    extends BinaryExprType("/")
  case DivideInt extends BinaryExprType("//")

  /** `a DIV b` of Hive and MySQL: the whole part, where DuckDB's `//` of a fraction keeps it */
  case DivideWhole extends BinaryExprType("//")
  case Modulus     extends BinaryExprType("%")

sealed trait ArithmeticExpression extends Expression

object ArithmeticBinaryExpr:
  /** The error of `DIV` with a fraction, which means the whole part only in Hive and MySQL */
  def divOfFraction: WvletLangException = StatusCode
    .INVALID_ARGUMENT
    .newException(
      "DIV needs whole numbers, but an operand can have a fraction. Write trunc(a / b) for the " +
        "whole part of the quotient"
    )

case class ArithmeticBinaryExpr(
    exprType: BinaryExprType,
    left: Expression,
    right: Expression,
    span: Span
) extends ArithmeticExpression
    with BinaryExpression:

  /**
    * The operands of a `DIV` for an engine without it, whose `//` truncates only integers: a
    * DECIMAL without a fraction is cast to one. Fails for operands known to have fractions
    */
  def wholeOperands: (Expression, Expression) =
    def whole(e: Expression): Expression =
      e.dataType match
        case DataType.FloatType | DataType.DoubleType =>
          throw ArithmeticBinaryExpr.divOfFraction
        case DataType.DecimalType(_, scale) if scale != DataType.IntConstant(0) =>
          throw ArithmeticBinaryExpr.divOfFraction
        case _: DataType.DecimalType if !e.isInstanceOf[DecimalLiteral] =>
          Cast(e, DataType.GenericType(Name.typeName("hugeint")), span = e.span)
        case _ =>
          e
    (whole(left), whole(right))

  override protected def structuralType: DataType =
    left.dataType match
      case l if l == right.dataType =>
        l
      case DataType.IntType =>
        right.dataType match
          case DataType.BooleanType =>
            DataType.IntType
          case DataType.IntType =>
            DataType.IntType
          case DataType.LongType =>
            DataType.LongType
          case DataType.FloatType =>
            DataType.FloatType
          case DataType.DoubleType =>
            DataType.DoubleType
          case DataType.DecimalType(_, _) =>
            right.dataType
          case _ =>
            DataType.UnknownType
      case DataType.LongType =>
        right.dataType match
          case DataType.BooleanType =>
            DataType.LongType
          case DataType.IntType =>
            DataType.LongType
          case DataType.LongType =>
            DataType.LongType
          case DataType.FloatType =>
            DataType.FloatType
          case DataType.DoubleType =>
            DataType.DoubleType
          case DataType.DecimalType(_, _) =>
            right.dataType
          case _ =>
            DataType.UnknownType
      case DataType.FloatType =>
        right.dataType match
          case DataType.BooleanType =>
            DataType.FloatType
          case DataType.IntType =>
            DataType.FloatType
          case DataType.LongType =>
            DataType.FloatType
          case DataType.DoubleType =>
            DataType.DoubleType
          case DataType.DecimalType(_, _) =>
            DataType.FloatType
          case _ =>
            DataType.UnknownType
      case DataType.DoubleType =>
        right.dataType match
          case DataType.BooleanType =>
            DataType.DoubleType
          case DataType.IntType =>
            DataType.DoubleType
          case DataType.LongType =>
            DataType.DoubleType
          case DataType.FloatType =>
            DataType.DoubleType
          case DataType.DecimalType(_, _) =>
            right.dataType
          case _ =>
            DataType.UnknownType
      case DataType.BooleanType =>
        right.dataType match
          case DataType.IntType =>
            DataType.IntType
          case DataType.LongType =>
            DataType.LongType
          case DataType.FloatType =>
            DataType.FloatType
          case DataType.DoubleType =>
            DataType.DoubleType
          case DataType.DecimalType(_, _) =>
            right.dataType
          case _ =>
            DataType.UnknownType
      case _ =>
        DataType.UnknownType

  override def operatorName: String = exprType.expr.toLowerCase

  override def toString: String = s"${exprType}(left:$left, right:$right)"

end ArithmeticBinaryExpr

case class ArithmeticUnaryExpr(sign: Sign, child: Expression, span: Span)
    extends ArithmeticExpression
    with UnaryExpression:
  override protected def structuralType: DataType = child.dataType

enum Sign(val symbol: String):
  case NoSign   extends Sign("")
  case Positive extends Sign("+")
  case Negative extends Sign("-")

// Set quantifier
sealed trait SetQuantifier extends LeafExpression:
  def isDistinct: Boolean
  override def toString: String = getClass.getSimpleName

case class All(span: Span) extends SetQuantifier:
  override def isDistinct: Boolean = false

case class DistinctSet(span: Span) extends SetQuantifier:
  override def toString: String    = "DISTINCT"
  override def isDistinct: Boolean = true

case class This(givenDataType: DataType, span: Span) extends LeafExpression:
  override protected def structuralType: DataType = givenDataType

// Literal
sealed trait Literal extends Expression:
  /**
    * String representation of the literal, which may include quotation.
    *
    * This is for preserving the original representation of the literal (e.g., "0.123")
    * @return
    */
  def stringValue: String

  /**
    * SQL representation of this literal
    * @return
    */
  def sqlExpr: String       = stringValue
  def unquotedValue: String = stringValue

case class NullLiteral(span: Span) extends Literal with LeafExpression:
  // Statically known type, assigned at construction (issue #71)
  this.tpe = DataType.NullType
  override def stringValue: String = "null"

sealed trait BooleanLiteral extends Literal:
  // Statically known type, assigned at construction (issue #71)
  this.tpe = DataType.BooleanType
  def booleanValue: Boolean

case class TrueLiteral(span: Span) extends BooleanLiteral with LeafExpression:
  override def stringValue: String   = "true"
  override def booleanValue: Boolean = true

case class FalseLiteral(span: Span) extends BooleanLiteral with LeafExpression:
  override def stringValue: String   = "false"
  override def booleanValue: Boolean = false

sealed trait StringLiteral extends Literal with LeafExpression:
  // Statically known type, assigned at construction (issue #71)
  this.tpe = DataType.StringType

object StringLiteral:
  def fromString(s: String, span: Span = NoSpan): StringLiteral =
    if s.contains("\n") then
      TripleQuoteString(s, span)
    else if s.contains("\"") then
      SingleQuoteString(s, span)
    else
      DoubleQuoteString(s, span)

case class SingleQuoteString(override val unquotedValue: String, span: Span) extends StringLiteral:
  override def stringValue: String =
    // Need to escape `'` inside the string for SQL
    s"'${unquotedValue.replaceAll("'", "''")}'"

  override def sqlExpr: String = stringValue

case class DoubleQuoteString(override val unquotedValue: String, span: Span) extends StringLiteral:
  override def stringValue: String = s""""${unquotedValue}""""
  override def sqlExpr: String     =
    // In SQL, double quote string means identifiers
    // So replace double quote with single quote
    s"'${unquotedValue.replaceAll("'", "''")}'"

case class TripleQuoteString(override val unquotedValue: String, span: Span) extends StringLiteral:
  override def stringValue: String = s"\"\"\"${unquotedValue}\"\"\""
  override def sqlExpr: String     =
    // SQL doesn't support multi-line triple quotes, so split the string into one literal per
    // line, gluing them with chr(10) so the newlines survive in the result (#1698).
    // The -1 limit keeps trailing empty lines, preserving trailing newlines too
    val lines               = unquotedValue.split("\n", -1)
    val parts: List[String] =
      lines
        .map { line =>
          StringLiteral.fromString(line, span).sqlExpr
        }
        .toList
    parts.mkString(" || chr(10) || ")

case class StringPart(value: String, span: Span) extends Literal with LeafExpression:
  // Statically known type, assigned at construction (issue #71)
  this.tpe = DataType.StringType
  override def stringValue: String = value

case class JsonLiteral(value: String, span: Span) extends Literal with LeafExpression:
  // Statically known type, assigned at construction (issue #71)
  this.tpe = DataType.JsonType
  override def stringValue: String = value

case class TimeLiteral(value: String, span: Span) extends Literal with LeafExpression:
  // Statically known type, assigned at construction (issue #71)
  this.tpe = DataType.TimestampType(TimestampField.TIME, false)
  override def stringValue: String = value

case class TimestampLiteral(value: String, span: Span) extends Literal with LeafExpression:
  // Statically known type, assigned at construction (issue #71)
  this.tpe = DataType.TimestampType(TimestampField.TIMESTAMP, false)
  override def stringValue: String = value

object Literal:
  /** An integer literal: a long, or a decimal when its digits don't fit in 64 bits */
  def ofInteger(digits: String, stringValue: String, span: Span): Literal =
    digits.toLongOption match
      case None if digits.forall(_.isDigit) =>
        DecimalLiteral(digits, digits, span)
      case _ =>
        LongLiteral(digits.toLong, stringValue, span)

case class DecimalLiteral(value: String, override val stringValue: String, span: Span)
    extends Literal
    with LeafExpression:
  override protected lazy val structuralType: DataType =
    value.split("\\.") match
      case Array(decimal, frac) =>
        val p = decimal.length + frac.length
        val s = frac.length
        DataType.DecimalType(IntConstant(p), IntConstant(s))
      case Array(decimal) =>
        DataType.DecimalType(IntConstant(decimal.length), IntConstant(0))
      case _ =>
        DataType.DecimalType(
          TypeVariable(Name.typeName("precision")),
          TypeVariable(Name.typeName("scale"))
        )

case class CharLiteral(value: String, span: Span) extends Literal with LeafExpression:
  // Statically known type, assigned at construction (issue #71)
  this.tpe = DataType.CharType(None)
  override def stringValue: String = value

case class DoubleLiteral(value: Double, override val stringValue: String, span: Span)
    extends Literal
    with LeafExpression:
  // Statically known type, assigned at construction (issue #71)
  this.tpe = DataType.DoubleType
  // SQL engines read 25.0 as a DECIMAL, and 2.5e1 as a DOUBLE
  override def sqlExpr: String =
    if stringValue.exists(c => c == 'e' || c == 'E') then
      stringValue
        .replace("_", "")
        .stripSuffix("d")
        .stripSuffix("D")
        .stripSuffix("f")
        .stripSuffix("F")
    else
      // Scala.js writes 3.0 as 3, which would be an integer
      val number =
        value.toString match
          case s if s.forall(c => c.isDigit || c == '-') =>
            s"${s}.0"
          case s =>
            s
      // Hive's 3d and 3f
      if stringValue.lastOption.exists("dDfF".contains(_)) && !number.toLowerCase.contains("e") then
        s"${number}e0"
      else
        number

case class LongLiteral(value: Long, override val stringValue: String, span: Span)
    extends Literal
    with LeafExpression:
  // Statically known type, assigned at construction (issue #71)
  this.tpe = integerType
  override def sqlExpr: String = value.toString

  /** The type engines read a number of this size as: 5 is an int, 3000000000 a long */
  def integerType: DataType =
    if value.isValidInt then
      DataType.IntType
    else
      DataType.LongType

case class GenericLiteral(literalType: DataType, value: Literal, span: Span)
    extends Literal
    with LeafExpression:
  override def stringValue: String = value.stringValue
  override def sqlExpr             =
    literalType match
      case DataType.DurationType =>
        s"${DataType.DurationType.sqlExpr} ${value.sqlExpr}"
      case _ =>
        s"${literalType.typeName} ${value.sqlExpr}"

  override protected def structuralType: DataType = literalType

/** The bytes of SQL's `X'4142'`, as the hex digits `hex` */
case class BinaryLiteral(hex: String, span: Span) extends Literal with LeafExpression:
  override def stringValue: String   = s"X'${hex}'"
  override def unquotedValue: String = hex

  override protected def structuralType: DataType = DataType.BinaryType

case class IntervalLiteral(
    value: String,
    sign: Sign,
    startField: IntervalField,
    end: Option[IntervalField],
    span: Span
) extends Literal:
  override def children: Seq[Expression] = Nil
  override def stringValue: String       =
    val signPrefix = Option.when(sign != Sign.NoSign)(s"${sign.symbol} ").getOrElse("")
    s"${signPrefix}'${value}' ${startField}${end.map(e => s" to ${e}").getOrElse("")}"

  override def sqlExpr: String = s"interval ${stringValue}"

  override protected def structuralType: DataType = DataType.DurationType

/**
  * Duration unit for task-oriented flow syntax (e.g., 5m, 30s, 2h, 1d, 100ms)
  */
enum DurationUnit(val suffix: String, millis: Long):
  case Milliseconds extends DurationUnit("ms", 1L)
  case Seconds      extends DurationUnit("s", 1000L)
  case Minutes      extends DurationUnit("m", 60000L)
  case Hours        extends DurationUnit("h", 3600000L)
  case Days         extends DurationUnit("d", 86400000L)

  /** At most [[DurationUnit.MaxMillis]], so that a time plus the duration is never negative */
  def toMillis(value: Long): Long = value.min(DurationUnit.MaxMillis / millis) * millis

object DurationUnit:
  /** About 10,000 years */
  val MaxMillis: Long = 10000L * 366 * 86400000L

  def fromSuffix(s: String): Option[DurationUnit] =
    s match
      case "ms" =>
        Some(DurationUnit.Milliseconds)
      case "s" =>
        Some(DurationUnit.Seconds)
      case "m" =>
        Some(DurationUnit.Minutes)
      case "h" =>
        Some(DurationUnit.Hours)
      case "d" =>
        Some(DurationUnit.Days)
      case _ =>
        None

/**
  * Duration literal for task-oriented flow syntax (e.g., 5m, 30s, 2h, 1d, 100ms)
  */
case class DurationLiteral(value: Long, unit: DurationUnit, span: Span) extends Literal:
  override def children: Seq[Expression] = Nil
  override def stringValue: String       = s"${value}${unit.suffix}"
  override def sqlExpr: String           = stringValue
  def toMillis: Long                     = unit.toMillis(value)

object IntervalField:
  private val aliases: Map[String, IntervalField] = Map(
    "dow"          -> DayOfWeekFromSunday,
    "isodow"       -> DayOfWeek,
    "doy"          -> DayOfYear,
    "yow"          -> YearOfWeek,
    "day_of_month" -> Day
  )

  // `dow` is only a field of EXTRACT: in `interval '1 day' dow` it is an alias
  def unapply(name: String): Option[IntervalField] = IntervalField
    .values
    .find(f => f != DayOfWeekFromSunday && f.name.equalsIgnoreCase(name))

  /** The unit of an interval, singular or plural as in DuckDB (`DAY`, `days`) */
  def ofUnit(name: String): Option[IntervalField] = unapply(name).orElse(
    Option.when(name.length > 1 && name.toLowerCase.endsWith("s"))(name.init).flatMap(unapply)
  )

  /** A field of EXTRACT, which also accepts abbreviations such as DOY and DAY_OF_MONTH */
  def extractField(name: String): Option[IntervalField] = unapply(name).orElse(
    aliases.get(name.toLowerCase)
  )

enum IntervalField(val name: String):
  override def toString: String = name

  case Year    extends IntervalField("year")
  case Quarter extends IntervalField("quarter")
  case Month   extends IntervalField("month")
  case Week    extends IntervalField("week")
  case Day     extends IntervalField("day")

  /** 1 (Monday) to 7 (Sunday) */
  case DayOfWeek extends IntervalField("day_of_week")

  /** 0 (Sunday) to 6 (Saturday) */
  case DayOfWeekFromSunday extends IntervalField("dow")
  case DayOfYear           extends IntervalField("day_of_year")
  case YearOfWeek          extends IntervalField("year_of_week")
  case Hour                extends IntervalField("hour")
  case Minute              extends IntervalField("minute")
  case Second              extends IntervalField("second")
  case TimezoneHour        extends IntervalField("timezone_hour")
  case TimezoneMinute      extends IntervalField("timezone_minute")
  case Epoch               extends IntervalField("epoch")

private object ValueTypes:
  /** The type of values of an array or a map: their only type, or any. A uuid is a string */
  def merge(types: List[DataType]): DataType =
    types.distinct match
      case t :: Nil =>
        t
      case ts
          if ts.contains(DataType.StringType) &&
            ts.forall(t => t == DataType.StringType || t.typeName.name == "uuid") =>
        DataType.StringType
      case _ =>
        AnyType

// Value constructor
case class ArrayConstructor(values: List[Expression], span: Span) extends Expression:

  def elementType: DataType = ValueTypes.merge(values.map(_.dataType))

  override protected def structuralType: DataType = ArrayType(elementType)
  override def children: Seq[Expression]          = values

case class RowConstructor(values: List[Expression], span: Span) extends Expression:
  override protected def structuralType: DataType = EmbeddedRecordType(values.map(_.dataType))
  override def children: Seq[Expression]          = values
  override def toString: String                   = s"Row(${values.mkString(", ")})"

case class StructValue(fields: List[StructField], span: Span) extends Expression:
  override protected def structuralType: DataType = RecordType(
    fields.map { f =>
      val t = f.value.dataType
      NamedType(
        Name.termName(f.name),
        if t.isResolved then
          t
        else
          AnyType
      )
    }
  )

  override def children: Seq[Expression] = fields

case class StructField(name: String, value: Expression, span: Span) extends Expression:
  override def children: Seq[Expression] = Seq(value)

case class MapValue(entries: List[MapEntry], span: Span) extends Expression:
  private def mergedType(types: List[DataType]): DataType =
    // Map literal keys may parse as plain identifiers without a resolved type; `any` keeps the
    // map type itself resolved so that map functions can be looked up
    ValueTypes.merge(
      types.map(t =>
        if t.isResolved then
          t
        else
          AnyType
      )
    )

  override protected def structuralType: DataType =
    if entries.isEmpty then
      MapType(AnyType, AnyType)
    else
      MapType(mergedType(entries.map(_.key.dataType)), mergedType(entries.map(_.value.dataType)))

  override def children: Seq[Expression] = entries

case class MapEntry(key: Expression, value: Expression, span: Span) extends Expression:
  override def children: Seq[Expression] = Seq(key, value)

case class JsonObjectConstructor(
    jsonParams: List[JsonParam],
    jsonObjectModifiers: List[JsonObjectModifier] = Nil,
    span: Span
) extends Expression:
  override def children: Seq[Expression] = jsonParams

/**
  * The separator argument of LISTAGG with `ON OVERFLOW TRUNCATE [filler] WITH|WITHOUT COUNT`. `ON
  * OVERFLOW ERROR` is the default and leaves the separator as is
  */
case class ListAggOverflowTruncate(
    separator: Expression,
    filler: Option[Expression],
    withCount: Boolean,
    span: Span
) extends Expression:
  override def children: Seq[Expression]          = Seq(separator) ++ filler
  override protected def structuralType: DataType = separator.dataType

/** What a SQL/JSON function returns when the path matches nothing or fails */
enum JsonBehavior(val sqlExpr: String):
  case Null        extends JsonBehavior("null")
  case Error       extends JsonBehavior("error")
  case EmptyArray  extends JsonBehavior("empty array")
  case EmptyObject extends JsonBehavior("empty object")
  // DEFAULT <value>, whose value is held by the function
  case Default extends JsonBehavior("default")

/** The array wrapper of JSON_QUERY's result */
enum JsonWrapper(val sqlExpr: String):
  case Without         extends JsonWrapper("without array wrapper")
  case WithConditional extends JsonWrapper("with conditional array wrapper")
  case With            extends JsonWrapper("with array wrapper")

/**
  * JSON_VALUE or JSON_QUERY with SQL/JSON clauses that differ from their defaults. A call whose
  * clauses are all defaults is an ordinary function call
  *
  * @param isQuery
  *   JSON_QUERY if true, else JSON_VALUE
  * @param onEmptyDefault
  *   the value of `DEFAULT v ON EMPTY`
  * @param onErrorDefault
  *   the value of `DEFAULT v ON ERROR`
  */
case class JsonPathFunction(
    isQuery: Boolean,
    input: Expression,
    path: Expression,
    returning: Option[DataType],
    wrapper: JsonWrapper,
    omitQuotes: Boolean,
    onEmpty: JsonBehavior,
    onEmptyDefault: Option[Expression],
    onError: JsonBehavior,
    onErrorDefault: Option[Expression],
    span: Span
) extends Expression:
  def functionName: String =
    if isQuery then
      "json_query"
    else
      "json_value"

  override def children: Seq[Expression] = Seq(input, path) ++ onEmptyDefault ++ onErrorDefault

  override protected def structuralType: DataType = returning.getOrElse(DataType.StringType)

case class JsonParam(key: Expression, value: Expression, span: Span) extends Expression:
  override def children: Seq[Expression] = Seq(key, value)

enum JsonObjectModifier(val expr: String):
  case NULL_ON_NULL        extends JsonObjectModifier("NULL ON NULL")
  case ABSENT_ON_NULL      extends JsonObjectModifier("ABSENT ON NULL")
  case WITHOUT_UNIQUE_KEYS extends JsonObjectModifier("WITHOUT UNIQUE KEYS")
  case WITH_UNIQUE_KEYS    extends JsonObjectModifier("WITH UNIQUE KEYS")

abstract sealed class CurrentTimeBase(name: String, precision: Option[Int]) extends LeafExpression

case class CurrentTime(precision: Option[Int], span: Span)
    extends CurrentTimeBase("current_time", precision)

case class CurrentDate(precision: Option[Int], span: Span)
    extends CurrentTimeBase("current_date", precision)

case class CurrentTimestamp(precision: Option[Int], span: Span)
    extends CurrentTimeBase("current_timestamp", precision)

case class CurrentLocalTime(precision: Option[Int], span: Span)
    extends CurrentTimeBase("localtime", precision)

case class CurrentLocalTimeStamp(precision: Option[Int], span: Span)
    extends CurrentTimeBase("localtimestamp", precision)

// Parameter for prepared statements
sealed trait Parameter extends LeafExpression
// parameter: ?
case class NoNameParameter(span: Span) extends Parameter
// $1, $2, ..
case class IndexedParameter(index: Int, span: Span) extends Parameter
// $a, $b, ...
case class NamedParameter(name: String, span: Span) extends Parameter

case class SubQueryExpression(query: Relation, span: Span) extends Expression:
  override def children: Seq[Expression] = query.childExpressions

case class Cast(expr: Expression, castType: DataType, tryCast: Boolean = false, span: Span)
    extends UnaryExpression:
  override def child: Expression                  = expr
  override protected def structuralType: DataType = castType

case class SchemaProperty(key: NameExpr, value: Expression, span: Span) extends Expression:
  override def children: Seq[Expression] = Seq(key, value)

sealed trait TableElement extends Expression

/** Where a new column goes among those of its table */
enum ColumnPosition:
  case First
  case Last
  case After(column: NameExpr)

case class ColumnDef(
    columnName: NameExpr,
    columnType: DataType,
    span: Span,
    notNull: Boolean = false,
    comment: Option[String] = None,
    defaultValue: Option[Expression] = None,
    properties: List[(NameExpr, Expression)] = Nil,
    position: Option[ColumnPosition] = None,
    // Key constraints (#1997), declared as soft words in table-declaration field position
    primaryKey: Boolean = false,
    unique: Boolean = false
) extends TableElement
    with UnaryExpression:
  override def toString: String                   = s"${columnName.leafName}:${columnType.wvExpr}"
  override def child: Expression                  = columnName
  override protected def structuralType: DataType = columnType

//
//case class ColumnType(tpe: NameExpr, span: Span) extends LeafExpression
//
case class LikeTableDef(tableName: NameExpr, includeProperties: Boolean, span: Span)
    extends TableElement
    with UnaryExpression:
  override def child: Expression = tableName

// Aggregation
trait GroupingKey extends UnaryExpression:
  def name: NameExpr
  def index: Option[Int]
  override def child: Expression

case class UnresolvedGroupingKey(name: NameExpr, child: Expression, span: Span) extends GroupingKey:
  override protected def structuralType: DataType = child.dataType
  override def index: Option[Int]                 = None
  override def toString: String = s"GroupingKey(${index.map(i => s"${i}:").getOrElse("")}${child})"
  override lazy val resolved: Boolean = child.dataType.isResolved

case class GroupingSets(groupingSets: List[List[GroupingKey]], span: Span) extends GroupingKey:
  override def name: NameExpr     = NameExpr.EmptyName
  override def index: Option[Int] = None
  override def child: Expression  = groupingSets
    .headOption
    .flatMap(_.headOption)
    .getOrElse(NameExpr.EmptyName)

  override def toString: String =
    s"GROUPING SETS(${groupingSets.map(set => s"(${set.mkString(",")})").mkString(",")})"

  override lazy val resolved: Boolean    = groupingSets.forall(_.forall(_.resolved))
  override def children: Seq[Expression] = groupingSets.flatten

case class Cube(groupingKeys: List[GroupingKey], span: Span) extends GroupingKey:
  override def name: NameExpr            = NameExpr.EmptyName
  override def index: Option[Int]        = None
  override def child: Expression         = groupingKeys.headOption.getOrElse(NameExpr.EmptyName)
  override def toString: String          = s"CUBE(${groupingKeys.mkString(",")})"
  override lazy val resolved: Boolean    = groupingKeys.forall(_.resolved)
  override def children: Seq[Expression] = groupingKeys

case class Rollup(groupingKeys: List[GroupingKey], span: Span) extends GroupingKey:
  override def name: NameExpr            = NameExpr.EmptyName
  override def index: Option[Int]        = None
  override def child: Expression         = groupingKeys.headOption.getOrElse(NameExpr.EmptyName)
  override def toString: String          = s"ROLLUP(${groupingKeys.mkString(",")})"
  override lazy val resolved: Boolean    = groupingKeys.forall(_.resolved)
  override def children: Seq[Expression] = groupingKeys

case class Extract(interval: IntervalField, expr: Expression, span: Span) extends Expression:
  override def children: Seq[Expression] = Seq(expr)

case class InterpolatedString(
    prefix: NameExpr,
    parts: List[Expression],
    givenDataType: DataType,
    isTripleQuote: Boolean,
    span: Span,
    // Whether the standard library has the text, also once its function is inlined into a query
    isFromStdLib: Boolean = false
) extends Expression:
  override protected def structuralType: DataType = givenDataType
  override def children: Seq[Expression]          = parts
