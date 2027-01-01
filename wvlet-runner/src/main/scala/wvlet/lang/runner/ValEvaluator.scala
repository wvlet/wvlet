/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.ValSymbolInfo
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.pipeline.IncrementalSources
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*
import wvlet.uni.json.JSON
import wvlet.uni.log.LogSupport

import scala.util.Try
import scala.util.control.NonFatal

/**
  * Binds a val to one value for the whole run. A read of a val is replaced by its expression, so
  * the parts that could differ between two reads (`random()`, the current time, subqueries) are
  * computed here, once. The other parts stay as written, so that constants still fold
  */
object ValEvaluator extends LogSupport:

  /**
    * @param query
    *   Runs a query of one row on the active engine
    */
  def bind(v: ValDef)(query: Relation => QueryResult)(using ctx: Context): Unit = GenSQL.bindVal(
    v,
    expr =>
      val parts = Changing.partsOf(expr)
      if parts.isEmpty || !isRead(v) then
        (expr, Nil)
      else
        withValues(expr, evaluate(v, parts, query))
  )

  /**
    * Binds a val of a unit that was compiled again for another dialect, with the values that
    * [[bind]] computed for `bound`. The other parts are written in the new dialect
    */
  def rebind(v: ValDef, bound: ValSymbolInfo)(using ctx: Context): Unit = GenSQL.bindVal(
    v,
    expr =>
      if Changing.partsOf(expr).size == bound.evaluatedParts.size then
        withValues(expr, bound.evaluatedParts)
      else
        // The body of a function for this dialect has more or fewer of them
        (bound.expr, bound.evaluatedParts)
  )

  /**
    * A query of [[bind]], with the parts that it computes as written in `v`, the same val in a unit
    * that was compiled again for another dialect
    */
  def queryFor(v: ValDef, query: LogicalPlan)(using ctx: Context): Option[Relation] =
    query match
      case p @ Project(_: EmptyRelation, columns, span) if span == v.span =>
        var parts = List.empty[Expression]
        GenSQL.bindVal(
          v,
          expr =>
            parts = Changing.partsOf(expr)
            (expr, Nil)
        )(using ctx.newContext(ctx.owner))
        val recompiled = columns.collect {
          case c @ SingleColumn(PartColumn(i, n), e, _) if n == parts.size =>
            c.copy(expr = Changing.replaceParts(e)(_ => parts(i)))
        }
        Option.when(recompiled.size == columns.size)(p.copy(selectItems = recompiled))
      case _ =>
        None

  /** The name of a column with the index of its part, and the number of parts of the val */
  private object PartColumn:
    private val pattern                      = "__val_([0-9]+)_of_([0-9]+)".r
    def apply(index: Int, size: Int): String = s"__val_${index}_of_${size}"

    def unapply(name: NameExpr): Option[(Int, Int)] =
      name.leafName match
        case pattern(index, size) =>
          Some((index.toInt, size.toInt))
        case _ =>
          None

  private def withValues(
      expr: Expression,
      values: List[Option[Expression]]
  ): (Expression, List[Option[Expression]]) =
    val next = values.iterator
    (Changing.replaceParts(expr)(part => next.next().getOrElse(part)), values)

  /**
    * Whether another part of the file has the name of the val, so that an unused val costs nothing
    */
  private def isRead(v: ValDef)(using ctx: Context): Boolean =
    val plan  = ctx.compilationUnit.unresolvedPlan
    var found = plan.isEmpty
    plan.traverseExpressions {
      case n: NameExpr
          if n.nonEmpty && !v.span.contains(n.span.start) &&
            n.fullName.split('.').contains(v.name.name) =>
        found = true
    }
    found

  private def evaluate(v: ValDef, parts: List[Expression], query: Relation => QueryResult)(using
      ctx: Context
  ): List[Option[Expression]] =
    val columns =
      try
        valuesOf(v, parts.size, parts.zipWithIndex, query)
      catch
        case e: WvletLangException if e.statusCode == StatusCode.NOT_IMPLEMENTED =>
          // DuckDB's readers on Scala.js and Native decode only numbers, booleans, and strings
          debug(e)
          try
            valuesFromText(v, parts, query)
          catch
            case NonFatal(_) =>
              throw e
    // A SQL engine returns an array as text to show. As JSON, its elements can be told apart
    val arrays = columns
      .zip(parts.zipWithIndex)
      .collect {
        case ((_: String, a: DataType.ArrayType), (part, i)) if hasLiterals(a) =>
          val texts = Cast(part, asStrings(a), false, part.span)
          Cast(texts, DataType.JsonType, false, part.span) -> i
      }
    val arrayValues =
      if arrays.isEmpty then
        Iterator.empty
      else
        valuesOf(v, parts.size, arrays, query)
          .iterator
          .map((json, _) => Option(json).map(parseArray).orNull)
    columns
      .zip(parts)
      .map { case ((value, dataType), part) =>
        val exact =
          (value, dataType) match
            case (_: String, a: DataType.ArrayType) if hasLiterals(a) =>
              arrayValues.next()
            case _ =>
              value
        val literal = literalOf(exact, dataType, part)
        if literal.isEmpty then
          warn(
            s"val ${v.name.name} is evaluated on each use: can't keep a value of type ${dataType}"
          )
        literal
      }

  end evaluate

  /**
    * The values as text, with the types that the engine names. A value without a literal is null.
    * An array is an empty text, since it is read as JSON later
    */
  private def valuesFromText(v: ValDef, parts: List[Expression], query: Relation => QueryResult)(
      using ctx: Context
  ): List[(Any, DataType)] =
    val types = valuesOf(
      v,
      parts.size,
      parts
        .zipWithIndex
        .map { (p, i) =>
          FunctionApply(
            NameExpr.fromString("typeof", p.span),
            List(FunctionArg(None, p, false, Nil, p.span)),
            None,
            None,
            None,
            p.span
          ) -> i
        },
      query
    ).map((name, _) => Try(DataType.parse(name.toString)).getOrElse(DataType.AnyType))
    def isText(t: DataType): Boolean = hasLiterals(t) && !t.isInstanceOf[DataType.ArrayType]
    val textParts                    = parts
      .zipWithIndex
      .zip(types)
      .collect {
        case ((part, i), t) if isText(t) =>
          Cast(part, DataType.StringType, false, part.span) -> i
      }
    val texts =
      if textParts.isEmpty then
        Iterator.empty
      else
        valuesOf(v, parts.size, textParts, query).iterator.map(_._1)
    types.map {
      case t if isText(t) =>
        (texts.next(), t)
      case a: DataType.ArrayType if hasLiterals(a) =>
        ("", a)
      case t =>
        (null, t)
    }

  end valuesFromText

  /**
    * The values and types of expressions, computed by one query. Each one has the index of its part
    * among the `size` parts of the val
    */
  private def valuesOf(
      v: ValDef,
      size: Int,
      exprs: List[(Expression, Int)],
      query: Relation => QueryResult
  )(using ctx: Context): List[(Any, DataType)] =
    val columns = exprs.map { (e, i) =>
      SingleColumn(NameExpr.fromString(PartColumn(i, size), v.span), e, v.span)
    }
    query(Project(EmptyRelation(v.span), columns, v.span)) match
      case t: TableRows if t.valueRows.size == 1 =>
        t.valueRows.head.toList.zip(t.schema.fields.map(_.dataType))
      case other =>
        other.getError.foreach(e => throw e)
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"val ${v.name.name} must have one value", ctx.sourceLocationAt(v.span))

  /**
    * Whether a value of this type can be written as an expression. A cast of the text isn't the
    * value for the other types: Trino turns it into a JSON string, for example
    */
  private def hasLiterals(t: DataType): Boolean =
    t match
      case DataType.ArrayType(e) =>
        hasLiterals(e)
      case DataType.BooleanType | DataType.StringType | _: DataType.VarcharType |
          _: DataType.CharType | DataType.DateType | _: DataType.TimestampType =>
        true
      case _ =>
        t.isNumeric || t.typeName.name.equalsIgnoreCase("uuid")

  private def asStrings(t: DataType): DataType =
    t match
      case DataType.ArrayType(e) =>
        DataType.ArrayType(asStrings(e))
      case _ =>
        DataType.StringType

  private def parseArray(json: Any): Any =
    def toValue(j: JSON.JSONValue): Any =
      j match
        case JSON.JSONArray(xs) =>
          xs.map(toValue)
        case JSON.JSONString(s) =>
          s
        case _: JSON.JSONNull =>
          null
        case other =>
          other.toJSON
    toValue(JSON.parse(json.toString))

  /** The value as an expression of the same type, or None when it can't be written as one */
  private def literalOf(value: Any, dataType: DataType, part: Expression): Option[Expression] =
    val span = part.span
    (value, dataType) match
      case (null, DataType.NullType) =>
        Some(NullLiteral(span))
      case (null, t) if hasLiterals(t) =>
        Some(Cast(NullLiteral(span), t, false, span))
      case (xs: Seq[?], DataType.ArrayType(elementType)) =>
        val elements = xs.map(literalOf(_, elementType, part)).toList
        Option.when(hasLiterals(elementType) && elements.forall(_.isDefined)) {
          val array = ArrayConstructor(elements.flatten, span)
          if elements.isEmpty then
            Cast(array, dataType, false, span)
          else
            array
        }
      case (_, t) if t.isInstanceOf[DataType.ArrayType] || !hasLiterals(t) =>
        None
      case (d, DataType.DoubleType | DataType.FloatType | DataType.RealType)
          if d.toString.toDoubleOption.exists(x => x.isNaN || x.isInfinite) =>
        Some(Cast(StringLiteral.fromString(d.toString, span), dataType, false, span))
      case _ =>
        LoopValue.toLiteral(value, dataType, span) match
          case l: (GenericLiteral | BooleanLiteral) =>
            Some(l)
          case l: LongLiteral if dataType == DataType.LongType =>
            Some(l)
          case l: StringLiteral if dataType == DataType.StringType =>
            Some(l)
          case l =>
            Some(Cast(l, dataType, false, span))
    end match

  end literalOf

  /** Finds the parts of an expression whose value differs between two evaluations */
  private object Changing:

    def partsOf(e: Expression): List[Expression] =
      val parts = List.newBuilder[Expression]
      replaceParts(e) { part =>
        parts += part
        part
      }
      parts.result()

    def replaceParts(e: Expression)(f: Expression => Expression): Expression =
      e match
        case _ if isPart(e) =>
          f(e)
        case _ =>
          e.mapChildExpressions(replaceParts(_)(f))

    private def isPart(e: Expression): Boolean =
      e match
        case _: FunctionArg =>
          false
        case _ =>
          // A lambda draws again for every element, so only the call that takes it has one value
          isChanging(e) || e.children.exists(drawsPerElement)

    private def drawsPerElement(argument: Expression): Boolean =
      argument match
        case l: LambdaExpr =>
          contains(l.body)
        case a: FunctionArg =>
          drawsPerElement(a.value)
        case _ =>
          false

    private def contains(e: Expression): Boolean = isChanging(e) || e.children.exists(contains)

    private def isChanging(e: Expression): Boolean =
      e match
        // Its tables may change before the next read
        case _: SubQueryExpression | _: InRelation | _: NotInRelation | _: TupleInRelation |
            _: TupleNotInRelation | _: Exists =>
          true
        case _: UserFunctionCall =>
          true
        case _ =>
          IncrementalSources.volatileCall(e).isDefined

  end Changing

end ValEvaluator
