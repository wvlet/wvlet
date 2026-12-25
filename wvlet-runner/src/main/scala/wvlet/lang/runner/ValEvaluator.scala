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
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.ValSymbolInfo
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.pipeline.IncrementalSources
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*
import wvlet.uni.json.JSON
import wvlet.uni.log.LogSupport

/**
  * Binds a val to one value for the whole run. A read of a val is replaced by its expression, so
  * the parts that could differ between two reads (`random()`, the current time, subqueries) are
  * computed here, by one query. The other parts stay as written, so that constants still fold
  */
object ValEvaluator extends LogSupport:

  /**
    * @param isVolatileFunction
    *   Whether a user-defined function of this name may return another value on each call
    * @param query
    *   Runs a query of one row on the active engine
    */
  def bind(v: ValDef, isVolatileFunction: String => Boolean = _ => false)(
      query: Relation => QueryResult
  )(using ctx: Context): Unit =
    GenSQL.bindVal(v)
    v.symbol.symbolInfo match
      case info: ValSymbolInfo =>
        val changing = Changing(isVolatileFunction)
        val parts    = changing.partsOf(info.expr)
        if parts.nonEmpty then
          val values = evaluate(v, parts, query).iterator
          val expr   = changing.replaceParts(info.expr)(_ => values.next())
          v.symbol.symbolInfo = info.copy(expr = expr, isEvaluated = true)
      case _ =>

  private def evaluate(v: ValDef, parts: List[Expression], query: Relation => QueryResult)(using
      ctx: Context
  ): List[Expression] =
    val columns = valuesOf(v, parts, query)
    // A SQL engine returns an array as text to show. As JSON, its elements can be told apart
    val arrays = columns
      .zip(parts)
      .collect {
        case ((_: String, a: DataType.ArrayType), part) if hasLiterals(a) =>
          val texts = Cast(part, asStrings(a), false, part.span)
          part -> Cast(texts, DataType.JsonType, false, part.span)
      }
    val arrayValues =
      if arrays.isEmpty then
        Iterator.empty
      else
        valuesOf(v, arrays.map(_._2), query).iterator.map((json, _) => parseArray(json))
    columns
      .zip(parts)
      .map { case ((value, dataType), part) =>
        val exact =
          (value, dataType) match
            case (_: String, a: DataType.ArrayType) if hasLiterals(a) =>
              arrayValues.next()
            case _ =>
              value
        literalOf(exact, dataType, part).getOrElse {
          warn(
            s"val ${v.name.name} is evaluated on each use: can't keep a value of type ${dataType}"
          )
          part
        }
      }

  end evaluate

  /** The values and types of the expressions, computed by one query */
  private def valuesOf(v: ValDef, exprs: List[Expression], query: Relation => QueryResult)(using
      ctx: Context
  ): List[(Any, DataType)] =
    val columns = exprs
      .zipWithIndex
      .map { (e, i) =>
        SingleColumn(NameExpr.fromString(s"__val_${i}", v.span), e, v.span)
      }
    query(Project(EmptyRelation(v.span), columns, v.span)) match
      case t: TableRows if t.valueRows.size == 1 =>
        t.valueRows.head.toList.zip(t.schema.fields.map(_.dataType))
      case other =>
        other.getError.foreach(e => throw e)
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"val ${v.name.name} must have one value", ctx.sourceLocationAt(v.span))

  private val nestedTypeNames = Set("array", "list", "map", "row", "struct", "union")

  /** Whether a value of this type can be written as an expression */
  private def hasLiterals(t: DataType): Boolean =
    t match
      case DataType.ArrayType(e) =>
        hasLiterals(e)
      case _: DataType.MapType | _: DataType.SchemaType | _: DataType.RecordType | DataType
            .AnyType =>
        false
      case _ =>
        t.isResolved && !nestedTypeNames(t.typeName.name.toLowerCase)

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
        case JSON.JSONNull =>
          null
        case other =>
          other.toJSON
    toValue(JSON.parse(json.toString))

  /** The value as an expression of the same type, or None when it can't be written as one */
  private def literalOf(value: Any, dataType: DataType, part: Expression): Option[Expression] =
    val span = part.span
    (value, dataType) match
      case (null, _) =>
        val n = NullLiteral(span)
        Some(
          if dataType.isResolved && dataType != DataType.NullType then
            Cast(n, dataType, false, span)
          else
            n
        )
      case (xs: Seq[?], DataType.ArrayType(elementType)) =>
        val elements = xs.map(literalOf(_, elementType, part)).toList
        Option.when(elements.nonEmpty && elements.forall(_.isDefined))(
          ArrayConstructor(elements.flatten, span)
        )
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
  private class Changing(isVolatileFunction: String => Boolean):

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
        case f: FunctionApply =>
          IncrementalSources.volatileCall(f).isDefined || {
            f.base match
              case n: NameExpr if isVolatileFunction(n.leafName) =>
                true
              case _ =>
                false
          }
        case _ =>
          IncrementalSources.volatileCall(e).isDefined

  end Changing

end ValEvaluator
