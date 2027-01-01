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
package wvlet.lang.compiler.typer

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.MethodSymbolInfo
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.analyzer.AggregationFunctions
import wvlet.lang.compiler.analyzer.FunctionInliner
import wvlet.lang.model.DataType.AggregationType
import wvlet.lang.model.DataType.ConcatType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.model.Type.NoType
import wvlet.lang.model.expr.*

/**
  * Typing of the operands of an aggregation after `group by`.
  *
  * A column that is not a grouping key has an array type there, so that aggregations resolve as
  * array members (`n.sum`). A method before the aggregation (`n.sqrt.sum`) is a method of the row
  * value instead, so an operand with such a method is typed against the rows below the `group by`,
  * as are the arguments of a SQL aggregate call (`max(s)`) and an operand without a type otherwise
  * (`n + 1`). Any other operand keeps its type, as does everything outside of an aggregation
  */
private[typer] object GroupedOperands:

  /**
    * Type the children of the aggregation `e` over grouped rows, and return true. Returns false,
    * typing nothing, if `e` is not an aggregation or the input is not grouped.
    *
    * @param typeExpr
    *   types an expression and its descendants in place
    */
  def typeAggregation(e: Expression, typeExpr: (Expression, Context) => Unit)(using
      ctx: Context
  ): Boolean =
    ctx.inputType match
      case grouped: AggregationType =>
        e match
          case t: TypedExpression =>
            // The inlined body of a function of row values, which is cast to the declared type
            typeExpr(t.child, rowContext(grouped))
            true
          case WindowApply(base @ FunctionApply(d: DotRef, _, _, _, _, _), _, _, _)
              if AggregationFunctions.operandsOf(d).isDefined =>
            typeWindowCall(e, base, d, typeExpr)
          case WindowApply(base, _, _, _) if AggregationFunctions.operandsOf(base).isDefined =>
            base.children.foreach(typeExpr(_, ctx))
            TyperRules.typeExpr(base)
            typeRest(e, List(base), typeExpr)
            true
          case f @ FunctionApply(d: DotRef, _, Some(_), _, _, _)
              if AggregationFunctions.operandsOf(d).isDefined =>
            typeWindowCall(f, f, d, typeExpr)
          case _ =>
            AggregationFunctions.operandsOf(e) match
              case Some(operands) =>
                e match
                  case FunctionApply(_: Identifier, _, None, _, _, _) =>
                    // The arguments of a SQL aggregate (max(s)) are values of a row, as in SQL,
                    // so that the aggregate has the type of the column's values
                    val rowCtx = rowContext(grouped)
                    operands.foreach(typeExpr(_, rowCtx))
                  case _ =>
                    operands.foreach(typeOperand(_, rowContext(grouped), typeExpr))
                typeRest(e, operands, typeExpr)
                true
              case None =>
                false
      case _ =>
        false

  /** The base of a window call is a member reference, but not an aggregation by itself */
  private def typeWindowCall(
      e: Expression,
      call: FunctionApply,
      base: DotRef,
      typeExpr: (Expression, Context) => Unit
  )(using ctx: Context): Boolean =
    typeExpr(base.qualifier, ctx)
    typeRest(call, List(base.qualifier), typeExpr)
    if !(e eq call) then
      TyperRules.typeExpr(call)
      typeRest(e, List(call), typeExpr)
    true

  /** Type the children of `e` other than the ones typed already */
  private def typeRest(
      e: Expression,
      typed: List[Expression],
      typeExpr: (Expression, Context) => Unit
  )(using ctx: Context): Unit = e
    .children
    .filterNot(c => typed.exists(_ eq c))
    .foreach {
      case d: DotRef if typed.exists(_ eq d.qualifier) =>
        d.children.filterNot(_ eq d.qualifier).foreach(typeExpr(_, ctx))
        TyperRules.typeExpr(d)
      case c =>
        typeExpr(c, ctx)
    }

  private def typeOperand(
      operand: Expression,
      rowCtx: => Context,
      typeExpr: (Expression, Context) => Unit
  )(using ctx: Context): Unit =
    typeExpr(operand, ctx)
    val candidates = calls(operand).filter(isRowMethodCandidate)
    if candidates.nonEmpty then
      resetTypes(operand)
      typeExpr(operand, rowCtx)
      // Nothing to gain when no candidate resolves for the row value, e.g. an unknown method
      if !operand.dataType.isResolved && !candidates.exists(findMethod(_).isDefined) then
        resetTypes(operand)
        typeExpr(operand, ctx)
    else if !operand.dataType.isResolved then
      // `n + 1` has no type for an array of n
      typeExpr(operand, rowCtx)

  end typeOperand

  /**
    * Clear the types that the typing rules don't overwrite, since they keep a type recorded before.
    * An inlined template (`sql"..."`) is not cleared: only the inlining knows its return type
    */
  private def resetTypes(operand: Expression): Unit = operand.traverseExpressions {
    case e @ (
          _: ArrayConstructor | _: RowConstructor | _: MapValue | _: ListExpr | _: FunctionArg |
          _: SortItem | _: ArrayAccess | _: DotRef | _: FunctionApply
        ) =>
      e.tpe = NoType
  }

  /**
    * A member reference (`n.abs`) or a function name (`f` of `f(n)`), with the arguments of its
    * call
    */
  private case class Call(base: Expression, args: Option[List[FunctionArg]])

  private def calls(e: Expression): List[Call] =
    e match
      case f: FunctionApply =>
        val operands = f.args ++ f.filter
        Call(f.base, Some(f.args)) :: (
          f.base match
            case d: DotRef =>
              (d.qualifier :: operands).flatMap(calls)
            case _ =>
              operands.flatMap(calls)
        )
      case d: DotRef =>
        Call(d, None) :: calls(d.qualifier)
      case other =>
        other.children.toList.flatMap(calls)

  /**
    * True for a member that is unresolved, or that resolved to a function of array values only
    * because the column is grouped (e.g. `s.length` of a string column). A function whose body
    * calls members is one, too: they are looked up when the body is inlined
    */
  private def isRowMethodCandidate(c: Call)(using ctx: Context): Boolean =
    val method = findMethod(c)
    c.base match
      case d: DotRef if AggregationFunctions.operandsOf(d).isDefined =>
        false
      case d: DotRef =>
        method match
          case Some(m) =>
            m.owner.name.name == "array" || callsMember(m)
          case None =>
            !d.tpe.isResolved
      case _ =>
        method.exists(callsMember)

  private def callsMember(m: MethodSymbolInfo): Boolean =
    var found = false
    m.body
      .foreach(
        _.traverseExpressions { case _: DotRef =>
          found = true
        }
      )
    found

  private def findMethod(c: Call)(using ctx: Context): Option[MethodSymbolInfo] =
    try
      FunctionInliner.findFunctionDef(c.base, c.args.getOrElse(Nil), bareMember = c.args.isEmpty)
    catch
      case _: WvletLangException =>
        None

  /**
    * The context of the rows below the `group by`. A row column shadows a grouping key with the
    * same alias, as in the arguments of SQL aggregates
    */
  private def rowContext(grouped: AggregationType)(using ctx: Context): Context =
    val keys = SchemaType(
      None,
      grouped.typeName,
      grouped.groupingKeyTypes.filterNot(_.name == Name.NoName)
    )
    ctx.withInputType(ConcatType(grouped.typeName, List(grouped.valueType, keys)))

end GroupedOperands
