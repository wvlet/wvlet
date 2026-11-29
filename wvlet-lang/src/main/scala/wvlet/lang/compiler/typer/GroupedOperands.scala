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
import wvlet.lang.model.expr.*

/**
  * Typing of the operands of an aggregation after `group by`.
  *
  * A column that is not a grouping key has an array type there, so that aggregations resolve as
  * array members (`n.sum`). A method before the aggregation (`n.sqrt.sum`) is a method of the row
  * value instead, so an operand with such a method is typed against the rows below the `group by`.
  * Any other operand keeps its type, as does everything outside of an aggregation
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
          case WindowApply(base @ FunctionApply(d: DotRef, _, _, _, _, _), _, _, _)
              if AggregationFunctions.operandsOf(d).isDefined =>
            typeWindowCall(e, base, d, typeExpr)
          case WindowApply(base, _, _, _) if AggregationFunctions.operandsOf(base).isDefined =>
            base.children.foreach(typeExpr(_, ctx))
            TyperRules.exprRules.applyOrElse(base, identity[Expression])
            typeRest(e, List(base), typeExpr)
            true
          case f @ FunctionApply(d: DotRef, _, Some(_), _, _, _)
              if AggregationFunctions.operandsOf(d).isDefined =>
            typeWindowCall(f, f, d, typeExpr)
          case _ =>
            AggregationFunctions.operandsOf(e) match
              case Some(operands) =>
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
      TyperRules.exprRules.applyOrElse(call, identity[Expression])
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
        TyperRules.exprRules.applyOrElse(d, identity[Expression])
      case c =>
        typeExpr(c, ctx)
    }

  private def typeOperand(
      operand: Expression,
      rowCtx: => Context,
      typeExpr: (Expression, Context) => Unit
  )(using ctx: Context): Unit =
    typeExpr(operand, ctx)
    val candidates = memberRefs(operand).filter(isRowMethodCandidate)
    if candidates.nonEmpty then
      typeExpr(operand, rowCtx)
      // Nothing to gain when no candidate is a method of the row value, e.g. a struct field or an
      // unknown method
      if !candidates.exists(findMethod(_).isDefined) then
        typeExpr(operand, ctx)

  /**
    * A member reference with the arguments of its call
    */
  private case class MemberRef(ref: DotRef, args: Option[List[FunctionArg]])

  private def memberRefs(e: Expression): List[MemberRef] =
    e match
      case f @ FunctionApply(d: DotRef, args, _, _, _, _) =>
        MemberRef(d, Some(args)) :: (d.qualifier :: args ++ f.filter).flatMap(memberRefs)
      case d: DotRef =>
        MemberRef(d, None) :: memberRefs(d.qualifier)
      case other =>
        other.children.toList.flatMap(memberRefs)

  /**
    * True for a member that is unresolved, or that resolved to a function of array values only
    * because the column is grouped (e.g. `s.length` of a string column)
    */
  private def isRowMethodCandidate(m: MemberRef)(using ctx: Context): Boolean =
    AggregationFunctions.operandsOf(m.ref).isEmpty && {
      findMethod(m) match
        case Some(method) =>
          method.owner.name.name == "array"
        case None =>
          !m.ref.tpe.isResolved
    }

  private def findMethod(m: MemberRef)(using ctx: Context): Option[MethodSymbolInfo] =
    try
      FunctionInliner.findFunctionDef(m.ref, m.args.getOrElse(Nil), bareMember = m.args.isEmpty)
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
