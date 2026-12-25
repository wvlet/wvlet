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
package wvlet.lang.compiler.fusion

import wvlet.lang.api.Span.NoSpan
import wvlet.lang.compiler.fusion.ColumnRefs.ident
import wvlet.lang.model.expr.*

/**
  * Masked aggregates: an aggregate `f(x)` over the rows of `where W` is computed over the rows of a
  * wider filter as `f(if W then x else null)`, `count(*)` as `count_if(W)`, and `count_if(c)` as
  * `count_if(c and W)`. Only aggregates that skip NULLs keep their value under a mask (sum, avg,
  * min, max, count, and count_if, and their distinct forms); the Lean model is
  * `formal/WvletFormal/Fusion/`
  */
object AggregateMask:

  /** An expression whose value a mask would change */
  class Unmaskable(msg: String) extends Exception(msg, null, false, false)

  private val names = Set("sum", "avg", "min", "max", "count", "count_if")

  /** A call of a maskable aggregate: its lowercase name, arguments, and DISTINCT */
  case class Call(name: String, args: List[Expression], distinct: Boolean)

  /**
    * The maskable aggregate that `e` calls, as `sum(x)`, `count(distinct x)`, or `x.sum`. Not a
    * windowed call, one with a FILTER clause, named or ordered arguments, or `count_if(distinct c)`
    */
  def callOf(e: Expression): Option[Call] =
    e match
      case f: FunctionApply if f.window.isEmpty && f.filter.isEmpty =>
        f.base match
          case i: Identifier if names.contains(i.unquotedValue.toLowerCase) =>
            val name = i.unquotedValue.toLowerCase
            f.args match
              case args if args.forall(_.isPlainArg) =>
                Some(Call(name, args.map(_.value), false))
              case List(a)
                  if a.isDistinct && a.name.isEmpty && a.orderBy.isEmpty && name != "count_if" =>
                Some(Call(name, List(a.value), true))
              case _ =>
                None
          case DotRef(q, name, _, _)
              if f.args.isEmpty && names.contains(name.leafName.toLowerCase) =>
            Some(Call(name.leafName.toLowerCase, List(q), false))
          case _ =>
            None
      case DotRef(q, name, _, _) if names.contains(name.leafName.toLowerCase) =>
        Some(Call(name.leafName.toLowerCase, List(q), false))
      case _ =>
        None

  /** `count_if(cond)` */
  def countIf(cond: Expression): Expression = call("count_if", cond, false)

  /** The call `c` reading only the rows where `w` is TRUE */
  def maskCall(c: Call, w: Expression): Expression =
    (c.name, c.args) match
      case ("count", Nil) | ("count", List(_: Wildcard)) | ("count", List(_: ContextInputRef))
          if !c.distinct =>
        countIf(w)
      case ("count_if", List(cond)) =>
        countIf(And(paren(cond), paren(w), NoSpan))
      case (fn, List(x)) =>
        call(fn, IfExpr(w, x, NullLiteral(NoSpan), NoSpan), c.distinct)
      case (fn, args) =>
        throw Unmaskable(s"${fn} with ${args.size} arguments")

  /**
    * `e` with each maskable aggregate call masked by `w`. Sub-expressions for which `keep` holds
    * (grouping keys) stay as they are. Throws [[Unmaskable]] when masking could change the value:
    * for a column outside an aggregate (`isColumn`), an unknown function, which may be an aggregate
    * that keeps NULLs, or a lambda
    */
  def mask(e: Expression, w: Expression)(
      keep: Expression => Boolean,
      isColumn: Expression => Boolean
  ): Expression = rewrite(e, keep, isColumn)(maskCall(_, w))

  /**
    * `e` with each aggregate call reading only the rows where `w` is TRUE through a FILTER clause,
    * `f(args) filter (where w)`, which an engine evaluates without visiting the other rows. Unlike
    * [[mask]], it keeps the value of any aggregate, NULL-skipping or not, of any arguments
    * (`filterClause_rows` in the Lean model): a call `f(…)` whose name `isAggregate` accepts takes
    * the FILTER, ANDed with its own. It refuses what [[mask]] refuses otherwise
    */
  def filter(e: Expression, w: Expression, isAggregate: String => Boolean)(
      keep: Expression => Boolean,
      isColumn: Expression => Boolean
  ): Expression = rewrite(e, keep, isColumn, filterable(isAggregate, w))(filterCall(_, w))

  /** The call `c` with a FILTER clause of `w` */
  def filterCall(c: Call, w: Expression): Expression = FunctionApply(
    ident(c.name),
    c.args.map(a => FunctionArg(None, a, isDistinct = c.distinct, span = NoSpan)),
    None,
    filter = Some(w),
    span = NoSpan
  )

  /** A plain call `f(…)` of an aggregate `isAggregate` accepts, with `w` ANDed into its FILTER */
  private def filterable(
      isAggregate: String => Boolean,
      w: Expression
  ): PartialFunction[Expression, Expression] = {
    case f: FunctionApply
        if f.window.isEmpty && (
          f.base match
            case i: Identifier =>
              isAggregate(i.unquotedValue.toLowerCase)
            case _ =>
              false
        ) =>
      f.copy(filter = Some(f.filter.fold(w)(c => And(paren(c), paren(w), NoSpan))))
  }

  private def rewrite(
      e: Expression,
      keep: Expression => Boolean,
      isColumn: Expression => Boolean,
      direct: PartialFunction[Expression, Expression] = PartialFunction.empty
  )(masked: Call => Expression): Expression =
    def go(x: Expression): Expression =
      if keep(x) then
        x
      else if direct.isDefinedAt(x) then
        direct(x)
      else
        callOf(x) match
          case Some(c) =>
            masked(c)
          case None =>
            x match
              case _ if isColumn(x) =>
                throw Unmaskable("a column outside an aggregate")
              case _: FunctionApply | _: WindowApply =>
                throw Unmaskable("an unknown function")
              case _: LambdaExpr =>
                throw Unmaskable("a lambda")
              case _ =>
                x.mapChildExpressions(go)
    go(e)

  private def call(name: String, arg: Expression, distinct: Boolean): Expression = FunctionApply(
    ident(name),
    List(FunctionArg(None, arg, isDistinct = distinct, span = NoSpan)),
    None,
    span = NoSpan
  )

  private def paren(e: Expression): Expression =
    e match
      case _: And | _: Or =>
        ParenthesizedExpression(e, NoSpan)
      case _ =>
        e

end AggregateMask
