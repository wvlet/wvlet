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
package wvlet.lang.engine.runtime

import wvlet.lang.engine.exec.JoinKind
import wvlet.lang.engine.expr.ColRef
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.vector.PType

/**
  * Moves a semi or anti join below the window on its left input when it joins only by columns that
  * every window call partitions by (`window_semi_joins`): the rows of one partition all match or
  * none does, so the join removes whole partitions, and the window reads fewer rows. Equivalences
  * 11 and 12 of Lindner et al., "Window Function Optimization" (PVLDB 19(11)). It moves through the
  * filters (a rank bound) and plain copies in between, so a rank bound stays right above its
  * window. Joins with a residual stay, as do floating-point keys, where `-0.0` and `0.0` are one
  * partition.
  *
  * It runs after [[ReorderJoins]] and chooses the join's build side again for its new left input.
  */
object WindowSemiJoins extends Pass:
  import RuntimePlan.*

  override def name: String = Optimization.WindowSemiJoins.name

  override def run(p: RuntimePlan, ctx: OptimizerContext): RuntimePlan =
    if ctx.options.isEnabled(Optimization.WindowSemiJoins) then
      walk(p, ctx)
    else
      p

  private def walk(p: RuntimePlan, ctx: OptimizerContext): RuntimePlan =
    // Inputs first: once the inner join of a stack has moved, the outer one is over the window
    val children = p.children
    val next     = children.map(walk(_, ctx))
    val node     =
      if next.corresponds(children)(_ eq _) then
        p
      else
        p.withChildren(next)
    node match
      case j @ Join(left, _, JoinKind.Semi | JoinKind.Anti, lk, _, None, _) =>
        val keys = lk.collect {
          case BExpr(r: ColRef) if r.ptype != PType.Float64 =>
            r
        }
        val moved =
          if keys.size == lk.size && keys.nonEmpty then
            below(left, j, keys, crossed = false, ctx)
          else
            None
        moved.foreach(_ => ctx.fired(name))
        moved.getOrElse(node)
      case _ =>
        node

  /**
    * p with the join j, on the columns `keys` of p, moved below its windows, when there is one it
    * can move below
    */
  private def below(
      p: RuntimePlan,
      j: Join,
      keys: Seq[ColRef],
      crossed: Boolean,
      ctx: OptimizerContext
  ): Option[RuntimePlan] =
    val deeper: Option[RuntimePlan] =
      p match
        case Filter(child, cond, _) if PushDownFilters.isDeterministic(cond.expr) =>
          below(child, j, keys, crossed, ctx).map(c => p.withChildren(Seq(c)))
        case Project(child, exprs, columns) if exprs.forall(deterministic) =>
          val copies = keys.map(k =>
            columns.indexWhere(_.id.value == k.index) match
              case i if i >= 0 =>
                exprs(i).expr
              case _ =>
                null
          )
          val refs = copies.collect { case r: ColRef =>
            r
          }
          if refs.size == keys.size then
            below(child, j, refs, crossed, ctx).map(c => p.withChildren(Seq(c)))
          else
            None
        case Window(child, calls, _)
            if calls.forall(c =>
              c.exprs.forall(deterministic) &&
                keys.forall(k => c.partitionColumns.contains(ColumnId(k.index)))
            ) =>
          below(child, j, keys, crossed = true, ctx).map(c => p.withChildren(Seq(c)))
        case _ =>
          None
    deeper.orElse(
      Option.when(crossed)(
        Join(
          p,
          j.right,
          j.kind,
          keys.map(BExpr(_)).toIndexedSeq,
          j.rightKeys,
          None,
          buildLeft = Stats.swapsSemiBuild(p, j.right, ctx.options)
        )
      )
    )

  end below

  private def deterministic(e: BExpr): Boolean = PushDownFilters.isDeterministic(e.expr)

end WindowSemiJoins
