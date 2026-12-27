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
import wvlet.lang.engine.plan.JoinEnumerator
import wvlet.lang.engine.plan.Optimization

/**
  * Join orders that keep an eager aggregation (`eager_join_order`). The join search costs the rows
  * of the joins alone, so it can't tell a tree whose aggregation [[EagerAggregation]] computes
  * below the lookups of its group keys from one that looks the keys up first, and sums the joined
  * rows.
  *
  * TPC-H q10 is an exact tie: an order has four lines and a quarter of them were returned, so
  * lineitem ⋈ orders is estimated at the rows of orders, and joining customer before or after
  * lineitem costs the same but for the rounding of the last digit, which changed with the dates
  * compared. Only with customer last are the lines summed per `o_custkey` before customer is
  * joined, and only then are its strings read for the top 20 rows alone ([[LateColumns]]).
  *
  * The binder orders the joins of an aggregation's input before it builds the aggregation, so the
  * order is revisited there, from the input's bound plan ([[Optimizer.eagerJoinOrder]]).
  *
  * When the cheapest tree doesn't keep the aggregation, the cheapest one that first joins the
  * inputs the calls read and those the group keys don't (lineitem and orders) is taken instead if
  * it lets the aggregation be replaced by a pre-aggregation, at a cost within [[MaxCostRatio]].
  */
object EagerJoinOrder:
  import RuntimePlan.*

  /**
    * The cost of the tree that keeps the eager aggregation over that of the cheapest tree, at most.
    * Estimates are no closer than this, and the cost leaves out what the aggregation saves
    */
  val MaxCostRatio: Double = 1.1

  def enabled(ctx: OptimizerContext): Boolean =
    ctx.newColumnId.isDefined &&
      Seq(
        Optimization.EagerJoinOrder,
        Optimization.ReorderJoins,
        Optimization.ExactJoinOrder,
        Optimization.EagerAggregation,
        Optimization.EagerAggregationInJoinTrees
      ).forall(ctx.options.isEnabled)

  /**
    * `a` over the join tree that keeps its eager aggregation, if its child, the tree chosen for the
    * joins of `bound`, doesn't keep it and such a tree costs little more. `bound` is a's child with
    * its inner joins not ordered, optimized up to that by `prepare`
    */
  def better(
      a: Aggregate,
      bound: RuntimePlan,
      prepare: RuntimePlan => RuntimePlan,
      ctx: OptimizerContext
  ): Option[Aggregate] =
    val candidate =
      enabled(ctx) && a.keys.nonEmpty && a.calls.nonEmpty &&
        joinsUnder(bound).exists((j, above) => mayReplace(a, j, above(j))) &&
        !EagerAggregation.applies(a, ctx.options)
    if !candidate then
      None
    else
      for
        (unordered, above) <- joinsUnder(prepare(bound))
        // The joins inside the inputs, as the first search found them
        joins: InnerJoins = unordered.copy(inputs = unordered.inputs.map(ReorderJoins.run(_, ctx)))
        // A LEFT join input may move above the tree (`commute_left_joins`)
        if !joins.inputs.exists(isLeftJoin)
        together     <- inputsBelow(a, joins, above(joins))
        (cost, tree) <- ReorderJoins.exactTrees(joins, together, ctx)
        if tree.cost <= cost * MaxCostRatio
        next <- keeping(a, above(tree.tree), ctx)
      yield next

  end better

  /**
    * What [[EagerAggregation]] needs to replace `a`, checked on the bound joins before the passes
    * and the searches run over them (TPC-DS q25's planning took 1.7x as long without it): inputs to
    * join first, and group keys that hold a declared unique key of an input, or a column of the
    * inputs joined first. The group keys determine the pre-aggregation's only then
    */
  private def mayReplace(a: Aggregate, joins: InnerJoins, child: RuntimePlan): Boolean =
    inputsBelow(a, joins, child).exists { together =>
      val keys = sources(a.keys.flatMap(_.refs).toSet, child)
      joins
        .inputs
        .indices
        .exists { i =>
          val input = joins.inputs(i)
          val held  = input.output.map(_.id).filter(keys.contains)
          held.nonEmpty && ((together & (1 << i)) != 0 || DependentGroupKeys.uniqueOn(input, held))
        }
    }

  /** `a` over the tree `child`, if that has its child's columns and keeps its eager aggregation */
  private def keeping(a: Aggregate, child: RuntimePlan, ctx: OptimizerContext): Option[Aggregate] =
    val next: Aggregate = a.copy(child = child)
    Option.when(
      child.output.map(_.id).toSet == a.child.output.map(_.id).toSet &&
        EagerAggregation.replaces(next, ctx.options)
    )(next)

  private def isLeftJoin(p: RuntimePlan): Boolean =
    p match
      case j: Join =>
        j.kind == JoinKind.Left
      case Filter(j: Join, _, _) =>
        j.kind == JoinKind.Left
      case _ =>
        false

  /** The inner joins under filters and projections from p down, and those over a tree of them */
  private def joinsUnder(p: RuntimePlan): Option[(InnerJoins, RuntimePlan => RuntimePlan)] =
    p match
      case j: InnerJoins =>
        Some((j, identity))
      case Filter(child, cond, counts) =>
        joinsUnder(child).map((j, above) => (j, t => Filter(above(t), cond, counts)))
      case Project(child, exprs, columns) =>
        joinsUnder(child).map((j, above) => (j, t => Project(above(t), exprs, columns)))
      case _ =>
        None

  /**
    * The inputs of `joins` to join before the others, as a bitset: those the calls read, and those
    * the group keys don't. None unless there are at least two of them, and others
    */
  private def inputsBelow(a: Aggregate, joins: InnerJoins, child: RuntimePlan): Option[Int] =
    val n = joins.inputs.size
    if n < 3 || n > JoinEnumerator.MaxInputs then
      None
    else
      val keys  = sources(a.keys.flatMap(_.refs).toSet, child)
      val calls = sources(a.calls.flatMap(_.exprs.flatMap(_.refs)).toSet, child)
      val below = joins
        .inputs
        .indices
        .filter { i =>
          val ids = joins.inputs(i).output.map(_.id).toSet
          ids.exists(calls.contains) || !ids.exists(keys.contains)
        }
      Option.when(below.size >= 2 && below.size < n)(below.foldLeft(0)((m, i) => m | (1 << i)))

  /** The columns of the joins that the columns `ids` of p, over them, are computed from */
  private def sources(ids: Set[ColumnId], p: RuntimePlan): Set[ColumnId] =
    p match
      case Filter(child, _, _) =>
        sources(ids, child)
      case Project(child, exprs, columns) =>
        sources(
          columns
            .indices
            .filter(i => ids.contains(columns(i).id))
            .flatMap(i => exprs(i).refs)
            .toSet,
          child
        )
      case _ =>
        ids

end EagerJoinOrder
