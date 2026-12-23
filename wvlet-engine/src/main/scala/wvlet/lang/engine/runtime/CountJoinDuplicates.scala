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
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.PType

/**
  * Counted join builds ([[Optimization.CountJoinDuplicates]]). In an aggregation over a tree of
  * inner hash joins, filters and projections, a build input B that only its own join reads repeats
  * each probe row once per match. B is grouped by the columns that join reads, with the rows of
  * each group as a weight, so each probe row meets one row per group instead of every duplicate:
  *
  *   - `count(*)` becomes `sum(w)`, and `count(x)` the sum of w over the rows where x isn't NULL
  *   - `sum(x)` of a decimal becomes `sum(x * w)`
  *   - `min`, `max` and DISTINCT calls don't depend on duplicates, and stay
  *
  * The weights of several such builds multiply. TPC-DS q23 joins its sales with every date on which
  * an item sold often, and reads only the item: at SF1000, the join walked hundreds of matches per
  * sale.
  *
  * It fires when B's groups are estimated at most 1/[[EagerAggregation.MinReduction]] of its rows.
  * Sums of integers and doubles aren't rewritten: a product may overflow where the sum doesn't, and
  * it rounds differently from repeated additions.
  */
object CountJoinDuplicates extends Pass:
  import RuntimePlan.*

  /**
    * The digits of a summed decimal, at most, so that its product with a weight of up to 12 digits
    * (a trillion duplicates) fits in 38: an overflowing product fails where the sum may not
    */
  private val MaxSumDigits = 38 - 12

  override def name: String = Optimization.CountJoinDuplicates.name

  override def run(p: RuntimePlan, ctx: OptimizerContext): RuntimePlan =
    ctx.newColumnId match
      case Some(newId) if ctx.options.isEnabled(Optimization.CountJoinDuplicates) =>
        walk(p, ctx, newId)
      case _ =>
        p

  private def walk(p: RuntimePlan, ctx: OptimizerContext, newId: () => ColumnId): RuntimePlan =
    val children = p.children
    val next     = children.map(walk(_, ctx, newId))
    val node     =
      if next.corresponds(children)(_ eq _) then
        p
      else
        p.withChildren(next)
    node match
      case a: Aggregate =>
        rewrite(a, ctx.options, newId) match
          case Some(r) =>
            ctx.fired(name)
            r
          case None =>
            a
      case _ =>
        node

  /** How a call is computed over rows that stand for several joined rows each */
  private enum Weighted:
    case Unchanged,
      Count,
      Sum

  private def weighted(c: AggregateCall): Option[Weighted] =
    val fn = c.name.toLowerCase
    if c.order.nonEmpty then
      None
    else if c.distinct || fn == "min" || fn == "max" then
      Some(Weighted.Unchanged)
    else if c.ptype == PType.Int64 && c.args.size <= 1 && (fn == "count" || fn == "count_star") then
      Some(Weighted.Count)
    else
      (c.args.map(_.ptype), c.ptype) match
        case (Seq(PType.Decimal(p, s)), PType.Decimal(_, to))
            if fn == "sum" && s == to && p <= MaxSumDigits =>
          Some(Weighted.Sum)
        case _ =>
          None

  private def rewrite(
      a: Aggregate,
      options: OptimizerOptions,
      newId: () => ColumnId
  ): Option[RuntimePlan] =
    val kinds = a.calls.map(weighted)
    val read  = a.keys ++ a.calls.flatMap(_.exprs)
    if kinds.exists(_.isEmpty) || kinds.forall(_.contains(Weighted.Unchanged)) ||
      !read.forall(EagerAggregation.deterministic)
    then
      None
    else
      val (child, weights) = count(a.child, read.flatMap(_.refs).toSet, options, newId)
      Option.when(weights.nonEmpty) {
        val w: VExpr = weights.map(BExpr.ref(_).expr).reduce(Arith(ArithOp.Mul, _, _, PType.Int64))
        val calls    = a
          .calls
          .zip(kinds.flatten)
          .map {
            case (c, Weighted.Unchanged) =>
              c
            case (c, Weighted.Count) =>
              val conds = c.filter.map(_.expr) ++ c.args.map(x => IsNullExpr(x.expr, negate = true))
              c.copy(
                name = "sum",
                args = Seq(BExpr(w)),
                filter = conds.reduceOption(AndExpr(_, _)).map(BExpr(_))
              )
            case (c, Weighted.Sum) =>
              c.copy(args = c.args.map(x => BExpr(Arith(ArithOp.Mul, x.expr, w, c.ptype))))
          }
        // A sum over no rows is NULL, and a count is 0
        val counts = kinds
          .flatten
          .zip(calls)
          .map((k, c) => k == Weighted.Count && (a.keys.isEmpty || c.filter.nonEmpty))
        if counts.contains(true) then
          val columns = a.columns.map(_.copy(id = newId()))
          val values  = columns
            .drop(a.keys.size)
            .zip(counts)
            .map { (c, isCount) =>
              if isCount then
                BExpr(Coalesce(Seq(BExpr.ref(c).expr, Const(0L, c.ptype)), c.ptype))
              else
                BExpr.ref(c)
            }
          Project(
            Aggregate(child, a.keys, calls, columns),
            columns.take(a.keys.size).map(BExpr.ref) ++ values,
            a.columns
          )
        else
          Aggregate(child, a.keys, calls, a.columns)
      }
    end if

  end rewrite

  /**
    * `p` with its counted builds, and their weight columns, which the new plan outputs. It outputs
    * at least the columns `needed`, the ones read above p
    */
  private def count(
      p: RuntimePlan,
      needed: Set[ColumnId],
      options: OptimizerOptions,
      newId: () => ColumnId
  ): (RuntimePlan, Seq[Column]) =
    p match
      case j @ Join(left, right, JoinKind.Inner, lk, rk, residual, buildLeft)
          if lk.nonEmpty && (lk ++ rk ++ residual).forall(EagerAggregation.deterministic) =>
        val conds          = lk ++ rk ++ residual
        val below          = needed ++ conds.flatMap(_.refs)
        val (probe, build) =
          if buildLeft then
            (right, left)
          else
            (left, right)
        val counted =
          if build.output.exists(c => needed.contains(c.id)) then
            None
          else
            group(build, conds, options, newId)
        val (newProbe, probeWeights)    = count(probe, below, options, newId)
        val (newBuild, m, buildWeights) = counted.getOrElse {
          val (b, ws) = count(build, below, options, newId)
          (b, Map.empty[ColumnId, Column], ws)
        }
        val weights = probeWeights ++ buildWeights
        if weights.isEmpty then
          (p, Nil)
        else
          val (l, r) =
            if buildLeft then
              (newBuild, newProbe)
            else
              (newProbe, newBuild)
          (
            j.copy(
              left = l,
              right = r,
              leftKeys = lk.map(EagerAggregation.remap(_, m)),
              rightKeys = rk.map(EagerAggregation.remap(_, m)),
              residual = residual.map(EagerAggregation.remap(_, m))
            ),
            weights
          )
      case f @ Filter(child, cond, _) if EagerAggregation.deterministic(cond) =>
        val (c, weights) = count(child, needed ++ cond.refs, options, newId)
        if weights.isEmpty then
          (p, Nil)
        else
          (f.copy(child = c), weights)
      case Project(child, exprs, columns) =>
        val kept = exprs.zip(columns).filter((_, c) => needed.contains(c.id))
        if !kept.forall((e, _) => EagerAggregation.deterministic(e)) then
          (p, Nil)
        else
          val (c, weights) = count(child, kept.flatMap(_._1.refs).toSet, options, newId)
          if weights.isEmpty then
            (p, Nil)
          else
            (
              Project(c, kept.map(_._1) ++ weights.map(BExpr.ref), kept.map(_._2) ++ weights),
              weights
            )
      case _ =>
        (p, Nil)

  /**
    * The rows of `build` per value of the columns that `conds` read of it, if that is estimated to
    * merge enough of them: with the new columns of those columns, and the weight
    */
  private def group(
      build: RuntimePlan,
      conds: Seq[BExpr],
      options: OptimizerOptions,
      newId: () => ColumnId
  ): Option[(RuntimePlan, Map[ColumnId, Column], Seq[Column])] =
    val refs   = conds.flatMap(_.refs).toSet
    val groups = build.output.filter(c => refs.contains(c.id))
    val est    =
      groups.foldLeft(Option(1.0)) { (acc, c) =>
        acc.flatMap(n => distinct(build, c.id).map(d => n * math.max(1.0, d)))
      }
    val merges = est.exists(_ * EagerAggregation.MinReduction <= rows(build, options))
    Option.when(groups.nonEmpty && merges && EqualKeys.mergeable(groups, conds)) {
      val keys   = groups.map(c => c.copy(id = newId()))
      val weight = Column(newId(), "__weight", PType.Int64)
      val call   = AggregateCall("count_star", Nil, distinct = false, filter = None, PType.Int64)
      (
        Aggregate(build, groups.map(BExpr.ref), IndexedSeq(call), keys :+ weight),
        groups.map(_.id).zip(keys).toMap,
        Seq(weight)
      )
    }

  /**
    * The estimated rows of `p`, where a shared CTE that isn't computed yet has its body's, not the
    * fixed guess of [[Stats.rows]]
    */
  private def rows(p: RuntimePlan, options: OptimizerOptions): Double =
    p match
      case Filter(child, cond, counts) =>
        val conds = FactorOr.conjuncts(cond.expr).map(c => JoinCondition(BExpr(c), counts))
        rows(child, options) * Stats.conjunctionSelectivity(child, conds, options)
      case Project(child, _, _) =>
        rows(child, options)
      case CTERef(cte, _) =>
        cte.rows.map(_.toDouble).getOrElse(rows(cte.body, options))
      case _ =>
        Stats.treeRows(p, options)

  /** The estimated distinct values of column `id` of `p`, through a CTE's body and group keys */
  private def distinct(p: RuntimePlan, id: ColumnId): Option[Double] =
    p match
      case Filter(child, _, _) =>
        distinct(child, id)
      case Project(child, exprs, columns) =>
        exprs
          .lift(columns.indexWhere(_.id == id))
          .map(_.expr)
          .collect { case c: ColRef =>
            ColumnId(c.index)
          }
          .flatMap(distinct(child, _))
      case CTERef(cte, columns) =>
        val i = columns.indexWhere(_.id == id)
        cte.distinct(i).orElse(cte.body.output.lift(i).flatMap(c => distinct(cte.body, c.id)))
      case _ =>
        Stats.distinct(p, id, throughGroups = true)

end CountJoinDuplicates
