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
import wvlet.lang.engine.expr.AndExpr
import wvlet.lang.engine.expr.CmpOp
import wvlet.lang.engine.expr.ColRef
import wvlet.lang.engine.expr.Compare
import wvlet.lang.engine.expr.RowFn
import wvlet.lang.engine.expr.Selection
import wvlet.lang.engine.plan.CardinalityEstimator
import wvlet.lang.engine.plan.JoinEdge
import wvlet.lang.engine.plan.JoinEnumerator
import wvlet.lang.engine.plan.JoinGraph
import wvlet.lang.engine.plan.JoinOrderOptimizer
import wvlet.lang.engine.plan.JoinSearch
import wvlet.lang.engine.plan.KeyCoverage
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions

import scala.collection.mutable

/**
  * Orders inner joins: replaces each [[RuntimePlan.InnerJoins]], from the bottom up, with a tree of
  * joins. Single-input conditions filter their inputs, equalities between inputs become hash join
  * keys, and [[JoinOrderOptimizer]] chooses the order and the build sides from [[Stats]]. The tree
  * outputs the same columns as the node, in its join order. A projection puts them back in the
  * written order ([[inWrittenOrder]]) where they are read by position: below set operations here,
  * and in the results of queries and shared CTEs by the planner.
  *
  * The pass always runs, as lowering needs ordered joins; with `reorder_joins` disabled, the inputs
  * join in their written order.
  */
object ReorderJoins extends Pass:
  import RuntimePlan.*

  override def name: String = Optimization.ReorderJoins.name

  override def run(p: RuntimePlan, ctx: OptimizerContext): RuntimePlan =
    val children = p.children.map(run(_, ctx))
    val inputs   =
      p match
        case _: Union | _: SetOp =>
          p.children.zip(children).map(inWrittenOrder(_, _))
        case _ =>
          children
    p.withChildren(inputs) match
      case j: InnerJoins =>
        if ctx.options.isEnabled(Optimization.ReorderJoins) then
          ctx.fired(name)
        order(j, ctx)
      case j: Join if isOuterHashJoin(j) =>
        outerBuild(j, ctx)
      case j @ Join(left, right, JoinKind.Semi | JoinKind.Anti, lk, _, _, buildLeft)
          if lk.nonEmpty && ctx.replanSemiJoinBuilds &&
            (readsComputedCTE(left) || readsComputedCTE(right)) =>
        // The binder chose the build side before the CTE was computed, building on the outer
        // input when the other is larger (`Planner.correlatedJoin`, `plans.inJoin`): choose
        // it again with the CTE's exact rows. Either side gives the same rows, as NULL keys
        // never match
        val swap = JoinOrderOptimizer.swapSemiBuild(
          ctx.options,
          Stats.buildRows(right, ctx.options),
          Stats.buildRows(left, ctx.options),
          Stats.aggregates(right)
        )
        if swap == buildLeft then
          j
        else
          j.copy(buildLeft = swap)
      case other =>
        other

  end run

  /** `optimized`, the plan of `written`, with its columns in the order of `written` */
  def inWrittenOrder(written: RuntimePlan, optimized: RuntimePlan): RuntimePlan = inWrittenOrder(
    written.output,
    optimized.output,
    optimized
  )

  /**
    * `p`, whose columns are those of `current` by position, with them in the order of `written`. It
    * stays as it is when `written` has other columns
    */
  def inWrittenOrder(
      written: IndexedSeq[Column],
      current: IndexedSeq[Column],
      p: RuntimePlan
  ): RuntimePlan =
    val ids     = written.map(_.id)
    val from    = current.map(_.id)
    val columns = p.output
    if ids == from || ids.toSet != from.toSet || columns.size != from.size then
      p
    else
      val at      = from.zipWithIndex.toMap
      val ordered = ids.map(id => columns(at(id)))
      Project(p, ordered.map(BExpr.ref), ordered)

  /**
    * `p` without a projection on top that only changes the order of columns, for a reader by id: a
    * projection, or an aggregation, whose rewrites look for the joins below it
    */
  def withoutOrder(p: RuntimePlan): RuntimePlan =
    p match
      case Project(child, exprs, columns)
          if exprs == columns.map(BExpr.ref) && columns.size == child.output.size &&
            columns.toSet == child.output.toSet =>
        child
      case _ =>
        p

  private def isOuterHashJoin(j: Join): Boolean =
    j.leftKeys.nonEmpty && !j.buildLeft &&
      (j.kind == JoinKind.Left || j.kind == JoinKind.Right || j.kind == JoinKind.Full)

  /**
    * An outer hash join building on its left input when the right one is much larger, as
    * `Planner.joinOn` decides it
    */
  private def outerBuild(j: Join, ctx: OptimizerContext): Join =
    if JoinOrderOptimizer.swapOuterBuild(
        ctx.options,
        Stats.outerBuildRows(j.right, j.right, ctx.options),
        Stats.outerBuildRows(j.left, j.right, ctx.options),
        Stats.aggregates(j.right)
      )
    then
      j.copy(buildLeft = true)
    else
      j

  /**
    * p with the build sides of its outer hash joins building on the right chosen again, for a
    * shared CTE body once its readers' filters are pushed into it (TPC-DS q75's `d_year in (2001,
    * 2002)` reduces the sales side of its LEFT joins below the returns). Only with
    * `smaller_outer_builds`
    */
  def outerBuilds(p: RuntimePlan, ctx: OptimizerContext): RuntimePlan =
    if !ctx.options.isEnabled(Optimization.SmallerOuterBuilds) then
      p
    else
      p.withChildren(p.children.map(outerBuilds(_, ctx))) match
        case j: Join if isOuterHashJoin(j) =>
          outerBuild(j, ctx)
        case other =>
          other

  /** Whether p reads a shared CTE whose rows are known */
  private def readsComputedCTE(p: RuntimePlan): Boolean =
    p match
      case CTERef(cte, _) =>
        cte.rows.isDefined
      case _ =>
        p.children.exists(readsComputedCTE)

  /**
    * The join tree of an [[RuntimePlan.InnerJoins]] node. With `commute_left_joins`, an input that
    * is a LEFT join whose right input no condition reads joins above the tree instead, over its
    * left input's place in the tree: `(A ⟕ B) ⋈ C` has the rows of `(A ⋈ C) ⟕ B` when the
    * conditions of the inner joins read no column of `B` (formal/WvletFormal/LeftJoinCommute). With
    * `commute_filtered_left_joins`, conditions over `A` and `B` alone (`b.key is null`) don't keep
    * the LEFT join in place, but filter its rows above the tree, unless the inner joins would add
    * rows to `A`. The tree then outputs the columns of `B` last
    */
  def order(j: InnerJoins, ctx: OptimizerContext): RuntimePlan =
    orderWithRows(j, ctx, SearchesAgain(MaxSearchesAgain))._1

  /**
    * [[order]], with the join search's estimate of the tree's rows. The LEFT joins at the positions
    * `stay` are not moved, nor those with conditions once `again` has run out
    */
  private def orderWithRows(
      j: InnerJoins,
      ctx: OptimizerContext,
      again: SearchesAgain,
      stay: Set[Int] = Set.empty
  ): (RuntimePlan, Double) =
    // With reorder_joins off, the inputs join in written order
    val moved =
      if ctx.options.isEnabled(Optimization.CommuteLeftJoins) &&
        ctx.options.isEnabled(Optimization.ReorderJoins)
      then
        j.inputs
          .indices
          .iterator
          .filterNot(stay.contains)
          .flatMap(i => movableLeftJoin(j, i, ctx))
          .filter(m => m.filters.isEmpty || again.left > 0)
          .nextOption()
      else
        None
    moved match
      case None =>
        orderTree(j, ctx)
      case Some(m) =>
        val l            = m.join
        val (tree, rows) = orderWithRows(
          InnerJoins(j.inputs.updated(m.input, l.left), m.conds),
          ctx,
          again,
          stay
        )
        if m.filters.nonEmpty && rows > leftRows(m, ctx) then
          // The other joins add rows, which the filters would drop only after them
          again.left -= 1
          orderWithRows(j, ctx, again, stay + m.input)
        else
          ctx.fired(Optimization.CommuteLeftJoins.name)
          if m.filters.nonEmpty then
            ctx.fired(Optimization.CommuteFilteredLeftJoins.name)
          // The LEFT join's build side, chosen again over the estimated rows of the joined tree
          // (Stats.rows reads only the probe side's source rows)
          val buildLeft =
            l.leftKeys.nonEmpty &&
              JoinOrderOptimizer.swapOuterBuild(
                ctx.options,
                Stats.outerBuildRows(l.right, l.right, ctx.options),
                rows,
                Stats.aggregates(l.right)
              )
          // Every row of the tree is kept, with its matches, and then filtered
          (withConditions(l.copy(left = tree, buildLeft = buildLeft), m.filters.toList), rows)
    end match

  end orderWithRows

  /**
    * How often the joins of one tree may still be ordered again with a LEFT join in place. Each
    * LEFT join with conditions could otherwise double the searches
    */
  private class SearchesAgain(var left: Int)

  private val MaxSearchesAgain = 16

  /** Estimated rows of the left input of `m`'s LEFT join, filtered by the conditions over it */
  private def leftRows(m: MovableLeftJoin, ctx: OptimizerContext): Double =
    val ids = m.join.left.output.map(_.id).toSet
    Stats.filteredRows(
      m.join.left,
      m.conds.filter(c => c.cond.refs.nonEmpty && c.cond.refs.forall(ids.contains)),
      ctx.options
    )

  /**
    * LEFT join `join`, input `input` of an inner join tree, to move above the tree: `conds` are the
    * tree's conditions without it, and `filters` those that read its right input, for its rows
    */
  private case class MovableLeftJoin(
      input: Int,
      join: Join,
      conds: IndexedSeq[JoinCondition],
      filters: IndexedSeq[BExpr]
  )

  /**
    * Input `i` of `j` as a LEFT join that may move above the tree: no condition reads its right
    * input or, with `commute_filtered_left_joins`, those that do read only the LEFT join, which
    * another condition joins with the rest of the tree
    */
  private def movableLeftJoin(
      j: InnerJoins,
      i: Int,
      ctx: OptimizerContext
  ): Option[MovableLeftJoin] =
    val filtered = ctx.options.isEnabled(Optimization.CommuteFilteredLeftJoins)
    val leftJoin =
      j.inputs(i) match
        case l: Join if l.kind == JoinKind.Left =>
          Some((l, IndexedSeq.empty[BExpr]))
        case Filter(l: Join, cond, _) if filtered && l.kind == JoinKind.Left =>
          Some((l, IndexedSeq(cond)))
        case _ =>
          None
    leftJoin.flatMap { (l, own) =>
      val leftIds          = l.left.output.map(_.id).toSet
      val rightIds         = l.right.output.map(_.id).toSet
      val (reading, conds) = j.conds.partition(_.cond.refs.exists(rightIds.contains))
      val filters          = own ++ reading.map(_.cond)
      // The conditions left in the tree see rows that the filters would have dropped
      def filtersMove =
        filtered &&
          filters.forall(f =>
            f.refs.forall(c => leftIds.contains(c) || rightIds.contains(c)) &&
              PushDownFilters.isDeterministic(f.expr)
          ) && conds.forall(c => Selection.isSafe(c.cond.expr)) &&
          conds.exists(c =>
            c.cond.refs.exists(leftIds.contains) && !c.cond.refs.forall(leftIds.contains)
          )
      // A volatile ON condition draws once per pair of its own inputs
      val drawsPerPair = l.residual.exists(r => RowFn.drawsPerRow(r.expr))
      Option.when(!drawsPerPair && (filters.isEmpty || filtersMove))(
        MovableLeftJoin(i, l, conds, filters)
      )
    }

  end movableLeftJoin

  /** The join tree of an [[RuntimePlan.InnerJoins]] node without LEFT joins to move */
  private def orderTree(j: InnerJoins, ctx: OptimizerContext): (RuntimePlan, Double) =
    val options                 = ctx.options
    val graph                   = joinGraph(j, ctx)
    val (tree, remaining, rows) = JoinOrderOptimizer(options).planWithRows(graph, Search(options))
    (withConditions(tree, remaining), rows)

  private def withConditions(tree: RuntimePlan, conds: List[BExpr]): RuntimePlan =
    if conds.isEmpty then
      tree
    else
      Filter(tree, and(conds))

  /**
    * The cost of the cheapest join tree of `j` by exact search, and the cheapest tree that joins
    * the inputs `together` (a bitset) first
    */
  private[runtime] def exactTrees(
      j: InnerJoins,
      together: Int,
      ctx: OptimizerContext
  ): Option[(Double, JoinEnumerator.Planned[RuntimePlan, BExpr])] =
    val graph      = joinGraph(j, ctx)
    val search     = Search(ctx.options)
    val enumerator = JoinEnumerator(ctx.options)
    for
      best <- enumerator.planWithCost(graph, search)
      tree <- enumerator.planWithCost(graph, search, together)
    yield (best.cost, tree.copy(tree = withConditions(tree.tree, tree.conds), conds = Nil))

  /** The join graph of the inputs of `j`, filtered by the conditions over one input */
  private def joinGraph(j: InnerJoins, ctx: OptimizerContext): JoinGraph[RuntimePlan, BExpr] =
    val options = ctx.options
    val inputs  = j.inputs
    val owner   = inputs.indices.flatMap(i => inputs(i).output.map(_.id -> i)).toMap
    def refs(e: BExpr): Set[Int] = e.refs.map(owner)
    val condRefs                 = j.conds.map(c => (c, refs(c.cond)))
    val pushed                   = inputs
      .indices
      .map { i =>
        val local = condRefs.collect {
          case (c, r) if r == Set(i) =>
            c
        }
        // Pushed into the input as far as filters go, so that a second run of the passes over
        // the ordered tree (the binder optimizes some inputs before their parents) keeps it
        val p    = PushDownFilters.filter(inputs(i), local, ctx)
        val rows = Stats.filteredRows(inputs(i), local, ctx.options)
        // An aggregated input, estimated from the plan below its aggregation
        // (`aggregate_input_rows`), scaled by the same local conditions
        val estimate = Stats
          .aggregatedRows(inputs(i), ctx.options)
          .map(r => rows * r / math.max(1.0, Stats.rows(inputs(i))))
          .getOrElse(rows)
        if estimate < rows then
          ctx.fired(Optimization.AggregateInputRows.name)
        // A top-N ranking (`rnk < 11`) keeps at most N rows per window partition
        // (`rank_filter_rows`)
        val ranked = Option
          .when(options.isEnabled(Optimization.RankFilterRows))(RankFilterRows.rows(inputs(i)))
          .flatten
          .filter(_ < estimate)
        ranked.foreach(_ => ctx.fired(Optimization.RankFilterRows.name))
        (p, ranked.getOrElse(estimate))
      }
    val edges =
      condRefs
        .collect {
          case (c, r) if r.size != 1 =>
            val sides =
              c.cond.expr match
                case Compare(CmpOp.Eq, l, r) =>
                  val (lb, rb) = (BExpr(l), BExpr(r))
                  Some(JoinEdge.Sides(lb, refs(lb), rb, refs(rb)))
                case _ =>
                  None
            JoinEdge(c.cond, r, sides)
        }
        .toList
    JoinGraph(
      pushed.map(_._1),
      pushed.map(_._2),
      if options.isEnabled(Optimization.ImpliedJoinEqualities) then
        withImpliedEqualities(edges, owner, ctx)
      else
        edges
    )

  end joinGraph

  /**
    * `edges` with the equalities that follow from their column equalities
    * (`implied_join_equalities`): the columns that `=` edges between two inputs connect form
    * equivalence classes, and every two columns of a class on different inputs not yet equal by an
    * edge get one, marked `implied`. The edges of a class share its `eqClass`. Only classes of
    * three or more columns of one type, each from a different input, as the equality of two columns
    * of one input would be a filter the graph has no place for
    */
  private[runtime] def withImpliedEqualities(
      edges: List[JoinEdge[BExpr]],
      owner: Map[ColumnId, Int],
      ctx: OptimizerContext
  ): List[JoinEdge[BExpr]] =
    def input(c: ColRef): Int               = owner.getOrElse(ColumnId(c.index), -1)
    def colRef(side: BExpr): Option[ColRef] =
      side.expr match
        case c: ColRef if input(c) >= 0 =>
          Some(c)
        case _ =>
          None
    val pairs = edges.map(e =>
      e.sides
        .flatMap(sd => colRef(sd.left).zip(colRef(sd.right)))
        .filter((a, b) => a.ptype == b.ptype && input(a) != input(b))
    )
    // Union-find over the column ids of the equalities
    val column            = mutable.Map.empty[Int, ColRef]
    val parent            = mutable.Map.empty[Int, Int]
    def find(c: Int): Int =
      val p = parent.getOrElseUpdate(c, c)
      if p == c then
        c
      else
        val root = find(p)
        parent(c) = root
        root
    pairs
      .flatten
      .foreach { (a, b) =>
        column(a.index) = a
        column(b.index) = b
        parent(find(a.index)) = find(b.index)
      }
    val classes = parent
      .keys
      .toSeq
      .groupBy(find)
      .values
      .map(_.sorted.map(column))
      .filter(m => m.size >= 3 && m.map(input).distinct.size == m.size)
      .toSeq
      .sortBy(_.head.index)
    if classes.isEmpty then
      edges
    else
      ctx.fired(Optimization.ImpliedJoinEqualities.name)
      val classOf = classes.zipWithIndex.flatMap((m, k) => m.map(_.index -> k)).toMap
      val written = edges
        .zip(pairs)
        .map {
          case (e, Some((a, _))) if classOf.contains(a.index) =>
            e.copy(eqClass = classOf(a.index))
          case (e, _) =>
            e
        }
      val present =
        pairs.flatten.flatMap((a, b) => Seq((a.index, b.index), (b.index, a.index))).toSet
      val implied =
        for
          (members, k) <- classes.zipWithIndex
          i            <- members.indices
          j            <- i + 1 until members.size
          (a, b) = (members(i), members(j))
          if !present.contains((a.index, b.index))
        yield
          val (ia, ib) = (input(a), input(b))
          JoinEdge(
            BExpr(Compare(CmpOp.Eq, a, b)),
            Set(ia, ib),
            Some(JoinEdge.Sides(BExpr(a), Set(ia), BExpr(b), Set(ib))),
            eqClass = k,
            implied = true
          )
      written ++ implied
    end if

  end withImpliedEqualities

  private def and(conds: Seq[BExpr]): BExpr = BExpr(conds.map(_.expr).reduce(AndExpr(_, _)))

  private type Keys = (IndexedSeq[BExpr], IndexedSeq[BExpr])

  /** Join trees of runtime plans, estimated with [[Stats]] */
  private class Search(options: OptimizerOptions) extends JoinSearch[RuntimePlan, BExpr, Keys]:
    override def keys(current: RuntimePlan, next: RuntimePlan, pairs: Seq[(BExpr, BExpr)]): Keys =
      (pairs.map(_._1).toIndexedSeq, pairs.map(_._2).toIndexedSeq)

    private val sampledStrings = options.isEnabled(Optimization.SampledStringDistinct)

    override def distinct(input: RuntimePlan, side: BExpr): Option[Double] = Stats.distinct(
      input,
      side.expr
    )

    override def sampledDistinct(input: RuntimePlan, side: BExpr): Option[Double] =
      if sampledStrings then
        Stats.sampledDistinct(input, side.expr)
      else
        None

    override def outputRows(
        current: RuntimePlan,
        currentRows: Double,
        next: RuntimePlan,
        nextRows: Double,
        keys: Keys
    ): Double = Stats.joinRows(
      current,
      currentRows,
      keys._1.map(_.expr),
      next,
      nextRows,
      keys._2.map(_.expr),
      options
    )

    override def partitionKey(input: RuntimePlan, side: BExpr): Boolean = Stats.partitionKey(
      input,
      side.expr
    )

    override def keyCoverage(input: RuntimePlan, sides: Seq[BExpr]): KeyCoverage =
      if options.isEnabled(Optimization.KeyJoinEstimates) then
        Stats.keyCoverage(input, sides.map(_.expr))
      else
        KeyCoverage.Unknown

    override def join(
        current: RuntimePlan,
        next: RuntimePlan,
        keys: Keys,
        buildLeft: Boolean
    ): RuntimePlan = Join(current, next, JoinKind.Inner, keys._1, keys._2, None, buildLeft)

    override def cross(current: RuntimePlan, next: RuntimePlan): RuntimePlan = Join(
      current,
      next,
      JoinKind.Cross,
      IndexedSeq.empty,
      IndexedSeq.empty,
      None,
      buildLeft = false
    )

    override def filter(p: RuntimePlan, conds: List[BExpr]): RuntimePlan = Filter(p, and(conds))

  end Search

end ReorderJoins
