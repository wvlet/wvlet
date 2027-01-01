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

import wvlet.lang.engine.udf.UserFunctionExpr
import wvlet.lang.engine.exec.JoinKind
import wvlet.lang.engine.expr.AndExpr
import wvlet.lang.engine.expr.CastExpr
import wvlet.lang.engine.expr.CmpOp
import wvlet.lang.engine.expr.ColRef
import wvlet.lang.engine.expr.Compare
import wvlet.lang.engine.expr.Const
import wvlet.lang.engine.expr.InList
import wvlet.lang.engine.expr.IsNullExpr
import wvlet.lang.engine.expr.Kernels
import wvlet.lang.engine.expr.NotExpr
import wvlet.lang.engine.expr.OrExpr
import wvlet.lang.engine.expr.RowFn
import wvlet.lang.engine.expr.ScalarFunctions
import wvlet.lang.engine.expr.Selection
import wvlet.lang.engine.expr.ExprId
import wvlet.lang.engine.expr.ValueId
import wvlet.lang.engine.expr.VExpr
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.VExprs
import wvlet.lang.engine.vector.PType

import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * Pushes filter conjuncts down the plan, in one top-down walk after [[Normalize]] and before
  * [[ReorderJoins]]:
  *
  *   - through a projection, substituting the projected expressions (when they are deterministic),
  *     a sort without a limit, and an aggregation with grouping keys when the conjunct reads only
  *     the keys and has one value per group ([[EqualKeys]], as for the groupings below);
  *   - into the preserved input of a LEFT or RIGHT join, when the conjunct reads only that input,
  *     and into the left input of a semi or anti join. With `join_key_filters`, a conjunct over
  *     that input's hash join keys also filters the other input, over the matching keys there;
  *   - with `join_key_filters`, into either input of an inner join the binder already ordered (an
  *     aggregation or subquery input), and across its keys to the other input;
  *   - into an inner join tree, as a condition that [[ReorderJoins]] places. There, `a = b` and
  *     `a = constant` add `b = constant` for columns `a` and `b` of the same type, and, with
  *     `or_implied_filters`, an `or` over several inputs adds the filter it implies on each
  *     ([[orImplied]]);
  *   - into every input of a UNION, INTERSECT, or EXCEPT, by position and cast to the output type,
  *     and below a DISTINCT;
  *   - below a window, when the conjunct reads only columns that every window call partitions by.
  *     With `window_partition_filters`, also when the partition keys determine its value, and the
  *     whole partitions a comparison of a partitioned date implies ([[WindowPartitions]]).
  *
  * It stops at filters (whose own conjuncts push down from there), limits, and full joins. A
  * conjunct keeps its literal count (selectivity) as it moves.
  *
  * With `outer_to_inner`, a LEFT join becomes an inner join when a conjunct over it, or a condition
  * of the inner join tree it is an input of, is never TRUE on a row whose right columns are NULL
  * ([[rejectsNull]]): such a conjunct drops every NULL-padded row. Its inputs and ON condition then
  * join the inner join tree, which [[ReorderJoins]] orders. This happens only in the pass's own
  * walk, not in [[filter]], which [[ReorderJoins]] calls on inputs it is ordering.
  *
  * The pass also turns the equalities between the inputs of an outer join's residual into hash join
  * keys, as the planner does for ON conditions. That always happens, since the binder leaves them
  * to the pass; with `push_down_filters` disabled, only the conjuncts stay where they are.
  */
object PushDownFilters extends Pass:
  import RuntimePlan.*

  override def name: String = Optimization.PushDownFilters.name

  /** A conjunct moving down, with the literal counts of its sub-conditions by id */
  private case class Conjunct(expr: VExpr, counts: Map[ExprId, Int]):
    lazy val refs: Set[ColumnId] = BExpr(expr).refs

    /** The conjunct with its column references replaced, keeping the literal counts */
    def substitute(f: ColRef => VExpr): Conjunct =
      val e = VExprs.mapRefs(expr, f)
      Conjunct(e, remapCounts(expr, e, counts))

  /**
    * The most nodes that an expression may gain by computing again what it read twice from a
    * column. In `select if(x > 9, 9, x) as x | select if(x < 0, 0, x) as x | ...`, each step would
    * multiply the size of a condition over `x`
    */
  private val MaxRepeatedNodes = 500

  /** Whether replacing the columns of `e` by `f` repeats more than [[MaxRepeatedNodes]] nodes */
  private[runtime] def repeatsTooMuch(e: VExpr, f: ColRef => VExpr): Boolean =
    var left                  = MaxRepeatedNodes
    val seen                  = scala.collection.mutable.Set.empty[Int]
    def count(x: VExpr): Unit =
      left -= 1
      if left >= 0 then
        x.children.foreach(count)
    def visit(x: VExpr): Unit =
      x match
        case r: ColRef =>
          if !seen.add(r.index) then
            f(r).children.foreach(count)
        case _ if left >= 0 =>
          x.children.foreach(visit)
        case _ =>
    visit(e)
    left < 0

  /** Whether a conjunct may read what its columns compute instead of the columns */
  private def canReplace(c: Conjunct, byId: Map[ColumnId, VExpr]): Boolean =
    c.refs.forall(id => byId.get(id).exists(isDeterministic)) &&
      !repeatsTooMuch(c.expr, r => byId(ColumnId(r.index)))

  override def run(p: RuntimePlan, ctx: OptimizerContext): RuntimePlan =
    val enabled = ctx.options.isEnabled(Optimization.PushDownFilters)
    Walk(ctx, enabled, outerToInner = enabled && ctx.options.isEnabled(Optimization.OuterToInner))
      .push(p, Nil)

  /**
    * Rows of p for which the conditions are true: pushed down p as far as they go, or a filter over
    * p when the pass is disabled. With `throughFilters`, those that can't throw also move below the
    * filters directly over aggregations in p (HAVING), along with those filters' own conjuncts (for
    * a plan already optimized, such as a shared CTE body), instead of staying above them
    */
  def filter(
      p: RuntimePlan,
      conds: Seq[JoinCondition],
      ctx: OptimizerContext,
      throughFilters: Boolean = false
  ): RuntimePlan =
    if conds.isEmpty then
      p
    else if ctx.options.isEnabled(Optimization.PushDownFilters) then
      Walk(ctx, enabled = true, throughFilters).push(
        p,
        conds.map(c => Conjunct(c.cond.expr, c.literalCounts)).toList
      )
    else
      Filter(p, BExpr(conds.map(_.cond.expr).reduce(AndExpr(_, _))))

  private class Walk(
      ctx: OptimizerContext,
      enabled: Boolean,
      throughFilters: Boolean = false,
      outerToInner: Boolean = false
  ):
    /** Rows of p for which every conjunct is true, with the conjuncts pushed as far as they go */
    def push(p: RuntimePlan, conds: List[Conjunct]): RuntimePlan =
      p match
        case f @ Filter(child, cond, counts) =>
          if enabled then
            // The filter's own conjuncts move down from here; those from above stay above it.
            // A non-deterministic conjunct (random()) stays, since moving it changes which rows
            // it sees
            val own = conjuncts(cond.expr).map(Conjunct(_, counts))
            if !own.forall(c => isDeterministic(c.expr)) then
              filter(f.copy(child = push(child, Nil)), conds)
            else if (
                (throughFilters && (child.isInstanceOf[Aggregate] || throughOwnFilters)) ||
                  isFilteredLeftJoin(child)
              ) && conds.exists(c => Selection.isSafe(c.expr))
            then
              // A conjunct that can't throw has the same value wherever it is evaluated, so it
              // keeps the same rows below the filter. One that can stays above, where the filter
              // (also a HAVING, which drops whole groups) drops the rows it would fail on
              // (`x <> 0` before `y / x > 1`)
              val (safe, unsafe) = conds.partition(c => Selection.isSafe(c.expr))
              moved(safe)
              filter(push(child, own ++ safe), unsafe)
            else
              val pushed =
                push(child, own) match
                  case Filter(c, rest, _) if conjuncts(rest.expr) == own.map(_.expr) =>
                    // Every conjunct stayed: keep the filter as it was
                    f.copy(child = c)
                  case other =>
                    other
              filter(pushed, conds)
          else
            filter(f.copy(child = push(child, Nil)), conds)
        case pr @ Project(child, exprs, columns) =>
          val byId      = columns.indices.map(i => columns(i).id -> exprs(i).expr).toMap
          val (in, out) = conds.partition(c => canReplace(c, byId))
          moved(in)
          val pushed = in.map(_.substitute(r => byId(ColumnId(r.index))))
          filter(withChild(pr, push(child, pushed)), out)
        case s @ Sort(child, _, None) =>
          moved(conds)
          withChild(s, push(child, conds))
        case a @ Aggregate(child, keys, _, columns) if keys.nonEmpty =>
          // Group key columns come first. Every row of a group must give a conjunct the same value
          val byId      = keys.indices.map(i => columns(i).id -> keys(i).expr).toMap
          val (in, out) = conds.partition(c => EqualKeys.sameValue(c.expr) && canReplace(c, byId))
          moved(in)
          val pushed = in.map(_.substitute(r => byId(ColumnId(r.index))))
          filter(withChild(a, push(child, pushed)), out)
        case j: Join if outerToInner && rejected(j, conds.map(_.expr)) =>
          // A conjunct drops every NULL-padded row: the LEFT join is an inner join tree of its
          // inputs, on its ON condition and the conjuncts
          ctx.fired(Optimization.OuterToInner.name)
          val (inputs, joinConds) = innerTree(j)
          push(InnerJoins(inputs, joinConds), conds)
        case j: Join =>
          val keyed = joinKeys(j)
          val ids   = (q: RuntimePlan) => q.output.map(_.id).toSet
          keyed.kind match
            case JoinKind.Left | JoinKind.Semi | JoinKind.Anti | JoinKind.Right =>
              // A semi or anti join outputs its left input's columns, so every conjunct reads
              // only them. The conjuncts over the preserved input's keys also filter the other
              // input: a row there that fails one only matches preserved rows the conjunct drops
              val left      = keyed.kind != JoinKind.Right
              val (in, out) = conds.partition(
                _.refs
                  .subsetOf(
                    ids(
                      if left then
                        keyed.left
                      else
                        keyed.right
                    )
                  )
              )
              moved(in)
              val carried = carry(in, keyed, fromLeft = left)
              val l       = push(
                keyed.left,
                if left then
                  in
                else
                  carried
              )
              val r = push(
                keyed.right,
                if left then
                  carried
                else
                  in
              )
              filter(keyed.withChildren(Seq(l, r)), out)
            case JoinKind.Inner | JoinKind.Cross if carryKeys =>
              // A join the binder already ordered (an aggregation or subquery input): each
              // conjunct over one input filters that input, and, over its keys, the other one
              val (inL, rest) = conds.partition(_.refs.subsetOf(ids(keyed.left)))
              val (inR, out)  = rest.partition(_.refs.subsetOf(ids(keyed.right)))
              moved(inL ++ inR)
              val l = push(keyed.left, inL ++ carry(inR, keyed, fromLeft = false))
              val r = push(keyed.right, inR ++ carry(inL, keyed, fromLeft = true))
              filter(keyed.withChildren(Seq(l, r)), out)
            case _ =>
              filter(keyed.withChildren(keyed.children.map(push(_, Nil))), conds)
          end match
        case j @ AsOfJoin(left, right, _, _, _, _, _, _) =>
          // Each left row matches the same right row whatever the other left rows are, so a
          // conjunct over left columns keeps the same rows below. A conjunct over right columns
          // stays above: below, it would change which right row is the closest
          val ids       = left.output.map(_.id).toSet
          val (in, out) = conds.partition(_.refs.subsetOf(ids))
          moved(in)
          filter(j.withChildren(Seq(push(left, in), push(right, Nil))), out)
        case j @ InnerJoins(treeInputs, joinConds) =>
          val added = conds
            .filterNot(c => c.expr == Const(true, PType.Bool))
            .map(c => JoinCondition(BExpr(c.expr), c.counts))
          val (inputs, all) =
            if outerToInner then
              withInnerInputs(treeInputs, joinConds ++ added)
            else
              (treeInputs, joinConds ++ added)
          val flattened    = inputs.size != treeInputs.size
          val withInferred =
            if enabled then
              all ++ inferred(all)
            else
              all
          if added.nonEmpty || withInferred.size > all.size then
            ctx.fired(name)
          val withImplied =
            if impliedFilters then
              val implied = orImplied(withInferred, inputs)
              if implied.nonEmpty then
                ctx.fired(Optimization.OrImpliedFilters.name)
              withInferred ++ implied
            else
              withInferred
          val newInputs = inputs.map(push(_, Nil))
          if !flattened && withImplied.size == joinConds.size &&
            newInputs.lazyZip(inputs).forall(_ eq _)
          then
            j
          else
            InnerJoins(newInputs, withImplied)
        case Union(_, _) | SetOp(_, _, _, _, _) =>
          // For INTERSECT and EXCEPT, rows equal under the set comparison must give a conjunct the
          // same value, so that filtering both inputs keeps the result. An input narrower than the
          // output keeps the conjuncts above
          val columns   = p.output
          val pos       = columns.indices.map(i => columns(i).id.value -> i).toMap
          val (in, out) =
            if p.children.forall(_.output.size >= columns.size) then
              conds.partition(c =>
                c.refs.forall(id => pos.contains(id.value)) &&
                  (p.isInstanceOf[Union] || EqualKeys.sameValue(c.expr))
              )
            else
              (Nil, conds)
          moved(in)
          filter(
            p.withChildren(p.children.map(i => push(i, in.map(toInput(_, columns, pos, i))))),
            out
          )
        case d @ Distinct(child) =>
          val (in, out) = conds.partition(c => EqualKeys.sameValue(c.expr))
          moved(in)
          filter(withChild(d, push(child, in)), out)
        case w @ Window(child, calls, _) =>
          // A conjunct over columns every call partitions by removes whole partitions, so the
          // window values of the other rows stay the same
          val keys = calls.map(_.partitionColumns).reduceOption(_ intersect _).getOrElse(Set.empty)
          val (in, rest) = conds.partition(c =>
            c.refs.subsetOf(keys) && EqualKeys.sameValue(c.expr)
          )
          moved(in)
          if rest.isEmpty || !windowPartitions then
            filter(withChild(w, push(child, in)), rest)
          else
            val parts              = WindowPartitions(w)
            val (byPartition, out) = rest.partition(c => parts.determines(c.expr))
            // The whole partitions a conjunct implies. When that is the conjunct itself (its
            // constant starts a partition), it isn't applied again above
            val implied = out.map(c => c -> parts.implied(c.expr))
            val exact   = implied.collect {
              case (c, Seq(e)) if VExpr.equal(e, c.expr) =>
                c
            }
            val below = implied.flatMap(_._2).distinct.map(e => Conjunct(e, Map(e.id -> 1)))
            if byPartition.nonEmpty || below.nonEmpty then
              ctx.fired(Optimization.WindowPartitionFilters.name)
            filter(
              withChild(w, push(child, in ++ byPartition ++ below)),
              out.filterNot(exact.contains)
            )
        case u @ Unnest(child, _, keepInput, _, _) =>
          // Each row of the child repeats its columns in every row it unnests to (one, for an
          // outer unnest without elements), so a conjunct over them keeps the same rows below
          val ids =
            if keepInput then
              child.output.map(_.id).toSet
            else
              Set.empty[ColumnId]
          val (in, out) = conds.partition(_.refs.subsetOf(ids))
          moved(in)
          filter(withChild(u, push(child, in)), out)
        case Scan(_, _, _, _) | Values(_, _) | CTERef(_, _) | Sort(_, _, _) | Limit(_, _, _) |
            Aggregate(_, _, _, _) | Sample(_, _) | Components(_, _, _, _, _, _) |
            Reach(_, _, _, _, _, _, _) | TableFunction(_, _, _, _) |
            SearchText(_, _, _, _, _, _, _) | Nearest(_, _, _, _, _, _) =>
          filter(p.withChildren(p.children.map(push(_, Nil))), conds)

    /**
      * A conjunct over the output `columns` of a set operation as a conjunct over its input: each
      * column becomes the input column at its position (`pos`, by column id), cast to the output
      * type
      */
    private def toInput(
        c: Conjunct,
        columns: IndexedSeq[Column],
        pos: Map[Int, Int],
        input: RuntimePlan
    ): Conjunct =
      val in = input.output
      c.substitute { r =>
        val col = in(pos(r.index))
        castTo(ColRef(col.id.value, col.ptype, col.name), columns(pos(r.index)).ptype)
      }

    /**
      * The inputs and conditions of an inner join tree with each input that is a LEFT join whose
      * right columns a condition rejects NULLs on replaced by its two inputs, with its ON condition
      * added. Repeats until no such input is left: an added ON condition can reject the right
      * columns of a LEFT join in another input
      */
    private def withInnerInputs(
        inputs: IndexedSeq[RuntimePlan],
        conds: IndexedSeq[JoinCondition]
    ): (IndexedSeq[RuntimePlan], IndexedSeq[JoinCondition]) =
      val i = inputs.indexWhere {
        case j: Join =>
          rejected(j, conds.map(_.cond.expr))
        case _ =>
          false
      }
      if i < 0 then
        (inputs, conds)
      else
        ctx.fired(Optimization.OuterToInner.name)
        val (tree, treeConds) = innerTree(inputs(i).asInstanceOf[Join])
        withInnerInputs(inputs.patch(i, tree, 1), conds ++ treeConds)

    /** Whether an `or` over inner join inputs filters each of them (`or_implied_filters`) */
    private val impliedFilters = enabled && ctx.options.isEnabled(Optimization.OrImpliedFilters)

    /** Whether filters on whole window partitions move below windows */
    private val windowPartitions =
      enabled && ctx.options.isEnabled(Optimization.WindowPartitionFilters)

    /** Whether conjuncts carry across join keys (`join_key_filters`) */
    private val carryKeys = enabled && ctx.options.isEnabled(Optimization.JoinKeyFilters)

    /**
      * Whether pushed conjuncts that can't throw move below filters (`cte_filters_through_filters`)
      */
    private val throughOwnFilters =
      enabled && ctx.options.isEnabled(Optimization.CTEFiltersThroughFilters)

    /**
      * Whether `p`, the input of a filter, is a LEFT join that `commute_filtered_left_joins` may
      * have moved above an ordered join tree, whose inputs later conjuncts still filter
      */
    private def isFilteredLeftJoin(p: RuntimePlan): Boolean =
      p match
        case j: Join =>
          j.kind == JoinKind.Left && enabled &&
          ctx.options.isEnabled(Optimization.CommuteFilteredLeftJoins)
        case _ =>
          false

    /**
      * The conjuncts among `conds` that read only key columns of one input of a hash join (the left
      * one with `fromLeft`), over the matching key columns of the other input instead. A row of the
      * other input matches a row of this one only when their keys are equal and not NULL, so the
      * conjunct has the same value on both rows. Only key pairs of plain columns of the same type
      * count, and not floating-point ones, whose key equality differs from `=` (`-0.0`, NaN). A
      * conjunct that can throw isn't carried: the other input has rows that match none of this one
      */
    private def carry(conds: List[Conjunct], j: Join, fromLeft: Boolean): List[Conjunct] =
      if !carryKeys || conds.isEmpty then
        Nil
      else
        val (from, to) =
          if fromLeft then
            (j.leftKeys, j.rightKeys)
          else
            (j.rightKeys, j.leftKeys)
        val partner = mutable.Map.empty[Int, ColRef]
        from
          .lazyZip(to)
          .foreach { (a, b) =>
            (a.expr, b.expr) match
              case (x: ColRef, y: ColRef)
                  if x.ptype == y.ptype && carriesKey(x.ptype) && !partner.contains(x.index) =>
                partner(x.index) = y
              case _ =>
          }
        if partner.isEmpty then
          Nil
        else
          val carried = conds
            .filter(c =>
              c.refs.nonEmpty && c.refs.forall(id => partner.contains(id.value)) &&
                isDeterministic(c.expr) && !isNotNullKey(c.expr) && Selection.isSafe(c.expr)
            )
            .map(_.substitute(r => partner(r.index)))
          if carried.nonEmpty then
            ctx.fired(Optimization.JoinKeyFilters.name)
          carried

    private def withChild(p: RuntimePlan, child: RuntimePlan): RuntimePlan = p.withChildren(
      Seq(child)
    )

    /**
      * Rows of p for which the conjuncts are true. A conjunct that is true whatever the row (a
      * comparison of constants a projection substituted) is dropped
      */
    private def filter(p: RuntimePlan, conds: List[Conjunct]): RuntimePlan =
      // A deterministic conjunct the filter p already applies, or that comes twice, is dropped: a
      // conjunct carried across join keys may repeat one. Two random() conjuncts both stay
      val seen = mutable.ListBuffer.empty[VExpr]
      p match
        case Filter(_, cond, _) if enabled =>
          seen ++= conjuncts(cond.expr)
        case _ =>
      val kept = conds.filterNot { c =>
        val repeated =
          enabled && {
            val r = seen.exists(VExpr.equal(_, c.expr))
            if !r then
              seen += c.expr
            r
          }
        (enabled && isTrue(c.expr)) || repeated
      }
      if kept.isEmpty then
        p
      else
        val counts = kept.foldLeft(Map.empty[ExprId, Int])(_ ++ _.counts)
        Filter(p, BExpr(kept.map(_.expr).reduce(AndExpr(_, _))), counts)

    /** Record that conjuncts moved down */
    private def moved(conds: List[Conjunct]): Unit =
      if conds.nonEmpty then
        ctx.fired(name)

  end Walk

  /**
    * An outer join with the equalities between its inputs in the residual moved to its hash join
    * keys, in written order, as `Planner.joinOn` builds them: each side cast to their common type
    */
  def joinKeys(j: Join): Join =
    j.kind match
      case JoinKind.Left | JoinKind.Right | JoinKind.Full if j.residual.nonEmpty =>
        val leftIds                                 = j.left.output.map(_.id).toSet
        val rightIds                                = j.right.output.map(_.id).toSet
        def sides(e: VExpr): Option[(VExpr, VExpr)] =
          e match
            case Compare(CmpOp.Eq, l, r) =>
              val (lr, rr)                                    = (BExpr(l).refs, BExpr(r).refs)
              def on(ids: Set[ColumnId], refs: Set[ColumnId]) = refs.nonEmpty && refs.subsetOf(ids)
              if on(leftIds, lr) && on(rightIds, rr) then
                Some((l, r))
              else if on(rightIds, lr) && on(leftIds, rr) then
                Some((r, l))
              else
                None
            case _ =>
              None
        val conds       = conjuncts(j.residual.get.expr)
        val (eqs, rest) = conds.partition(e => !RowFn.drawsPerRow(e) && sides(e).isDefined)
        if eqs.isEmpty then
          j
        else
          val pairs = eqs.map { e =>
            val (l, r) = sides(e).get
            val t      = PType.common(l.ptype, r.ptype)
            (BExpr(castTo(l, t)), BExpr(castTo(r, t)))
          }
          j.copy(
            leftKeys = j.leftKeys ++ pairs.map(_._1),
            rightKeys = j.rightKeys ++ pairs.map(_._2),
            residual = Option.when(rest.nonEmpty)(BExpr(rest.reduce(AndExpr(_, _))))
          )
      case _ =>
        j

  /**
    * Whether j is a LEFT join and one of the deterministic conditions over its output is never TRUE
    * on a row whose right columns are NULL. A volatile ON condition keeps the join as it is, since
    * an inner join tree would move it
    */
  private def rejected(j: Join, conds: Seq[VExpr]): Boolean =
    j.kind == JoinKind.Left && !j.residual.exists(r => RowFn.drawsPerRow(r.expr)) && {
      val right = j.right.output.map(_.id).toSet
      conds.exists(c => isDeterministic(c) && rejectsNull(c, right))
    }

  /**
    * A join as the inputs and conditions of an inner join tree: its two inputs, each replaced by
    * its own inputs and conditions when it is an inner join tree (a join before the LEFT join), so
    * that [[ReorderJoins]] orders them all together, and its ON condition: its key equalities, then
    * its residual's conjuncts. A join outputs its left columns, then its right ones, as the inputs
    * do in order
    */
  private def innerTree(j: Join): (IndexedSeq[RuntimePlan], IndexedSeq[JoinCondition]) =
    def parts(p: RuntimePlan): (IndexedSeq[RuntimePlan], IndexedSeq[JoinCondition]) =
      p match
        case InnerJoins(inputs, conds) =>
          (inputs, conds)
        case other =>
          (IndexedSeq(other), IndexedSeq.empty)
    val (l, lc) = parts(j.left)
    val (r, rc) = parts(j.right)
    val keys    = j.leftKeys.lazyZip(j.rightKeys).map((a, b) => Compare(CmpOp.Eq, a.expr, b.expr))
    val on      = (keys ++ j.residual.toSeq.flatMap(e => conjuncts(e.expr))).map(e =>
      JoinCondition(BExpr(e))
    )
    (l ++ r, lc ++ rc ++ on)

  /**
    * Whether a condition is never TRUE on a row whose columns of `cols` are all NULL (the Lean
    * model's `rejectsNull`, formal/WvletFormal/Pushdown/Rule.lean): a [[strict]] condition, `c is
    * not null` for such a column `c`, an `and` with such a side, or an `or` of two such conditions
    */
  private def rejectsNull(e: VExpr, cols: Set[ColumnId]): Boolean =
    strict(e, cols) || (
      e match
        case IsNullExpr(c, true, _) =>
          isColumnOf(c, cols)
        case NotExpr(IsNullExpr(c, false, _)) =>
          isColumnOf(c, cols)
        case AndExpr(a, b) =>
          rejectsNull(a, cols) || rejectsNull(b, cols)
        case OrExpr(a, b) =>
          rejectsNull(a, cols) && rejectsNull(b, cols)
        case _ =>
          false
    )

  /**
    * Whether a condition is NULL on every row whose columns of `cols` are all NULL: a comparison
    * with such a column as an operand, IN or NOT IN testing such a column over at least one value
    * (over none, IN is FALSE and NOT IN TRUE), and `not`, `and`, `or` of such conditions
    */
  private def strict(e: VExpr, cols: Set[ColumnId]): Boolean =
    e match
      case Compare(_, a, b) =>
        isColumnOf(a, cols) || isColumnOf(b, cols)
      case InList(c, values, hasNullValue, _, _, _) =>
        isColumnOf(c, cols) && (values.nonEmpty || hasNullValue)
      case NotExpr(c) =>
        strict(c, cols)
      case AndExpr(a, b) =>
        strict(a, cols) && strict(b, cols)
      case OrExpr(a, b) =>
        strict(a, cols) && strict(b, cols)
      case _ =>
        false

  /** A column of `cols`, possibly under casts: a cast of NULL is NULL */
  private def isColumnOf(e: VExpr, cols: Set[ColumnId]): Boolean =
    e match
      case c: ColRef =>
        cols.contains(ColumnId(c.index))
      case CastExpr(c, _, _, _, _) =>
        isColumnOf(c, cols)
      case _ =>
        false

  /** `key is not null`, which a hash join already implies for both inputs' keys */
  private def isNotNullKey(e: VExpr): Boolean =
    e match
      case IsNullExpr(_: ColRef, true, _) =>
        true
      case _ =>
        false

  /** Whether a join key of type t can carry conjuncts: equal keys are equal values under `=` */
  private def carriesKey(t: PType): Boolean =
    t match
      case PType.Float64 | PType.AnyT | PType.Null | _: PType.ListT | _: PType.StructT |
          _: PType.MapT =>
        false
      case _ =>
        true

  private def castTo(e: VExpr, t: PType): VExpr =
    if e.ptype == t then
      e
    else
      CastExpr(e, t)

  /**
    * `b = constant` for each `a = constant` (a literal) and `a = b` among the conditions, when the
    * columns have the same type and no condition compares `b` to that constant yet
    */
  private def inferred(conds: IndexedSeq[JoinCondition]): Seq[JoinCondition] =
    // Classes of columns equal to each other
    val parent            = mutable.Map.empty[Int, Int]
    def find(i: Int): Int =
      val p = parent.getOrElse(i, i)
      if p == i then
        i
      else
        val root = find(p)
        parent(i) = root
        root
    val refs = mutable.Map.empty[Int, ColRef]
    conds.foreach { c =>
      c.cond.expr match
        case Compare(CmpOp.Eq, a: ColRef, b: ColRef) if a.ptype == b.ptype && a.index != b.index =>
          refs(a.index) = a
          refs(b.index) = b
          parent(find(a.index)) = find(b.index)
        case _ =>
      end match
    }
    if refs.isEmpty then
      Nil
    else
      val existing  = conds.map(c => ValueId.key(c.cond.expr)).toSet
      val constants = conds.flatMap { c =>
        if c.literals.contains(1) then
          c.cond.expr match
            case Compare(CmpOp.Eq, a: ColRef, k: Const) if refs.contains(a.index) =>
              Some(a -> k)
            case Compare(CmpOp.Eq, k: Const, a: ColRef) if refs.contains(a.index) =>
              Some(a -> k)
            case _ =>
              None
        else
          None
      }
      val added = mutable.LinkedHashMap.empty[ValueId, JoinCondition]
      constants.foreach { (a, k) =>
        refs
          .values
          .toSeq
          .sortBy(_.index)
          .filter(b => b.index != a.index && find(b.index) == find(a.index) && b.ptype == a.ptype)
          .foreach { b =>
            val e   = Compare(CmpOp.Eq, b, k)
            val key = ValueId.key(e)
            if !existing.contains(key) && !added.contains(key) then
              added(key) = JoinCondition(BExpr(e), Map(e.id -> 1))
          }
      }
      added.values.toSeq
    end if

  end inferred

  /**
    * For each deterministic `or` among the conditions of an inner join tree that reads more than
    * one of its `inputs`, and each input, the `or` over its branches of each branch's conjuncts
    * that read only that input and can't fail, when every branch has one:
    * `(p.brand = 'a' and l.qty < 10 and ...) or (p.brand = 'b' and l.qty < 20 and ...)` implies
    * `p.brand = 'a' or p.brand = 'b'` on the part input. Where the `or` is TRUE, some branch is,
    * and with it its conjuncts, so the implied condition is TRUE too; the `or` stays, so the join
    * keeps the same rows (`WvletFormal/FactorOr/Implied.lean`). [[ReorderJoins]] places each
    * implied condition on its input. A condition already among them isn't added again, and each
    * keeps the literal counts of the `or`'s sub-conditions
    */
  private def orImplied(
      conds: IndexedSeq[JoinCondition],
      inputs: IndexedSeq[RuntimePlan]
  ): Seq[JoinCondition] =
    val inputIds = inputs.map(_.output.map(_.id).toSet)
    val existing = mutable.ListBuffer.from(conds.map(_.cond.expr))
    val added    = mutable.ListBuffer.empty[JoinCondition]
    conds.foreach { c =>
      c.cond.expr match
        case o: OrExpr if isDeterministic(o) =>
          val refs     = c.cond.refs
          val branches = FactorOr.disjuncts(o).map(conjuncts(_).map(e => e -> BExpr(e).refs))
          inputIds
            .filter(ids => !refs.subsetOf(ids) && refs.exists(ids.contains))
            .foreach { ids =>
              val local = branches.map(
                _.collect {
                  case (e, r) if r.nonEmpty && r.subsetOf(ids) && Selection.isSafe(e) =>
                    e
                }
              )
              if local.forall(_.nonEmpty) then
                val e = local.map(_.reduce(AndExpr(_, _))).reduce(OrExpr(_, _))
                if !existing.exists(VExpr.equal(_, e)) then
                  existing += e
                  added += JoinCondition(BExpr(e), c.literalCounts)
            }
        case _ =>
    }
    added.toList

  end orImplied

  /** Whether a row-independent conjunct is true; one that fails to evaluate is kept as a filter */
  private def isTrue(e: VExpr): Boolean =
    e.isConstant && isDeterministic(e) && (
      try
        Kernels.scalarOf(e).contains(true)
      catch
        case NonFatal(_) =>
          false
    )

  /**
    * The conditions implied by every one of `filters`, the conditions of the readers of a shared
    * CTE over its body's columns, which the body can apply for all of them:
    *
    *   - the conjuncts every filter has, and
    *   - for each column, the `or` of each filter's conjuncts over that column alone, when every
    *     filter has one (`d_year = 2001` and `d_year = 2002` give
    *     `d_year = 2001 or d_year = 2002`).
    *
    * Conjuncts over several columns that not every filter has stay with their readers. Each reader
    * keeps its own filter, so the body only needs to keep the rows some reader keeps.
    *
    * A conjunct that can throw may be guarded by those before it in its reader (`kind = 'n' and
    * cast(s as int) > 3`). It is applied only when those are applied before it
    */
  def shared(filters: Seq[JoinCondition]): Seq[JoinCondition] =
    if filters.isEmpty then
      Nil
    else
      val written = filters.map { f =>
        conjuncts(f.cond.expr).map(c => JoinCondition(BExpr(c), f.literalCounts))
      }
      // Deterministic conjuncts compare by `==`, which tells row functions over other subquery
      // rows apart (tuple_in), so two readers' different conjuncts can't share one
      val common = written
        .map(_.map(_.cond.expr).filter(isDeterministic).toSet)
        .reduce(_ intersect _)
      // Whether c may fail on a row that a condition before it in its reader excludes
      def mayFail(c: JoinCondition, reader: Seq[JoinCondition], applied: Seq[JoinCondition]) =
        !Selection.isSafe(c.cond.expr) &&
          !reader
            .takeWhile(_.cond.expr != c.cond.expr)
            .forall(g => applied.exists(_.cond.expr == g.cond.expr))
      val inAll =
        written
          .head
          .foldLeft(List.empty[JoinCondition]) { (applied, c) =>
            if common.contains(c.cond.expr) && !written.exists(mayFail(c, _, applied)) then
              applied :+ c
            else
              applied
          }
      val columns = written
        .flatten
        .filter(c => isDeterministic(c.cond.expr))
        .flatMap(_.cond.refs)
        .distinct
        .sortBy(_.value)
      val perColumn = columns.flatMap { col =>
        val parts = written.map { reader =>
          reader.foldLeft(List.empty[JoinCondition]) { (part, c) =>
            val e = c.cond.expr
            if !common.contains(e) && isDeterministic(e) && c.cond.refs == Set(col) &&
              !mayFail(c, reader, inAll ++ part)
            then
              part :+ c
            else
              part
          }
        }
        if parts.exists(_.isEmpty) then
          None
        else
          // One disjunct per distinct conjunction, in reader order
          val disjuncts = parts
            .map(cs => cs.map(_.cond.expr).reduce(AndExpr(_, _)) -> cs)
            .distinctBy(_._1)
          val e      = disjuncts.map(_._1).reduce(OrExpr(_, _))
          val counts = disjuncts.flatMap(_._2.flatMap(_.literalCounts)).toMap
          Some(JoinCondition(BExpr(e), counts))
      }
      inAll ++ perColumn

  private[engine] def isDeterministic(e: VExpr): Boolean =
    e match
      case f: RowFn if f.isVolatile =>
        false
      case _: UserFunctionExpr =>
        // Opaque: never moved, even when declared deterministic
        false
      case other =>
        other.children.forall(isDeterministic)

  /** The conjuncts of a condition, as [[FactorOr]] splits them */
  private def conjuncts(e: VExpr): List[VExpr] = FactorOr.conjuncts(e)

  /**
    * The literal counts of a rewritten condition: the counts of `from`'s `and`/`or` sub-conditions,
    * keyed by the ids of the matching sub-conditions of `to`
    */
  private[engine] def remapCounts(
      from: VExpr,
      to: VExpr,
      counts: Map[ExprId, Int]
  ): Map[ExprId, Int] =
    val b                                  = Map.newBuilder[ExprId, Int]
    def loop(from: VExpr, to: VExpr): Unit =
      (from, to) match
        case (AndExpr(l, r), AndExpr(l2, r2)) =>
          loop(l, l2)
          loop(r, r2)
        case (OrExpr(l, r), OrExpr(l2, r2)) =>
          loop(l, l2)
          loop(r, r2)
        case _ =>
          counts.get(from.id).foreach(n => b += to.id -> n)
    loop(from, to)
    b.result()

end PushDownFilters
