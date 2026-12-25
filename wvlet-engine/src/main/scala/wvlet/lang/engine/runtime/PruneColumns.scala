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

import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.vector.PType

/**
  * Drops the columns no node above needs, by column id, in one top-down walk after
  * [[ReorderJoins]]. A node's needs are the columns its parent needs plus those its own expressions
  * read; projections drop the expressions nobody needs and scans read only the needed columns.
  * Aggregations drop the calls nobody needs with `prune_aggregates` (else only an any_value, with
  * `dependent_group_keys`), windows keep their calls, and the other leaves (VALUES, CTE reads) keep
  * their columns. The root keeps its output.
  *
  * The planner also runs it over a shared CTE body with the columns its readers read, so that the
  * body computes only those ([[prune]]).
  */
object PruneColumns extends Pass:
  import RuntimePlan.*

  override def name: String = Optimization.PruneColumns.name

  override def run(p: RuntimePlan, ctx: OptimizerContext): RuntimePlan =
    if ctx.options.isEnabled(Optimization.PruneColumns) then
      prune(p, p.output.map(_.id).toSet, ctx)
    else
      p

  /**
    * The plan with only the columns needed to output `needed`: its output is the output of `p`
    * without some columns not in `needed`, in the same order. `onCTE` is told the columns needed of
    * each shared CTE read, which is kept as it is
    */
  def prune(
      p: RuntimePlan,
      needed: Set[ColumnId],
      ctx: OptimizerContext,
      narrow: Boolean = false,
      onCTE: (CTERef, Set[ColumnId]) => Unit = (_, _) => ()
  ): RuntimePlan =
    p match
      case s @ Scan(_, columns, _, _) =>
        val keep = columns.indices.filter(i => needed.contains(columns(i).id))
        if keep.size == columns.size then
          p
        else
          ctx.fired(name)
          // A source that can't count its rows alone reads a column for them
          val counts = s.source.countsRows && ctx.options.isEnabled(Optimization.RowCountScans)
          s.project(
            if keep.isEmpty && !counts then
              IndexedSeq(0)
            else
              keep
          )
      case r: CTERef =>
        onCTE(r, needed)
        p
      case Values(_, _) =>
        p
      case Filter(child, cond, _) =>
        p.withChildren(Seq(prune(child, needed ++ cond.refs, ctx, narrow, onCTE)))
      case Project(child, exprs, columns) =>
        val keep = columns.indices.filter(i => needed.contains(columns(i).id))
        val c    = prune(child, keep.flatMap(i => exprs(i).refs).toSet, ctx, narrow, onCTE)
        if keep.size == columns.size then
          p.withChildren(Seq(c))
        else
          ctx.fired(name)
          Project(c, keep.map(exprs), keep.map(columns))
      case Sort(child, keys, _) =>
        p.withChildren(Seq(prune(child, needed ++ keys.flatMap(_.expr.refs), ctx, narrow, onCTE)))
      case Limit(child, _, _) =>
        p.withChildren(Seq(prune(child, needed, ctx, narrow, onCTE)))
      case Sample(child, _) =>
        p.withChildren(Seq(prune(child, needed, ctx, narrow, onCTE)))
      case Reach(child, src, dst, _, _, _, _) =>
        p.withChildren(Seq(prune(child, (src.refs ++ dst.refs).toSet, ctx, narrow, onCTE)))
      case Components(child, src, dst, _, _, _) =>
        // The output is new columns: the input needs only the endpoints
        p.withChildren(Seq(prune(child, (src.refs ++ dst.refs).toSet, ctx, narrow, onCTE)))
      case Aggregate(child, keys, calls, columns) =>
        // The groups are those of the keys, whichever calls are computed. `dependent_group_keys`
        // adds an any_value for each group key it no longer groups by
        val nk                          = keys.size
        val all                         = ctx.options.isEnabled(Optimization.PruneAggregates)
        val anyValues                   = ctx.options.isEnabled(Optimization.DependentGroupKeys)
        def droppable(c: AggregateCall) = all || (anyValues && c.name.equalsIgnoreCase("any_value"))
        val keep                        = calls
          .indices
          .filter(i => needed.contains(columns(nk + i).id) || !droppable(calls(i)))
        val reads = (keys ++ keep.flatMap(calls(_).exprs)).flatMap(_.refs).toSet
        val c     = prune(child, reads, ctx, narrow, onCTE)
        if keep.size == calls.size then
          p.withChildren(Seq(c))
        else if nk == 0 && keep.isEmpty then
          // Without keys, the row itself is still needed: a row count reads no column
          ctx.fired(name)
          Aggregate(
            c,
            keys,
            IndexedSeq(AggregateCall("count_star", Nil, false, None, PType.Int64)),
            IndexedSeq(Column(columns.head.id, "agg:count_star()", PType.Int64))
          )
        else
          ctx.fired(name)
          Aggregate(c, keys, keep.map(calls), columns.take(nk) ++ keep.map(i => columns(nk + i)))
      case Join(left, right, _, lk, rk, residual, _) =>
        val reads = needed ++ (lk ++ rk ++ residual).flatMap(_.refs)
        val j     = p.withChildren(
          Seq(prune(left, reads, ctx, narrow, onCTE), prune(right, reads, ctx, narrow, onCTE))
        )
        if narrow then
          onlyNeeded(j, needed, ctx)
        else
          j
      case AsOfJoin(left, right, _, lk, rk, lv, rv, _) =>
        val reads = needed ++ (lk ++ rk :+ lv :+ rv).flatMap(_.refs)
        val j     = p.withChildren(
          Seq(prune(left, reads, ctx, narrow, onCTE), prune(right, reads, ctx, narrow, onCTE))
        )
        if narrow then
          onlyNeeded(j, needed, ctx)
        else
          j
      case InnerJoins(inputs, conds) =>
        val reads = needed ++ conds.flatMap(_.cond.refs)
        p.withChildren(inputs.map(prune(_, reads, ctx, narrow, onCTE)))
      case Window(child, calls, _) =>
        // Every call is kept, as ColumnPruner does
        p.withChildren(
          Seq(prune(child, needed ++ calls.flatMap(_.exprs).flatMap(_.refs), ctx, narrow, onCTE))
        )
      case Unnest(child, lists, _, _, _) =>
        // Every list is kept: dropping one changes the rows
        p.withChildren(Seq(prune(child, needed ++ lists.flatMap(_.refs), ctx, narrow, onCTE)))
      case TableFunction(child, _, args, _) =>
        // Every column of the function is kept: it returns them all
        p.withChildren(Seq(prune(child, needed ++ args.flatMap(_.refs), ctx, narrow, onCTE)))
      case SearchText(child, _, texts, _, _, _, _) =>
        p.withChildren(Seq(prune(child, needed ++ texts.flatMap(_.refs), ctx, narrow, onCTE)))
      case Nearest(child, _, vector, _, _, _) =>
        p.withChildren(Seq(prune(child, needed ++ vector.refs, ctx, narrow, onCTE)))
      case Union(inputs, columns) if narrow =>
        // Column i of every input is output column i: inputs keep the positions needed above
        val keep =
          columns.indices.filter(i => needed.contains(columns(i).id)) match
            case k if k.isEmpty =>
              IndexedSeq(0)
            case k =>
              k
        val narrowed = inputs.map { in =>
          val out = keep.map(in.output(_))
          val c   = prune(in, out.map(_.id).toSet, ctx, narrow, onCTE)
          if c.output == out then
            c
          else
            Project(c, out.map(BExpr.ref), out)
        }
        if keep.size < columns.size then
          ctx.fired(name)
        Union(narrowed, keep.map(columns))
      case Union(_, _) | SetOp(_, _, _, _, _) | Distinct(_) =>
        // Set operations read whole rows of their inputs: the physical pruning narrows union
        // inputs by position after lowering
        p.withChildren(p.children.map(c => prune(c, c.output.map(_.id).toSet, ctx, narrow, onCTE)))

  // `p` with only its `needed` columns (at least one, which carries the row count)
  private def onlyNeeded(p: RuntimePlan, needed: Set[ColumnId], ctx: OptimizerContext) =
    val out  = p.output
    val keep =
      out.filter(c => needed.contains(c.id)) match
        case k if k.isEmpty =>
          out.take(1)
        case k =>
          k
    if keep.size == out.size then
      p
    else
      ctx.fired(name)
      Project(p, keep.map(BExpr.ref), keep)

end PruneColumns
