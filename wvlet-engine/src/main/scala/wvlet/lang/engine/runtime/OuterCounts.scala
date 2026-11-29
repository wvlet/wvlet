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
  * Counts below an outer join ([[Optimization.OuterCountPushdown]]). An aggregation of counts over
  * `P ⟕ N` (or N ⟖ P) grouped by columns of the preserved side P first counts N's rows per join key
  * and joins the counts to P, as DuckDB's PARTIAL_AGGREGATE_PUSHDOWN does:
  *
  *   - `count(x)` of a column of N becomes `sum(coalesce(c, 0))`, as an unmatched P row adds none
  *   - `count(*)` becomes `sum(coalesce(n, 1))`, as an unmatched P row is one joined row
  *
  * A conjunct of the ON condition over N's columns alone filters N before it is counted. When the
  * group keys hold a declared unique key of P without NULLs ([[perRow]]) and the join keys are
  * plain columns of N, each joined row is one group, and the outer aggregation is a projection of
  * the coalesced counts: TPC-H q13 counts its orders per `o_custkey` and joins them to the
  * customers, without gathering and grouping `c_custkey` for 15M joined rows at SF10.
  *
  * It fires when N's partial groups are estimated at most 1/[[EagerAggregation.MinReduction]] of
  * its rows, and, unless each joined row is one group, at most [[EagerAggregation.MinReduction]]
  * times the outer groups. P must keep most of its rows, as [[EagerAggregation]] requires, and hold
  * most of N's keys: the join's key filter no longer reaches N's scan, so a small P (ten customers
  * of a million) would have every row of N counted.
  */
private[runtime] object OuterCounts:
  import RuntimePlan.*

  /** The rewritten aggregation, if it applies */
  def rewrite(a: Aggregate, options: OptimizerOptions, newId: () => ColumnId): Option[RuntimePlan] =
    a.child match
      case j @ Join(left, right, kind @ (JoinKind.Left | JoinKind.Right), lk, rk, residual, _)
          if lk.nonEmpty && a.keys.nonEmpty && a.calls.nonEmpty &&
            (a.keys ++ lk ++ rk ++ residual).forall(EagerAggregation.deterministic) =>
        val keepsLeft      = kind == JoinKind.Left
        val (p, n, pk, nk) =
          if keepsLeft then
            (left, right, lk, rk)
          else
            (right, left, rk, lk)
        val pIds    = p.output.map(_.id).toSet
        val nCols   = n.output.map(c => c.id -> c).toMap
        val conds   = residual.toSeq.flatMap(r => FactorOr.conjuncts(r.expr)).map(BExpr(_))
        val applies =
          a.keys.forall(_.refs.subsetOf(pIds)) &&
            a.calls.forall(c => isRowCount(c) || countedColumn(c).exists(nCols.contains)) &&
            conds.forall(c => c.refs.subsetOf(nCols.keySet) && Selection.isSafe(c.expr)) &&
            EagerAggregation.retained(p, options)
        if !applies then
          None
        else
          val in =
            if conds.isEmpty then
              n
            else
              Filter(n, BExpr(conds.map(_.expr).reduce(AndExpr(_, _))))
          val refs   = nk.flatMap(_.refs).toSet
          val groups = n.output.filter(c => refs.contains(c.id))
          val est    =
            groups.foldLeft(Option(1.0)) { (acc, c) =>
              acc.flatMap(e => EagerAggregation.distinct(in, c.id).map(d => e * math.max(1.0, d)))
            }
          val rows = Stats.treeRows(n, options) * kept(n, conds, options)
          // Few outer groups aggregate cheaply after the join: finer partial groups don't repay
          val min = EagerAggregation.MinReduction
          // The keys of P, at most its rows
          lazy val pKeys =
            pk.map(_.expr)
              .foldLeft(Option(1.0)) {
                case (acc, c: ColRef) =>
                  acc.flatMap(k =>
                    EagerAggregation.distinct(p, ColumnId(c.index)).map(d => k * math.max(1.0, d))
                  )
                case _ =>
                  None
              }
              .fold(Stats.treeRows(p, options))(math.min(_, Stats.treeRows(p, options)))
          lazy val outer = EagerAggregation.outerGroups(a)
          val reduces    = est.exists(e =>
            e * min <= rows && pKeys >= EagerAggregation.MinRetention * e &&
              (perRow(a, p, nk) || outer.forall(_ * min >= e))
          )
          Option.when(groups.nonEmpty && reduces)(push(a, j, keepsLeft, p, in, nk, groups, newId))
        end if
      case Project(join: Join, exprs, columns) if exprs.forall(_.expr.isInstanceOf[ColRef]) =>
        // A projection of plain columns: the aggregation reads the join's columns instead
        val to                = columns.map(_.id).zip(exprs.map(_.expr)).toMap
        def through(e: BExpr) = BExpr(
          wvlet.lang.engine.plan.VExprs.mapRefs(e.expr, c => to.getOrElse(ColumnId(c.index), c))
        )
        rewrite(
          Aggregate(
            join,
            a.keys.map(through),
            a.calls.map(c => c.copy(args = c.args.map(through), filter = c.filter.map(through))),
            a.columns
          ),
          options,
          newId
        )
      case _ =>
        None

  private def push(
      a: Aggregate,
      j: Join,
      keepsLeft: Boolean,
      p: RuntimePlan,
      in: RuntimePlan,
      nk: IndexedSeq[BExpr],
      groups: IndexedSeq[Column],
      newId: () => ColumnId
  ): RuntimePlan =
    val keyCols = groups.map(c => Column(newId(), c.name, c.ptype, c.qualifiers))
    val m       = groups.map(_.id).zip(keyCols).toMap
    val counts  = a.calls.map(c => Column(newId(), "__count", c.ptype))
    val pre     = Aggregate(in, groups.map(BExpr.ref), a.calls, keyCols ++ counts)
    val keys    = nk.map(EagerAggregation.remap(_, m))
    val joined  =
      if keepsLeft then
        j.copy(right = pre, rightKeys = keys, residual = None)
      else
        j.copy(left = pre, leftKeys = keys, residual = None)
    val values = a
      .calls
      .zip(counts)
      .map { (c, n) =>
        // What an unmatched row of P counts
        val unmatched =
          if isRowCount(c) then
            1L
          else
            0L
        BExpr(Coalesce(Seq(BExpr.ref(n).expr, Const(unmatched, c.ptype)), c.ptype))
      }
    if perRow(a, p, nk) then
      Project(joined, a.keys ++ values, a.columns)
    else
      val valueCols = a.calls.map(c => Column(newId(), "__count", c.ptype))
      val keyOut    = a.keys.map(k => Column(newId(), "__key", k.expr.ptype))
      Aggregate(
        Project(joined, a.keys ++ values, keyOut ++ valueCols),
        keyOut.map(BExpr.ref),
        valueCols
          .zip(a.calls)
          .map((v, c) =>
            AggregateCall("sum", Seq(BExpr.ref(v)), distinct = false, filter = None, c.ptype)
          ),
        a.columns
      )

  end push

  /**
    * The estimated fraction of n's rows the conditions keep. A NOT LIKE keeps the complement of
    * what the LIKE is estimated to keep; [[Stats.selectivity]] takes the same default for both;
    * unless sampled values estimated the two apart
    */
  private def kept(n: RuntimePlan, conds: Seq[BExpr], options: OptimizerOptions): Double =
    val (notLikes, others) = conds.partitionMap(c =>
      c.expr match
        case l: LikeExpr if l.negate =>
          Left(l)
        case NotExpr(l: LikeExpr) if !l.negate =>
          Left(l.copy(negate = true))
        case _ =>
          Right(JoinCondition(c))
    )
    def selectivity(e: VExpr) = Stats.selectivity(n, JoinCondition(BExpr(e)), options)
    Stats.conjunctionSelectivity(n, others, options) *
      notLikes
        .map { l =>
          val (like, notLike) = (selectivity(l.copy(negate = false)), selectivity(l))
          if like == notLike then
            1.0 - like
          else
            notLike
        }
        .product

  /**
    * Whether the join has one row per row of P, and each row of P is a group of its own: the group
    * keys hold a declared unique key of P without NULLs, which the rows of one group could share
    */
  private def perRow(a: Aggregate, p: RuntimePlan, nk: IndexedSeq[BExpr]): Boolean =
    nk.forall(_.expr.isInstanceOf[ColRef]) &&
      DependentGroupKeys.uniqueOn(
        p,
        a.keys
          .map(_.expr)
          .collect { case c: ColRef =>
            ColumnId(c.index)
          }
          .filter(noNulls(p, _))
      )

  /** Whether column `id` of p copies a source column known to hold no NULL */
  private def noNulls(p: RuntimePlan, id: ColumnId): Boolean =
    p match
      case s: Scan =>
        val i = s.columns.indexWhere(_.id == id)
        i >= 0 && s.source.noNulls(s.sourceColumnName(i))
      case Filter(child, _, _) =>
        noNulls(child, id)
      case Project(child, exprs, columns) =>
        columns.indexWhere(_.id == id) match
          case -1 =>
            false
          case i =>
            exprs(i).expr match
              case c: ColRef =>
                noNulls(child, ColumnId(c.index))
              case _ =>
                false
      case _ =>
        false

  private def plain(c: AggregateCall): Boolean =
    !c.distinct && c.filter.isEmpty && c.order.isEmpty && c.ptype == PType.Int64

  /** Whether `c` counts rows, whatever their values */
  private def isRowCount(c: AggregateCall): Boolean =
    val n = c.name.toLowerCase
    plain(c) && c.args.isEmpty && (n == "count" || n == "count_star")

  /** The column whose non-NULL values `c` counts */
  private def countedColumn(c: AggregateCall): Option[ColumnId] =
    c.args match
      case Seq(BExpr(r: ColRef)) if plain(c) && c.name.equalsIgnoreCase("count") =>
        Some(ColumnId(r.index))
      case _ =>
        None

end OuterCounts
