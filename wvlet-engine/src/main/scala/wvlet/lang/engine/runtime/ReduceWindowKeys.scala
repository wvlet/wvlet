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
import wvlet.lang.engine.expr.CmpOp
import wvlet.lang.engine.expr.ColRef
import wvlet.lang.engine.expr.Compare
import wvlet.lang.engine.expr.Const
import wvlet.lang.engine.expr.VExpr
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.vector.PType

import scala.collection.mutable

/**
  * Drops the PARTITION BY and ORDER BY keys of window calls that can't change the result
  * (`reduce_window_keys`): Equivalences 1 to 3 of Lindner et al., "Window Function Optimization"
  * (PVLDB 19(11)). A key is dropped when the other partition keys (or, for a sort key, the
  * partition keys and the sort keys before it) determine it: a constant, a column a filter below
  * equates with a constant, a repeated key, an expression over known columns, or a column that a
  * declared unique key without NULLs determines ([[DependentGroupKeys]]). A ranking call keeps at
  * least one sort key, which `window_top_n` needs.
  *
  * The window's columns and rows stay the same, so it runs after the passes that read partition
  * keys.
  */
object ReduceWindowKeys extends Pass:
  import RuntimePlan.*

  override def name: String = Optimization.ReduceWindowKeys.name

  override def run(p: RuntimePlan, ctx: OptimizerContext): RuntimePlan =
    if ctx.options.isEnabled(Optimization.ReduceWindowKeys) then
      walk(p, ctx)
    else
      p

  private def walk(p: RuntimePlan, ctx: OptimizerContext): RuntimePlan =
    val children = p.children
    val next     = children.map(walk(_, ctx))
    val node     =
      if next.corresponds(children)(_ eq _) then
        p
      else
        p.withChildren(next)
    node match
      case w: Window =>
        val keys    = Keys(w.child)
        val reduced = w.calls.map(c => keys.reduce(c, keepsOrder = w.calls.exists(needsOrder)))
        // A window spills by the keys its calls share: they keep one
        val calls =
          if shared(reduced).isEmpty && shared(w.calls).nonEmpty then
            w.calls.lazyZip(reduced).map((c, r) => r.copy(partitionBy = c.partitionBy)).toIndexedSeq
          else
            reduced
        if calls == w.calls then
          node
        else
          ctx.fired(name)
          w.copy(calls = calls)
      case _ =>
        node

  private def shared(calls: Seq[WindowFunction]): Seq[VExpr] =
    val keys = calls.map(_.partitionBy.map(_.expr))
    keys.head.filter(k => keys.tail.forall(_.exists(VExpr.equal(_, k))))

  private class Keys(child: RuntimePlan):
    private val constant   = constants(child)
    private lazy val below = DependentGroupKeys.columnsBelow(child)

    /** Whether rows with the same values of the expressions `known` have the same value of `e` */
    private def determined(e: VExpr, known: Seq[VExpr]): Boolean =
      PushDownFilters.isDeterministic(e) && {
        val cols =
          known
            .collect {
              case r: ColRef if EqualKeys.isExact(r.ptype) =>
                ColumnId(r.index)
            }
            .toSet
        val refs = BExpr(e).refs
        known.exists(VExpr.equal(_, e)) ||
        refs.forall(r => cols.contains(r) || constant.contains(r)) ||
        (refs.nonEmpty && below.exists(_.determines(cols ++ constant, refs)))
      }

    def reduce(c: WindowFunction, keepsOrder: Boolean): WindowFunction =
      // The last keys are dropped first, so that the first of two equal keys stays
      val partition = mutable.ArrayBuffer.from(c.partitionBy)
      var i         = partition.size - 1
      while i >= 0 do
        val rest = partition.patch(i, Nil, 1).map(_.expr).toSeq
        if determined(partition(i).expr, rest) then
          partition.remove(i)
        i -= 1
      val order = mutable.ArrayBuffer.empty[OrderKey]
      // An offset of a RANGE frame reads its sort key
      val offsets = c.frame.exists(_.valueOffsets)
      c.orderBy
        .foreach { k =>
          val known = c.partitionBy.map(_.expr) ++ order.map(_.expr.expr)
          if offsets || !determined(k.expr.expr, known) then
            order += k
        }
      if order.isEmpty && c.orderBy.nonEmpty && keepsOrder then
        order += c.orderBy.head
      if partition.size == c.partitionBy.size && order.size == c.orderBy.size then
        c
      else
        c.copy(partitionBy = partition.toSeq, orderBy = order.toSeq)

  end Keys

  private def needsOrder(c: WindowFunction): Boolean =
    c.name == "row_number" || c.name == "rank" || c.name == "dense_rank"

  /** The columns of p that a filter below equates with a constant: one value in every row of p */
  private def constants(p: RuntimePlan): Set[ColumnId] =
    p match
      case Filter(child, cond, _) =>
        val equal = FactorOr
          .conjuncts(cond.expr)
          .collect {
            case Compare(CmpOp.Eq, c: ColRef, k: Const) if isExact(c, k) =>
              ColumnId(c.index)
            case Compare(CmpOp.Eq, k: Const, c: ColRef) if isExact(c, k) =>
              ColumnId(c.index)
          }
        constants(child) ++ equal
      case Project(child, exprs, columns) =>
        val in = constants(child)
        columns
          .indices
          .collect {
            case i if copiesConstant(exprs(i).expr, in) =>
              columns(i).id
          }
          .toSet
      case Join(left, right, kind, _, _, _, _) =>
        kind match
          case JoinKind.Inner | JoinKind.Cross =>
            constants(left) ++ constants(right)
          case JoinKind.Left | JoinKind.Semi | JoinKind.Anti =>
            constants(left)
          case JoinKind.Right =>
            constants(right)
          case _ =>
            Set.empty
      case InnerJoins(inputs, _) =>
        inputs.flatMap(constants).toSet
      case Sort(child, _, _) =>
        constants(child)
      case Limit(child, _, _) =>
        constants(child)
      case Sample(child, _) =>
        constants(child)
      case Window(child, _, _) =>
        constants(child)
      case Distinct(child) =>
        constants(child)
      case Aggregate(child, keys, _, columns) =>
        val in = constants(child)
        keys
          .indices
          .collect {
            case i if copiesConstant(keys(i).expr, in) =>
              columns(i).id
          }
          .toSet
      case _ =>
        Set.empty

  private def copiesConstant(e: VExpr, in: Set[ColumnId]): Boolean =
    e match
      case r: ColRef =>
        in.contains(ColumnId(r.index))
      case _: Const =>
        true
      case _ =>
        false

  /** Values equal to k are the same value: not floating-point, whose -0.0 equals 0.0 */
  private def isExact(c: ColRef, k: Const): Boolean =
    k.value != null && c.ptype == k.ptype && EqualKeys.isExact(c.ptype)

end ReduceWindowKeys
