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
package wvlet.lang.engine.exec

import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.*

import java.util.concurrent.atomic.AtomicLong

/**
  * Drops the groups of a spilled aggregation that the filter above it would drop, as each spill
  * file is aggregated (`filter_spilled_groups`). The pipeline above reads the aggregation through a
  * [[BreakerSource]], which holds its whole output, uncounted: TPC-DS q23 at SF100 without declared
  * keys held 7.3 GB of 79M groups, of which its HAVING keeps 6%.
  *
  * The filter stays where it is and tests the kept groups again, so the plan is the same and an
  * aggregation that doesn't spill runs as without this. Only conditions of the forms listed in
  * [[movable]] are taken: testing a row twice must give the same answer, and testing it can't fail.
  */
private[engine] object SpilledGroupFilter:
  /** Groups of spilled aggregations kept and dropped here (for tests and benchmarks) */
  private[engine] val groupsKept    = AtomicLong(0L)
  private[engine] val groupsDropped = AtomicLong(0L)

  private def scalar(t: PType): Boolean =
    t match
      case PType.AnyT | PType.Null | _: PType.ListT | _: PType.StructT | _: PType.MapT =>
        false
      case _ =>
        true

  private def number(t: PType): Boolean =
    t match
      case PType.Int32 | PType.Int64 | PType.Float64 | _: PType.Decimal =>
        true
      case _ =>
        false

  /** Whether e, a value, reads its input only and can't fail */
  private def movableValue(e: VExpr): Boolean =
    e match
      case c: ColRef =>
        scalar(c.ptype)
      case c: Const =>
        scalar(c.ptype) && c.value != null
      case c: CastExpr =>
        // Every number has a double
        c.ptype == PType.Float64 && number(c.child.ptype) && movableValue(c.child)
      case Arith(ArithOp.Add | ArithOp.Sub | ArithOp.Mul, l, r, PType.Float64) =>
        // Doubles don't overflow into an error; integers and decimals do
        l.ptype == PType.Float64 && r.ptype == PType.Float64 && movableValue(l) && movableValue(r)
      case _ =>
        false

  /** Whether the condition is made of forms known to be deterministic and not to fail */
  def movable(e: VExpr): Boolean =
    e match
      case AndExpr(l, r) =>
        movable(l) && movable(r)
      case OrExpr(l, r) =>
        movable(l) && movable(r)
      case NotExpr(c) =>
        movable(c)
      case c: CompiledExpr =>
        movable(c.tree)
      case c: Compare =>
        c.left.ptype == c.right.ptype && movableValue(c.left) && movableValue(c.right)
      case c: IsNullExpr =>
        movableValue(c.child)
      case c: InList =>
        movableValue(c.child)
      case _ =>
        false

  /** The movable condition e with each column i replaced by `columns(i)`, if all are columns */
  private def over(e: VExpr, columns: IndexedSeq[VExpr]): Option[VExpr] =
    def two(l: VExpr, r: VExpr)(f: (VExpr, VExpr) => VExpr): Option[VExpr] =
      for
        a <- over(l, columns)
        b <- over(r, columns)
      yield f(a, b)
    e match
      case c: ColRef =>
        columns
          .lift(c.index)
          .collect {
            case x: ColRef if x.ptype == c.ptype =>
              x
          }
      case c: Const =>
        Some(c)
      case c: CastExpr =>
        over(c.child, columns).map(x => c.copy(child = x))
      case a: Arith =>
        two(a.left, a.right)((l, r) => a.copy(left = l, right = r))
      case AndExpr(l, r) =>
        two(l, r)(AndExpr(_, _))
      case OrExpr(l, r) =>
        two(l, r)(OrExpr(_, _))
      case NotExpr(c) =>
        over(c, columns).map(NotExpr(_))
      case c: CompiledExpr =>
        over(c.tree, columns).map(CompiledExpr(_))
      case c: Compare =>
        two(c.left, c.right)((l, r) => c.copy(left = l, right = r))
      case c: IsNullExpr =>
        // Over the groups, which aren't deferred
        over(c.child, columns).map(x => IsNullExpr(x, c.negate))
      case c: InList =>
        over(c.child, columns).map(x => c.copy(child = x))
      case _ =>
        None
    end match

  end over

  /** The condition over the input of the column selections between `op` and an aggregation */
  private def belowSelections(cond: VExpr, op: Operator): Option[VExpr] =
    op match
      case p: ProjectOp =>
        over(cond, p.exprs).flatMap(belowSelections(_, p.child))
      case a: HashAggOp if a.keys.nonEmpty =>
        Some(cond)
      case _ =>
        None

  /**
    * Give the condition of `f`, a filter with nothing but column selections between it and the
    * aggregation that `scan` reads, to the partitioned aggregation that computes the groups
    */
  def install(f: FilterOp, scan: ScanOp): Unit =
    def give(cond: VExpr, op: Operator): Unit =
      op match
        case p: ProjectOp =>
          over(cond, p.exprs).foreach(give(_, p.child))
        case a: PartitionedAggOp =>
          a.withGroupFilter(cond)
        case _ =>
    scan.source match
      case b: BreakerSource if movable(f.cond) =>
        belowSelections(f.cond, f.child).foreach(give(_, b.op))
      case _ =>

  /** The rows of each batch that pass, copied so that the dropped rows are garbage */
  def keep(cond: VExpr, batches: Seq[Batch]): Seq[Batch] =
    val out = batches.map { b =>
      val idx  = b.maskPositions(Kernels.trueMask(cond.eval(b)))
      val kept =
        if idx == null then
          b
        else
          b.gather(idx, idx.length)
      groupsKept.addAndGet(kept.size)
      groupsDropped.addAndGet(b.size - kept.size)
      kept
    }
    out.filter(_.size > 0)

end SpilledGroupFilter
