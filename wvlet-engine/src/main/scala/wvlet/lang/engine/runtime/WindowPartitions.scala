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

import wvlet.lang.engine.expr.AndExpr
import wvlet.lang.engine.expr.Arith
import wvlet.lang.engine.expr.ArithOp
import wvlet.lang.engine.expr.CastExpr
import wvlet.lang.engine.expr.CmpOp
import wvlet.lang.engine.expr.ColRef
import wvlet.lang.engine.expr.Compare
import wvlet.lang.engine.expr.Const
import wvlet.lang.engine.expr.DateBucket
import wvlet.lang.engine.expr.IsNullExpr
import wvlet.lang.engine.expr.OrExpr
import wvlet.lang.engine.expr.RowFn
import wvlet.lang.engine.expr.ScalarFunctions
import wvlet.lang.engine.expr.VExpr
import wvlet.lang.engine.plan.VExprs
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.ValueOps

import scala.util.control.NonFatal

/**
  * What the PARTITION BY keys of a window say about its rows (`window_partition_filters`): a filter
  * whose value is the same for every row of a partition removes whole partitions, so it may run
  * below the window, and the window values of the kept rows stay the same. Partition Analysis of
  * Lindner et al., "Window Function Optimization" (PVLDB 19(11)), Equivalences 7 and 8; modeled in
  * `formal/WvletFormal/WindowFilter/`
  */
private[runtime] class WindowPartitions(w: RuntimePlan.Window):
  import WindowPartitions.*

  // Every call's partition keys over the columns below the projections under the window, so that
  // `year(d) as y` partitioned by y is known as a bucket of d
  private val keys: Seq[Seq[VExpr]] = w
    .calls
    .map(_.partitionBy.map(k => origin(w.child, k.expr)).filter(PushDownFilters.isDeterministic))

  private def inEvery(f: Seq[VExpr] => Boolean): Boolean = keys.nonEmpty && keys.forall(f)

  // The unique keys (without NULLs) the scans below declare, traced once and only when a conjunct asks
  private lazy val lineage = DependentGroupKeys.columnsBelow(w.child)

  /**
    * Whether every row of a partition, of each call, has the same value of `e`, an expression over
    * the window's input
    */
  def determines(e: VExpr): Boolean =
    val refs = BExpr(e).refs
    refs.nonEmpty && PushDownFilters.isDeterministic(e) &&
    refs.subsetOf(w.child.output.map(_.id).toSet) && {
      val o = origin(w.child, e)
      (PushDownFilters.isDeterministic(o) && inEvery(ks => covered(o, ks))) ||
      lineage.exists { l =>
        w.calls.forall(c => c.partitionColumns.nonEmpty && l.determines(c.partitionColumns, refs))
      }
    }

  private def covered(e: VExpr, ks: Seq[VExpr]): Boolean =
    val here =
      e match
        // Floating-point keys group -0.0 with 0.0, which `atan2(x, -1)` tells apart
        case _ if !EqualKeys.isExact(e.ptype) =>
          false
        case r: ColRef =>
          ks.exists(k => injectiveIn(k).contains(r.index))
        case _ =>
          ks.exists(VExpr.equal(_, e)) ||
          bucketOf(e).exists(b => ks.exists(k => bucketOf(k).exists(_.determines(b))))
    here || e.isConstant || (e.children.nonEmpty && e.children.forall(covered(_, ks)))

  /**
    * The conditions implied by `e`, a comparison of a date or timestamp column with a constant,
    * that [[determines]] accepts: when every call partitions by the same bucket of the column
    * (`year(d)`, `date_trunc('month', d)`, `cast(ts as date)`), `d >= date '2020-02-15'` implies `d
    * >= date '2020-01-01'`, the start of its bucket. The bounds are on the column itself, so they
    * can't throw and prune row groups
    */
  def implied(e: VExpr): Seq[VExpr] =
    e match
      case AndExpr(l, r) =>
        // `between` is one conjunct
        implied(l) ++ implied(r)
      case _ =>
        impliedBy(e)

  private def impliedBy(e: VExpr): Seq[VExpr] =
    comparison(e) match
      case Some((op, col, c)) if w.child.output.exists(_.id.value == col.index) =>
        origin(w.child, col) match
          case base: ColRef =>
            val buckets   = keys.map(_.flatMap(bucketOf).filter(_.column.index == base.index))
            val withNulls = buckets.flatten.filter(_.isPart).map(_.unit).toSet
            val units     = buckets.map(_.map(_.unit)).reduceOption(_ intersect _).getOrElse(Nil)
            // The finest common bucket implies the tightest bounds
            units
              .sortBy(u => unitOrder.indexOf(u))
              .headOption
              .toSeq
              .flatMap(u => bounds(op, col, c, u, withNulls(u)))
          case _ =>
            Nil
      case _ =>
        Nil

end WindowPartitions

private[runtime] object WindowPartitions:
  import RuntimePlan.*

  private val unitOrder = IndexedSeq(
    "second",
    "minute",
    "hour",
    "day",
    "week",
    "month",
    "quarter",
    "year"
  )

  /**
    * Whether each bucket of `fine` lies in one bucket of `coarse`. A week can span two months,
    * quarters, or years
    */
  private def nests(fine: String, coarse: String): Boolean =
    fine == coarse || (
      unitOrder.contains(fine) && unitOrder.contains(coarse) && fine != "week" &&
        unitOrder.indexOf(fine) < unitOrder.indexOf(coarse)
    )

  /** An expression over the output of p, over the columns below p's filters and projections */
  def origin(p: RuntimePlan, e: VExpr): VExpr =
    p match
      case Filter(child, _, _) =>
        origin(child, e)
      case Project(child, exprs, columns) =>
        val byId = columns.indices.map(i => columns(i).id.value -> exprs(i).expr).toMap
        if BExpr(e).refs.forall(id => byId.contains(id.value)) &&
          !PushDownFilters.repeatsTooMuch(e, r => byId(r.index))
        then
          origin(child, VExprs.mapRefs(e, r => byId(r.index)))
        else
          e
      case _ =>
        e

  /** The column whose value the value of `e` determines: a column, `x + c`, or a lossless cast */
  private def injectiveIn(e: VExpr): Option[Int] =
    e match
      case c: ColRef =>
        Some(c.index)
      case CastExpr(x, PType.Int64, false, _, _) if x.ptype == PType.Int32 =>
        injectiveIn(x)
      case Arith(ArithOp.Add, x, c: Const, PType.Int32 | PType.Int64) if c.value != null =>
        integer(x)
      case Arith(ArithOp.Add, c: Const, x, PType.Int32 | PType.Int64) if c.value != null =>
        integer(x)
      case Arith(ArithOp.Sub, x, c: Const, PType.Int32 | PType.Int64) if c.value != null =>
        integer(x)
      case _ =>
        None

  private def integer(e: VExpr): Option[Int] =
    e.ptype match
      case PType.Int32 | PType.Int64 =>
        injectiveIn(e)
      case _ =>
        None

  /**
    * A calendar bucket of a date or timestamp column. With `isPart` the infinite dates have no
    * bucket: they are in the partition of NULL ([[DateBucket.isPart]])
    */
  private case class Bucket(column: ColRef, unit: String, isPart: Boolean):
    /** Whether rows with the same bucket here have the same one of `b` */
    def determines(b: Bucket): Boolean =
      column == b.column && nests(unit, b.unit) && (!isPart || b.isPart)

  private def bucketOf(e: VExpr): Option[Bucket] =
    e match
      case RowFn(_, Seq(c: ColRef), _, b: DateBucket, _, _)
          if isDate(c.ptype) && unitOrder.contains(b.unit) &&
            (c.ptype != PType.Date || unitOrder.indexOf(b.unit) >= unitOrder.indexOf("day")) =>
        Some(Bucket(c, b.unit, b.isPart))
      case CastExpr(c: ColRef, PType.Date, false, _, _) if c.ptype == PType.Timestamp =>
        Some(Bucket(c, "day", isPart = false))
      case _ =>
        None

  private def isDate(t: PType): Boolean =
    t == PType.Date || t == PType.Timestamp || t == PType.TimestampTz

  /** `column op constant`, whichever side the column is written on */
  private def comparison(e: VExpr): Option[(CmpOp, ColRef, Const)] =
    e match
      case Compare(op, c: ColRef, k: Const) if k.value != null && k.ptype == c.ptype =>
        Some((op, c, k))
      case Compare(op, k: Const, c: ColRef) if k.value != null && k.ptype == c.ptype =>
        Some((op.flip, c, k))
      case _ =>
        None

  /**
    * The bounds of the buckets of `unit` that hold a value for which `col op c` is true. With
    * `withNulls`, an infinite date is in the partition of NULL: a comparison that it passes keeps
    * that partition too
    */
  private def bounds(
      op: CmpOp,
      col: ColRef,
      c: Const,
      unit: String,
      withNulls: Boolean
  ): Seq[VExpr] =
    if !isDate(col.ptype) then
      Nil
    else
      try
        val days  = col.ptype == PType.Date
        val v     = c.value.asInstanceOf[Number].longValue
        val start =
          ScalarFunctions.dateTrunc(unit, col.ptype, c.value).asInstanceOf[Number].longValue
        val end =
          ScalarFunctions.addInterval(
            col.ptype,
            ScalarFunctions.dateTrunc(unit, col.ptype, c.value),
            unit,
            1
          ) match
            // DATE + INTERVAL is a timestamp
            case i: Int =>
              i.toLong
            case n: Number =>
              if days then
                Math.floorDiv(n.longValue, ValueOps.MicrosPerDay)
              else
                n.longValue
        def const(x: Long): Const =
          if days then
            Const(Math.toIntExact(x), col.ptype)
          else
            Const(x, col.ptype)
        val from     = Compare(CmpOp.Ge, col, const(start))
        val to       = Compare(CmpOp.Lt, col, const(end))
        val infinity =
          if days then
            Int.MaxValue.toLong
          else
            Long.MaxValue
        def orNulls(bound: VExpr, other: => VExpr): VExpr =
          if withNulls then
            OrExpr(OrExpr(bound, other), IsNullExpr(col, negate = false))
          else
            bound
        if start > v || end <= v then
          // Overflow at the ends of the type's range
          Nil
        else
          op match
            case CmpOp.Ge | CmpOp.Gt =>
              Seq(orNulls(from, Compare(CmpOp.Le, col, const(-infinity))))
            case CmpOp.Le =>
              Seq(orNulls(to, Compare(CmpOp.Ge, col, const(infinity))))
            case CmpOp.Lt =>
              val last =
                if start == v then
                  Compare(CmpOp.Lt, col, c)
                else
                  to
              Seq(orNulls(last, Compare(CmpOp.Ge, col, const(infinity))))
            case CmpOp.Eq =>
              Seq(from, to)
            case _ =>
              Nil
      catch
        case NonFatal(_) =>
          Nil

end WindowPartitions
