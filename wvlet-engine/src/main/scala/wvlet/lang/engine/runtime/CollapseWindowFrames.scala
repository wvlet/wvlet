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

import wvlet.lang.engine.exec.FrameSpec
import wvlet.lang.engine.expr.Arith
import wvlet.lang.engine.expr.ArithOp
import wvlet.lang.engine.expr.CastExpr
import wvlet.lang.engine.expr.ColRef
import wvlet.lang.engine.expr.Const
import wvlet.lang.engine.expr.IsNullExpr
import wvlet.lang.engine.expr.VExpr
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.vector.PType

/**
  * Replaces the window calls whose frames hold at most one row by expressions over that row
  * (`collapse_window_frames`): Frame Analysis of Lindner et al., "Window Function Optimization"
  * (PVLDB 19(11)), Equivalence 6. A frame holds only the current row when it is
  *
  *   - `rows between current row and current row`;
  *   - `range between current row and current row`, with declared unique PARTITION BY and ORDER BY
  *     columns (without NULLs) together, so that no row has a peer;
  *   - any frame over a partition of one row, whose PARTITION BY columns hold a declared unique key
  *     without NULLs. Ranking functions, lag, and lead, which read the partition and not the frame,
  *     collapse only here.
  *
  * Calls it has no exact expression for stay in the window. It runs before [[PushDownFilters]], so
  * that filters move through the projections it leaves.
  */
object CollapseWindowFrames extends Pass:
  import RuntimePlan.*

  override def name: String = Optimization.CollapseWindowFrames.name

  override def run(p: RuntimePlan, ctx: OptimizerContext): RuntimePlan =
    if ctx.options.isEnabled(Optimization.CollapseWindowFrames) then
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
        val values = w.calls.map(value(_, w.child))
        // Rankings left alone would take the streamed top-N, which can't spill as this window does
        // (`window_top_n_prefix` bounds it without streaming)
        val rest          = w.calls.indices.filter(values(_).isEmpty).map(w.calls)
        val leavesRanking =
          rest.nonEmpty && rest.forall(c => c.name == "row_number" || c.name == "rank")
        if values.forall(_.isEmpty) || leavesRanking then
          node
        else
          ctx.fired(name)
          val kept  = w.calls.indices.filter(values(_).isEmpty)
          val input =
            if kept.isEmpty then
              w.child
            else
              Window(w.child, kept.map(w.calls), kept.map(w.columns))
          val exprs =
            w.child.output.map(BExpr.ref) ++
              w.columns.indices.map(i => values(i).map(BExpr(_)).getOrElse(BExpr.ref(w.columns(i))))
          Project(input, exprs, w.output)
      case _ =>
        node

  end walk

  /** The value of a call from the current row alone, when its frame holds no other row */
  private def value(c: WindowFunction, child: RuntimePlan): Option[VExpr] =
    val single                              = uniqueBy(c.partitionBy, child)
    def holdsCurrent(f: FrameSpec): Boolean = f.start.forall(_ <= 0) && f.end.forall(_ >= 0)
    val currentRow                          = c
      .frame
      .exists(f =>
        f.start.contains(0L) && f.end.contains(0L) &&
          (f.rows || uniqueBy(c.partitionBy ++ c.orderBy.map(_.expr), child))
      )
    if c.name == "ntile" || !c.exprs.forall(e => PushDownFilters.isDeterministic(e.expr)) then
      None
    else if single && rowValue.isDefinedAt(c) then
      rowValue(c)
    else if currentRow ||
      (single && c.frame.forall(f => !f.valueOffsets && (!f.rows || holdsCurrent(f))))
    then
      frameValue(c)
    else
      None

  /**
    * Whether the plain columns among `exprs` hold a declared unique key, without NULLs, of p's rows
    */
  private def uniqueBy(exprs: Seq[BExpr], p: RuntimePlan): Boolean =
    val cols = exprs.collect { case BExpr(r: ColRef) =>
      ColumnId(r.index)
    }
    cols.nonEmpty && DependentGroupKeys.uniqueOn(p, cols)

  /** The value of a call that reads its whole partition, over a partition of one row */
  private val rowValue: PartialFunction[WindowFunction, Option[VExpr]] =
    case c if c.name == "row_number" || c.name == "rank" || c.name == "dense_rank" =>
      Some(Const(1L, PType.Int64))
    case c if c.name == "cume_dist" =>
      Some(Const(1.0, PType.Float64))
    case c if c.name == "percent_rank" =>
      Some(Const(0.0, PType.Float64))
    case c if c.name == "lag" || c.name == "lead" =>
      c.args.map(_.expr) match
        case Seq(_) =>
          Some(Const(null, c.ptype))
        case Seq(_, Const(k: (Int | Long), _)) if k.asInstanceOf[Number].longValue != 0 =>
          Some(Const(null, c.ptype))
        case Seq(_, Const(k: (Int | Long), _), d)
            if k.asInstanceOf[Number].longValue != 0 && d.ptype == c.ptype =>
          Some(d)
        case _ =>
          None

  /** The value of a call over a frame of the current row alone */
  private def frameValue(c: WindowFunction): Option[VExpr] =
    val args                          = c.args.map(_.expr)
    def same(e: VExpr): Option[VExpr] = Option.when(e.ptype == c.ptype)(e)
    // The engine's sums start from 0.0, which turns -0.0 into 0.0
    def plusZero(e: VExpr): VExpr = Arith(ArithOp.Add, Const(0.0, PType.Float64), e, PType.Float64)
    (c.name.toLowerCase, args) match
      case ("count_star", _) =>
        Some(Const(1L, PType.Int64))
      case ("count", Seq(a)) =>
        Some(CastExpr(IsNullExpr(a, negate = true), PType.Int64))
      case ("min" | "max" | "any_value" | "arbitrary" | "first" | "last", Seq(a)) =>
        same(a)
      case ("first_value" | "last_value", Seq(a)) =>
        same(a)
      case ("nth_value", Seq(a, Const(n: (Int | Long), _))) =>
        if n.asInstanceOf[Number].longValue == 1 then
          same(a)
        else
          Some(Const(null, c.ptype))
      case ("sum", Seq(a)) =>
        (a.ptype, c.ptype) match
          case (PType.Int64, PType.Int64) =>
            Some(a)
          case (PType.Int32, PType.Int64) =>
            Some(CastExpr(a, PType.Int64))
          case (d: PType.Decimal, t: PType.Decimal) if d.scale == t.scale =>
            Some(
              if d == t then
                a
              else
                CastExpr(a, t)
            )
          case (PType.Float64, PType.Float64) =>
            Some(plusZero(a))
          case _ =>
            None
      case ("avg" | "mean", Seq(a)) =>
        a.ptype match
          case PType.Int32 | PType.Int64 =>
            Some(CastExpr(a, PType.Float64))
          case PType.Float64 =>
            Some(plusZero(a))
          case _ =>
            None
      case _ =>
        None
    end match

  end frameValue

end CollapseWindowFrames
