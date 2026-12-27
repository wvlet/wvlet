/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.engine.runtime

import wvlet.lang.engine.expr.ColRef
import wvlet.lang.engine.expr.Const
import wvlet.lang.engine.expr.VExpr
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.PType

/**
  * Answers `min` and `max` of columns over a whole table from metadata: an aggregation without keys
  * that computes only those, straight over a scan without a filter whose source knows the exact
  * range of every column, becomes one row of constants. It runs after [[PruneColumns]] and before
  * filters move into scans.
  */
object FooterMinMax extends Pass:
  import RuntimePlan.*

  override def name: String = Optimization.FooterMinMax.name

  /** One row of no column, the same for every plan so that equal plans stay equal */
  private val OneRow = Values(IndexedSeq.empty, Batch.ofRows(1))

  override def run(p: RuntimePlan, ctx: OptimizerContext): RuntimePlan =
    if ctx.options.isEnabled(Optimization.FooterMinMax) then
      rewrite(p, ctx)
    else
      p

  private def rewrite(p: RuntimePlan, ctx: OptimizerContext): RuntimePlan =
    val constants =
      p match
        case Aggregate(child, keys, calls, _) if keys.isEmpty && calls.nonEmpty =>
          constantsOf(child, calls)
        case _ =>
          None
    constants match
      case Some(values) =>
        ctx.fired(name)
        Project(OneRow, values.map(BExpr(_)).toIndexedSeq, p.output)
      case None =>
        p.withChildren(p.children.map(rewrite(_, ctx)))

  // Every call's column is found, and has a type with ranges, before any footer is read
  private def constantsOf(child: RuntimePlan, calls: Seq[AggregateCall]): Option[Seq[VExpr]] =
    val columns = calls.map(c => rangeOfColumn(c).flatMap(columnOf(child, _)))
    if columns.forall(_.isDefined) then
      val ranges =
        columns
          .flatten
          .distinct
          .iterator
          .map((s, i) => (s, i) -> s.source.exactRange(s.sourceColumnName(i)))
          .takeWhile(_._2.isDefined)
          .toMap
      val values = calls
        .zip(columns.flatten)
        .flatMap { case (call, (s, i)) =>
          ranges
            .get((s, i))
            .flatten
            .map { (min, max) =>
              val t = s.columns(i).ptype
              val v =
                if isMin(call) then
                  min
                else
                  max
              Const(
                if t == PType.Int64 then
                  v
                else
                  // Dates are epoch days
                  v.toInt
                ,
                t
              )
            }
        }
      Option.when(values.size == calls.size)(values)
    else
      None
    end if

  end constantsOf

  private def isMin(c: AggregateCall): Boolean = c.name.equalsIgnoreCase("min")

  // The id of the column whose min or max `c` is
  private def rangeOfColumn(c: AggregateCall): Option[Int] =
    if (isMin(c) || c.name.equalsIgnoreCase("max")) && c.filter.isEmpty && c.order.isEmpty &&
      c.args.size == 1
    then
      c.args.head.expr match
        case r: ColRef =>
          Some(r.index)
        case _ =>
          None
    else
      None

  /** The scan, read whole, and the position of its column that `p` returns as the column `id` */
  private def columnOf(p: RuntimePlan, id: Int): Option[(Scan, Int)] =
    p match
      case Project(child, exprs, columns) =>
        exprs
          .lift(columns.indexWhere(_.id.value == id))
          .map(_.expr)
          .collect { case r: ColRef =>
            r.index
          }
          .flatMap(columnOf(child, _))
      case s @ Scan(_, columns, _, None) =>
        val i = columns.indexWhere(_.id.value == id)
        Option.when(i >= 0 && hasRange(columns(i).ptype))((s, i))
      case _ =>
        None

  private def hasRange(t: PType): Boolean =
    t match
      case PType.Int32 | PType.Int64 | PType.Date =>
        true
      case _ =>
        false

end FooterMinMax
