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
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.Vec

/**
  * Answers `min` and `max` of columns over a whole table from metadata: when an aggregation without
  * keys computes only those, straight over a scan without a filter whose source knows the exact
  * range of every column read, the scan becomes two rows, the smallest and the largest values. It
  * runs after [[PruneColumns]], which leaves only the columns that the aggregation reads.
  */
object FooterMinMax extends Pass:
  import RuntimePlan.*

  override def name: String = Optimization.FooterMinMax.name

  override def run(p: RuntimePlan, ctx: OptimizerContext): RuntimePlan =
    if ctx.options.isEnabled(Optimization.FooterMinMax) then
      rewrite(p, ctx)
    else
      p

  private def rewrite(p: RuntimePlan, ctx: OptimizerContext): RuntimePlan =
    p match
      case Aggregate(child, keys, calls, _)
          if keys.isEmpty && calls.nonEmpty && calls.forall(isRangeOfColumn) =>
        ranges(child) match
          case Some(rows) =>
            ctx.fired(name)
            p.withChildren(Seq(rows))
          case None =>
            p.withChildren(Seq(rewrite(child, ctx)))
      case _ =>
        p.withChildren(p.children.map(rewrite(_, ctx)))

  private def isRangeOfColumn(c: AggregateCall): Boolean =
    (c.name.equalsIgnoreCase("min") || c.name.equalsIgnoreCase("max")) && c.filter.isEmpty &&
      c.order.isEmpty && c.args.size == 1 && isColumn(c.args.head)

  private def isColumn(e: BExpr): Boolean = e.expr.isInstanceOf[ColRef]

  /** `p`, a scan under projections of its columns, over the two rows of their ranges */
  private def ranges(p: RuntimePlan): Option[RuntimePlan] =
    p match
      case Project(child, exprs, _) if exprs.forall(isColumn) =>
        ranges(child).map(c => p.withChildren(Seq(c)))
      case s @ Scan(source, columns, _, None) if columns.nonEmpty =>
        val found =
          columns
            .indices
            .iterator
            .map(i => source.exactRange(s.sourceColumnName(i)))
            .takeWhile(_.isDefined)
            .flatten
            .toIndexedSeq
        Option.when(found.size == columns.size)(
          Values(
            columns,
            Batch(
              columns
                .zip(found)
                .map { case (c, (min, max)) =>
                  Vec.fromValues(c.ptype, Seq(valueOf(c.ptype, min), valueOf(c.ptype, max)))
                }
                .toArray,
              2
            )
          )
        )
      case _ =>
        None

  private def valueOf(t: PType, v: Long): Any =
    t match
      case PType.Int64 =>
        v
      case _ =>
        // Dates are epoch days
        v.toInt

end FooterMinMax
