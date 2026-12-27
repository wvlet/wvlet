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

import wvlet.lang.engine.exec.MergeJoinOp
import wvlet.lang.engine.expr.ColRef

/**
  * Which joins run as merge joins (`merge_join`): equi-joins of a kind [[MergeJoinOp]] runs, with a
  * pair of keys that are columns of the same integer or date type that both inputs emit in order,
  * and whose hash build is estimated at least `minBuildRows` ([[MergeJoinOp.MinBuildRows]] by
  * default)
  */
object MergeJoins:
  import RuntimePlan.*

  /**
    * The position of the key pair that j merges on, which [[MergeJoinOp]] takes first: the first
    * pair, or with `anyKey` (`merge_join_any_key`) the first pair both inputs are sorted on. Inputs
    * that a distributed exchange's producers sorted for the merge
    * ([[wvlet.lang.engine.catalog.TableSource.mergeOrdered]]) merge at any size
    */
  def key(j: Join, anyKey: Boolean, minBuildRows: Double = MergeJoinOp.MinBuildRows): Option[Int] =
    if !MergeJoinOp.supports(j.kind) || j.leftKeys.isEmpty then
      None
    else
      val candidates =
        if anyKey then
          j.leftKeys.indices
        else
          Seq(0)
      candidates
        .find { i =>
          val (l, r) = (j.leftKeys(i), j.rightKeys(i))
          l.ptype == r.ptype && MergeJoinOp.supportsKey(l.ptype) && sortedOn(j.left, l) &&
          sortedOn(j.right, r)
        }
        .filter(i =>
          traced(j.left, j.leftKeys(i))(_.mergeOrdered(_)) &&
            traced(j.right, j.rightKeys(i))(_.mergeOrdered(_)) ||
            Stats.rows(
              if j.buildLeft then
                j.left
              else
                j.right
            ) >= minBuildRows
        )

  /**
    * Whether p emits its rows in non-decreasing order of `key`: a scan of a source sorted on the
    * column ([[wvlet.lang.engine.catalog.TableSource.sortedOn]]) under filters and projections that
    * keep the column. A parallel scan emits its parts in order
    */
  def sortedOn(p: RuntimePlan, key: BExpr): Boolean = traced(p, key)(_.sortedOn(_))

  /**
    * Whether `key` is a column of a scan under filters and projections that keep it, whose source
    * and column name pass `test`
    */
  private def traced(p: RuntimePlan, key: BExpr)(
      test: (wvlet.lang.engine.catalog.TableSource, String) => Boolean
  ): Boolean = scanColumn(p, key).exists((s, c) => test(s.source, c))

  /**
    * The scan and its source column that `key` is, under filters and projections that keep it, and
    * under other operators as `through` traces column `id` of one with the given trace; None when
    * the key is computed or comes from another operator
    */
  def scanColumn(
      p: RuntimePlan,
      key: BExpr,
      through: (RuntimePlan, ColumnId, (RuntimePlan, ColumnId) => Option[(Scan, String)]) => Option[
        (Scan, String)
      ] = (_, _, _) => None
  ): Option[(Scan, String)] =
    def trace(p: RuntimePlan, id: ColumnId): Option[(Scan, String)] =
      p match
        case s: Scan =>
          val i = s.columns.indexWhere(_.id == id)
          Option.when(i >= 0)(s -> s.sourceColumnName(i))
        case Filter(child, _, _) =>
          trace(child, id)
        case Project(child, exprs, columns) =>
          val i = columns.indexWhere(_.id == id)
          if i < 0 then
            None
          else
            exprs(i).expr match
              case c: ColRef =>
                trace(child, ColumnId(c.index))
              case _ =>
                None
        case other =>
          through(other, id, trace)
    key.expr match
      case c: ColRef =>
        trace(p, ColumnId(c.index))
      case _ =>
        None

  end scanColumn

end MergeJoins
