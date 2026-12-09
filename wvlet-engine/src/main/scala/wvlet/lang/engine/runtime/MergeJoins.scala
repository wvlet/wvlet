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
  * Which joins run as merge joins (`merge_join`): equi-joins of a kind [[MergeJoinOp]] runs, whose
  * first keys are columns of the same integer or date type that both inputs emit in order, and
  * whose hash build is estimated at least [[MergeJoinOp.MinBuildRows]] rows
  */
object MergeJoins:
  import RuntimePlan.*

  def of(j: Join): Boolean =
    MergeJoinOp.supports(j.kind) && j.leftKeys.nonEmpty &&
      j.leftKeys.head.ptype == j.rightKeys.head.ptype &&
      MergeJoinOp.supportsKey(j.leftKeys.head.ptype) &&
      Stats.rows(
        if j.buildLeft then
          j.left
        else
          j.right
      ) >= MergeJoinOp.MinBuildRows && sortedOn(j.left, j.leftKeys.head) &&
      sortedOn(j.right, j.rightKeys.head)

  /**
    * Whether p emits its rows in non-decreasing order of `key`: a scan of a source sorted on the
    * column ([[wvlet.lang.engine.catalog.TableSource.sortedOn]]) under filters and projections that
    * keep the column. A parallel scan emits its parts in order
    */
  def sortedOn(p: RuntimePlan, key: BExpr): Boolean =
    def trace(p: RuntimePlan, id: ColumnId): Boolean =
      p match
        case s: Scan =>
          val i = s.columns.indexWhere(_.id == id)
          i >= 0 && s.source.sortedOn(s.sourceColumnName(i))
        case Filter(child, _, _) =>
          trace(child, id)
        case Project(child, exprs, columns) =>
          val i = columns.indexWhere(_.id == id)
          i >= 0 && (
            exprs(i).expr match
              case c: ColRef =>
                trace(child, ColumnId(c.index))
              case _ =>
                false
          )
        case _ =>
          false
    key.expr match
      case c: ColRef =>
        trace(p, ColumnId(c.index))
      case _ =>
        false

end MergeJoins
