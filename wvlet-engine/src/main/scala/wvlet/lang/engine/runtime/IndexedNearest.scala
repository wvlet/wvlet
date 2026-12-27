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

import wvlet.lang.engine.catalog.lstore.VectorIndexLookup
import wvlet.lang.engine.exec.NearestIndexOp
import wvlet.lang.engine.expr.ColRef
import wvlet.lang.engine.runtime.RuntimePlan.*
import wvlet.lang.lstore.index.VectorMetric

/**
  * The plans of `nearest` that a vector index can answer: over a scan, its filter, and its columns
  */
private[engine] object IndexedNearest:
  /** The scan below `p`, its filter, and which of the scan's column ids an id of `p` is */
  def trace(p: RuntimePlan): Option[(Scan, Option[BExpr], Int => Option[Int])] =
    p match
      case s: Scan =>
        Some((s, None, Some(_)))
      case Filter(s: Scan, cond, _) =>
        Some((s, Some(cond), Some(_)))
      case Project(child, exprs, columns) =>
        trace(child).map { (s, cond, idOf) =>
          (
            s,
            cond,
            id =>
              columns.indexWhere(_.id.value == id) match
                case -1 =>
                  None
                case i =>
                  exprs(i).expr match
                    case c: ColRef =>
                      idOf(c.index)
                    case _ =>
                      None
          )
        }
      case _ =>
        None

  /** Whether the table that `n` searches declares an index for it. It may have no segment yet */
  def hasIndex(n: Nearest): Boolean =
    n.spec.query != null && n.spec.k <= NearestIndexOp.MaxK && {
      val found =
        for
          (s, _, idOf) <- trace(n.child)
          metric       <- VectorMetric.of(n.spec.metric.name)
          case vector: ColRef <- Some(n.vector.expr)
          id <- idOf(vector.index)
          at = s.columns.indexWhere(_.id.value == id)
          if at >= 0
        yield VectorIndexLookup.isDeclared(
          s.source,
          s.source.schema(s.read.fold(at)(_(at))).name,
          metric
        )
      found.contains(true)
    }

end IndexedNearest
