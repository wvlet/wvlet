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

import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.catalog.lstore.DeletedLogTable
import wvlet.lang.engine.catalog.lstore.FreshTable
import wvlet.lang.engine.catalog.lstore.LogTable
import wvlet.lang.engine.plan.Optimization

/**
  * Gives each scan of an L-Store table with a row-group filter ([[PushScanFilters]]) the table over
  * only the data files whose catalog statistics can match the filter ([[LogTable.pruned]]), so the
  * other files' footers are never opened. It runs after [[PushScanFilters]], and again whenever
  * that pass does: a table prunes from all files of its version every time.
  */
object PruneLogFiles extends Pass:
  import RuntimePlan.*

  override def name: String = Optimization.LogCatalogPruning.name

  override def run(p: RuntimePlan, ctx: OptimizerContext): RuntimePlan =
    if ctx.options.isEnabled(Optimization.LogCatalogPruning) then
      prune(p, ctx)
    else
      p

  private def prune(p: RuntimePlan, ctx: OptimizerContext): RuntimePlan =
    p match
      case s @ Scan(t: LogTable, _, _, Some(f)) =>
        withSource(s, t.pruned(f), ctx)
      case s @ Scan(t: DeletedLogTable, _, _, Some(f)) =>
        withSource(s, t.pruned(f), ctx)
      case s @ Scan(t: FreshTable, _, _, Some(f)) =>
        withSource(s, t.pruned(f), ctx)
      case _ =>
        p.withChildren(p.children.map(prune(_, ctx)))

  private def withSource(s: Scan, source: TableSource, ctx: OptimizerContext): RuntimePlan =
    if source eq s.source then
      s
    else
      ctx.fired(name)
      s.copy(source = source)

end PruneLogFiles
