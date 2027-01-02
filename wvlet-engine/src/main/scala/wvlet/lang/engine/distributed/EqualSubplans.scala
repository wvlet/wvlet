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
package wvlet.lang.engine.distributed

import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.runtime.*
import wvlet.lang.engine.runtime.RuntimePlan.*
import wvlet.lang.engine.vector.Schema

import scala.collection.mutable

/**
  * Equal subplans of a distributed query read from one shared CTE, so that the cluster computes
  * them once as a shared stage (`distributed_shared_subplans`, with `distributed_shared_stages`):
  * TPC-H q15 aggregates the same quarter of lineitem for its join and for its scalar subquery's
  * `max`. Subplans are equal when their [[ShareSubplans.key]]s are, and shared only when they do
  * more than read scans
  */
object EqualSubplans:
  /** `plan` with each subplan equal to another, topmost first, read from one shared CTE */
  def share(plan: RuntimePlan): RuntimePlan =
    val counts                      = mutable.HashMap.empty[Any, Int]
    def visit(p: RuntimePlan): Unit =
      keyOf(p).foreach(k => counts(k) = counts.getOrElse(k, 0) + 1)
      p.children.foreach(visit)
    visit(plan)
    if !counts.valuesIterator.exists(_ > 1) then
      plan
    else
      val ctes                                 = mutable.HashMap.empty[Any, Shared]
      def rewrite(p: RuntimePlan): RuntimePlan =
        keyOf(p).filter(counts(_) > 1) match
          case Some(k) =>
            CTERef(ctes.getOrElseUpdate(k, Shared(s"equal_${ctes.size}", p)), p.output)
          case None =>
            p.withChildren(p.children.map(rewrite))
      rewrite(plan)

  // Keyed with their shared reads inlined: the planner shares equal scans as CTEs, which keys only
  // compare by reference
  private def keyOf(p: RuntimePlan): Option[Any] =
    if onlyScans(p) then
      None
    else
      inlined(p).flatMap(ShareSubplans.key)

  // CTEs that read each other twice would double the plan at each level
  private val MaxInlinedNodes = 10_000

  /** `p` with its shared reads inlined, unless that gives more than [[MaxInlinedNodes]] nodes */
  private def inlined(p: RuntimePlan): Option[RuntimePlan] =
    var nodes                               = 0
    def expand(p: RuntimePlan): RuntimePlan =
      nodes += 1
      if nodes > MaxInlinedNodes then
        p
      else
        p match
          case CTERef(cte, columns) =>
            val body = expand(cte.body)
            Project(body, columns.indices.map(i => BExpr.ref(body.output(i))), columns)
          case other =>
            other.withChildren(other.children.map(expand))
    val plan = expand(p)
    Option.when(nodes <= MaxInlinedNodes)(plan)

  private def onlyScans(p: RuntimePlan): Boolean = StageCutter.onlyScans(p, throughCTEs = true)

  // Read only as a shared stage of the cluster, never by a local operator
  private final class Shared(val name: String, val body: RuntimePlan) extends SharedCTE:
    def reader(schema: Schema, filter: Option[JoinCondition], setContext: Boolean): Operator =
      throw IllegalStateException(s"${name} is read as a shared stage only")

end EqualSubplans
