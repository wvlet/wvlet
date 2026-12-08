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
import wvlet.lang.engine.runtime.PlanAccelerator
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.vector.*

/**
  * Runs every plan the planner lowers on `cluster` as a distributed query: the planner offers the
  * root of each plan first, and this takes all of it. Shared CTE reads compute the CTE body in the
  * stages that read it ([[StageCutter]]), so the planner doesn't compute CTEs at plan time to
  * re-plan their joins
  */
class ClusterAccelerator(cluster: QueryCluster) extends PlanAccelerator:
  def name: String = "cluster"

  override def recomputesSharedCTEs: Boolean = true

  def accelerate(p: RuntimePlan, cpu: RuntimePlan => Operator): Option[Operator] =
    val plan = cluster.prepare(p)
    Option.when(cluster.accepts(plan))(ClusterOp(cluster, plan, p.schema))

/**
  * The rows of a distributed query, run on `cluster` when first read. The whole result is read
  * before the first batch is returned, so that a query run again after a lost worker returns each
  * row once
  */
class ClusterOp(cluster: QueryCluster, val plan: ClusterPlan, val schema: Schema) extends Operator:
  private var rows: Iterator[Batch] = null

  override def name: String = s"Distributed[${plan.stages.stages.size} stages]"

  override protected def extraInputs(indent: Int): Seq[String] = Seq(
    plan.explain.linesIterator.map(l => s"${"  " * indent}${l}").mkString("\n")
  )

  def next(): Batch =
    if rows == null then
      rows = cluster.execute(plan).iterator
    if rows.hasNext then
      rows.next()
    else
      null

  override def close(): Unit = rows = Iterator.empty
