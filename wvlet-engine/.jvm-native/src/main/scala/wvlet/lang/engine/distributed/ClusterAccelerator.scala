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
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.runtime.PlanAccelerator
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.vector.*
import wvlet.uni.log.LogSupport

/**
  * Runs the plans the planner lowers on `cluster` as distributed queries: the planner offers the
  * root of each plan first, and this takes all of it. Shared CTE reads compute the CTE body in the
  * stages that read it ([[StageCutter]]), so the planner doesn't compute CTEs at plan time to
  * re-plan their joins.
  *
  * With `distributed_mode_selection`, [[ModeSelector]] decides by `modes` whether each plan runs on
  * the cluster at all ([[offers]]): a plan it keeps on the local engine is lowered as if there were
  * no cluster. Without it, every plan runs on the cluster. By default `modes` sends every plan to
  * the cluster too ([[ModeOptions.distributed]]). With `distributed_race_local` too, a plan near
  * the threshold runs on both ([[RaceOp]])
  */
class ClusterAccelerator(cluster: QueryCluster, modes: ModeOptions = ModeOptions.distributed)
    extends PlanAccelerator
    with LogSupport:
  def name: String = "cluster"

  // A cluster sized by its live workers has other threads for each query
  private def selector: Option[ModeSelector] =
    Option.when(cluster.optimizer.isEnabled(Optimization.DistributedModeSelection))(
      ModeSelector(
        modes,
        localThreads = TaskRunner.default.parallelism,
        clusterThreads = cluster.threads,
        hasExchangeStore = cluster.hasExchangeStore,
        footerCache = cluster.optimizer.isEnabled(Optimization.ParquetFooterCache),
        races = cluster.optimizer.isEnabled(Optimization.DistributedRaceLocal)
      )
    )

  // What the planning thread's query was decided, as concurrent queries share this accelerator
  private final class Planning:
    // The last root decided, as the planner asks again for the same root before lowering it
    var last: (RuntimePlan, ModeDecision) = null
    // The first decision, on the query's root
    var root: Option[ModeDecision] = None
    var onCluster: Boolean         = false
    var declined: Seq[String]      = Nil

    def placement: Option[String] =
      val why = root.fold("")(d => s": ${d.explain}")
      if onCluster && root.exists(_.mode == ExecutionMode.Race) then
        Some(s"the cluster and the local engine at once${why}")
      else if onCluster && declined.nonEmpty then
        Some(s"the cluster in part; a worker can't run ${declined.mkString(", ")}")
      else if onCluster then
        Some(s"the cluster${why}")
      else if declined.nonEmpty then
        Some(s"the local engine: a worker can't run ${declined.mkString(", ")}")
      else
        root.map(_ => s"the local engine${why}")

  end Planning

  private val planning = ThreadLocal[Planning]()

  override def reportPlacement[A](report: String => Unit)(plan: => A): A =
    val outer = planning.get()
    val p     = Planning()
    planning.set(p)
    try
      val result = plan
      p.placement.foreach(report)
      result
    finally
      if outer == null then
        planning.remove()
      else
        planning.set(outer)

  /** The decision for `root`, or None without `distributed_mode_selection` */
  def decision(root: RuntimePlan): Option[ModeDecision] = selector.map { s =>
    val p = Option(planning.get())
    p.map(_.last)
      .collect {
        case (r, d) if r eq root =>
          d
      }
      .getOrElse {
        val d = s.decide(root)
        debug(s"Mode of a plan of ${root.schema.size} columns: ${d.explain}")
        p.foreach { q =>
          q.last = (root, d)
          q.root = q.root.orElse(Some(d))
        }
        d
      }
  }

  override def recomputesSharedCTEs: Boolean = true

  override def joinsScalarSubqueries: Boolean = true

  override def offers(root: RuntimePlan): Boolean = decision(root).forall(
    _.mode != ExecutionMode.Local
  )

  override def races(root: RuntimePlan): Boolean = decision(root).exists(
    _.mode == ExecutionMode.Race
  )

  // A root the cluster doesn't accept was lowered in parts: only the CPU plan runs
  override def race(cpu: Operator, accelerated: Operator): Operator =
    accelerated match
      case c: ClusterOp =>
        RaceOp(cpu, c)
      case _ =>
        cpu

  def accelerate(p: RuntimePlan, cpu: RuntimePlan => Operator): Option[Operator] =
    val prepared = cluster.prepare(p)
    val plan     = decision(p).flatMap(_.durability).fold(prepared)(prepared.withDurability)
    val accepted = cluster.accepts(plan)
    Option(planning.get()).foreach { q =>
      if accepted then
        q.onCluster = true
      else
        q.declined = (q.declined ++ plan.processBound.values).distinct
    }
    Option.when(accepted)(ClusterOp(cluster, plan, p.schema))

end ClusterAccelerator

/**
  * The rows of a distributed query, run on `cluster` when first read. The whole result is read
  * before the first batch is returned, so that a query run again after a lost worker returns each
  * row once
  */
class ClusterOp(val cluster: QueryCluster, val plan: ClusterPlan, val schema: Schema)
    extends Operator:
  private var rows: Iterator[Batch] = null

  override def name: String = s"Distributed[${plan.stages.stages.size} stages]"

  override protected def extraInputs(indent: Int): Seq[String] = Seq(
    plan.explain.linesIterator.map(l => s"${"  " * indent}${l}").mkString("\n")
  )

  def next(): Batch =
    if rows == null then
      rows = execute().iterator
    if rows.hasNext then
      rows.next()
    else
      null

  // Cancelling the enclosing query stops the cluster's tasks
  private def execute(): IndexedSeq[Batch] =
    val cancel = ClusterCancel()
    val hook   = Option(QueryToken.current).map(_.onCancel(() => cancel.cancel()))
    try cluster.execute(plan, cancel)
    finally hook.foreach(_.close())

  override def close(): Unit = rows = Iterator.empty
