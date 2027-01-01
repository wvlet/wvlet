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

import wvlet.lang.compiler.QueryPlacement
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.engine.distributed.WritingOperator
import wvlet.lang.engine.exec.Operator

/**
  * Runs whole [[RuntimePlan]] subtrees on another device, such as a GPU. [[Lowering]] offers each
  * subtree to the accelerator top-down, before lowering it to CPU operators: the first subtree it
  * accepts runs there as one operator, and the rest of the plan stays on the CPU. An accelerator
  * thus runs the largest subtrees it fully supports.
  *
  * The returned operator must produce the rows of `p` with `p.schema`, as the CPU operators would.
  * It is planned with the `gpu_offload` optimization ([[wvlet.lang.engine.plan.Optimization]]).
  */
trait PlanAccelerator:
  /** A short name for EXPLAIN and logs, e.g. `gpu` */
  def name: String

  /**
    * An operator computing all of `p`, or None to lower `p` (and offer its inputs) on the CPU.
    * `cpu` lowers a plan to CPU operators only, without the accelerator: the operator may run it
    * instead when the device fails at run time (e.g. out of memory). Such an operator extends
    * [[wvlet.lang.engine.exec.OffloadedOp]], so that the planner knows what the CPU operators read
    * and runs its physical passes over them
    */
  def accelerate(p: RuntimePlan, cpu: RuntimePlan => Operator): Option[Operator]

  /**
    * The query `query` of a write that an earlier process ran here and left unfinished, if this
    * keeps such queries
    */
  def resumed(query: String): Option[WritingOperator] = None

  /** Where this keeps the durable queries that another process can go on with, if it does */
  def durableLocation: Option[String] = None

  /**
    * Whether no process goes on with the durable query `query` of [[durableLocation]] anymore. Only
    * for a query that doesn't run
    */
  def isGone(query: String): Boolean = false

  /**
    * Whether the subtrees this accelerator runs compute the shared CTEs they read from the CTE
    * bodies, instead of reading the CPU's shared results. The planner then skips computing shared
    * CTEs at plan time to re-plan their joins with exact row counts (`replan_materialized_ctes`):
    * the accelerated readers would compute them again
    */
  def recomputesSharedCTEs: Boolean = false

  /**
    * Whether the planner joins an uncorrelated scalar subquery over a global aggregate to its
    * one-row result instead of computing it at plan time (`distributed_scalar_subquery_joins`), so
    * that this accelerator computes it with the rest of the query
    */
  def joinsScalarSubqueries: Boolean = false

  /**
    * Whether other processes read a query's local files, so that the planner holds each to the
    * version it has when planning starts (`distributed_local_versions`)
    */
  def pinsLocalFiles: Boolean = false

  /**
    * Whether to offer the subtrees of `root`, a plan the planner is about to lower, at all. False
    * runs the whole plan on the CPU as if there were no accelerator, with the plan-time CTE
    * re-planning of [[recomputesSharedCTEs]] too (a cluster choosing the local engine for a small
    * query). The planner may ask again for the same root
    */
  def offers(root: RuntimePlan): Boolean = true

  /**
    * [[offers]] for the plan of the whole query, after those of the subqueries computed while
    * planning. [[offers]] gives the same answer for it from then on
    */
  def offersQuery(root: RuntimePlan): Boolean = offers(root)

  /**
    * Tells that the subquery `root` is computed while its query is planned. Other plans may be
    * offered without being run, such as to find the names of their columns
    */
  def computesSubquery(root: RuntimePlan): Unit = ()

  /**
    * Whether to run `root`, which this accelerator [[offers]], both accelerated and on the CPU at
    * once ([[race]]). The CPU side is planned as if `offers` were false
    */
  def races(root: RuntimePlan): Boolean = false

  /**
    * An operator returning the rows of whichever of `cpu` and `accelerated` (the root lowered both
    * ways) finishes first, and stopping the other
    */
  def race(cpu: Operator, accelerated: Operator): Operator = accelerated

  /**
    * Plan a query with `plan`, which returns its operators and the root plan they were lowered
    * from, then tell `monitor` where it runs and why, for query details. An accelerator that has
    * nothing to say reports nothing. The operator returned may run `local`, the query planned
    * without this accelerator, when it couldn't run it
    */
  def reportPlacement(monitor: QueryProgressMonitor, local: () => Operator)(
      plan: => (Operator, Option[RuntimePlan])
  ): Operator = plan._1

  /** This accelerator for a session that chose where its queries run (`use device cluster`) */
  def withPlacement(p: QueryPlacement): PlanAccelerator = this

end PlanAccelerator

/**
  * The ServiceLoader entry point of an accelerator module, such as `wvlet-engine-gpu`: the CLI
  * finds providers in its plugin folders, so main code never names an accelerator class. Register
  * an implementation in `META-INF/services/wvlet.lang.engine.runtime.PlanAcceleratorProvider`.
  */
trait PlanAcceleratorProvider:
  /** The name users switch it by, e.g. `gpu` for `use gpu` */
  def name: String

  /**
    * An accelerator, or why it can't run on this machine (e.g. no CUDA device), for a message to
    * the user
    */
  def create(): Either[String, PlanAccelerator]

  /**
    * [[create]] with some of the accelerator's own features turned off by name, to compare it with
    * and without them (`engine-bench --gpu-ab`). A provider without such features refuses any
    */
  def create(disabledFeatures: Set[String]): Either[String, PlanAccelerator] =
    if disabledFeatures.isEmpty then
      create()
    else
      Left(s"${name} has no features to turn off: ${disabledFeatures.mkString(", ")}")
