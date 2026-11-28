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
package wvlet.lang.api.v1.flow

import wvlet.uni.http.router.RxRouter
import wvlet.uni.http.router.RxRouterProvider

/**
  * Inspection and control of recorded flow runs for the web UI: read endpoints for the runs view,
  * plus cancel/resume mutations delegating to the same run-store and launcher paths as the `wvlet
  * flow session` CLI
  */
trait FlowApi:
  import FlowApi.*

  /** List recorded flow runs, most recent first, optionally filtered by flow name */
  def listRuns(request: FlowRunListRequest): List[FlowRunSummary]

  /** The per-stage details of a recorded run */
  def getRun(request: FlowRunRequest): FlowRunDetail

  /**
    * Request cancellation of a running flow run. The owning executor observes the request through
    * the shared run store, so cancelling works across processes. Cancelling an already-terminal run
    * is a no-op reported in the result message
    */
  def cancelRun(request: FlowRunRequest): FlowRunActionResult

  /**
    * Resume a failed, cancelled, or stale-running (crashed process) run. The flow is recompiled
    * from the server's work folder and re-executed in the background with its recorded arguments;
    * completed stages are skipped. Resuming a succeeded run is a no-op; a run still held by a live
    * process cannot be resumed
    */
  def resumeRun(request: FlowRunRequest): FlowRunActionResult

  /**
    * The stage graph of every flow defined in the server's work folder, compiled from source: each
    * stage's inputs (other stages, or tables and models it reads) and control dependencies. Flows
    * that fail to compile are left out and reported in `errors`
    */
  def getFlowGraph: FlowGraph

end FlowApi

object FlowApi extends RxRouterProvider:
  override def router = RxRouter.of[FlowApi]

  /**
    * @param stageRunsPerFlow
    *   Include the stages of the latest N runs of each flow in the listed summaries (0: none), e.g.
    *   for per-stage run-time baselines
    */
  case class FlowRunListRequest(
      flowName: Option[String] = None,
      limit: Int = 100,
      stageRunsPerFlow: Int = 0
  )

  case class FlowRunRequest(runId: String)

  /**
    * Run-level summary of a recorded flow run
    *
    * @param runId
    *   Unique run identifier (ULID)
    * @param flowName
    *   Name of the executed flow
    * @param flowCall
    *   The flow call form of the run including its recorded arguments, e.g. `F(segment = 'a')`
    * @param state
    *   The observable run state (running, success, failed, cancelled, or skipped); a running record
    *   whose liveness lease expired is reported as failed
    * @param startedAtMillis
    *   Epoch millis when the run started
    * @param finishedAtMillis
    *   Epoch millis when the run reached a terminal state
    * @param runTimeMillis
    *   The logical run time of the run (schedule fire time for scheduled/backfill runs)
    * @param cancelRequested
    *   Set while a cancellation of a running run is still winding down its in-flight work
    * @param stages
    *   The run's stages, filled only for runs within `FlowRunListRequest.stageRunsPerFlow`
    */
  case class FlowRunSummary(
      runId: String,
      flowName: String,
      flowCall: String,
      state: String,
      startedAtMillis: Long,
      finishedAtMillis: Option[Long] = None,
      runTimeMillis: Option[Long] = None,
      cancelRequested: Boolean = false,
      stages: List[StageRunInfo] = Nil
  )

  /**
    * Per-stage state of a recorded run
    *
    * @param waitingSinceMillis
    *   Set while a running `wait until` sensor stage is polling: when the wait began
    * @param lastPollAtMillis
    *   Set while a running sensor stage is polling: the time of its latest condition check
    * @param startedAtMillis
    *   When the stage's first attempt in the run started; absent in runs recorded by older versions
    * @param finishedAtMillis
    *   When the stage reached a terminal state; retries and sensor polling count toward its time
    * @param rows
    *   The rows of the stage's table, when its engine can count them from metadata
    */
  case class StageRunInfo(
      name: String,
      state: String,
      attempts: Int,
      error: Option[String] = None,
      waitingSinceMillis: Option[Long] = None,
      lastPollAtMillis: Option[Long] = None,
      startedAtMillis: Option[Long] = None,
      finishedAtMillis: Option[Long] = None,
      rows: Option[Long] = None
  ):
    /** The stage's run time, once it has started: up to its finish, or to `nowMillis` */
    def elapsedMillis(nowMillis: Long): Option[Long] = startedAtMillis.map(s =>
      (finishedAtMillis.getOrElse(nowMillis) - s).max(0L)
    )

  /** A recorded run with its per-stage states, attempts, and errors */
  case class FlowRunDetail(run: FlowRunSummary, stages: List[StageRunInfo])

  /**
    * Outcome of a cancel/resume mutation
    *
    * @param runId
    *   The targeted run id
    * @param accepted
    *   True when the action was applied (cancellation requested, resume launched); false for no-op
    *   outcomes such as cancelling a terminal run or resuming a succeeded one
    * @param message
    *   Human-readable description of what happened
    */
  case class FlowRunActionResult(runId: String, accepted: Boolean, message: String)

  /**
    * A stage of a flow definition
    *
    * @param name
    *   The stage name
    * @param inputs
    *   Tables the stage's query reads and the stages it merges: other stages of the flow, or tables
    *   and models
    * @param dependsOn
    *   Stages named in `depends on` or the stage's trigger (control-only dependencies)
    */
  case class FlowGraphStage(name: String, inputs: List[String] = Nil, dependsOn: List[String] = Nil)

  /**
    * A flow definition with its stages in definition order
    *
    * @param config
    *   The flow's `with { ... }` items (e.g. `schedule`) as source text
    */
  case class FlowGraphFlow(
      name: String,
      file: String,
      stages: List[FlowGraphStage],
      config: Map[String, String] = Map.empty
  )

  /** All flows of the work folder, plus compile errors that hid some of them */
  case class FlowGraph(flows: List[FlowGraphFlow], errors: List[String] = Nil)

end FlowApi
