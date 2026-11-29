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
package wvlet.lang.server

import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.flow.FlowApi
import wvlet.lang.api.v1.flow.FlowApi.*
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.FlowRunLauncher
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.runner.FlowRunRecord
import wvlet.lang.runner.FlowRunStore
import wvlet.lang.runner.StageRunRecord
import wvlet.lang.runner.ThreadManager
import wvlet.uni.control.Control
import wvlet.uni.http.ServiceStatus
import wvlet.uni.log.LogSupport

/**
  * [[FlowApi]] over the local flow run store of the server's working folder. The store is opened
  * once per server session (both store backends read fresh state on every list/get, so runs written
  * by other processes — CLI runs, scheduler daemons — stay visible) and closed with the DI session.
  * Cancel and resume mutations follow the same store/launcher paths as `wvlet flow session`, so the
  * web UI and the CLI observe identical semantics
  */
class FlowApiImpl(
    workEnv: WorkEnv,
    profile: Profile,
    threadManager: ThreadManager,
    taskQueue: TaskQueue
) extends FlowApi
    with AutoCloseable
    with LogSupport:

  private lazy val store: FlowRunStore = FlowRunStore.forWorkEnv(workEnv)

  override def close(): Unit = store.close()

  override def listRuns(request: FlowRunListRequest): List[FlowRunSummary] =
    val now = System.currentTimeMillis()
    // Runs are listed most recent first, so the first N runs seen per flow are its latest
    val seen = scala.collection.mutable.Map.empty[String, Int].withDefaultValue(0)
    store
      .list()
      .iterator
      .filter(r => request.flowName.forall(_ == r.flowName))
      .take(request.limit.max(0))
      .map { r =>
        val summary = toSummary(r, now)
        seen(r.flowName) += 1
        if seen(r.flowName) <= request.stageRunsPerFlow then
          summary.copy(stages = r.stages.map(stageInfo))
        else
          summary
      }
      .toList

  override def getRun(request: FlowRunRequest): FlowRunDetail =
    store.get(request.runId) match
      case Some(r) =>
        FlowRunDetail(
          run = toSummary(r, System.currentTimeMillis()),
          stages = r.stages.map(stageInfo)
        )
      case None =>
        throw ServiceStatus.NOT_FOUND_U5.newException(s"Flow run '${request.runId}' is not found")

  private def stageInfo(s: StageRunRecord): StageRunInfo = StageRunInfo(
    s.name,
    s.state,
    s.attempts,
    s.error,
    waitingSinceMillis = s.waitingSinceMillis,
    lastPollAtMillis = s.lastPollAtMillis,
    startedAtMillis = s.startedAtMillis,
    finishedAtMillis = s.finishedAtMillis,
    rows = s.rows
  )

  override def cancelRun(request: FlowRunRequest): FlowRunActionResult =
    val r = recordOf(request.runId)
    if r.isTerminal then
      FlowRunActionResult(
        runId = r.runId,
        accepted = false,
        message = s"Run ${r.runId} is already ${r.state}"
      )
    else
      store.requestCancel(r.runId)
      FlowRunActionResult(
        runId = r.runId,
        accepted = true,
        message = s"Requested cancellation of run ${r.runId}"
      )

  override def resumeRun(request: FlowRunRequest): FlowRunActionResult =
    val r   = recordOf(request.runId)
    val now = System.currentTimeMillis()
    r.state match
      // A stale running record belongs to a crashed process and can be resumed
      case FlowRunRecord.STATE_RUNNING if !r.isStaleAt(now) =>
        throw ServiceStatus
          .INVALID_REQUEST_U1
          .newException(s"Run ${r.runId} is still running and cannot be resumed")
      case FlowRunRecord.STATE_SUCCESS =>
        FlowRunActionResult(
          runId = r.runId,
          accepted = false,
          message = s"Run ${r.runId} already succeeded; nothing to resume"
        )
      case FlowRunRecord.STATE_SKIPPED =>
        throw ServiceStatus
          .INVALID_REQUEST_U1
          .newException(
            s"Run ${r
                .runId} was skipped (its dependency was not satisfied); start a new run instead"
          )
      case _ =>
        // Compile synchronously so unknown flows and compile errors surface to the caller;
        // the run itself executes in the background (an RPC must not block for a whole flow)
        val loaded =
          try
            val l = FlowRunLauncher.loadFlows(workEnv.path, workEnv, profile)
            l.find(r.flowName)
            l
          catch
            case e: WvletLangException =>
              throw ServiceStatus.INVALID_REQUEST_U1.newException(e.getMessage, e)
        threadManager.runBackgroundTask { () =>
          try
            // A dedicated store instance: the background run outlives this RPC call and must
            // not race the session-scoped store's lifecycle
            Control.withResource(FlowRunStore.forWorkEnv(workEnv)) { runStore =>
              FlowRunLauncher.execute(
                loaded,
                r.flowName,
                profile,
                workEnv,
                runStore,
                resumeFrom = Some(r),
                // Activity stages dispatch to the workers polling this server
                taskQueue = Some(taskQueue)
              )
            }
          catch
            case e: Throwable =>
              warn(s"Resumed run ${r.runId} of flow '${r.flowName}' failed: ${e.getMessage}")
        }
        FlowRunActionResult(
          runId = r.runId,
          accepted = true,
          message = s"Resuming run ${r.runId} of flow '${r.flowName}' in the background"
        )
    end match

  end resumeRun

  override def getFlowGraph: FlowGraph =
    try
      val loaded = FlowRunLauncher.loadFlows(workEnv.path, workEnv, profile)
      val errors =
        loaded
          .compileResult
          .failureReport
          .map((unit, e) => s"${unit.sourceFile.fileName}: ${e.getMessage}")
          .toList
      FlowGraph(
        flows = loaded
          .flows
          .map((unit, f) => FlowApiImpl.toGraph(unit.sourceFile.relativeFilePath, f)),
        errors = errors
      )
    catch
      case e: WvletLangException =>
        FlowGraph(Nil, List(e.getMessage))

  private def recordOf(runId: String): FlowRunRecord = store
    .get(runId)
    .getOrElse(throw ServiceStatus.NOT_FOUND_U5.newException(s"Flow run '${runId}' is not found"))

  private def toSummary(r: FlowRunRecord, nowMillis: Long): FlowRunSummary = FlowRunSummary(
    runId = r.runId,
    flowName = r.flowName,
    flowCall = r.flowCallForm,
    state = r.effectiveStateAt(nowMillis),
    startedAtMillis = r.startedAtMillis,
    finishedAtMillis = r.finishedAtMillis,
    runTimeMillis = r.runTimeMillis,
    // A stale run is reported as failed, so its leftover cancel marker is no longer pending
    cancelRequested = !r.isTerminal && !r.isStaleAt(nowMillis) && store.cancelRequested(r.runId)
  )

end FlowApiImpl

object FlowApiImpl:
  import wvlet.lang.model.plan.*

  /** The stage graph of a compiled flow, in stage definition order */
  def toGraph(file: String, f: FlowDef): FlowGraphFlow =
    val stages = f
      .stages
      .map { s =>
        val inputs = List.newBuilder[String]
        s.inputRefs.foreach(r => inputs += r.fullName)
        s.body
          .foreach {
            _.traverse { case m: FlowMerge =>
              m.sources.foreach(src => inputs += src.fullName)
            }
          }
        FlowGraphStage(
          name = s.name.name,
          inputs = inputs.result().distinct,
          dependsOn = (s.dependsOn.map(_.fullName) ++ s.trigger.toList.flatMap(triggerRefs))
            .distinct
        )
      }
    FlowGraphFlow(
      name = f.name.name,
      file = file,
      stages = stages,
      config = f.config.map(c => c.key.unquotedValue -> configValue(c.value)).toMap
    )

  /** A config value for display: literals (strings, numbers, durations) unquoted */
  private def configValue(e: wvlet.lang.model.expr.Expression): String =
    e match
      case l: wvlet.lang.model.expr.Literal =>
        l.unquotedValue
      case other =>
        other.toString

  private def triggerRefs(t: StageTrigger): List[String] =
    t match
      case StatePredicate(stageName, _, _) =>
        List(stageName.fullName)
      case TriggerAnd(left, right, _) =>
        triggerRefs(left) ::: triggerRefs(right)
      case TriggerOr(left, right, _) =>
        triggerRefs(left) ::: triggerRefs(right)

end FlowApiImpl
