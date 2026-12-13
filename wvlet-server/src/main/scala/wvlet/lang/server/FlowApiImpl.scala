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
import wvlet.lang.runner.FlowRunOptions
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.runner.FlowRunRecord
import wvlet.lang.runner.FlowRunStore
import wvlet.lang.runner.StageRunRecord
import wvlet.lang.runner.ThreadManager
import wvlet.uni.control.Control
import wvlet.uni.http.ServiceStatus
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID

/**
  * [[FlowApi]] over the flow run stores of the server: the store of its working folder, and the
  * store of deployed projects' runs ([[ProjectFlowRuns]]). Stores are opened once per server
  * session (every store backend reads fresh state on every list/get, so runs written by other
  * processes — CLI runs, scheduler daemons — stay visible) and closed with the DI session. Cancel
  * and resume mutations follow the same store/launcher paths as `wvlet flow session`, so the web UI
  * and the CLI observe identical semantics
  */
class FlowApiImpl(
    workEnv: WorkEnv,
    profile: Profile,
    threadManager: ThreadManager,
    taskQueue: TaskQueue,
    projectRuns: ProjectFlowRuns
) extends FlowApi
    with AutoCloseable
    with LogSupport:

  private lazy val store: FlowRunStore = FlowRunStore.forWorkEnv(workEnv)

  private def stores: List[FlowRunStore] = List(store, projectRuns.store)

  override def close(): Unit = store.close()

  /** All recorded runs, most recent first. A shared Postgres store is both stores at once */
  private def allRuns: List[FlowRunRecord] = stores
    .flatMap(_.list())
    .distinctBy(_.runId)
    .sortBy(r => (-r.startedAtMillis, r.runId))

  override def listRuns(request: FlowRunListRequest): List[FlowRunSummary] =
    val now = System.currentTimeMillis()
    // Runs are listed most recent first, so the first N runs seen per flow are its latest
    val seen = scala.collection.mutable.Map.empty[(Option[String], String), Int].withDefaultValue(0)
    allRuns
      .iterator
      .filter(r => request.flowName.forall(_ == r.flowName))
      .filter(r => request.project.forall(p => r.project.contains(p)))
      .take(request.limit.max(0))
      .map { r =>
        val summary = toSummary(r, now)
        val key     = (r.project, r.flowName)
        seen(key) += 1
        if seen(key) <= request.stageRunsPerFlow then
          summary.copy(stages = r.stages.map(stageInfo))
        else
          summary
      }
      .toList

  override def getRun(request: FlowRunRequest): FlowRunDetail =
    find(request.runId) match
      case Some((r, _)) =>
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
    val (r, runStore) = recordOf(request.runId)
    projectRuns.authorizeCancel(r)
    if r.isTerminal then
      FlowRunActionResult(
        runId = r.runId,
        accepted = false,
        message = s"Run ${r.runId} is already ${r.state}"
      )
    else
      runStore.requestCancel(r.runId)
      FlowRunActionResult(
        runId = r.runId,
        accepted = true,
        message = s"Requested cancellation of run ${r.runId}"
      )

  override def resumeRun(request: FlowRunRequest): FlowRunActionResult =
    val (r, _) = recordOf(request.runId)
    val now    = System.currentTimeMillis()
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
      case _ if r.project.isDefined =>
        val c = projectRuns.resumeRun(r)
        FlowRunActionResult(
          runId = r.runId,
          accepted = true,
          message =
            s"Resuming run ${r.runId} of flow '${r.flowName}' of ${c.project} revision ${c
                .revision} in the background"
        )
      case _ =>
        // Compile synchronously so unknown flows and compile errors surface to the caller;
        // the run itself executes in the background (an RPC must not block for a whole flow)
        val loaded =
          try
            val l = FlowRunLauncher.loadFlows(workEnv.path, workEnv, Some(profile))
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

  override def startRun(request: FlowStartRequest): FlowRunActionResult =
    request.project match
      case Some(project) =>
        val (c, flowName, runId) = projectRuns.startRun(project, request.flow)
        FlowRunActionResult(
          runId = runId,
          accepted = true,
          message = s"Started ${c.project} revision ${c.revision}: ${flowName} run ${runId}"
        )
      case None =>
        val (flowName, args, loaded) =
          try
            val (name, args) = FlowRunLauncher.parseFlowCall(request.flow)
            val l            = FlowRunLauncher.loadFlows(workEnv.path, workEnv, Some(profile))
            l.find(name)
            (name, args, l)
          catch
            case e: WvletLangException =>
              throw ServiceStatus.INVALID_REQUEST_U1.newException(e.getMessage, e)
        val runId = ULID.newULIDString
        threadManager.runBackgroundTask { () =>
          try
            Control.withResource(FlowRunStore.forWorkEnv(workEnv)) { runStore =>
              FlowRunLauncher.execute(
                loaded,
                flowName,
                profile,
                workEnv,
                runStore,
                args = args,
                taskQueue = Some(taskQueue),
                run = FlowRunOptions().withRunId(runId)
              )
            }
          catch
            case e: Throwable =>
              warn(s"Run ${runId} of flow '${flowName}' failed: ${e.getMessage}")
        }
        FlowRunActionResult(
          runId = runId,
          accepted = true,
          message = s"Started ${flowName} run ${runId}"
        )

  override def getFlowGraph(request: FlowGraphRequest): FlowGraph =
    try
      request.project match
        case Some(project) =>
          val c = projectRuns.compile(project)
          FlowApiImpl.graphOf(c.loaded).copy(project = Some(c.project), revision = Some(c.revision))
        case None =>
          FlowApiImpl.graphOf(FlowRunLauncher.loadFlows(workEnv.path, workEnv))
    catch
      case e: WvletLangException =>
        FlowGraph(Nil, List(e.getMessage), project = request.project)

  private def find(runId: String): Option[(FlowRunRecord, FlowRunStore)] = stores
    .iterator
    .flatMap(s => s.get(runId).map(_ -> s))
    .nextOption()

  private def recordOf(runId: String): (FlowRunRecord, FlowRunStore) = find(runId).getOrElse(
    throw ServiceStatus.NOT_FOUND_U5.newException(s"Flow run '${runId}' is not found")
  )

  private def toSummary(r: FlowRunRecord, nowMillis: Long): FlowRunSummary = FlowRunSummary(
    runId = r.runId,
    flowName = r.flowName,
    flowCall = r.flowCallForm,
    state = r.effectiveStateAt(nowMillis),
    startedAtMillis = r.startedAtMillis,
    finishedAtMillis = r.finishedAtMillis,
    runTimeMillis = r.runTimeMillis,
    // A stale run is reported as failed, so its leftover cancel marker is no longer pending
    cancelRequested =
      !r.isTerminal && !r.isStaleAt(nowMillis) && stores.exists(_.cancelRequested(r.runId)),
    project = r.project,
    revision = r.revision
  )

end FlowApiImpl

object FlowApiImpl:
  import wvlet.lang.model.plan.*

  /** The stage graphs of compiled flows, with the compile errors that hid others */
  def graphOf(loaded: FlowRunLauncher.LoadedFlows): FlowGraph = FlowGraph(
    flows = loaded.flows.map((unit, f) => toGraph(unit.sourceFile.relativeFilePath, f)),
    errors =
      loaded
        .compileResult
        .failureReport
        .map((unit, e) => s"${unit.sourceFile.fileName}: ${e.getMessage}")
        .toList
  )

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
