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
package wvlet.lang.server.job

import wvlet.lang.access.AccessControl
import wvlet.lang.access.Principal
import wvlet.lang.api.StatusCode
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobKind
import wvlet.lang.api.v1.job.JobSpec
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.QueryPlacement
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.transform.FlowParams
import wvlet.lang.engine.runtime.PlanAccelerator
import wvlet.lang.model.expr.FunctionArg
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.runner.FlowExecutor
import wvlet.lang.runner.FlowRunLauncher
import wvlet.lang.runner.FlowRunLauncher.LoadedFlows
import wvlet.lang.runner.engine.SharedDatabases
import wvlet.lang.runner.FlowRunOptions
import wvlet.lang.runner.FlowRunRecord
import wvlet.lang.runner.FlowRunStore
import wvlet.lang.runner.FlowScheduleConfig
import wvlet.lang.runner.FlowStageLauncher
import wvlet.lang.runner.StageSlots
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.activity.CommandRunner
import wvlet.lang.runner.activity.TaskQueue
import wvlet.uni.http.ServiceStatus
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID

import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.RejectedExecutionException
import scala.concurrent.duration.FiniteDuration
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/**
  * The cluster that the stages of flow runs may use
  *
  * @param isUsable
  *   whether some connector of the server's profile runs its queries on a cluster
  */
class StageCluster(val isUsable: Boolean, val accelerator: () => Option[PlanAccelerator])

object StageCluster:
  /** Stages run on the server */
  val none: StageCluster = StageCluster(false, () => None)

/**
  * Runs the server's flow runs as jobs. With a queues file they wait in its queues like queries,
  * and a run over its flow's `concurrency:` limit waits for its turn; without one they start at
  * once and take no slot.
  *
  * Unlike a query, a flow run is recorded before the call that submits it returns, and as started
  * before it starts: a waiting run survives a restart, so it must never look as if it hadn't run
  *
  * @param cluster
  *   the server's cluster, for the stages of queues that target it
  * @param commands
  *   runs the commands of `sh"..."` stages for the user of a run, if the server has machines
  * @param pools
  *   runs the query stages of runs whose queue targets a pool
  * @param maxStatementTime
  *   how long a statement of a stage may run
  * @param sharedDatabases
  *   the databases that every flow reads by name
  */
class FlowJobs(
    store: JobStore,
    admission: JobAdmission,
    access: AccessControl,
    threadManager: ThreadManager,
    cluster: StageCluster = StageCluster.none,
    val commands: Principal => Option[CommandRunner] = _ => None,
    pools: StagePools = StagePools.none,
    maxStatementTime: Option[FiniteDuration] = None,
    val sharedDatabases: Option[SharedDatabases] = None
) extends AutoCloseable
    with LogSupport:
  import FlowJobs.*

  private class Run(val job: JobInfo, val body: Body):
    @volatile
    var started = false

    @volatile
    var cancelRequested = false

    // Set just before its job is stored as finished
    @volatile
    var isEnding = false

  // The runs of this process, by run id. One stays for a moment after its job ended: see `isLive`
  private val runs = ConcurrentHashMap[String, Run]()

  // Who sees the job as finished must not see its run as live, nor be refused to resume it
  private def isLive(r: Run): Boolean =
    !r.isEnding || !store.get(r.job.jobId).exists(_.state.isFinished)

  private def isQueued: Boolean = admission.config.isConfigured

  /** Starts no more jobs, so that waiting ones are still there after a restart */
  override def close(): Unit = admission.close()

  /**
    * Submits the run `spec` describes, which `body` executes once the run may start.
    *
    * @param requested
    *   the queue the caller asked for
    * @throws WvletLangException
    *   RESOURCE_EXHAUSTED when its queue is full, and PERMISSION_DENIED when no rule allows the
    *   requested queue
    */
  def submit(owner: Principal, spec: JobSpec, requested: Option[String] = None)(
      body: Body
  ): JobInfo =
    val runId = runIdOf(spec)
    val queue = admission
      .config
      .select(
        JobOrigin(owner, access.groupsOf(owner), JobKind.FLOW_RUN, project = spec.project),
        requested
      )
    val job = JobInfo(
      // A resumed run has a job already
      jobId =
        if spec.resume || store.get(runId).isDefined then
          ULID.newULIDString
        else
          runId
      ,
      kind = JobKind.FLOW_RUN,
      state = JobState.QUEUED,
      queue = queue.toString,
      target = targetOf(queue),
      attemptId = ULID.newULIDString,
      ownerUser = owner.user,
      ownerOrg = owner.org,
      ownerAdmin = owner.isAdmin,
      spec = spec,
      createdAt = Instant.now()
    )
    admit(job, body)(store.tryWrite(Seq(JobWrite.Create(job))))
    job

  end submit

  /**
    * Submits the runs that waited when the previous server process stopped, in their order. Call it
    * before new runs arrive
    */
  def recover(bodyOf: JobInfo => Body): Unit = admission.acceptingAll {
    store
      .active()
      .filter(j => j.kind == JobKind.FLOW_RUN && j.state == JobState.QUEUED)
      .sortBy(j => (j.createdAt, j.jobId))
      .foreach { j =>
        // The queues file may have changed since
        val queue =
          if admission.config.isLeaf(QueuePath.parse(j.queue)) then
            j.queue
          else
            JobRecorder.DefaultQueue
        val next = j.copy(
          attemptId = ULID.newULIDString,
          queue = queue,
          target = targetOf(QueuePath.parse(queue))
        )
        try
          admit(next, bodyOf(j)) {
            store.write(
              Seq(JobWrite.Requeue(j.jobId, j.attemptId, next.attemptId, queue, next.target))
            )
          }
          info(s"Run ${runIdOf(j.spec)} of flow '${flowOf(j.spec)}' waits again after the restart")
        catch
          case NonFatal(e) =>
            warn(s"Run ${runIdOf(j.spec)} can't wait again after the restart: ${e.getMessage}")
            store.write(Seq(finish(j, failureOf(e))))
      }
  }

  /** The run `runId`, while it waits or runs, and whether it has started */
  def liveJob(runId: String): Option[(JobInfo, Boolean)] = Option(runs.get(runId))
    .filter(isLive)
    .map(r => (r.job, r.started))

  /** The runs that wait or run now, and whether each has started */
  def liveJobs: Seq[(JobInfo, Boolean)] =
    runs.values.asScala.filter(isLive).map(r => (r.job, r.started)).toSeq

  /** The newest job of run `runId` */
  def jobOf(runId: String): Option[JobInfo] = liveJob(runId)
    .map(_._1)
    .orElse(store.latestJobOfRun(runId))

  /**
    * Drops a run that waits and returns its job; None when it has started or isn't known. `record`
    * saves the state of the run before the run is forgotten
    */
  def cancelWaiting(runId: String)(record: JobInfo => Unit): Option[JobInfo] = Option(
    runs.get(runId)
  ).filter(r => admission.cancel(r.job.jobId))
    .map { r =>
      try
        store.write(Seq(finish(r.job, End(JobState.CANCELED))))
        record(r.job)
        r.job
      finally
        runs.remove(runId, r)
    }

  /** Asks a run of this process that has started to stop. Returns false if there is none */
  def requestCancel(runId: String): Boolean =
    val run = Option(runs.get(runId))
    run.foreach(_.cancelRequested = true)
    run.isDefined

  /** Stops the tasks on pools that a run left whose process is gone */
  def stopStages(record: FlowRunRecord, principal: Principal): Unit = record
    .stages
    .filter(s => s.finishedAtMillis.isEmpty)
    .flatMap(_.request)
    .foreach(pools.stop(principal, _))

  // `record` writes the waiting job to the store once the run has its place in the queue
  private def admit(job: JobInfo, body: Body)(record: => Unit): Unit =
    val runId   = runIdOf(job.spec)
    val run     = Run(job, body)
    val current = runs.compute(
      runId,
      (_, r) =>
        if r == null || !isLive(r) then
          run
        else
          r
    )
    if current ne run then
      throw ServiceStatus
        .INVALID_REQUEST_U1
        .newException(s"Run ${runId} is already waiting or running")
    try
      if isQueued then
        val flow = job
          .spec
          .flowConcurrency
          .map(FlowRunRecord.slotKey(flowOf(job.spec), job.spec.project) -> _)
        admission
          .submit(
            job.jobId,
            QueuePath.parse(job.queue),
            RunSession(runId),
            flow,
            JobEngine.Coordinator
          )(() => launch(run))
          .foreach { full =>
            throw StatusCode
              .RESOURCE_EXHAUSTED
              .newException(
                s"Too many jobs wait in queue '${full.queue}' (${full.queued}). Retry later"
              )
          }
        try
          record
        catch
          case e: Throwable =>
            admission.withdraw(job.jobId)
            throw e
        admission.ready(job.jobId)
      else
        record
        launch(run)
    catch
      case e: Throwable =>
        runs.remove(runId, run)
        throw e
    end try

  end admit

  // Without a queues file, a run's stages wait for nothing, like the run itself
  private def stageSlotsOf(job: JobInfo): StageSlots =
    if isQueued then
      connector => admission.acquireStage(QueuePath.parse(job.queue), connector, Some(job.jobId))
    else
      StageSlots.unlimited

  private def sendsToCluster(queue: QueuePath): Boolean =
    cluster.isUsable && admission.config.placementOf(queue).contains(QueryPlacement.Cluster)

  private def targetOf(queue: QueuePath): String =
    if sendsToCluster(queue) then
      QueryPlacement.Cluster.label
    else
      admission.config.poolOf(queue).map(_.name).getOrElse(JobRecorder.LocalTarget)

  // Stages stay on the server unless their queue sends them to the cluster
  private def clusterOf(job: JobInfo): Option[PlanAccelerator] =
    if sendsToCluster(QueuePath.parse(job.queue)) then
      cluster.accelerator()
    else
      None

  // The queue of the job is that of who started the run, at the time they did. `runAs`, whose
  // stages these are, may be another user, or have lost the queue since
  private def stagesOf(job: JobInfo, runAs: Principal): Option[FlowStageLauncher] = admission
    .config
    .poolOf(QueuePath.parse(job.queue))
    .map { pool =>
      val origin = JobOrigin(
        runAs,
        access.groupsOf(runAs),
        JobKind.FLOW_RUN,
        project = job.spec.project
      )
      pools.launcherOf(runAs, pool, isPermitted = admission.config.mayTarget(origin, pool))
    }

  private def launch(run: Run): Unit =
    run.started = true
    try
      threadManager.runBackgroundTask(() => execute(run))
    catch
      case _: RejectedExecutionException =>
        debug(s"The server is closing: ${run.job.jobId} stays queued")

  private def execute(run: Run): Unit =
    val job   = run.job
    val runId = runIdOf(job.spec)
    try
      if store.write(Seq(JobWrite.Start(job.jobId, job.attemptId, Instant.now()))).head then
        val end =
          try
            endOf(
              run.body(
                p => stagesOf(job, p),
                FlowRunOptions(
                  cluster = clusterOf(job),
                  maxStatementTime = maxStatementTime,
                  sharedDatabases = sharedDatabases
                ).withWaitForRunSlot(isQueued)
                  .withIsCancelRequested(() => run.cancelRequested)
                  .withStageSlots(stageSlotsOf(job))
              )
            )
          catch
            // The server is stopping: the job is LOST after the restart
            case e: InterruptedException =>
              throw e
            // Fatal errors too, or the job would look as if it still ran
            case e: Throwable =>
              warn(s"Run ${runId} of flow '${flowOf(job.spec)}' failed: ${messageOf(e)}")
              failureOf(e)
        run.isEnding = true
        store.write(Seq(finish(job, end)))
    catch
      case e: InterruptedException =>
        warn(s"Run ${runId} was stopped with the server")
        Thread.currentThread().interrupt()
      case NonFatal(e) =>
        warn(s"Failed to record run ${runId}: ${e.getMessage}")
    finally
      runs.remove(runId, run)
      if isQueued then
        admission.finish(job.jobId)
    end try

  end execute

end FlowJobs

object FlowJobs extends LogSupport:
  /** The state `FlowApi` shows for a run that waits in a queue */
  val StateQueued: String = "queued"

  /** Executes a run and returns its record */
  type Body = (StagesOf, FlowRunOptions) => Option[FlowRunRecord]

  /** What runs the query stages of a run for the user it executes as; None for the server */
  type StagesOf = Principal => Option[FlowStageLauncher]

  // Two jobs of one run never run at once
  private case class RunSession(runId: String)

  private case class End(
      state: JobState,
      statusCode: Option[String] = None,
      error: Option[String] = None
  )

  private def messageOf(e: Throwable): String = UrlRedaction.redact(
    Option(e.getMessage).getOrElse(e.toString)
  )

  private def failureOf(e: Throwable): End =
    val code =
      e match
        case w: WvletLangException =>
          w.statusCode
        case _ =>
          StatusCode.NON_RETRYABLE_INTERNAL_ERROR
    End(JobState.FAILED, Some(code.name), Some(messageOf(e)))

  private def endOf(record: Option[FlowRunRecord]): End =
    record match
      case None =>
        End(JobState.FAILED, error = Some("The run left no record"))
      case Some(r) =>
        r.state match
          case FlowRunRecord.STATE_SUCCESS =>
            End(JobState.FINISHED)
          case FlowRunRecord.STATE_CANCELLED =>
            End(JobState.CANCELED)
          case FlowRunRecord.STATE_SKIPPED =>
            End(
              JobState.CANCELED,
              error = Some(
                "Skipped: the flow it depends on is not in the required state, or the flow was at " +
                  "its concurrency limit"
              )
            )
          case _ =>
            val error = r
              .stages
              .find(_.state == StageState.Failed.stateName)
              .map(s => s"Stage ${s.name} failed: ${UrlRedaction.redact(s.error.getOrElse(""))}")
            End(JobState.FAILED, error = error)

  private def finish(job: JobInfo, end: End): JobWrite = JobWrite.Finish(
    job.jobId,
    job.attemptId,
    end.state,
    Instant.now(),
    end.statusCode,
    end.error
  )

  /** The run id of a flow run's spec */
  def runIdOf(spec: JobSpec): String = spec.flowRunId.getOrElse("")

  /** The flow of a flow run's spec */
  def flowOf(spec: JobSpec): String = spec.flow.getOrElse("")

  /** The spec of a new run of `flow`, failing on arguments the flow doesn't accept */
  def newRun(
      flow: FlowDef,
      args: List[FunctionArg],
      runAs: Principal,
      runTime: Option[Instant] = None
  ): JobSpec = JobSpec(
    flow = Some(flow.name.name),
    flowRunId = Some(ULID.newULIDString),
    flowArgs = FlowExecutor.renderBindings(FlowParams.bind(flow, args)),
    flowConcurrency = FlowScheduleConfig.fromFlow(flow).concurrency,
    runTime = runTime,
    runAsUser = runAs.user,
    runAsOrg = runAs.org
  )

  /** The spec that goes on with the run of `record`, which `flow` defines */
  def resumedRun(flow: FlowDef, record: FlowRunRecord, runAs: Principal): JobSpec = JobSpec(
    project = record.project,
    revision = record.revision,
    flow = Some(record.flowName),
    flowRunId = Some(record.runId),
    flowArgs = record.args,
    flowConcurrency = FlowScheduleConfig.fromFlow(flow).concurrency,
    runTime = record.runTimeMillis.map(Instant.ofEpochMilli),
    // A run that ended while it waited has nothing to go on with, and holds no `concurrency:` slot
    resume = record.stages.exists(s => s.attempts > 0 || s.startedAtMillis.isDefined),
    runAsUser = runAs.user,
    runAsOrg = runAs.org
  )

  /** The record of a run that ends now without having run a stage */
  def endedRecord(spec: JobSpec, state: String): FlowRunRecord =
    val now = System.currentTimeMillis()
    FlowRunRecord(
      runIdOf(spec),
      flowOf(spec),
      state,
      now,
      Some(now),
      args = spec.flowArgs,
      runTimeMillis = spec.runTime.map(_.toEpochMilli),
      project = spec.project,
      revision = spec.revision
    )

  /** The record of a run that hasn't left one, in the given state */
  def recordOf(job: JobInfo, state: String, finishedAt: Option[Instant] = None): FlowRunRecord =
    FlowRunRecord(
      runIdOf(job.spec),
      flowOf(job.spec),
      state,
      job.createdAt.toEpochMilli,
      finishedAt.map(_.toEpochMilli),
      args = job.spec.flowArgs,
      runTimeMillis = job.spec.runTime.map(_.toEpochMilli),
      project = job.spec.project,
      revision = job.spec.revision
    )

  /**
    * Runs `spec` and returns the record of the run. `compile` returns its flows, the profile, and
    * the principal its stages run as, which may have changed while the run waited. A run that fails
    * before it has a record, such as one that no longer compiles, gets one here
    */
  def execute(
      spec: JobSpec,
      compile: () => (LoadedFlows, Profile, Principal),
      workEnv: WorkEnv,
      runStore: FlowRunStore,
      taskQueue: TaskQueue,
      options: FlowRunOptions,
      commands: Principal => Option[CommandRunner],
      stages: StagesOf
  ): Option[FlowRunRecord] =
    try
      val (loaded, profile, runAs) = compile()
      executeCompiled(
        spec,
        loaded,
        profile,
        workEnv,
        runStore,
        taskQueue,
        options
          .withAuditUser(runAs.user)
          .copy(commandRunner = commands(runAs), stageLauncher = stages(runAs))
      )
    catch
      case NonFatal(e) =>
        // A run that was deleted while it executed stays deleted
        if !FlowExecutor.isRunLost(e) && runStore.get(runIdOf(spec)).isEmpty then
          runStore.save(endedRecord(spec, FlowRunRecord.STATE_FAILED))
        throw e

  private def executeCompiled(
      spec: JobSpec,
      loaded: LoadedFlows,
      profile: Profile,
      workEnv: WorkEnv,
      runStore: FlowRunStore,
      taskQueue: TaskQueue,
      options: FlowRunOptions
  ): Option[FlowRunRecord] =
    val runId      = runIdOf(spec)
    val (_, flow)  = loaded.find(flowOf(spec))
    val resumeFrom =
      Option.when(spec.resume) {
        runStore
          .get(runId)
          .getOrElse(throw StatusCode.INVALID_ARGUMENT.newException(s"Run ${runId} has no record"))
      }
    val zone = FlowScheduleConfig.fromFlow(flow).zoneId
    FlowRunLauncher.execute(
      loaded,
      flow.name.name,
      profile,
      workEnv,
      runStore,
      resumeFrom = resumeFrom,
      args = FlowExecutor.argsOf(flow, spec.flowArgs, runId),
      taskQueue = Some(taskQueue),
      run = options.withRunId(runId).copy(runTime = spec.runTime.map(_.atZone(zone)))
    )
    runStore.get(runId)

  end executeCompiled

end FlowJobs
