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
import wvlet.lang.api.StatementSecrets
import wvlet.lang.api.StatusCode
import wvlet.lang.api.v1.flow.FlowApi
import wvlet.lang.api.v1.flow.FlowApi.FlowRunRequest
import wvlet.lang.api.v1.job.JobActionResult
import wvlet.lang.api.v1.job.JobApi
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobKind
import wvlet.lang.api.v1.job.JobList
import wvlet.lang.api.v1.job.JobListRequest
import wvlet.lang.api.v1.job.JobRequest
import wvlet.lang.api.v1.job.JobRetryRequest
import wvlet.lang.api.v1.job.JobStages
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.job.TaskLogPage
import wvlet.lang.api.v1.job.TaskLogRequest
import wvlet.lang.api.v1.job.TaskSubmitRequest
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.server.QueryService
import wvlet.lang.server.auth.Authenticator.principalOf
import wvlet.uni.http.RequestAttributes
import wvlet.uni.http.ServiceStatus
import wvlet.uni.util.ULID

import scala.concurrent.Await
import scala.concurrent.Promise
import scala.concurrent.duration.Duration
import scala.util.Failure
import scala.util.Success

/**
  * Reads, cancels, and retries jobs with the visibility of `listQueries`: a caller's own jobs, the
  * org's for an org admin, and all for a server admin ([[QueryService.canSee]])
  */
class JobApiImpl(
    store: JobStore,
    access: AccessControl,
    queries: QueryService,
    flows: FlowApi,
    admission: JobAdmission,
    tasks: MachineTasks
) extends JobApi:
  // The jobs that retry requests of flow runs started, so that a request sent again starts no other
  private val flowRetries =
    new java.util.LinkedHashMap[(Principal, ULID), Promise[JobActionResult]]:
      override def removeEldestEntry(
          e: java.util.Map.Entry[(Principal, ULID), Promise[JobActionResult]]
      ): Boolean = size > JobApiImpl.MaxKeptRetries

  private def visibleTo(viewer: Principal)(job: JobInfo): Boolean = QueryService.canSee(
    access,
    viewer,
    Principal(job.ownerUser, org = job.ownerOrg, isAdmin = job.ownerAdmin)
  )

  // As an answer shows it: resuming a run reads its arguments from the store
  private def shown(job: JobInfo): JobInfo =
    if job.spec.flowArgs.isEmpty then
      job
    else
      job.copy(spec = job.spec.copy(flowArgs = StatementSecrets.redactArgs(job.spec.flowArgs)))

  override def getJob(request: JobRequest, attributes: RequestAttributes): JobInfo =
    val viewer = principalOf(attributes)
    store
      .get(request.jobId)
      .filter(visibleTo(viewer))
      .map(job => shown(withReason(() => tasks.waitingReasons)(job)))
      // Others' jobs answer like missing ones, so their ids don't leak
      .getOrElse {
        store.checkRecording()
        throw ServiceStatus.NOT_FOUND_U5.newException(s"Job not found: ${request.jobId}")
      }

  private def withReason(taskReasons: () => Map[String, String])(job: JobInfo): JobInfo =
    // A stage of a running flow may wait too
    if job.kind == JobKind.TASK then
      if job.state == JobState.QUEUED then
        job.copy(waitingReason = taskReasons().get(job.jobId))
      else
        job
    else if job.state == JobState.QUEUED ||
      (job.state == JobState.RUNNING && job.kind == JobKind.FLOW_RUN)
    then
      job.copy(waitingReason = admission.waitingReason(job.jobId))
    else if job.state == JobState.RUNNING then
      job.copy(waitingReason = queries.workerWaitOf(job.jobId))
    else
      job

  override def getJobStages(request: JobRequest, attributes: RequestAttributes): JobStages =
    val job = getJob(request, attributes)
    JobStages(job.jobId, store.clusterQueries(job.jobId))

  override def listJobs(request: JobListRequest, attributes: RequestAttributes): JobList =
    val page = store.list(request, visibleTo(principalOf(attributes)))
    // Once per page
    lazy val taskReasons = tasks.waitingReasons
    page.copy(jobs = page.jobs.map(job => shown(withReason(() => taskReasons)(job))))

  // A cancelled query is CANCELED in QueryService before its worker reports it to the store
  private def stateOf(job: JobInfo): JobState =
    if job.kind == JobKind.FLOW_RUN || job.kind == JobKind.TASK then
      job.state
    else
      queries
        .liveStatusOf(job.jobId)
        .flatMap(s => JobState.fromName(s.toString))
        .getOrElse(job.state)

  override def cancelJob(request: JobRequest, attributes: RequestAttributes): JobActionResult =
    val job = getJob(request, attributes)
    if job.kind == JobKind.FLOW_RUN then
      if !job.state.isFinished then
        flows.cancelRun(FlowRunRequest(FlowJobs.runIdOf(job.spec)), attributes)
    else if job.kind == JobKind.TASK then
      if !job.state.isFinished then
        tasks.cancel(job, principalOf(attributes))
    else if !stateOf(job).isFinished then
      queries.cancel(job.jobId, principalOf(attributes))
    JobActionResult(job.jobId, stateOf(store.get(job.jobId).getOrElse(job)))

  override def retryJob(request: JobRetryRequest, attributes: RequestAttributes): JobActionResult =
    val job   = getJob(JobRequest(request.jobId), attributes)
    val state = stateOf(job)

    def refuse(why: String): Nothing =
      throw StatusCode.INVALID_ARGUMENT.newException(s"Job ${job.jobId} can't be retried: ${why}")

    if !state.isFinished || state == JobState.FINISHED then
      refuse(s"it is ${state}")
    if job.kind == JobKind.FLOW_RUN then
      retryFlowRun(job, request, attributes)
    else if job.kind == JobKind.TASK then
      submitTask(TaskSubmitRequest(job.spec.task.get, request.requestId), attributes)
    else
      retryStatement(job, request, attributes, refuse)

  end retryJob

  override def submitTask(
      request: TaskSubmitRequest,
      attributes: RequestAttributes
  ): JobActionResult = tasks.submit(request.task, principalOf(attributes), request.requestId)

  override def getTaskLog(request: TaskLogRequest, attributes: RequestAttributes): TaskLogPage =
    val job = getJob(JobRequest(request.jobId), attributes)
    tasks.readLog(job, principalOf(attributes), request)

  private def retryFlowRun(
      job: JobInfo,
      request: JobRetryRequest,
      attributes: RequestAttributes
  ): JobActionResult =
    val key   = (principalOf(attributes), request.requestId)
    val mine  = Promise[JobActionResult]()
    val first = flowRetries.synchronized(Option(flowRetries.putIfAbsent(key, mine)))
    if first.isEmpty then
      // Outside the lock: resuming compiles the flow
      mine.complete(
        try
          val resumed = flows.resumeRun(FlowRunRequest(FlowJobs.runIdOf(job.spec)), attributes)
          resumed.jobId match
            case Some(jobId) =>
              Success(JobActionResult(jobId, JobState.QUEUED))
            case None =>
              throw StatusCode.INVALID_ARGUMENT.newException(resumed.message)
        catch
          // Fatal ones too, which `Try` lets through: the same request sent again waits for this
          case e: Throwable =>
            Failure(e)
      )
      if mine.future.value.exists(_.isFailure) then
        flowRetries.synchronized(flowRetries.remove(key))
    Await.result(first.getOrElse(mine).future, Duration.Inf)

  private def retryStatement(
      job: JobInfo,
      request: JobRetryRequest,
      attributes: RequestAttributes,
      refuse: String => Nothing
  ): JobActionResult =
    (job.spec.statement, job.spec.language) match
      case (Some(statement), Some(language)) =>
        val response = queries.enqueue(
          QueryRequest(
            query = statement,
            querySelection = QuerySelection.All,
            isDebugRun = job.spec.debugRun,
            profile = job.spec.profile,
            // Kept in memory for whoever looks at the retry
            maxRows = Some(JobApiImpl.RetryMaxRows),
            sessionId = job.spec.sessionId,
            requestId = request.requestId,
            language = Some(language)
          ),
          principalOf(attributes)
        )
        JobActionResult(response.queryId, JobState.QUEUED)
      case _ =>
        refuse("the job history doesn't have the full statement it ran. Submit it again")

end JobApiImpl

object JobApiImpl:
  /** Rows of its result a retried statement keeps */
  val RetryMaxRows: Int = 10000

  private val MaxKeptRetries = 1000
