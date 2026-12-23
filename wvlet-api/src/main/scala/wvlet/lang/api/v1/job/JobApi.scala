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
package wvlet.lang.api.v1.job

import wvlet.lang.api.v1.query.ClusterQuery
import wvlet.uni.http.RequestAttributes
import wvlet.uni.http.router.RxRouter
import wvlet.uni.http.router.RxRouterProvider
import wvlet.uni.util.ULID

import java.time.Instant

/** What a job runs. `label` is the name stored in the job history */
enum JobKind(val label: String):
  /** A query submitted over the RPC API (`submitQuery`) */
  case QUERY extends JobKind("query")

  /** A statement of the native query protocol (`POST /v1/statement`) */
  case STATEMENT extends JobKind("statement")

  /** A run of a flow: started, resumed, or fired by a schedule */
  case FLOW_RUN extends JobKind("flow_run")

object JobKind:
  def fromLabel(label: String): Option[JobKind] = values.find(_.label == label)

/**
  * The state of a job. A job moves QUEUED → RUNNING → FINISHED | FAILED | CANCELED; a queued job
  * may also end FAILED or CANCELED without running. LOST marks a running job whose runner stopped
  * without reporting a result; it is never retried by itself.
  */
enum JobState(val isFinished: Boolean):
  case QUEUED   extends JobState(isFinished = false)
  case RUNNING  extends JobState(isFinished = false)
  case FINISHED extends JobState(isFinished = true)
  case FAILED   extends JobState(isFinished = true)
  case CANCELED extends JobState(isFinished = true)
  case LOST     extends JobState(isFinished = true)

object JobState:
  def fromName(name: String): Option[JobState] = values.find(_.toString == name)

/**
  * What a job runs, complete enough for a runner outside the server (a container launched per job)
  * to run it without the server's in-memory state.
  *
  * @param statement
  *   the query or statement text, for `query` and `statement` jobs
  * @param language
  *   the statement's language (`wvlet`, `sql`, or `auto`), known only for a statement that ran
  *   whole and is kept as it was sent, so that [[JobApi.retryJob]] can run it again
  * @param debugRun
  *   whether the statement's `test` expressions are evaluated
  * @param project
  *   the deployed project of a flow run; None for a flow of the server's work folder
  * @param revision
  *   the project revision a flow run compiles
  * @param flow
  *   the flow a flow run runs
  * @param flowRunId
  *   the id of the run, with which `FlowApi` shows its stages. Resuming a run is a new job of the
  *   same run
  * @param flowArgs
  *   the flow's arguments, each as a wvlet literal
  * @param flowConcurrency
  *   how many runs of the flow may run at once
  * @param runTime
  *   the logical time of the run (`run_time`), for a run that a schedule fired
  * @param resume
  *   whether the job goes on with a run that ended before, skipping its successful stages
  * @param runAsUser
  *   the principal the job runs as
  * @param runAsOrg
  *   that principal's org
  */
case class JobSpec(
    statement: Option[String] = None,
    language: Option[String] = None,
    debugRun: Boolean = true,
    profile: Option[String] = None,
    sessionId: Option[String] = None,
    project: Option[String] = None,
    revision: Option[Int] = None,
    flow: Option[String] = None,
    flowRunId: Option[String] = None,
    flowArgs: Map[String, String] = Map.empty,
    flowConcurrency: Option[Int] = None,
    runTime: Option[Instant] = None,
    resume: Boolean = false,
    runAsUser: String = "",
    runAsOrg: Option[String] = None
)

/**
  * A job as the job store holds it.
  *
  * @param jobId
  *   the job's id; the query id of a query or statement, the run id of a flow run's first job
  * @param queue
  *   the queue the job was admitted through
  * @param target
  *   the execution target that runs it (`cluster`: its queue sends it to the server's cluster;
  *   `local`: any other job of this server)
  * @param attemptId
  *   the current attempt; a state change naming another attempt is rejected
  * @param ownerAdmin
  *   whether the owner is a server admin principal, for the visibility rule
  * @param statusCode
  *   the error code of a FAILED or CANCELED job
  * @param waitingReason
  *   why a queued job, or a stage of a running flow, doesn't run yet, such as `queue 'batch' is at
  *   4/4 running`. Not stored
  */
case class JobInfo(
    jobId: String,
    kind: JobKind,
    state: JobState,
    queue: String,
    target: String,
    attemptId: String,
    ownerUser: String,
    ownerOrg: Option[String] = None,
    ownerAdmin: Boolean = false,
    requestId: Option[String] = None,
    spec: JobSpec = JobSpec(),
    createdAt: Instant,
    startedAt: Option[Instant] = None,
    finishedAt: Option[Instant] = None,
    statusCode: Option[String] = None,
    error: Option[String] = None,
    resultRows: Option[Long] = None,
    waitingReason: Option[String] = None
)

/** Which job [[JobApi.getJob]] reads */
case class JobRequest(jobId: String)

/**
  * Which job [[JobApi.retryJob]] runs again. The same `requestId` starts one job however often it
  * is sent, so a client may resend a request whose answer was lost
  */
case class JobRetryRequest(jobId: String, requestId: ULID = ULID.newULID)

/**
  * Filters of [[JobApi.listJobs]]. `pageToken` is the `nextPageToken` of the previous page
  */
case class JobListRequest(
    kinds: Seq[JobKind] = Nil,
    states: Seq[JobState] = Nil,
    queue: Option[String] = None,
    createdAfter: Option[Instant] = None,
    createdBefore: Option[Instant] = None,
    pageToken: Option[String] = None,
    limit: Int = JobListRequest.DefaultLimit
)

object JobListRequest:
  val DefaultLimit: Int = 100
  val MaxLimit: Int     = 1000

/**
  * What a job ran on the server's cluster, as it ended. Empty for a job that isn't finished or ran
  * only on the server
  */
case class JobStages(jobId: String, clusterQueries: Seq[ClusterQuery] = Nil)

/** The job an action left or started: `jobId` in the state `state` */
case class JobActionResult(jobId: String, state: JobState)

case class JobList(jobs: Seq[JobInfo], nextPageToken: Option[String] = None)

/**
  * Jobs the server ran or runs, from its durable job store. A caller sees its own jobs, its org's
  * as an org admin, and every job as a server admin; others' jobs answer "not found". The
  * `attributes` are filled by the server with the caller's identity; clients leave them out
  */
trait JobApi:
  /** One job. Fails with NOT_FOUND for an unknown, expired, or hidden job */
  def getJob(request: JobRequest, attributes: RequestAttributes = RequestAttributes.empty): JobInfo

  /**
    * The cluster stages of one job, kept as long as the job, so that a slow query can be examined
    * after a restart. Fails with NOT_FOUND like [[getJob]]
    */
  def getJobStages(
      request: JobRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): JobStages

  /** Jobs matching the filters, newest first, one page at a time */
  def listJobs(
      request: JobListRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): JobList

  /**
    * Cancel a waiting or running job. A finished job stays as it is, and the result tells its
    * state. Fails with NOT_FOUND like [[getJob]]
    */
  def cancelJob(
      request: JobRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): JobActionResult

  /**
    * Run a FAILED, CANCELED, or LOST job again as a new job of the caller, in the queue the rules
    * choose for the caller. Of a statement, read the result's first rows with `getQueryInfo`; a
    * flow run goes on from the stages that succeeded, as `FlowApi.resumeRun` does. Fails for a
    * statement whose text isn't known in full: one that ran a part of its text, or with credentials
    * that were redacted
    */
  def retryJob(
      request: JobRetryRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): JobActionResult

end JobApi

object JobApi extends RxRouterProvider:
  override def router: RxRouter = RxRouter.of[JobApi]
