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
import scala.annotation.tailrec

/** What a job runs. `label` is the name stored in the job history */
enum JobKind(val label: String):
  /** A query submitted over the RPC API (`submitQuery`) */
  case QUERY extends JobKind("query")

  /**
    * A statement of the native query protocol (`POST /v1/statement`) or a query of the HTTP query
    * API (`POST /v1/queries`)
    */
  case STATEMENT extends JobKind("statement")

  /** A run of a flow: started, resumed, or fired by a schedule */
  case FLOW_RUN extends JobKind("flow_run")

  /** A command that runs on a machine outside the server, under that machine's runner */
  case TASK extends JobKind("task")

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
  * A command to run on a machine, and what it needs there.
  *
  * @param command
  *   the command line, which the runner gives to `bash -c`. One that holds a secret is refused,
  *   since the job history keeps it
  * @param folder
  *   the folder it runs in; the runner's own if None
  * @param machine
  *   the machine it runs on, or `<machine>-bench` for its benchmark cores; None for any machine the
  *   caller may use
  * @param cpus
  *   the CPUs set aside for it
  * @param memoryBytes
  *   the memory set aside for it
  * @param timeLimitSeconds
  *   the runner ends it after this time
  * @param exclusive
  *   whether it needs the machine alone, as a benchmark does
  * @param name
  *   what people call it, such as `TPC-H A/B`
  * @param labels
  *   what else tells people which task it is, such as `pr` and `branch`. See [[TaskLabels]]
  */
case class TaskSpec(
    command: String,
    folder: Option[String] = None,
    machine: Option[String] = None,
    cpus: Int = 1,
    memoryBytes: Long = TaskSpec.DefaultMemoryBytes,
    timeLimitSeconds: Long = TaskSpec.DefaultTimeLimitSeconds,
    exclusive: Boolean = false,
    name: Option[String] = None,
    labels: Map[String, String] = Map.empty
):
  def withFolder(folder: String): TaskSpec              = copy(folder = Some(folder))
  def noFolder(): TaskSpec                              = copy(folder = None)
  def withMachine(machine: String): TaskSpec            = copy(machine = Some(machine))
  def noMachine(): TaskSpec                             = copy(machine = None)
  def withCpus(n: Int): TaskSpec                        = copy(cpus = n)
  def withMemoryBytes(n: Long): TaskSpec                = copy(memoryBytes = n)
  def withTimeLimitSeconds(n: Long): TaskSpec           = copy(timeLimitSeconds = n)
  def withExclusive(exclusive: Boolean): TaskSpec       = copy(exclusive = exclusive)
  def withName(name: String): TaskSpec                  = copy(name = Some(name))
  def noName(): TaskSpec                                = copy(name = None)
  def withLabels(labels: Map[String, String]): TaskSpec = copy(labels = labels)

  /**
    * The command as a person wrote it: that of an `sh"..."` stage begins with lines that the server
    * added, and has its values in variables. For display only, never to be run
    */
  def shownCommand: String = TaskSpec.shown(command)

object TaskSpec:
  // What `ShellCommand` in wvlet-lang puts around the command of a stage
  private val StageHeader = "set -eo pipefail\n"
  private val StageValue  = "^(__wv_\\d+)='([^']*(?:'\\\\''[^']*)*)'\n".r

  private def shown(command: String): String =
    @tailrec
    def withValues(rest: String, values: List[(String, String)]): String =
      StageValue.findFirstMatchIn(rest) match
        case Some(m) =>
          withValues(m.after.toString, (m.group(1), m.group(2).replace("'\\''", "'")) :: values)
        case None =>
          values.foldLeft(rest) { case (text, (name, value)) =>
            val ref = s"$${${name}}"
            text.replace(s"\"${ref}\"", value).replace(ref, value)
          }
    if command.startsWith(StageHeader) then
      withValues(command.stripPrefix(StageHeader), Nil)
    else
      command

  val DefaultMemoryBytes: Long      = 1L << 30
  val DefaultTimeLimitSeconds: Long = 3600L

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
  * @param runAsGroups
  *   the groups its identity provider named, of a task's owner, whose grants are checked again when
  *   the task starts
  * @param task
  *   the command of a task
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
    runAsOrg: Option[String] = None,
    runAsGroups: Seq[String] = Nil,
    task: Option[TaskSpec] = None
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
  *   `local`: any other job of this server). For a task, the name of its machine, or `any` until it
  *   starts on one
  * @param attemptId
  *   the current attempt; a state change naming another attempt is rejected
  * @param ownerAdmin
  *   whether the owner is a server admin principal, for the visibility rule
  * @param statusCode
  *   the error code of a FAILED or CANCELED job
  * @param waitingReason
  *   why a queued job, a stage of a running flow, or a running query without a cluster worker yet
  *   has to wait, such as `queue 'batch' is at 4/4 running`. Not stored
  * @param exitCode
  *   the exit code of a task's command, if it ended by itself
  * @param cancelRequestedAt
  *   when a running task was asked to stop; it is CANCELED once its runner has stopped it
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
    waitingReason: Option[String] = None,
    exitCode: Option[Int] = None,
    cancelRequestedAt: Option[Instant] = None
)

/**
  * A task to run with [[JobApi.submitTask]]. The same `requestId`, which becomes the job's id,
  * starts one task however often it is sent
  */
case class TaskSubmitRequest(task: TaskSpec, requestId: ULID = ULID.newULID)

/**
  * Which part of a task's log [[JobApi.getTaskLog]] reads.
  *
  * @param offset
  *   the byte to begin at: the `nextOffset` of the page before. None for the end of the log
  * @param waitMillis
  *   how long to wait for more output while the task runs, to follow it
  */
case class TaskLogRequest(
    jobId: String,
    offset: Option[Long] = None,
    maxBytes: Int = TaskLogRequest.MaxBytes,
    waitMillis: Long = 0
)

object TaskLogRequest:
  val MaxBytes: Int = 256 * 1024

/**
  * A part of a task's log.
  *
  * @param size
  *   the bytes of the log so far
  * @param state
  *   the state of the task when the log was read. After a final one, the log doesn't grow
  */
case class TaskLogPage(
    text: String = "",
    offset: Long = 0,
    nextOffset: Long = 0,
    size: Long = 0,
    state: Option[JobState] = None
)

/** Which job [[JobApi.getJob]] reads */
case class JobRequest(jobId: String)

/**
  * Which job [[JobApi.retryJob]] runs again. The same `requestId` starts one job however often it
  * is sent, so a client may resend a request whose answer was lost
  */
case class JobRetryRequest(jobId: String, requestId: ULID = ULID.newULID)

/**
  * Filters of [[JobApi.listJobs]]. `pageToken` is the `nextPageToken` of the previous page. A task
  * matches `labels` if it has them all, and other jobs have none
  */
case class JobListRequest(
    kinds: Seq[JobKind] = Nil,
    states: Seq[JobState] = Nil,
    queue: Option[String] = None,
    createdAfter: Option[Instant] = None,
    createdBefore: Option[Instant] = None,
    pageToken: Option[String] = None,
    limit: Int = JobListRequest.DefaultLimit,
    labels: Map[String, String] = Map.empty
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
  /**
    * One job. Fails with NOT_FOUND for an unknown, expired, or hidden job, or with
    * RESOURCE_EXHAUSTED if the server can't record jobs any more and so can't tell
    */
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
    * state. A running task stays RUNNING until its runner has stopped it. Fails with NOT_FOUND like
    * [[getJob]]
    */
  def cancelJob(
      request: JobRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): JobActionResult

  /**
    * Run a FAILED, CANCELED, or LOST job again as a new job of the caller, in the queue the rules
    * choose for the caller. Of a statement, read the result's first rows with `getQueryInfo`; a
    * flow run goes on from the stages that succeeded, as `FlowApi.resumeRun` does. A task waits in
    * line again. Fails for a statement whose text isn't known in full: one that ran a part of its
    * text, or with credentials that were redacted
    */
  def retryJob(
      request: JobRetryRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): JobActionResult

  /**
    * Run a command on a machine, once one has room. Needs `run_task` on the machine, as cancelling
    * and retrying the task do. Fails with NOT_IMPLEMENTED on a server without `machines.jsonc`
    */
  def submitTask(
      request: TaskSubmitRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): JobActionResult

  /** Reads the output of a task. Needs to see the job, and `run_task` on its machine */
  def getTaskLog(
      request: TaskLogRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): TaskLogPage

end JobApi

object JobApi extends RxRouterProvider:
  override def router: RxRouter = RxRouter.of[JobApi]
