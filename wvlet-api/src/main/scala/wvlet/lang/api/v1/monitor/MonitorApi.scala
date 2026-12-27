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
package wvlet.lang.api.v1.monitor

import wvlet.uni.http.RequestAttributes
import wvlet.uni.http.router.RxRouter
import wvlet.uni.http.router.RxRouterProvider

/**
  * What the monitor watches: a machine or a CI service. Its rows describe now only if `reachable`
  * is true and `lastSeenAt` is recent; an old `checkedAt` means that the collector is off.
  *
  * @param kind
  *   `machine` or `ci`
  * @param checkedAt
  *   the last attempt to reach it, in epoch milliseconds like every time here
  * @param syncedAt
  *   the time up to which the list of CI runs is complete
  */
case class MonitorSource(
    name: String,
    kind: String,
    reachable: Boolean,
    checkedAt: Option[Long] = None,
    lastSeenAt: Option[Long] = None,
    error: Option[String] = None,
    syncedAt: Option[Long] = None,
    cpus: Option[Int] = None,
    memoryBytes: Option[Long] = None
)

/** The average load of a machine over the [[MonitoredMachines.pointMillis]] from `at` */
case class LoadPoint(
    host: String,
    at: Long,
    cpuPercent: Option[Double] = None,
    memoryUsedBytes: Option[Long] = None,
    gpuPercent: Option[Double] = None
)

/** The newest sample of a machine */
case class MachineLoad(
    host: String,
    sampledAt: Long,
    cpuPercent: Option[Double] = None,
    load1: Option[Double] = None,
    memoryUsedBytes: Option[Long] = None,
    swapUsedBytes: Option[Long] = None,
    diskUsedBytes: Option[Long] = None,
    diskTotalBytes: Option[Long] = None,
    gpuPercent: Option[Double] = None
)

/**
  * A task that holds a machine or waits for it.
  *
  * @param kind
  *   `lock` for a command under the machine's lock, `remote-test` for a run of the test script
  * @param state
  *   `waiting`, `running`, or `ended`
  * @param mode
  *   `exclusive` if it needs the machine alone, else `shared`
  * @param result
  *   `passed`, `failed`, `canceled`, or `lost`; None if nobody recorded it
  * @param name
  *   what people call it. The monitor records none, but tasks of the job queue may have one, and
  *   `labels`
  */
case class MachineTask(
    id: String,
    host: String,
    kind: String,
    state: String,
    mode: String,
    waitsFor: Option[String] = None,
    command: String = "",
    folder: Option[String] = None,
    step: Option[String] = None,
    result: Option[String] = None,
    queuedAt: Option[Long] = None,
    startedAt: Option[Long] = None,
    endedAt: Option[Long] = None,
    lastSeenAt: Option[Long] = None,
    name: Option[String] = None,
    labels: Map[String, String] = Map.empty
)

/** A container that runs on a machine. 100% CPU is one core */
case class MachineContainer(
    host: String,
    containerId: String,
    name: String,
    image: String,
    createdAt: Option[Long] = None,
    cpuPercent: Option[Double] = None,
    memoryBytes: Option[Long] = None
)

/**
  * What the machines did from `sinceMillis` to `nowMillis`.
  *
  * @param pointMillis
  *   the time that one of `points` stands for. Nothing was recorded where a point is missing
  * @param missing
  *   tables that the server lacks or the caller may not see. What they would tell is unknown, not
  *   empty
  * @param truncated
  *   whether older ended tasks were left out
  */
case class MonitoredMachines(
    nowMillis: Long,
    sinceMillis: Long,
    pointMillis: Long,
    sources: Seq[MonitorSource] = Nil,
    points: Seq[LoadPoint] = Nil,
    loads: Seq[MachineLoad] = Nil,
    tasks: Seq[MachineTask] = Nil,
    containers: Seq[MachineContainer] = Nil,
    missing: Seq[String] = Nil,
    truncated: Boolean = false
)

/** One start of a CI workflow. `conclusion` is empty before the end */
case class CiRun(
    runId: Long,
    repository: String,
    workflow: String,
    event: String = "",
    branch: String = "",
    commitSha: String = "",
    title: String = "",
    pr: Option[Int] = None,
    attempt: Int = 1,
    state: String,
    conclusion: String = "",
    createdAt: Option[Long] = None,
    updatedAt: Option[Long] = None
)

/**
  * A job of a CI run.
  *
  * @param logState
  *   `requested`, `stored`, or `missing`; None if nobody asked for its log
  */
case class CiJob(
    jobId: Long,
    runId: Long,
    workflow: String,
    name: String,
    attempt: Int = 1,
    runner: String = "",
    labels: String = "",
    state: String,
    conclusion: String = "",
    queuedAt: Option[Long] = None,
    startedAt: Option[Long] = None,
    endedAt: Option[Long] = None,
    logState: Option[String] = None
)

/**
  * CI runs and jobs that are unfinished or changed since `sinceMillis`, without skipped ones. See
  * [[MonitoredMachines]] for `missing` and `truncated`
  */
case class MonitoredCi(
    nowMillis: Long,
    sinceMillis: Long,
    sources: Seq[MonitorSource] = Nil,
    runs: Seq[CiRun] = Nil,
    jobs: Seq[CiJob] = Nil,
    missing: Seq[String] = Nil,
    truncated: Boolean = false
)

/** A step of a CI job */
case class CiStep(
    number: Int,
    name: String,
    state: String,
    conclusion: String = "",
    startedAt: Option[Long] = None,
    endedAt: Option[Long] = None
)

/**
  * The log of a task or a CI job.
  *
  * @param state
  *   `none` if nobody asked for it, `requested`, `stored`, or `missing`
  * @param text
  *   the log's end; `truncated` tells that the start is left out
  * @param error
  *   why it is missing, or why the last attempt to fetch it failed
  * @param missing
  *   the tables that are absent or hidden from the caller. If any is, `none` doesn't mean that
  *   nobody asked
  */
case class MonitorLog(
    state: String,
    text: String = "",
    truncated: Boolean = false,
    fetchedAt: Option[Long] = None,
    error: Option[String] = None,
    steps: Seq[CiStep] = Nil,
    missing: Seq[String] = Nil
)

/** Reads what happened since `sinceMillis`, at most [[MonitorApi.MaxWindowMillis]] ago */
case class MonitorRequest(sinceMillis: Long)

/** Which log to read: of the machine task `taskId`, or else of the CI job `jobId` */
case class MonitorLogRequest(taskId: Option[String] = None, jobId: Option[Long] = None)

/**
  * Reads what the monitor recorded about test machines and CI, in the tables of the server's
  * connector named `monitor` (see design/monitoring.md). Callers see the tables they may read. The
  * `attributes` are filled by the server with the caller's identity; clients leave them out
  */
trait MonitorApi:
  /**
    * What is watched. Empty on a server without a monitor, or if the caller may not see it. Cheap
    * enough to decide whether to show the monitor at all
    */
  def listSources(attributes: RequestAttributes = RequestAttributes.empty): Seq[MonitorSource]

  /** The machines, their load, and what runs, waits, and ended on them */
  def getMachines(
      request: MonitorRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): MonitoredMachines

  /** CI runs with their jobs */
  def getCi(
      request: MonitorRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): MonitoredCi

  /** The end of a log, at most [[MonitorApi.MaxLogChars]] */
  def getLog(
      request: MonitorLogRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): MonitorLog

object MonitorApi extends RxRouterProvider:
  override def router: RxRouter = RxRouter.of[MonitorApi]

  /** The connector of the server's profile that holds the monitor's tables */
  val ConnectorName: String = "monitor"

  val MaxWindowMillis: Long = 7L * 24 * 60 * 60 * 1000
  val MaxLogChars: Int      = 1024 * 1024
