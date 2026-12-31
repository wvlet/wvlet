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

import wvlet.uni.http.RequestAttributes
import wvlet.uni.http.router.RxRouter
import wvlet.uni.http.router.RxRouterProvider

import java.time.Instant

/**
  * A machine that runs tasks.
  *
  * @param cpus
  *   the CPUs its tasks may use together
  * @param memoryBytes
  *   the memory its tasks may use together
  * @param isConnected
  *   whether its runner answers now. Its tasks wait while it doesn't
  * @param lastSeenAt
  *   when its runner last called, since the server started
  * @param usedCpus
  *   the CPUs set aside for the tasks it has now
  * @param usedMemoryBytes
  *   the memory set aside for them
  * @param tasks
  *   how many tasks it has now
  * @param benchCores
  *   the cores for a task that names `<name>-bench`, such as `5-9,15-19`; None if it has no such
  *   part
  * @param launcher
  *   for a pool, how the server starts a querier for each task, such as `local`; None for a machine
  * @param maxRunning
  *   for a pool, how many tasks it runs at a time at most. `cpus` and `memoryBytes` are what so
  *   many queriers have together
  * @param onlyNamed
  *   whether it gets only the tasks that name it
  */
case class MachineInfo(
    name: String,
    cpus: Int,
    memoryBytes: Long,
    isConnected: Boolean = false,
    lastSeenAt: Option[Instant] = None,
    usedCpus: Int = 0,
    usedMemoryBytes: Long = 0,
    tasks: Int = 0,
    benchCores: Option[String] = None,
    launcher: Option[String] = None,
    maxRunning: Option[Int] = None,
    onlyNamed: Boolean = false
)

case class MachineList(machines: Seq[MachineInfo] = Nil)

/** A task that a runner has. Reports of another attempt change nothing */
case class TaskAttempt(jobId: String, attemptId: String)

/**
  * Asks for a task of `machine`, for at most `waitMillis`.
  *
  * @param runnerId
  *   an id of the runner's process. A new one takes the machine over from the one before
  */
case class TaskLeaseRequest(machine: String, runnerId: String, waitMillis: Long = 0)

/**
  * A task for the runner. It must report the start, and be told to go on, before it runs it
  *
  * @param benchCores
  *   the machine's benchmark cores, if it has some. While a task runs on them, the runner keeps the
  *   machine's other tasks off them
  * @param onBenchCores
  *   whether this task runs on them
  */
case class LeasedTask(
    attempt: TaskAttempt,
    task: TaskSpec,
    benchCores: Option[String] = None,
    onBenchCores: Boolean = false
)

/**
  * @param task
  *   None when nothing came in time; ask again
  * @param heartbeatMillis
  *   how often to send heartbeats at least
  * @param maxLogBytes
  *   how much of a task's output the server keeps
  * @param isReplaced
  *   whether a newer runner serves the machine. This one should finish what it runs, and end
  */
case class TaskLeaseResponse(
    task: Option[LeasedTask] = None,
    heartbeatMillis: Long,
    maxLogBytes: Long,
    isReplaced: Boolean = false
)

/**
  * @param tokenHash
  *   the SHA-256, in hex, of `wvq_<job id>_<attempt id>_<secret>` with a random secret that the
  *   querier made. The same request may be sent again, as its answer can be lost
  */
case class LaunchClaimRequest(tokenHash: String)

/**
  * @param reason
  *   why the code is refused
  */
case class LaunchClaimResponse(accepted: Boolean, reason: Option[String] = None)

/**
  * Asks for the task that a querier of a pool was launched for, which it must then start like a
  * leased one
  */
case class TaskFetchRequest(machine: String, attempt: TaskAttempt)

/**
  * @param runnerId
  *   an id of the process that asks. Of several with the same attempt, the server lets one run the
  *   task, which may ask again. A pool needs it, as `<launch id>.<an id of the process>`: a launch
  *   may start two processes
  */
case class TaskStartRequest(machine: String, attempt: TaskAttempt, runnerId: Option[String] = None)

/**
  * @param accepted
  *   whether the runner may run the task. If not, it must drop it
  */
case class TaskStartResponse(accepted: Boolean)

/**
  * Tells the server that a runner lives and still has these tasks.
  *
  * @param waitsForMachine
  *   the job ids among them that wait for the machine's lock, which something else holds
  */
case class TaskHeartbeatRequest(
    machine: String,
    attempts: Seq[TaskAttempt] = Nil,
    waitsForMachine: Seq[String] = Nil
)

/**
  * What to do with the tasks of a heartbeat.
  *
  * @param cancel
  *   attempts to stop, and to report as canceled
  * @param unknown
  *   attempts to stop without a report: the server gave them up, and may run the job under another
  */
case class TaskHeartbeatResponse(cancel: Seq[TaskAttempt] = Nil, unknown: Seq[TaskAttempt] = Nil)

/**
  * More output of a running task. `offset` is where `text` begins, in bytes of UTF-8, counted from
  * the start of the output
  */
case class TaskLogAppend(machine: String, attempt: TaskAttempt, offset: Long, text: String)

/**
  * @param size
  *   the bytes the server has now: continue from there
  */
case class TaskLogAppended(accepted: Boolean, size: Long = 0)

/** How a task ended */
enum TaskOutcome:
  /** The command ended by itself. Any exit code but 0 is a failure */
  case EXITED

  /** The runner stopped it, as a heartbeat's answer asked */
  case CANCELED

  /** The runner stopped it at its time limit */
  case TIMED_OUT

  /** The command couldn't be started */
  case NOT_STARTED

/**
  * @param error
  *   why the task failed, if its exit code doesn't tell
  * @param outputBytes
  *   how much [[MachineApi.appendOutput]] sent in all
  */
case class TaskFinishRequest(
    machine: String,
    attempt: TaskAttempt,
    outcome: TaskOutcome,
    exitCode: Option[Int] = None,
    error: Option[String] = None,
    outputBytes: Long = 0
)

/**
  * @param accepted
  *   false when the task had ended already, or was given up
  */
case class TaskFinishResponse(accepted: Boolean)

/**
  * The machines that run tasks ([[JobApi.submitTask]]), and the calls of their runners. A runner
  * leases a task, takes the machine as the task needs it, reports the start, runs the command, and
  * reports its end. The runner calls need `serve` on the machine.
  *
  * For a pool, the server itself launches a process per task, the querier, with the task's attempt.
  * It fetches that one task, and goes on like a runner
  *
  * The `attributes` are filled by the server with the caller's identity; clients leave them out
  */
trait MachineApi:
  /**
    * The machines the caller may run tasks on or serve. Empty on a server without `machines.jsonc`
    */
  def listMachines(attributes: RequestAttributes = RequestAttributes.empty): MachineList

  /** Waits for a task of a machine, which one runner serves at a time */
  def leaseTask(
      request: TaskLeaseRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): TaskLeaseResponse

  /**
    * Exchanges the code of a launch, sent as the bearer token, for a token that the querier made.
    * All its other calls need that token
    */
  def claimLaunch(request: LaunchClaimRequest, attributes: RequestAttributes): LaunchClaimResponse

  /** For a querier of a pool, in place of [[leaseTask]]. No task if the launch is given up */
  def fetchTask(
      request: TaskFetchRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): TaskLeaseResponse

  def startTask(
      request: TaskStartRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): TaskStartResponse

  def heartbeat(
      request: TaskHeartbeatRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): TaskHeartbeatResponse

  /** Sends output of a running task. Send all of it before the end is reported */
  def appendLog(
      request: TaskLogAppend,
      attributes: RequestAttributes = RequestAttributes.empty
  ): TaskLogAppended

  /**
    * Sends what a task that is about to end wrote to `$WVLET_OUTPUT`, as [[appendLog]] sends its
    * log
    */
  def appendOutput(
      request: TaskLogAppend,
      attributes: RequestAttributes = RequestAttributes.empty
  ): TaskLogAppended

  def finishTask(
      request: TaskFinishRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): TaskFinishResponse

end MachineApi

object MachineApi extends RxRouterProvider:
  override def router: RxRouter = RxRouter.of[MachineApi]
