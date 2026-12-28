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
package wvlet.lang.runner

import wvlet.lang.api.StatementSecrets
import wvlet.lang.api.v1.flow.StageState

/**
  * The persisted state of a single stage within a flow run
  *
  * @param waitingSinceMillis
  *   Set while a running `wait until` sensor stage is polling: when the wait began
  * @param lastPollAtMillis
  *   Set while a running sensor stage is polling: the time of its latest condition check
  * @param startedAtMillis
  *   When the stage's first attempt in the run started. Absent in records written by older versions
  * @param finishedAtMillis
  *   When the stage reached a terminal state (success, failed, or cancelled); retries and sensor
  *   polling count toward the stage's time
  * @param rows
  *   The rows of the materialized stage table, when the stage engine can count them cheaply
  * @param version
  *   The L-Store version that the stage table was committed at, for a run whose stages run in other
  *   processes. Later stages read the table at it, after a resume too
  * @param request
  *   The request id that every attempt of the stage writes its rows under, in this execution of the
  *   run and in those that resume it, so that they are in L-Store once
  */
case class StageRunRecord(
    name: String,
    state: String,
    attempts: Int,
    error: Option[String] = None,
    table: Option[String] = None,
    waitingSinceMillis: Option[Long] = None,
    lastPollAtMillis: Option[Long] = None,
    startedAtMillis: Option[Long] = None,
    finishedAtMillis: Option[Long] = None,
    rows: Option[Long] = None,
    version: Option[Long] = None,
    request: Option[String] = None
)

/**
  * The persisted record of a flow run. Records are written on run start, on every stage state
  * change, and on completion, so that `wvlet flow session` commands (and future schedulers) can
  * observe runs across processes
  *
  * @param runId
  *   Unique run identifier (ULID)
  * @param flowName
  *   Name of the executed flow
  * @param state
  *   Flow-level state: running, success, failed, or cancelled
  * @param startedAtMillis
  *   Epoch millis when the run started
  * @param finishedAtMillis
  *   Epoch millis when the run reached a terminal state
  * @param stages
  *   Per-stage records in stage definition order
  * @param leaseExpiresAtMillis
  *   Liveness lease of a running record, refreshed periodically by the executor. A running record
  *   whose lease has expired belongs to a dead process (e.g. a crash mid-run) and is treated as
  *   failed by run-slot claims and cross-flow dependency evaluation
  * @param args
  *   The resolved flow arguments of the run (after defaults), each rendered as a wvlet literal
  *   (e.g. `segment -> 'a'`). Resume re-binds these values, and `session show` displays the run's
  *   flow call form
  * @param runTimeMillis
  *   The logical run time of the run (epoch millis): the schedule fire time for scheduler-triggered
  *   and backfill runs, the wall clock at start otherwise. Absent in records written by older
  *   versions
  * @param project
  *   The deployed project whose flow ran, for runs a server started from a project revision. None
  *   for runs of a work folder (`wvlet flow run`, the server's own `-w` folder) and older records
  * @param revision
  *   The project revision the run compiled, so resuming it reruns the same code
  * @param owner
  *   The execution that may change the record: each start or resume of a run has an id of its own.
  *   None for a run that never executed, and in records written by older versions
  */
case class FlowRunRecord(
    runId: String,
    flowName: String,
    state: String,
    startedAtMillis: Long,
    finishedAtMillis: Option[Long] = None,
    stages: List[StageRunRecord] = Nil,
    leaseExpiresAtMillis: Option[Long] = None,
    args: Map[String, String] = Map.empty,
    runTimeMillis: Option[Long] = None,
    project: Option[String] = None,
    revision: Option[Int] = None,
    owner: Option[String] = None
):
  def isTerminal: Boolean = state != FlowRunRecord.STATE_RUNNING

  /**
    * When the first stage started whose rows the run uses: after a wait for a run slot, and before
    * the last resume for a stage that it kept
    */
  def firstReadAtMillis: Long = stages
    .flatMap(_.startedAtMillis)
    .minOption
    .getOrElse(startedAtMillis)

  /**
    * Whether a stage may have run: a process that died in the first stages leaves them as pending,
    * and a run that was skipped, or cancelled while it waited for a slot, ends them
    */
  private[runner] def mayHaveRun: Boolean = stages.exists(s =>
    s.attempts > 0 || s.startedAtMillis.isDefined || s.state == StageState.Pending.stateName
  )

  /** True when the record claims to be running but its liveness lease has expired */
  def isStaleAt(nowMillis: Long): Boolean =
    !isTerminal && leaseExpiresAtMillis.exists(_ < nowMillis)

  /** True when both come from the same save: a lease refresh in between changes only the lease */
  private[runner] def isSameSaveAs(other: FlowRunRecord): Boolean =
    copy(leaseExpiresAtMillis = None) == other.copy(leaseExpiresAtMillis = None)

  /** The observable state at the given time: a stale running record is treated as failed */
  def effectiveStateAt(nowMillis: Long): String =
    if isStaleAt(nowMillis) then
      FlowRunRecord.STATE_FAILED
    else
      state

  /**
    * The flow call form of the run reconstructed from the recorded arguments, e.g. `F(segment =
    * 'a')`. Arguments are listed in name order for a deterministic rendering. It is for display:
    * the value of an argument whose name marks a secret, such as `token`, is `***`
    */
  def flowCallForm: String =
    if args.isEmpty then
      flowName
    else
      s"${flowName}(${StatementSecrets
          .redactArgs(args)
          .toList
          .sortBy(_._1)
          .map((k, v) => s"${k} = ${v}")
          .mkString(", ")})"

end FlowRunRecord

object FlowRunRecord:
  val STATE_RUNNING   = "running"
  val STATE_SUCCESS   = "success"
  val STATE_FAILED    = "failed"
  val STATE_CANCELLED = "cancelled"
  // The flow was not started because its cross-flow dependency was not satisfied
  val STATE_SKIPPED = "skipped"

  /**
    * The key of a flow's run slots: runs of the same flow in the same project share them, while
    * another project's flow of the same name runs independently
    */
  def slotKey(record: FlowRunRecord): String = slotKey(record.flowName, record.project)

  def slotKey(flowName: String, project: Option[String]): String = project
    .map(p => s"${p}.${flowName}")
    .getOrElse(flowName)

  /** Derive the flow-level state from its stage states */
  def flowStateOf(stageStates: Iterable[StageState]): String =
    if stageStates.exists(_ == StageState.Failed) then
      STATE_FAILED
    else if stageStates.exists(_ == StageState.Cancelled) then
      STATE_CANCELLED
    else if stageStates.forall(_.isTerminal) then
      STATE_SUCCESS
    else
      STATE_RUNNING
