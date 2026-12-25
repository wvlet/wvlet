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

import wvlet.lang.runner.FlowRunStore.SlotClaim
import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.compiler.WorkEnv
import wvlet.uni.log.LogSupport
import wvlet.uni.weaver.Weaver

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import scala.jdk.CollectionConverters.*
import scala.util.Using
import scala.util.control.NonFatal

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
    rows: Option[Long] = None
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
    * 'a')`. Arguments are listed in name order for a deterministic rendering
    */
  def flowCallForm: String =
    if args.isEmpty then
      flowName
    else
      s"${flowName}(${args.toList.sortBy(_._1).map((k, v) => s"${k} = ${v}").mkString(", ")})"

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

/**
  * A file-based flow run store. Each run is stored as a single JSON file
  * (`<registryDir>/<runId>.json`) written via an atomic rename, which keeps reads and writes safe
  * for a local setup without a database dependency. Run-slot claims and the check of a run's owner
  * are only atomic with the write within a single process; use [[SQLiteFlowRunStore]] when they
  * must be atomic across processes
  */
class FlowRunRegistry(registryDir: Path) extends FlowRunStore with LogSupport:

  private val weaver = Weaver.of[FlowRunRecord]

  private def fileFor(runId: String): Path = registryDir.resolve(s"${runId.toLowerCase}.json")

  private def cancelMarkerFor(runId: String): Path = registryDir.resolve(
    s"${runId.toLowerCase}.cancel"
  )

  override def save(record: FlowRunRecord): Boolean = synchronized {
    writeIf(FlowRunStore.maySave(stored(record.runId), record))(record)
  }

  override def start(record: FlowRunRecord, seen: Option[FlowRunRecord]): Boolean = synchronized {
    writeIf(FlowRunStore.mayStart(stored(record.runId), seen, record))(record)
  }

  /** The record to check a change against. Fails when it can't be read: that isn't a deleted run */
  private def stored(runId: String): Option[FlowRunRecord] =
    val f = fileFor(runId)
    Option.when(Files.exists(f))(weaver.fromJson(Files.readString(f, StandardCharsets.UTF_8)))

  private def writeIf(accepted: Boolean)(record: FlowRunRecord): Boolean =
    if accepted then
      write(record)
    accepted

  private def write(record: FlowRunRecord): Unit =
    Files.createDirectories(registryDir)
    // Write to a temp file first so that concurrent readers never observe a truncated record
    val tmp = Files.createTempFile(registryDir, record.runId.toLowerCase, ".tmp")
    try
      Files.writeString(tmp, weaver.toJson(record))
      Files.move(
        tmp,
        fileFor(record.runId),
        StandardCopyOption.REPLACE_EXISTING,
        StandardCopyOption.ATOMIC_MOVE
      )
    finally
      Files.deleteIfExists(tmp)

  override def refreshLease(
      runId: String,
      owner: Option[String],
      leaseExpiresAtMillis: Long
  ): Boolean = synchronized {
    val owned = stored(runId).filter(_.owner == owner)
    owned.foreach(r => write(r.copy(leaseExpiresAtMillis = Some(leaseExpiresAtMillis))))
    owned.isDefined
  }

  override def get(runId: String): Option[FlowRunRecord] =
    val f = fileFor(runId)
    if Files.exists(f) then
      readRecord(f)
    else
      None

  override def list(): List[FlowRunRecord] =
    if !Files.isDirectory(registryDir) then
      Nil
    else
      Using.resource(Files.list(registryDir)) { files =>
        files
          .iterator()
          .asScala
          .filter(_.getFileName.toString.endsWith(".json"))
          .flatMap(readRecord)
          .toList
          .sortBy(r => (r.startedAtMillis, r.runId.toLowerCase))
          .reverse
      }

  override def claimRunSlot(
      record: FlowRunRecord,
      concurrencyLimit: Int,
      seen: Option[FlowRunRecord]
  ): SlotClaim =
    // File-based claims cannot be made atomic across processes without lock files; this
    // best-effort implementation is atomic within a single process only
    synchronized {
      val now     = System.currentTimeMillis()
      val running = list().count(r =>
        !r.runId.equalsIgnoreCase(record.runId) && r.flowName == record.flowName &&
          r.project == record.project && !r.isTerminal && !r.isStaleAt(now)
      )
      if running < concurrencyLimit then
        SlotClaim.started(start(record, seen))
      else if FlowRunStore.mayStart(stored(record.runId), seen, record) then
        SlotClaim.NoFreeSlot
      else
        SlotClaim.RunLost
    }

  override def requestCancel(runId: String): Unit =
    Files.createDirectories(registryDir)
    Files.writeString(cancelMarkerFor(runId), "")

  override def cancelRequested(runId: String): Boolean = Files.exists(cancelMarkerFor(runId))

  override def clearCancelRequest(runId: String): Unit = Files.deleteIfExists(
    cancelMarkerFor(runId)
  )

  override def delete(runId: String): Unit = synchronized {
    Files.deleteIfExists(fileFor(runId))
    Files.deleteIfExists(cancelMarkerFor(runId))
  }

  private def readRecord(f: Path): Option[FlowRunRecord] =
    try
      Some(weaver.fromJson(Files.readString(f, StandardCharsets.UTF_8)))
    catch
      case NonFatal(e) =>
        warn(s"Failed to read flow run record ${f}: ${e.getMessage}")
        None

end FlowRunRegistry

object FlowRunRegistry:
  /** The registry folder of the given work environment */
  def forWorkEnv(workEnv: WorkEnv): FlowRunRegistry = FlowRunRegistry(
    Path.of(workEnv.targetFolder, "flow-runs")
  )
