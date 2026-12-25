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

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.WorkEnv

import java.nio.file.Path

/**
  * Persistent store of flow run records, observable across processes so that `wvlet flow session`
  * commands and schedulers can inspect, cancel, and resume runs.
  *
  * Four implementations exist: [[FlowRunRegistry]] (one JSON file per run, no dependencies),
  * [[SQLiteFlowRunStore]] (a single SQLite database, transactional across processes on one
  * machine), [[PostgresFlowRunStore]] (a shared PostgreSQL database, observable across machines),
  * and [[LogFlowRunStore]] (a log on an object store, observable across machines without a server).
  * The file store is the default; select another with `--run-store sqlite|postgres|lstore` or the
  * `WVLET_FLOW_STORE` environment variable.
  *
  * A record belongs to one execution of its run ([[FlowRunRecord.owner]]). An execution takes the
  * run with [[start]] or [[claimRunSlot]], and the store rejects changes of every other one, so a
  * process that was paused while its run was taken over can't write over it. The rules are
  * [[FlowRunStore.mayStart]] and [[FlowRunStore.maySave]]; `formal/WvletFormal/FlowRun` models them
  */
trait FlowRunStore extends AutoCloseable:
  /**
    * Persist the next state of a run. Readers see a run and its stages from the same save, and a
    * pending cancellation request survives it.
    *
    * Returns false, changing nothing, when the run is recorded with another owner or was deleted.
    * Only a record without an owner, of a run that never executed, is created here
    */
  def save(record: FlowRunRecord): Boolean

  /**
    * Record that the execution `record.owner` takes the run, if the run is still as `seen` (None:
    * not recorded) and no execution is alive on it. Also ends a stale run, by taking it over with a
    * terminal record. Returns false, changing nothing, when another one was faster.
    *
    * May be repeated by the same owner, when the answer to the first call was lost
    */
  def start(record: FlowRunRecord, seen: Option[FlowRunRecord]): Boolean

  /** Read the record of a specific run */
  def get(runId: String): Option[FlowRunRecord]

  /**
    * List all recorded runs, most recent first. Runs that started at the same time are in
    * descending run id order
    */
  def list(): List[FlowRunRecord]

  /**
    * The most recent run of the given flow, if any. Only runs of the same project count: None means
    * runs of a work folder rather than of a deployed project
    */
  def latestRunOf(flowName: String, project: Option[String] = None): Option[FlowRunRecord] = list()
    .find(r => r.flowName == flowName && r.project == project)

  /** Like [[latestRunOf]], without the runs that were skipped and the run `except` */
  def latestExecutedRunOf(
      flowName: String,
      project: Option[String] = None,
      except: Option[String] = None
  ): Option[FlowRunRecord] = list().find(r =>
    r.flowName == flowName && r.project == project && FlowRunStore.isExecuted(r, except)
  )

  /**
    * Atomically [[start]] the given (running) record if fewer than `concurrencyLimit` other runs of
    * the same flow of the same project are currently in the running state. The record is saved only
    * when the slot was claimed. Schedulers use this to enforce flow-level `concurrency:` limits
    */
  def claimRunSlot(
      record: FlowRunRecord,
      concurrencyLimit: Int,
      seen: Option[FlowRunRecord] = None
  ): FlowRunStore.SlotClaim

  /**
    * Extend the liveness lease of a running run. The executor refreshes the lease periodically
    * while the run is in progress; a running record whose lease has expired belongs to a dead
    * process and is treated as failed by [[claimRunSlot]] and cross-flow dependency evaluation.
    *
    * Changes only the lease: the executor refreshes it on another thread than the one that saves
    * the run, so a refresh must never bring back an earlier state or a deleted run. Returns false
    * when the run isn't recorded with this owner any more
    */
  def refreshLease(runId: String, owner: Option[String], leaseExpiresAtMillis: Long): Boolean

  /**
    * Request cancellation of a run. The marker is polled by the executor's event loop, so a run can
    * be cancelled from another process (e.g. `wvlet flow session cancel`)
    */
  def requestCancel(runId: String): Unit

  /** True if cancellation of the given run has been requested */
  def cancelRequested(runId: String): Boolean

  /** Remove the cancellation marker of a run (called when the run reaches a terminal state) */
  def clearCancelRequest(runId: String): Unit

  /** Delete the record and any cancellation marker of a run */
  def delete(runId: String): Unit

  override def close(): Unit = ()

end FlowRunStore

object FlowRunStore:
  /** The answer of [[FlowRunStore.claimRunSlot]] */
  enum SlotClaim:
    case Claimed

    /** The flow is at its limit; a later claim may succeed */
    case NoFreeSlot

    /** [[FlowRunStore.start]] would refuse the run too, so waiting for a slot is no use */
    case RunLost

  object SlotClaim:
    private[runner] def started(applied: Boolean): SlotClaim =
      if applied then
        Claimed
      else
        RunLost

  private[runner] def isExecuted(r: FlowRunRecord, except: Option[String]): Boolean =
    r.state != FlowRunRecord.STATE_SKIPPED && !except.contains(r.runId)

  /** Whether [[FlowRunStore.start]] may write `record` over `stored` */
  private[runner] def mayStart(
      stored: Option[FlowRunRecord],
      seen: Option[FlowRunRecord],
      record: FlowRunRecord
  ): Boolean =
    stored match
      case None =>
        seen.isEmpty
      case Some(s) =>
        val alive = !s.isTerminal && !s.isStaleAt(System.currentTimeMillis())
        s.owner == record.owner || (!alive && seen.exists(_.isSameSaveAs(s)))

  /** Whether [[FlowRunStore.save]] may write `record` over `stored` */
  private[runner] def maySave(stored: Option[FlowRunRecord], record: FlowRunRecord): Boolean =
    stored match
      case None =>
        record.owner.isEmpty
      case Some(s) =>
        s.owner == record.owner

  val STORE_TYPE_FILE     = "file"
  val STORE_TYPE_SQLITE   = "sqlite"
  val STORE_TYPE_POSTGRES = "postgres"
  val STORE_TYPE_LSTORE   = "lstore"

  /** The environment variable overriding the default run store type */
  val STORE_TYPE_ENV = "WVLET_FLOW_STORE"

  /**
    * Create the run store of the given work environment. The store type defaults to the file store
    * and can be overridden with the WVLET_FLOW_STORE environment variable
    */
  def forWorkEnv(workEnv: WorkEnv): FlowRunStore = ofType(
    sys.env.getOrElse(STORE_TYPE_ENV, STORE_TYPE_FILE),
    workEnv
  )

  /**
    * Create a run store of the given type (file, sqlite, postgres, or lstore) under the work
    * environment
    */
  def ofType(storeType: String, workEnv: WorkEnv): FlowRunStore = ofType(
    storeType,
    Path.of(workEnv.targetFolder, "flow-runs")
  )

  /**
    * The run store in the given folder, of the type WVLET_FLOW_STORE selects. A Postgres or lstore
    * store is the shared one its environment variables name, wherever it is opened
    */
  def inFolder(dir: Path): FlowRunStore = ofType(
    sys.env.getOrElse(STORE_TYPE_ENV, STORE_TYPE_FILE),
    dir
  )

  /**
    * Create a run store of the given type (file, sqlite, postgres, or lstore) in the given folder
    */
  def ofType(storeType: String, dir: Path): FlowRunStore =
    storeType match
      case STORE_TYPE_FILE =>
        FlowRunRegistry(dir)
      case STORE_TYPE_SQLITE =>
        SQLiteFlowRunStore(dir.resolve("registry.db"))
      case STORE_TYPE_POSTGRES =>
        // Connection settings come from WVLET_FLOW_STORE_PG_* environment variables only, so
        // that credentials never appear in the process list
        PostgresFlowRunStore.fromEnv()
      case STORE_TYPE_LSTORE =>
        LogFlowRunStore.fromEnv()
      case other =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Unknown flow run store type: ${other}. Use file, sqlite, postgres, or lstore"
          )

end FlowRunStore
