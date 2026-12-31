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
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.lstore.LogCatalog
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.CommitRules
import wvlet.lang.lstore.Committer
import wvlet.lang.lstore.Follower
import wvlet.lang.lstore.LogApplier
import wvlet.lang.lstore.LogBatch
import wvlet.lang.lstore.LogCondition
import wvlet.lang.lstore.LogOperation
import wvlet.lang.lstore.LogRoot
import wvlet.lang.lstore.LogRoots
import wvlet.lang.lstore.LogState
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogTransaction
import wvlet.lang.lstore.LogValue
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ThreadUtil
import wvlet.uni.util.ULID
import wvlet.uni.weaver.Weaver

import java.io.IOException
import java.nio.charset.StandardCharsets
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.annotation.tailrec
import scala.util.control.NonFatal

/**
  * A flow run store on an object store (S3, GCS, Azure) or a shared folder, with no server: run
  * records are a log of `log/<seq>` objects, each created only if absent, so every process that
  * opens the same location sees one order of changes and a `concurrency:` limit holds across them.
  *
  * It uses the log of `wvlet-lstore`, but its location is not an L-Store database. The layout and
  * its rules are in `design/flow-state.md`
  */
class LogFlowRunStore(
    storage: LogStorage,
    retryWaitMillis: Long = 100,
    clock: () => Long = () => System.currentTimeMillis()
) extends FlowRunStore
    with LogSupport:
  import LogFlowRunStore.*

  // Runs every operation, so that an interrupt of the caller can't stop it halfway
  private val io = Executors.newCachedThreadPool(
    ThreadUtil.newDaemonThreadFactory("wvlet-flow-store")
  )

  private val readAll: Seq[String] => Seq[Option[Array[Byte]]] =
    ps => LogCatalog.parallelRequests(ps.size)(i => storage.read(ps(i)))

  private val roots = LogRoots(storage, decodeRoot, Some(readAll), clock)

  /** The log as one opening of it replays it */
  private class OpenLog:
    val runs             = RunLog()
    val rules            = StoreRules(runs)
    private val state    = LogState(runs)
    private val follower = Follower(storage, state, Some(readAll), clock = clock)

    // When this process last saw the head of the log
    @volatile
    private var caughtUpAt = clock()

    roots
      .latest()
      .foreach(r => state.adopt(r.seq, r.timeMillis)(runs.load(r.seq, r.timeMillis, r.state)))

    follower.catchUpProbing()

    private var current = newCommitter()

    private def newCommitter(): Committer = Committer(storage, follower, rules, clock = clock)

    def committer: Committer = synchronized(current)

    /** Replaces `c`, which an error stopped and which takes no more transactions */
    def replace(c: Committer): Unit = synchronized {
      if current eq c then
        current = newCommitter()
    }

    def catchUp(): Unit =
      val now = clock()
      follower.catchUp()
      caughtUpAt = now

    /** Batches after the last one seen here may be deleted by now */
    def isOld: Boolean = clock() - caughtUpAt >= Follower.DefaultGapCheckMillis

  end OpenLog

  private val writingRoot = AtomicBoolean(false)
  // The cleanups asked for that no finished one covers
  private val cleanups = AtomicInteger(0)

  @volatile
  private var log: OpenLog = request {
    checkFormat(storage)
    OpenLog()
  }

  /**
    * Runs `body` to its end even when the calling thread is interrupted, which then stays
    * interrupted: a cancelled run must still record its last state. Repeats it after an I/O error,
    * as every operation may be repeated
    */
  private def request[A](body: => A): A =
    @tailrec
    def attempt(n: Int): A =
      val result =
        try
          Right(body)
        catch
          case e: IOException if n < MaxTries =>
            Left(e)
      result match
        case Right(a) =>
          a
        case Left(e) =>
          debug(s"Retrying a request of the flow run store: ${e.getMessage}")
          Thread.sleep(retryWaitMillis << (n - 1))
          attempt(n + 1)

    val task        = io.submit[A](() => attempt(1))
    var interrupted = false
    try
      var result = Option.empty[A]
      while result.isEmpty do
        try
          result = Some(task.get())
        catch
          case _: InterruptedException =>
            interrupted = true
          case e: ExecutionException =>
            throw e.getCause
      result.get
    finally
      if interrupted then
        Thread.currentThread().interrupt()

  end request

  /**
    * The runs after every change that is in the log now. Opens the log again when it can't be
    * followed from here, as when a truncation passed this process while it was idle
    */
  private def latest(): Runs =
    val l = log
    try
      l.catchUp()
    catch
      case e: WvletLangException if e.statusCode == StatusCode.UNEXPECTED_STATE =>
        debug(s"Opening the flow run log again: ${e.getMessage}")
        synchronized {
          if log eq l then
            log = OpenLog()
        }
    log.runs.current

  /**
    * Commits `op` if, at the version it commits on, `conditions` hold and `accepts` the recorded
    * run of `record`; false when it was rejected
    */
  private def commitRun(record: FlowRunRecord, conditions: LogCondition*)(
      accepts: Option[Run] => Boolean
  ): Boolean =
    val key = keyOf(record.runId)
    commit(putRun(record), conditions, runs => accepts(runs.get(key)))

  /** Commits `op`; false when `conditions` or `check` reject it */
  private def commit(
      op: LogOperation,
      conditions: Seq[LogCondition] = Nil,
      check: Runs => Boolean = _ => true
  ): Boolean =
    if log.isOld then
      latest()
    val l    = log
    val c    = l.committer
    val txId = ULID.newULIDString
    l.rules.checks.put(txId, check)
    val result =
      try c.submit(LogTransaction(txId, Author, Map.empty, conditions, Seq(op)))
      finally l.rules.checks.remove(txId)
    result match
      case CommitResult.Committed(seq) =>
        if seq % RootInterval == 0 then
          putRoot(l.runs)
        true
      case CommitResult.Conflict(_) =>
        false
      case CommitResult.Unknown(_, _) =>
        // A committer that met an error other than I/O takes no more transactions
        c.stoppedBy.foreach(_ => l.replace(c))
        // It may still land later. Repeating the change is safe: a save and a claim replace the
        // run's record, and a run doesn't count against its own claim
        if !landed(txId) then
          throw c
            .stoppedBy
            .getOrElse(
              StatusCode
                .UNEXPECTED_STATE
                .newException("The flow run store can't tell whether its last change was written")
            )
        true

  end commit

  private def landed(txId: String): Boolean =
    latest()
    log.runs.isRecent(txId)

  override def save(record: FlowRunRecord): Boolean = request {
    commitRun(record)(stored => FlowRunStore.maySave(stored.map(_.record), record))
  }

  override def start(record: FlowRunRecord, seen: Option[FlowRunRecord]): Boolean = request {
    @tailrec
    def take(): Boolean =
      val stored = latest().get(keyOf(record.runId))
      if !mayStart(stored, seen, record) then
        false
      else if commitRun(record)(isSavedAs(stored)) then
        true
      else
        // The run was saved since it was read
        take()
    take()
  }

  /** Reads the lease of a running run of another owner */
  private def mayStart(
      stored: Option[Run],
      seen: Option[FlowRunRecord],
      record: FlowRunRecord
  ): Boolean = FlowRunStore.mayStart(
    stored.map(r =>
      if r.record.owner == record.owner then
        r.record
      else
        withLease(r)
    ),
    seen,
    record
  )

  /** The run is still the one of the save that `stored` came from */
  private def isSavedAs(stored: Option[Run])(now: Option[Run]): Boolean =
    now.map(_.savedSeq) == stored.map(_.savedSeq)

  /** The run with the lease of its latest refresh, unless a later save set another one */
  private def withLease(run: Run): FlowRunRecord =
    if run.record.isTerminal then
      run.record
    else
      storage
        .read(leasePath(run.record.runId))
        .flatMap(decodeLease)
        .filter((savedSeq, _) => savedSeq >= run.savedSeq)
        .fold(run.record)((_, lease) => run.record.copy(leaseExpiresAtMillis = Some(lease)))

  private def withLeases(runs: Seq[Run]): Seq[FlowRunRecord] =
    LogCatalog.parallelRequests(runs.size)(i => withLease(runs(i)))

  override def get(runId: String): Option[FlowRunRecord] = request {
    latest().get(keyOf(runId)).map(withLease)
  }

  override def list(): List[FlowRunRecord] = request {
    withLeases(newestFirst(latest().values.toSeq)).toList
  }

  // Reads the lease of one run, not of every running one
  override def latestRunOf(flowName: String, project: Option[String]): Option[FlowRunRecord] =
    latestOf(r => r.flowName == flowName && r.project == project)

  override def latestExecutedRunOf(
      flowName: String,
      project: Option[String],
      except: Option[String]
  ): Option[FlowRunRecord] = latestOf(r =>
    r.flowName == flowName && r.project == project && FlowRunStore.isExecuted(r, except)
  )

  private def latestOf(matches: FlowRunRecord => Boolean): Option[FlowRunRecord] = request {
    newestFirst(latest().values.filter(r => matches(r.record)).toSeq).headOption.map(withLease)
  }

  private def newestFirst(runs: Seq[Run]): Seq[Run] =
    runs.sortBy(r => (r.record.startedAtMillis, keyOf(r.record.runId))).reverse

  override def claimRunSlot(
      record: FlowRunRecord,
      concurrencyLimit: Int,
      seen: Option[FlowRunRecord]
  ): SlotClaim = request {
    @tailrec
    def claim(): SlotClaim =
      val now     = System.currentTimeMillis()
      val current = latest()
      val stored  = current.get(keyOf(record.runId))
      val held    = holders(current, record)
      val expired = held
        .zip(withLeases(held))
        .collect {
          case (run, r) if r.isStaleAt(now) =>
            run
        }
      if !mayStart(stored, seen, record) then
        SlotClaim.RunLost
      else if held.size - expired.size >= concurrencyLimit then
        SlotClaim.NoFreeSlot
      else if commitRun(record, slotCondition(concurrencyLimit, expired))(isSavedAs(stored)) then
        SlotClaim.Claimed
      else
        // The slots or the run changed since they were read
        claim()
    claim()
  }

  // A lease is an object of its own: refreshes of many runs in the log would make their commits
  // wait for each other
  override def refreshLease(
      runId: String,
      owner: Option[String],
      leaseExpiresAtMillis: Long
  ): Boolean = request {
    val owned = latest().get(keyOf(runId)).filter(_.record.owner == owner)
    owned
      .filterNot(_.record.isTerminal)
      .foreach { run =>
        storage.put(leasePath(runId), encodeLease(run.savedSeq, leaseExpiresAtMillis))
      }
    owned.isDefined
  }

  override def requestCancel(runId: String): Unit = setCancelRequested(runId, requested = true)

  override def cancelRequested(runId: String): Boolean = request {
    latest().get(keyOf(runId)).exists(_.cancelRequested)
  }

  override def clearCancelRequest(runId: String): Unit = setCancelRequested(
    runId,
    requested = false
  )

  private def setCancelRequested(runId: String, requested: Boolean): Unit = request {
    if latest().get(keyOf(runId)).exists(_.cancelRequested != requested) then
      commit(setCancel(runId, requested))
  }

  override def delete(runId: String): Unit = request {
    if latest().contains(keyOf(runId)) then
      commit(deleteRun(runId))
      // A lease left by a crash here is ignored: a run saved again has a later savedSeq
      storage.delete(leasePath(runId))
  }

  /**
    * Waits for a cleanup under way, and longer for a root: if no short-lived process finished one,
    * opening would read an ever longer log
    */
  override def close(): Unit =
    io.shutdown()
    try
      if !io.awaitTermination(CloseWaitMillis, TimeUnit.MILLISECONDS) && writingRoot.get() then
        io.awaitTermination(RootWaitMillis, TimeUnit.MILLISECONDS)
        if writingRoot.get() then
          warn("Closed the flow run store before a root of its log was written")
    catch
      case _: InterruptedException =>
        Thread.currentThread().interrupt()

  /**
    * Writes a root of the runs in the background, then cleans up. The save that calls it doesn't
    * wait: the root holds every run, and only makes opening faster
    */
  private def putRoot(runs: RunLog): Unit =
    if writingRoot.compareAndSet(false, true) then
      try
        val root = runs.root
        io.execute { () =>
          val written =
            try
              roots.put(root())
            catch
              case NonFatal(e) =>
                warn(s"Failed to write a root of the flow run log: ${e.getMessage}")
                false
            finally
              writingRoot.set(false)
          if written then
            cleanUp()
        }
      catch
        case _: RejectedExecutionException =>
          // Closed meanwhile
          writingRoot.set(false)

  private def cleanUp(): Unit =
    if cleanups.getAndIncrement() == 0 then
      var asked = 1
      // Again for the roots written meanwhile
      while asked > 0 do
        try
          roots.cleanUp()
        catch
          case NonFatal(e) =>
            warn(s"Failed to clean up the flow run log: ${e.getMessage}")
          case e: Throwable =>
            // Ends this thread, not the cleanups of later roots
            cleanups.set(0)
            throw e
        asked = cleanups.addAndGet(-asked)

  /** Whether a root is being written, for tests */
  private[runner] def isWritingRoot: Boolean = writingRoot.get()

end LogFlowRunStore

object LogFlowRunStore:
  /** Where the store lives: `s3://bucket/prefix`, `gs://…`, `az://…`, or a folder */
  val URL_ENV = "WVLET_FLOW_STORE_URL"

  /** The version of the layout, the operations, and the root payload */
  val FormatVersion: Int = 1

  /** A root is written after every this many batches */
  private[runner] val RootInterval: Int = 256

  private val MaxTries        = 5
  private val CloseWaitMillis = 10000L
  private val RootWaitMillis  = 50000L

  /** Opens the store that WVLET_FLOW_STORE_URL names */
  def fromEnv(): LogFlowRunStore = open(
    sys
      .env
      .getOrElse(
        URL_ENV,
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"The lstore run store requires the ${URL_ENV} environment variable (e.g. s3://bucket/wvlet/flow-runs)"
          )
      )
  )

  /** Opens the store at `location`, creating it when nothing is there */
  def open(location: String): LogFlowRunStore = LogFlowRunStore(LogDatabases.storage(location))

  private val Author     = "wvlet-flow"
  private val FormatPath = "format.json"

  private case class StoreFormat(format: String, version: Int)
  private val format       = StoreFormat("wvlet-flow-runs", FormatVersion)
  private val formatWeaver = Weaver.of[StoreFormat]
  private val runWeaver    = Weaver.of[FlowRunRecord]

  private def checkFormat(storage: LogStorage): Unit =
    def read(): Option[StoreFormat] = storage
      .read(FormatPath)
      .map(b => formatWeaver.fromJson(String(b, StandardCharsets.UTF_8)))
    val found = read().orElse {
      // An L-Store database uses the same paths, and has a root hint even when it is empty
      if List(LogStorage.rootHintPath, LogStorage.logPath(1)).exists(storage.read(_).isDefined) then
        // Unless another process just created this store
        read().orElse {
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"${URL_ENV} names a location that holds other data")
        }
      else
        storage.putIfAbsent(FormatPath, utf8(formatWeaver.toJson(format)))
        read()
    }
    if !found.contains(format) then
      throw StatusCode
        .UNSUPPORTED_LOG_FORMAT
        .newException(s"Unsupported flow run store: ${found}. This build reads ${format}")

  private def utf8(s: String): Array[Byte] = s.getBytes(StandardCharsets.UTF_8)

  private def keyOf(runId: String): String = runId.toLowerCase

  private def leasePath(runId: String): String = s"leases/${keyOf(runId)}"

  private def encodeLease(savedSeq: Long, lease: Long): Array[Byte] = utf8(s"${savedSeq} ${lease}")

  private def decodeLease(bytes: Array[Byte]): Option[(Long, Long)] =
    String(bytes, StandardCharsets.UTF_8).split(' ').map(_.toLongOption) match
      case Array(Some(savedSeq), Some(lease)) =>
        Some((savedSeq, lease))
      case _ =>
        None

  /**
    * A recorded run
    *
    * @param savedSeq
    *   the version of the log that last saved the record
    */
  private case class Run(record: FlowRunRecord, savedSeq: Long, cancelRequested: Boolean)
  private type Runs = Map[String, Run]

  // Tags are stored: never reuse one for another meaning
  private val PutRunTag    = 1
  private val DeleteRunTag = 2
  private val SetCancelTag = 3
  private val SlotTag      = 1

  import LogValue.*

  private def putRun(r: FlowRunRecord): LogOperation = LogOperation(
    PutRunTag,
    Seq(StringValue(runWeaver.toJson(r)))
  )

  private def deleteRun(runId: String): LogOperation = LogOperation(
    DeleteRunTag,
    Seq(StringValue(keyOf(runId)))
  )

  private def setCancel(runId: String, requested: Boolean): LogOperation = LogOperation(
    SetCancelTag,
    Seq(StringValue(keyOf(runId)), BoolValue(requested))
  )

  /**
    * Fewer than `limit` runs hold a slot of the claimed run's flow, not counting the `expired` ones
    */
  private def slotCondition(limit: Int, expired: Seq[Run]): LogCondition = LogCondition(
    SlotTag,
    Seq(LongValue(limit.toLong), ArrayValue(expired.map(expiredValue)))
  )

  // With its version, so a run saved again since then counts
  private def expiredValue(run: Run): LogValue = ArrayValue(
    Seq(StringValue(keyOf(run.record.runId)), LongValue(run.savedSeq))
  )

  /** The running runs that share the slots of `r`'s flow, other than `r` itself */
  private def holders(runs: Runs, r: FlowRunRecord): Seq[Run] =
    runs
      .iterator
      .collect {
        case (id, run)
            if id != keyOf(r.runId) && !run.record.isTerminal &&
              run.record.flowName == r.flowName && run.record.project == r.project =>
          run
      }
      .toSeq

  private def unsupported(what: String, tag: Int) = StatusCode
    .UNSUPPORTED_LOG_FORMAT
    .newException(s"Unknown ${what} ${tag} in the flow run log: use a newer wvlet")

  private def applyTo(runs: Runs, tx: LogTransaction, seq: Long): Runs =
    tx.operations
      .foldLeft(runs) {
        case (rs, LogOperation(PutRunTag, Seq(StringValue(json)))) =>
          val r   = runWeaver.fromJson(json)
          val key = keyOf(r.runId)
          rs.updated(key, Run(r, seq, rs.get(key).exists(_.cancelRequested)))
        case (rs, LogOperation(DeleteRunTag, Seq(StringValue(key)))) =>
          rs.removed(key)
        case (rs, LogOperation(SetCancelTag, Seq(StringValue(key), BoolValue(requested)))) =>
          rs.updatedWith(key)(_.map(_.copy(cancelRequested = requested)))
        case (_, op) =>
          throw unsupported("operation", op.tag)
      }

  /**
    * Rejects a claim when the slots are taken at the version it would commit on, and a change of a
    * run that its check doesn't accept there
    */
  private class StoreRules(runs: RunLog) extends CommitRules:
    /** By transaction id. Not in the log: only the process that commits decides */
    val checks = ConcurrentHashMap[String, Runs => Boolean]()

    override def validate(
        baseSeq: Long,
        earlier: Seq[LogTransaction],
        tx: LogTransaction
    ): Option[String] =
      val before    = earlier.foldLeft(runs.current)(applyTo(_, _, baseSeq + 1))
      def slotTaken = tx
        .conditions
        .collectFirst {
          case LogCondition(SlotTag, Seq(LongValue(limit), ArrayValue(expired)))
              if holdersOf(tx, before).count(h => !expired.contains(expiredValue(h))) >= limit =>
            "no free run slot"
          case c if c.tag != SlotTag =>
            throw unsupported("condition", c.tag)
        }
      if Option(checks.get(tx.txId)).forall(_(before)) then
        slotTaken
      else
        Some("the run has another owner or changed")

    private def holdersOf(tx: LogTransaction, before: Runs): Seq[Run] = tx
      .operations
      .collectFirst { case LogOperation(PutRunTag, Seq(StringValue(json))) =>
        holders(before, runWeaver.fromJson(json))
      }
      .getOrElse(Nil)

  end StoreRules

  /** The runs replayed from the log */
  private class RunLog extends LogApplier:
    private case class Version(seq: Long, timeMillis: Long, runs: Runs)

    @volatile
    private var version = Version(0, Long.MinValue, Map.empty)

    // The latest transactions, to tell whether one whose commit had no answer landed
    @volatile
    private var recent = Vector.empty[String]

    def current: Runs                   = version.runs
    def isRecent(txId: String): Boolean = recent.contains(txId)

    override def apply(tx: LogTransaction, seq: Long): Unit =
      throw UnsupportedOperationException("Batches are applied as a whole")

    override def applyBatch(batch: LogBatch, seq: Long): Unit =
      val next = batch.transactions.foldLeft(version.runs)(applyTo(_, _, seq))
      recent = (recent ++ batch.transactions.map(_.txId)).takeRight(1024)
      version = Version(seq, batch.timeMillis, next)

    def load(seq: Long, timeMillis: Long, runs: Runs): Unit =
      version = Version(seq, timeMillis, runs)

    /** The root of the current version, encoded when called */
    def root: () => LogRoot =
      val v = version
      () =>
        LogRoot(
          v.seq,
          FormatVersion,
          ArrayValue(
            Seq(
              LongValue(v.timeMillis),
              ArrayValue(
                v.runs
                  .toSeq
                  .sortBy(_._1)
                  .map((_, r) =>
                    ArrayValue(
                      Seq(
                        StringValue(runWeaver.toJson(r.record)),
                        LongValue(r.savedSeq),
                        BoolValue(r.cancelRequested)
                      )
                    )
                  )
              )
            )
          )
        )

  end RunLog

  private def decodeRoot(root: LogRoot): (Long, Runs) =
    root.payload match
      case ArrayValue(Seq(LongValue(time), ArrayValue(rows))) if root.version == FormatVersion =>
        time ->
          rows
            .map {
              case ArrayValue(Seq(StringValue(json), LongValue(seq), BoolValue(cancel))) =>
                val r = runWeaver.fromJson(json)
                keyOf(r.runId) -> Run(r, seq, cancel)
              case _ =>
                throw StatusCode
                  .CORRUPTED_LOG_RECORD
                  .newException("Malformed run in a root of the flow run log")
            }
            .toMap
      case _ =>
        throw StatusCode
          .UNSUPPORTED_LOG_FORMAT
          .newException(s"Unsupported root version ${root.version}")

end LogFlowRunStore
