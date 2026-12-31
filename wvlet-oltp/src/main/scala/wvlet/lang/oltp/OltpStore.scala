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
package wvlet.lang.oltp

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.log.LogSupport

import wvlet.uni.io.IOPath
import wvlet.uni.io.NoSuchFileException
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.ExecutionException
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * A single-process log-as-database key-value store. Transactions read a snapshot at a version
  * without locks. At commit, one sequencer thread checks them in order (by default with a
  * [[Resolver]] built from the config) and gives the accepted ones consecutive versions. A
  * [[LogWriter]] appends them to the [[CommitLog]] in groups with one sync each, while the
  * sequencer checks the next ones. Once a group is durable, the sequencer applies it to the LSM and
  * then acknowledges it. A background thread flushes memtables into sorted runs and truncates the
  * log behind them, and another one compacts the runs. Commits wait only when memtables are frozen
  * faster than they are flushed, so that they don't fill the heap. While flushes keep failing, such
  * as on a full disk, they fail with `RESOURCE_EXHAUSTED` until one succeeds.
  *
  * With `checkpoints`, a third thread publishes the runs and a [[Checkpoint]] after flushes, so
  * client replicas can start without the whole database, and then deletes the checkpoints and runs
  * no replica needs ([[CheckpointCollector]]). Commits never wait for it.
  */
class OltpStore(
    val config: OltpConfig,
    log: CommitLog,
    lsm: LsmStore,
    check: Option[CommitCheck] = None,
    pins: LogPins = LogPins.inMemory(),
    checkpoints: Option[CheckpointStore] = None,
    leaseClock: () => Long = () => System.currentTimeMillis()
) extends TransactionSource
    with AutoCloseable
    with LogSupport:
  import OltpStore.*

  // The newest version applied to the LSM, which new transactions read at
  @volatile
  private var applied: Long = 0L

  private val commitCheck: CommitCheck = check.getOrElse(
    Resolver.evenSplits(
      config.resolvers,
      Some(config.resolverWindow),
      Some(config.resolverBytes.getOrElse(OltpStore.defaultRecentBytes))
    )
  )

  // Compaction dropped versions shadowed at or below this, so reads below it may be wrong
  @volatile
  private var horizon: Long = 0L

  // The marks of the versions up to `applied`, and of a commit that isn't applied yet
  @volatile
  private var marks: HistoryMarks = HistoryMarks.empty

  private val marker = HistoryMarker(HistoryMarks.random)

  private[oltp] val snapshots = SnapshotTracker()
  private val listeners = java.util.concurrent.CopyOnWriteArrayList[IndexedSeq[TxnRecord] => Unit]()
  private val publishLock = Object()
  // Put on the queue so the sequencer sees a finished append or a close without waiting for its poll
  private val wakeUp  = Pending(null, CompletableFuture[Long]())
  private val queue   = LinkedBlockingQueue[Pending]()
  private val running = AtomicBoolean(true)
  // The error that stopped the store, or null
  @volatile
  private var failure: Throwable = null

  // Recent committed records for client replicas, oldest first
  private val tail      = mutable.ArrayDeque.empty[TxnRecord]
  private val maxTail   = config.tailBytes.getOrElse(OltpStore.defaultRecentBytes)
  private var tailBytes = 0L
  private val progress  = Object()
  // Before any thread starts, since it rejects a bad setting
  private val policy = CompactionPolicy(config.mergeWidth)

  private val publisher = checkpoints.map(CheckpointPublisher(_))

  /** The client replicas' leases on checkpoints, renewed by their tail requests */
  val checkpointLeases: CheckpointLeases = CheckpointLeases(
    config.checkpointRetention.leaseMillis,
    leaseClock
  )

  private val collector = checkpoints.map(
    CheckpointCollector(_, config.checkpointRetention, checkpointLeases)
  )

  private val commitCount = AtomicLong(0)
  private val groupCount  = AtomicLong(0)
  private val abortCount  = AtomicLong(0)

  recover()

  // The newest version given to a commit; those after `applied` are not durable or not applied yet
  @volatile
  private var checked: Long = applied

  // The commits of those versions, in order. This and `rejected` belong to the sequencer
  private val unacknowledged = mutable.ArrayDeque.empty[Pending]
  private val rejected       = mutable.ArrayDeque.empty[Rejected]
  // Appends that finished and are not applied yet
  private val appended  = ConcurrentLinkedQueue[LogWriter.Appended]()
  private val logWriter = LogWriter(log, config.maxGroupSize, onAppend)

  private val background = daemonThread("oltp-flush")
  private val compactor  = daemonThread("oltp-compact")
  private val uploader   = daemonThread("oltp-publish")
  private val compacting = AtomicBoolean(false)
  // Whether a publish is queued, which will see the runs of every flush until it starts
  private val publishQueued = AtomicBoolean(false)
  // Notified after each flush and append, for a sequencer that waits for a flush
  private val flushes = Object()
  // The error of the last flush and its System.nanoTime, unless it succeeded
  @volatile
  private var flushFailure: Option[(Long, Throwable)] = None

  // Since when the sequencer waits for a flush, as a System.nanoTime
  private var behindSince: Option[Long] = None

  private val sequencer = Thread(() => runSequencer(), "oltp-sequencer")
  sequencer.setDaemon(true)
  logWriter.start()
  sequencer.start()

  // The replay may have left runs to merge, and memtables it could not flush
  if lsm.current.frozen.nonEmpty then
    submit(background)(flush())

  // On the thread of the merges, which would read a run that isn't copied yet block by block
  if !lsm.isInFolder then
    submit(compactor)(copyShared())

  scheduleCompaction()
  schedulePublish()

  private def copyShared(): Unit =
    var pauseMillis = OltpStore.minCopyPauseMillis
    var done        = false
    while !done && running.get() do
      try
        done = lsm.copyShared(!running.get())
      catch
        case NonFatal(e) =>
          warn(s"Could not copy runs from the shared storage: ${e.getMessage}")
          val until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(pauseMillis)
          while running.get() && System.nanoTime() < until do
            Thread.sleep(OltpStore.minCopyPauseMillis)
          pauseMillis = (pauseMillis * 2).min(OltpStore.maxCopyPauseMillis)

  private def recover(): Unit =
    val flushed    = lsm.flushedVersion
    val checkpoint = log.checkpoint.filter(_.version > flushed)
    if checkpoint.isDefined && flushed > 0 then
      // Rows deleted between the two versions would come back
      throw StatusCode
        .CORRUPTED_LOG_RECORD
        .newException(s"The log starts after its checkpoint, but the runs end at ${flushed}")
    // The claims of this log named the checkpoint, so its runs are this log's
    if !lsm.startsFromCheckpoint || log.lastVersion < flushed then
      checkSameHistory(flushed)
    val base = checkpoint.fold(flushed)(_.version)
    applied = base
    // Flushes on the way, so that a long log doesn't have to fit in memory
    def replay(r: TxnRecord): Unit =
      lsm.apply(Seq(r))
      keepTxnFiles(r)
      applied = r.version
      if lsm.freezeIfAbove(config.memtableBytes) then
        try
          while lsm.flushOldest().nonEmpty do
            (
          )
        catch
          case NonFatal(e) =>
            // The log still has the records, so a full disk must not keep the store from opening
            warn(s"Could not flush while replaying the log: ${e.getMessage}")
    checkpoint.foreach(replay)
    log
      .readFrom(base + 1)
      .foreach { r =>
        if r.version != applied + 1 then
          throw StatusCode
            .CORRUPTED_LOG_RECORD
            .newException(s"The log continues at ${r.version}, but the runs end at ${applied}")
        replay(r)
      }
    lsm.deleteUnusedTxnFiles()
    // Runs may have been compacted before the restart, and a checkpoint holds one version
    horizon = base
    marks = HistoryMarks.read(lsm.scan(HistoryMarks.keys.from, HistoryMarks.keys.until, applied))
    if log.lastVersion > applied then
      throw StatusCode
        .CORRUPTED_LOG_RECORD
        .newException(s"The log ends at ${log.lastVersion} but replay reached ${applied}")
    debug(s"Recovered at version ${applied} (${applied - base} records replayed)")

  end recover

  /** Fails when the log isn't the one that the runs, which end at `flushed`, were written from */
  private def checkSameHistory(flushed: Long): Unit =
    if log.lastVersion < flushed then
      throw StatusCode
        .CORRUPTED_LOG_RECORD
        .newException(
          s"The log ends at ${log.lastVersion}, before the runs, which end at ${flushed}"
        )
    val marksOfRuns = HistoryMarks.read(
      lsm.scan(HistoryMarks.keys.from, HistoryMarks.keys.until, flushed)
    )
    for
      (start, mark) <- marksOfRuns.newest
      record        <-
        try
          log.readFrom(start, start).nextOption()
        catch
          // The log dropped it, which tells nothing
          case e: WvletLangException if e.statusCode == StatusCode.VERSION_EXPIRED =>
            None
    do
      if !HistoryMarks.startedBy(record).contains(mark) then
        throw StatusCode
          .CORRUPTED_LOG_RECORD
          .newException(
            s"The log has another version ${start} than the runs: it is another store's"
          )

  end checkSameHistory

  /** Whether a commit failed in a way that stopped the store: it still reads, but never commits */
  def hasFailed: Boolean = failure != null

  /**
    * Whether the store is closed and no longer writes to its folder. A flush, a compaction, or an
    * upload may outlive [[close]], so keep the folder locked until then
    */
  def hasStopped: Boolean =
    !running.get() && logWriter.hasStopped &&
      Seq(background, compactor, uploader).forall(_.isTerminated)

  /**
    * The newest version that this store committed, which new transactions read at. Another store
    * may have taken over the log and committed newer ones, which this one learns of at its next
    * commit
    */
  def currentVersion: Long = applied

  /**
    * The mark of this store's history at `version`: another store with the same mark there has the
    * same commits up to it. 0 for a version from before stores had marks, which tells nothing, and
    * None for a version this store doesn't have yet
    */
  def markAt(version: Long): Option[Long] = Option.when(version <= applied)(marks.at(version))

  /**
    * The last version that this store shares with the ones that went on under `mark`, or None when
    * it doesn't have the mark or goes on under it too
    */
  def lastVersionOf(mark: Long): Option[Long] = marks.lastVersionOf(mark).filter(_ < applied)

  /** The newest version given to a commit, which may not be durable yet */
  private[oltp] def checkedVersion: Long = checked

  override private[oltp] def txnFiles: Option[LsmStore] =
    Option.when(lsm.hasFolder && log.takesFiles)(lsm)

  // The files of the large commits that are checked and not applied yet. The sequencer's
  private val largeRuns = mutable.LongMap.empty[FileRun]

  /** What waits for the sequencer: commits, and wake-ups of finished appends */
  private[oltp] def queuedCommits: Int = queue.size

  /** Whether a commit that has the store to itself skips the log thread; tests turn it off */
  @volatile
  private[oltp] var appendsAlone: Boolean = true

  /** How long commits wait for a flush that keeps failing before they fail; tests shorten it */
  @volatile
  private[lang] var flushPatienceMillis: Long = 10000

  /** The most bytes that a transaction may write to the log; tests lower it */
  @volatile
  private[oltp] var maxTransactionBytes: Long = log.maxTransactionBytes

  /** How long [[close]] waits for each background thread; tests shorten it */
  @volatile
  private[lang] var closeWaitMillis: Long = 60000

  /**
    * The committed transactions with versions after `from` up to `to`, in order: the change feed a
    * subscriber applies. A replicated log reads the versions it truncated from its archive. Fails
    * with `VERSION_EXPIRED` when neither the log nor the archive holds version `from + 1`, which a
    * [[pin]] at `from` prevents, and with `CORRUPTED_LOG_RECORD` when the archive holds it but
    * misses a later version. An I/O error of the log is thrown as it is.
    */
  def changes(from: Long, to: Long): IndexedSeq[TxnRecord] = changesWithin(from, to, Long.MaxValue)
    .getOrElse {
      throw StatusCode
        .VERSION_EXPIRED
        .newException(
          s"The log holds a large transaction after version ${from}, whose writes it can't list"
        )
    }

  /**
    * [[changes]], or None when they take more than `maxBytes` of memory, without reading the log
    * much further than that
    */
  def changesWithin(from: Long, to: Long, maxBytes: Long): Option[IndexedSeq[TxnRecord]] =
    if from < 0 || to < from || to > applied then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"No changes from ${from} to ${to} (the latest version is ${applied})")
    if from == to then
      Some(IndexedSeq.empty)
    else
      var left    = maxBytes
      def expired = StatusCode
        .VERSION_EXPIRED
        .newException(s"The log no longer holds version ${from + 1}")
      val records =
        try
          log
            .readFrom(from + 1, to)
            .takeWhile { r =>
              // The files of a large transaction may be merged already, so its writes are gone
              left =
                if r.isLarge then
                  -1
                else
                  left - r.sizeBytes
              left >= 0
            }
            .toIndexedSeq
        catch
          // A truncation removed the segment. Other errors may pass, so they don't mean that
          case e: NoSuchFileException =>
            throw StatusCode
              .VERSION_EXPIRED
              .newException(s"The log no longer holds version ${from + 1}", e)
      if left < 0 then
        None
      else if records.headOption.forall(_.version != from + 1) || records.size != to - from then
        throw expired
      else
        Some(records.map(HistoryMarks.hide))
    end if

  end changesWithin

  /**
    * Pins `version` under `name`: the log keeps every record after it until the pin moves or is
    * dropped. A store with a folder keeps its pins across restarts, and a store on shared storage
    * hands them to the next writer.
    */
  def pin(name: String, version: Long): Unit =
    pins.set(name, version)
    scheduleTruncation()

  /** Drops pin `name`, so the log may drop the records it kept */
  def dropPin(name: String): Unit =
    pins.drop(name)
    scheduleTruncation()

  // A closed store truncates nothing more; the pins are saved either way
  private def scheduleTruncation(): Unit =
    if running.get() then
      submit(background)(truncateLog())

  // Drops the task when the store is closing
  private def submit(executor: ExecutorService)(task: => Unit): Unit =
    try
      executor.execute(() => task)
    catch
      case _: java.util.concurrent.RejectedExecutionException =>
        ()

  /** Every pin and its version */
  def pinned: Map[String, Long] = pins.all

  // The log keeps the records a sorted run doesn't hold yet, and those after the lowest pin
  private def truncationPoint(v: Long): Long =
    // An open transaction may become large, and is then compared with all commits since it began.
    // A log with an archive has them there, and would keep them on the heap here
    val kept =
      if txnFiles.isEmpty || log.archives then
        v
      else
        v.min(snapshots.oldest(v) + 1)
    pins.lowest.fold(kept)(p => kept.min(p + 1))

  private def truncateLog(): Unit =
    try
      val v = truncationPoint(lsm.savedVersion + 1)
      if v > 1 then
        log.truncateBefore(v)
    catch
      case e: Throwable =>
        error("Log truncation failed", e)

  /**
    * Starts a transaction reading the newest snapshot of this store, [[currentVersion]]. After
    * another store took over the log, reads may be behind it, but a commit fails
    */
  def begin(iso: Isolation = config.isolation): Transaction = Transaction(
    this,
    snapshots.open(applied),
    iso
  )

  /** Starts a transaction reading the snapshot at committed version `v` */
  def beginAt(v: Long, iso: Isolation = config.isolation): Transaction =
    val rv = snapshots.open(v)
    try
      checkReadable(rv)
      Transaction(this, rv, iso)
    catch
      case e: Throwable =>
        snapshots.close(rv)
        throw e

  /** The value of `key` at version `v`, which must be committed */
  override def get(key: Bytes, v: Long): Option[Bytes] =
    checkReadable(v)
    if HistoryMarks.isMark(key) then
      None
    else
      lsm.get(key, v)

  /** The live entries in `range` at version `v`, in key order */
  override def scan(range: KeyRange, v: Long): SnapshotScan =
    checkReadable(v)
    HistoryMarks.hide(range, lsm.scan(range.from, range.until, v))

  private def checkReadable(v: Long): Unit =
    if v < horizon then
      throw StatusCode
        .VERSION_EXPIRED
        .newException(s"Version ${v} is below the oldest version kept (${horizon})")
    if v > applied then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Version ${v} is not committed yet (the latest is ${applied})")

  /**
    * Calls `listener` on the sequencer thread with each group of records committed after the
    * returned version, in order. The listener must return quickly, since commits wait for it. The
    * returned version is open as a snapshot; the caller closes it.
    */
  private[oltp] def subscribe(listener: IndexedSeq[TxnRecord] => Unit): Long = publishLock
    .synchronized {
      listeners.add(listener)
      // Held open until the subscriber has copied the snapshot and calls closeSnapshot
      snapshots.open(applied)
    }

  /**
    * A replica that follows this store's commits and serves reads locally, from the snapshot at the
    * current version on
    */
  def newReplica(): Replica = Replica(this)

  private[oltp] def unsubscribe(listener: IndexedSeq[TxnRecord] => Unit): Unit = listeners.remove(
    listener
  )

  /** The number of recent records in memory for client replicas */
  private[oltp] def tailSize: Int = tail.synchronized(tail.size)

  /** Waits until version `v` is committed; false on a timeout */
  private[oltp] def waitFor(v: Long, timeoutMillis: Long): Boolean =
    val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis)
    progress.synchronized {
      var remaining = deadline - System.nanoTime()
      while applied < v && running.get() && remaining > 0 do
        progress.wait(TimeUnit.NANOSECONDS.toMillis(remaining).max(1))
        remaining = deadline - System.nanoTime()
    }
    applied >= v

  /**
    * Up to `max` committed records from version `from` on, and at most about `maxBytes` of them,
    * from the recent records in memory or else the log; None when neither holds `from` any more
    */
  private[oltp] def tailFrom(
      from: Long,
      max: Int,
      maxBytes: Long = 16L << 20
  ): Option[IndexedSeq[TxnRecord]] =
    // At least one record, so that a reader always moves on
    def fit(records: Iterator[TxnRecord]): IndexedSeq[TxnRecord] =
      var bytes = 0L
      records
        .take(max)
        .takeWhile { r =>
          val more = bytes < maxBytes
          bytes += r.sizeBytes
          more
        }
        .toIndexedSeq
    val upTo = applied
    if from > upTo then
      Some(IndexedSeq.empty)
    else
      val recent = tail.synchronized {
        // Versions are dense, so the record of `from` is at a known offset
        if tail.nonEmpty && tail.head.version <= from then
          val start = (from - tail.head.version).toInt
          val end   = (start.toLong + max).min(upTo - tail.head.version + 1).min(tail.size).toInt
          Some(fit(tail.view.slice(start, end).iterator))
        else
          None
      }
      recent.orElse {
        val rs =
          try
            fit(log.readFrom(from).takeWhile(_.version <= upTo))
          catch
            case e: Throwable =>
              // A truncation may remove a segment while it is read
              debug(s"Could not read the log from ${from}: ${e.getMessage}")
              IndexedSeq.empty
        if rs.headOption.exists(_.version == from) then
          Some(rs)
        else
          None
      }

  end tailFrom

  /** Counters for benchmarks */
  def stats: Stats = Stats(
    commitCount.get(),
    groupCount.get(),
    abortCount.get(),
    lsm.current,
    lsm.cache.stats
  )

  override private[oltp] def closeSnapshot(v: Long): Unit =
    snapshots.close(v)
    closeRunsIfUnused()

  // Transactions begun before close() still read, so the last of them closes the run files
  private def closeRunsIfUnused(): Unit =
    if hasStopped && snapshots.isEmpty then
      lsm.close()

  /** Commits `req` and returns its version; blocks until the version is durable and readable */
  override private[oltp] def commit(req: CommitRequest): Long =
    checkTakesCommits()
    val result = CompletableFuture[Long]()
    send(req, result)
    await(result)

  /**
    * Commits a transaction whose writes are in the files of `run`, which the store deletes if the
    * commit certainly isn't in the log (`submitted_must_stay`)
    */
  override private[oltp] def commitFiles(req: CommitRequest, run: FileRun): Long =
    // The sequencer needs the files also when the client stops waiting for the answer
    run.retain()
    val result = CompletableFuture[Long]()
    val answer = result.whenComplete { (_, _) =>
      // The sequencer gives an accepted commit its version before the log gets it
      if run.txnVersion.isEmpty then
        run.retire()
        checkpoints.foreach(_.dropTxnFiles(run.asTxnFiles.map(_.name)))
      run.release()
    }
    try
      checkTakesCommits()
      val checked = prepareLarge(req, run)
      val next    =
        checkpoints.fold(checked) { c =>
          run.uploadedAs(c.publishTxnFiles(run.files))
          // The upload takes a while, too
          prepareLarge(checked, run)
        }
      send(next, result)
    catch
      case e: Throwable =>
        // It didn't reach the sequencer
        result.completeExceptionally(e)
        throw e
    await(answer)

  private def checkTakesCommits(): Unit =
    if hasFailed then
      throw StatusCode.INTERNAL_ERROR.newException("The store failed", failure)
    if !running.get() then
      throw StatusCode.UNEXPECTED_STATE.newException("The store is closed")

  /**
    * Does what takes long for a commit with files on the caller's thread: compares the files with
    * the commits since the read version, and moves the read version past them (`check_in_parts`).
    * The sequencer then checks only the last few
    */
  private def prepareLarge(req: CommitRequest, run: FileRun): CommitRequest =
    HistoryMarks.checkFiles(run)
    // The first commit of an open store writes its mark, which a record with files has no place for
    if !marker.isMarked then
      commit(
        CommitRequest(Isolation.SI, applied, IndexedSeq.empty, IndexedSeq.empty, IndexedSeq.empty)
      )
    var from                  = req.readVersion
    var rounds                = 0
    val files                 = run.asTxnFiles
    def conflict(why: String) = StatusCode.COMMIT_CONFLICT.newException(why)
    while applied - from > OltpStore.fewCommits && rounds < 10 || rounds == 0 && applied > from do
      val to                                  = applied
      var next                                = from + 1
      val isPoint                             = req.pointReads.toSet
      def isInConflict(r: TxnRecord): Boolean =
        r.files
          .exists(f =>
            files.exists(_.overlaps(f)) ||
              req.iso == Isolation.SSI && (
                req
                  .pointReads
                  .exists(k => f.overlaps(KeyRange(k, Some(k ++ Bytes.wrap(Array[Byte](0)))))) ||
                  req.rangeReads.exists(f.overlaps)
              )
          ) ||
          r.writes
            .exists(w =>
              run.hasKey(w.key) ||
                req.iso == Isolation.SSI &&
                (isPoint.contains(w.key) || req.rangeReads.exists(_.contains(w.key)))
            )
      val records =
        try
          log.readFrom(next, to)
        catch
          case e: NoSuchFileException =>
            Iterator.empty
          case e: WvletLangException if e.statusCode == StatusCode.VERSION_EXPIRED =>
            Iterator.empty
      try
        records.foreach { r =>
          if r.version == next then
            if isInConflict(HistoryMarks.hide(r)) then
              throw conflict(
                s"A key of the transaction was written after version ${req.readVersion}"
              )
            next += 1
        }
      catch
        case e: NoSuchFileException =>
          debug(s"The log was truncated during the check of a large commit: ${e.getMessage}")
        case e: WvletLangException if e.statusCode == StatusCode.VERSION_EXPIRED =>
          debug(s"The archive was cut during the check of a large commit: ${e.getMessage}")
      if next <= to then
        throw conflict(
          s"The log no longer holds version ${next}, which a large transaction that read version " +
            s"${req.readVersion} has to be compared with"
        )
      from = to
      rounds += 1
    end while
    req.copy(readVersion = from)

  end prepareLarge

  /** Gives `req` to the sequencer, which completes `result`. If it throws, it did not */
  private def send(req: CommitRequest, result: CompletableFuture[Long]): Unit =
    HistoryMarks.checkWrites(req.writes)
    val bytes = TxnRecordCodec.encodedSize(req.writes)
    if bytes > maxTransactionBytes then
      throw StatusCode
        .RESOURCE_EXHAUSTED
        .newException(
          s"The transaction writes ${bytes} bytes, more than the ${maxTransactionBytes} bytes " +
            "that one commit can take: write the rows in several transactions"
        )
    val p = Pending(req, result)
    queue.put(p)
    // The sequencer may have stopped between the check above and the put
    if !running.get() && queue.remove(p) then
      throw StatusCode.UNEXPECTED_STATE.newException("The store is closed")

  private def await(result: CompletableFuture[Long]): Long =
    try
      result.get()
    catch
      case e: ExecutionException =>
        throw e.getCause

  private def runSequencer(): Unit =
    while running.get() || !queue.isEmpty || unacknowledged.nonEmpty do
      var next: Pending = null
      stopOnError {
        if isBehind then
          behindSince = behindSince.orElse(Some(System.nanoTime()))
          awaitFlush()
          refuseWaiting()
        else
          behindSince = None
          next = queue.poll(50, TimeUnit.MILLISECONDS)
      }
      stopOnError(publishAppended())
      // Also after an error, which this commit then fails with
      if next != null && !(next eq wakeUp) then
        stopOnError {
          try
            check(next)
          catch
            case e: Throwable =>
              // It may not be among the unacknowledged commits yet
              next.result.completeExceptionally(e)
              throw e
        }
      // An idle log starts once every waiting commit is checked, to sync them together
      if queue.isEmpty || isBehind then
        stopOnError(appendAlone())
        logWriter.release()

  /** Appends and publishes a commit that has the store to itself, without the log thread */
  private def appendAlone(): Unit =
    // With more than one, an earlier append may have finished but not be published
    if appendsAlone && unacknowledged.size == 1 then
      logWriter.appendHere(!queue.isEmpty).foreach(r => publish(IndexedSeq(r)))

  // An error leaves the store's state unknown, so it stops as after a failed append
  private def stopOnError(body: => Unit): Unit =
    try
      body
    catch
      case e: Throwable =>
        val first = failure == null
        if first then
          failure = e
        // Tried again when it fails itself, such as on a full heap: each call answers some commits
        var answered = false
        while !answered do
          try
            failUnacknowledged()
            answered = true
          catch
            case _: Throwable =>
              ()
        if first then
          try
            error("Commit failed; the store stops accepting commits", e)
          catch
            case _: Throwable =>
              // The sequencer must go on, since it answers the commits that still wait
              ()

  private def isBehind: Boolean =
    lsm.current.frozen.size > config.maxFrozenMemtables && running.get() && !hasFailed

  // A flush that failed, such as on a full disk, is tried again each second meanwhile
  private def awaitFlush(): Unit =
    flushes.synchronized {
      if isBehind && appended.isEmpty then
        flushes.wait(1000)
    }
    if isBehind && appended.isEmpty then
      submit(background)(flush())

  // They have no version yet, so the log never sees them
  private def refuseWaiting(): Unit =
    for
      since       <- behindSince
      (failed, e) <- flushFailure
      // An older failure says nothing about the flush that commits wait for now
      if isBehind && failed - since >= 0 &&
        System.nanoTime() - since >= flushPatienceMillis * 1000000
    do
      // Before the poll: a commit that is off the queue must get its answer
      val refusal = StatusCode
        .RESOURCE_EXHAUSTED
        .newException(
          s"The store takes no commits until it can write its files again: ${e.getMessage}",
          e
        )
      var p = queue.poll()
      while p != null do
        // Appends that a wake-up stands for are published next in any case
        if !(p eq wakeUp) then
          p.result.completeExceptionally(refusal)
        p = queue.poll()

  private def onAppend(a: LogWriter.Appended): Unit =
    appended.add(a)
    queue.put(wakeUp)
    flushes.synchronized(flushes.notifyAll())

  private def check(p: Pending): Unit =
    failure match
      case e: Throwable =>
        p.result
          .completeExceptionally(StatusCode.INTERNAL_ERROR.newException("The store failed", e))
      case null =>
        commitCheck.check(p.req, checked + 1) match
          case None =>
            unacknowledged += p
            checked += 1
            p.req.files match
              case Some(run) =>
                run.commitAt(checked)
                largeRuns(checked) = run
                logWriter.add(TxnRecord(checked, IndexedSeq.empty, run.asTxnFiles))
              case None =>
                val writes =
                  marker(checked, p.req.writes) { mark =>
                    // Before the log has it, so that no older build opens a store with a mark
                    lsm.requireMarks()
                    marks = marks.added(checked, mark)
                  }
                logWriter.add(TxnRecord(checked, writes))
          case Some(reason) =>
            abortCount.incrementAndGet()
            // Answered once the versions it was checked against are readable: a retry before that
            // would read the same snapshot and fail again
            rejected += Rejected(p, checked, reason)
            answerRejected(applied)

  private def answerRejected(through: Long): Unit =
    while rejected.nonEmpty && rejected.head.after <= through do
      val r = rejected.head
      r.pending.result.completeExceptionally(StatusCode.COMMIT_CONFLICT.newException(r.reason))
      rejected.removeHead()

  private def publishAppended(): Unit =
    // Before the poll, which then sees every append of a thread that ended
    val ended = logWriter.hasStopped
    var a     = appended.poll()
    while a != null do
      // A failed store acknowledges nothing more; a restart replays or cuts what the log holds
      if !hasFailed then
        a.failure.foreach(e => throw e)
        publish(a.records)
      a = appended.poll()
    if ended && !hasFailed then
      throw StatusCode.INTERNAL_ERROR.newException("The log thread ended")

  /** Applies durable records, makes them readable, and acknowledges them */
  private def publish(records: IndexedSeq[TxnRecord]): Unit =
    lsm.apply(records, largeRuns.get)
    if checkpoints.nonEmpty then
      tail.synchronized {
        records.foreach { r =>
          tail += r
          tailBytes += r.sizeBytes
        }
        while tail.size > config.tailRecords || tailBytes > maxTail do
          tailBytes -= tail.removeHead().sizeBytes
      }
    publishLock.synchronized {
      progress.synchronized {
        applied = records.last.version
        progress.notifyAll()
      }
      if !listeners.isEmpty then
        // A replica in this process copies all rows to the heap anyway
        val withWrites = records.map(r =>
          largeRuns
            .get(r.version)
            .fold(r)(run =>
              TxnRecord(r.version, run.entries.map(e => Write(e.key, e.value)).toIndexedSeq)
            )
        )
        listeners.forEach(_(withWrites))
    }
    groupCount.incrementAndGet()
    commitCount.addAndGet(records.size)
    records.foreach { r =>
      unacknowledged.head.result.complete(r.version)
      unacknowledged.removeHead()
    }
    answerRejected(applied)
    val hasLarge = records.exists(_.isLarge)
    records.foreach { r =>
      largeRuns -= r.version
      keepTxnFiles(r)
    }
    commitCheck.forgetFiles(snapshots.oldest(applied))
    if lsm.freezeIfAbove(config.memtableBytes) || hasLarge then
      submit(background)(flush())

  end publish

  /** Keeps the files of `r` on shared storage until a checkpoint has its version */
  private def keepTxnFiles(r: TxnRecord): Unit =
    if r.isLarge then
      checkpoints.foreach(_.keepTxnFiles(r.files.map(_.name), r.version))

  /** Answers what waits in a failed store: the log may or may not hold these commits */
  private def failUnacknowledged(): Unit =
    logWriter.abandon()
    val answer =
      if log.mayKeepFailedAppends && unacknowledged.nonEmpty then
        StatusCode
          .COMMIT_RESULT_UNKNOWN
          .newException(
            "The commit may or may not last, since the store stopped before the log confirmed it. " +
              s"Read the rows before you repeat it: ${failure.getMessage}",
            failure
          )
      else
        failure
    while unacknowledged.nonEmpty do
      unacknowledged.head.result.completeExceptionally(answer)
      unacknowledged.removeHead()
    answerRejected(Long.MaxValue)

  private def flushOldest(): Option[Long] =
    try
      val flushed = lsm.flushOldest()
      flushFailure = None
      flushed
    catch
      case e: Throwable =>
        flushFailure = Some((System.nanoTime(), e))
        throw e

  private def flush(): Unit =
    try
      var flushed = flushOldest()
      while flushed.nonEmpty do
        flushes.synchronized(flushes.notifyAll())
        log.truncateBefore(truncationPoint(flushed.get + 1))
        // Not after the loop, which goes on as long as commits fill memtables
        scheduleCompaction()
        schedulePublish()
        flushed = flushOldest()
    catch
      case e: Throwable =>
        // Frozen memtables stay readable and are retried after the next freeze
        error("Flush failed", e)

  private def scheduleCompaction(): Unit =
    if lsm.needsMerge(policy) && compacting.compareAndSet(false, true) then
      submit(compactor)(compact())

  private[oltp] def compact(): Unit =
    var done = false
    try
      val minVersion = snapshots.oldest(applied)
      // A snapshot that is being refused may be older than what an earlier merge dropped
      horizon = horizon.max(minVersion)
      lsm.mergeNext(policy, minVersion)
      done = true
    catch
      case e: Throwable =>
        error("Compaction failed", e)
    finally
      compacting.set(false)
    // The merged run or flushes meanwhile may call for another merge. A failed one waits for a flush
    if done && running.get() then
      scheduleCompaction()

  private def schedulePublish(): Unit =
    if publisher.nonEmpty && publishQueued.compareAndSet(false, true) then
      submit(uploader) {
        publishQueued.set(false)
        publishCheckpoint()
      }

  /** Publishes the current runs as a checkpoint; reads at or above its horizon stay right */
  private def publishCheckpoint(): Unit = publisher.foreach { p =>
    try
      lsm.holding(s => p.publish(s, horizon.min(s.flushedVersion)))
      collector.foreach(_.collect(snapshots.oldest(applied)))
    catch
      case e: Throwable =>
        // The next flush publishes and collects again
        warn(s"Could not publish or collect checkpoints: ${e.getMessage}")
  }

  // An interrupted close would leave the store half closed, and a second close does nothing
  private def uninterruptibly(wait: => Unit): Unit =
    var interrupted = false
    var done        = false
    while !done do
      try
        wait
        done = true
      catch
        case _: InterruptedException =>
          interrupted = true
    if interrupted then
      Thread.currentThread().interrupt()

  override def close(): Unit =
    if running.compareAndSet(true, false) then
      progress.synchronized(progress.notifyAll())
      flushes.synchronized(flushes.notifyAll())
      // Not put, which throws on an interrupted thread
      queue.offer(wakeUp)
      uninterruptibly(sequencer.join())
      logWriter.stop()
      uninterruptibly(logWriter.join())
      queue.forEach(
        _.result
          .completeExceptionally(StatusCode.UNEXPECTED_STATE.newException("The store is closed"))
      )
      commitCheck.forgetFiles(Long.MaxValue)
      lsm.stopCompaction()
      background.shutdown()
      uninterruptibly(background.awaitTermination(closeWaitMillis, TimeUnit.MILLISECONDS))
      compactor.shutdown()
      uninterruptibly(compactor.awaitTermination(closeWaitMillis, TimeUnit.MILLISECONDS))
      uploader.shutdown()
      uninterruptibly(uploader.awaitTermination(closeWaitMillis, TimeUnit.MILLISECONDS))
      uninterruptibly(log.close())
      closeRunsIfUnused()

end OltpStore

object OltpStore:
  /** The default memory for the resolvers' recent writes, and for the replicas' recent records */
  private def defaultRecentBytes: Long = (Runtime.getRuntime.maxMemory() / 16).max(32L << 20)

  // As many commits as the sequencer compares with the files of a large one itself
  private val fewCommits = 100

  private val minCopyPauseMillis = 100L
  private val maxCopyPauseMillis = 30000L

  private def daemonThread(name: String): ExecutorService = Executors.newSingleThreadExecutor { r =>
    val t = Thread(r, name)
    t.setDaemon(true)
    t
  }

  private case class Pending(req: CommitRequest, result: CompletableFuture[Long])

  /** A commit that conflicts with a version up to `after` */
  private case class Rejected(pending: Pending, after: Long, reason: String)

  /** Store counters. `buffer` counts the reads of run files; a store in memory has none */
  case class Stats(
      commits: Long,
      groups: Long,
      aborts: Long,
      lsm: LsmState,
      buffer: BlockCache.Stats
  ):
    def runs: Int = lsm.runs.size

  /** A store whose log and runs stay in memory. `leaseClock` times the replicas' leases */
  def inMemory(
      config: OltpConfig = OltpConfig(),
      check: Option[CommitCheck] = None,
      checkpoints: Option[CheckpointStore] = None,
      leaseClock: () => Long = () => System.currentTimeMillis()
  ): OltpStore = OltpStore(
    config,
    MemoryCommitLog(),
    LsmStore.inMemory(),
    check,
    checkpoints = checkpoints,
    leaseClock = leaseClock
  )

  /**
    * The store in folder `dir`: segment log files under `log/`, sorted runs under `runs/`, and the
    * log's pins in `pins`. Opening replays the log after the newest flushed version.
    *
    * @param cutAfter
    *   the last version of a store on `dir` that failed in this process, to drop the records of its
    *   failed commits
    */
  def open(
      dir: IOPath,
      config: OltpConfig = OltpConfig(),
      check: Option[CommitCheck] = None,
      checkpoints: Option[CheckpointStore] = None,
      cutAfter: Option[Long] = None
  ): OltpStore =
    val log = SegmentCommitLog(dir.resolve("log"), cutAfter = cutAfter)
    var lsm = Option.empty[LsmStore]
    try
      val runs = LsmStore.open(
        dir.resolve("runs"),
        BlockCache(config.bufferBytes.getOrElse(BlockCache.defaultStoreBytes))
      )
      lsm = Some(runs)
      OltpStore(config, log, runs, check, LogPins.open(dir.resolve("pins")), checkpoints)
    catch
      case e: Throwable =>
        lsm.foreach(_.close())
        log.close()
        throw e

  /**
    * The store in folder `dir` that commits to `log` and keeps its checkpoints under `root` of
    * `objects`, so another machine can go on with it. A folder that is empty or behind starts from
    * the newest checkpoint, and reads the runs from there while it copies them. The store closes
    * `log`, also when it doesn't open.
    */
  def openShared(
      dir: IOPath,
      log: ReplicatedCommitLog,
      objects: ObjectStore,
      root: ObjectUri,
      config: OltpConfig = OltpConfig(),
      check: Option[CommitCheck] = None
  ): OltpStore =
    var lsm = Option.empty[LsmStore]
    try
      val checkpoints = ClaimedCheckpoints(objects, root, log.claims)
      val runs        = LsmStore.open(
        dir.resolve("runs"),
        BlockCache(config.bufferBytes.getOrElse(BlockCache.defaultStoreBytes)),
        shared = Some(checkpoints)
      )
      lsm = Some(runs)
      OltpStore(config, log, runs, check, LogPins.shared(log.claims), Some(checkpoints))
    catch
      case e: Throwable =>
        lsm.foreach(_.close())
        log.close()
        throw e

end OltpStore

/**
  * The versions open transactions read at, so compaction keeps what they can see. Opening reads the
  * version under the same lock that [[oldest]] takes, so a compaction never drops a version a
  * transaction is about to read.
  */
private[oltp] class SnapshotTracker:
  private val counts = java.util.TreeMap[Long, Int]()

  def open(current: => Long): Long = synchronized {
    val v = current
    counts.merge(v, 1, _ + _)
    v
  }

  def close(v: Long): Unit = synchronized {
    val n = counts.getOrDefault(v, 0)
    if n <= 1 then
      counts.remove(v)
    else
      counts.put(v, n - 1)
  }

  def isEmpty: Boolean = synchronized(counts.isEmpty)

  def oldest(current: => Long): Long = synchronized {
    if counts.isEmpty then
      current
    else
      counts.firstKey()
  }
