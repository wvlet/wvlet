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
import wvlet.uni.log.LogSupport

import wvlet.uni.io.IOPath
import java.util.concurrent.CompletableFuture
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
  * [[Resolver]] built from the config), gives the accepted ones consecutive versions, appends them
  * to the [[CommitLog]] as one group with one sync, applies them to the LSM, and then acknowledges
  * them. A background thread flushes memtables into sorted runs and truncates the log behind them,
  * and another one compacts the runs. Commits wait only when memtables are frozen faster than they
  * are flushed, so that they don't fill the heap.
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

  private val snapshots = SnapshotTracker()
  private val listeners = java.util.concurrent.CopyOnWriteArrayList[IndexedSeq[TxnRecord] => Unit]()
  private val publishLock = Object()
  // Put on the queue by close() so the sequencer sees the stop without waiting for its poll
  private val wakeUp  = Pending(null, CompletableFuture[Long]())
  private val queue   = LinkedBlockingQueue[Pending]()
  private val running = AtomicBoolean(true)
  @volatile
  private var failure: Option[Throwable] = None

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

  private val sequencer = Thread(() => runSequencer(), "oltp-sequencer")
  sequencer.setDaemon(true)
  sequencer.start()

  private val background = daemonThread("oltp-flush")
  private val compactor  = daemonThread("oltp-compact")
  private val uploader   = daemonThread("oltp-publish")
  private val compacting = AtomicBoolean(false)
  // Whether a publish is queued, which will see the runs of every flush until it starts
  private val publishQueued = AtomicBoolean(false)
  // Notified after each flush, for commits that wait for one
  private val flushes = Object()

  // The replay may have left runs to merge, and memtables it could not flush
  if lsm.current.frozen.nonEmpty then
    submit(background)(flush())

  scheduleCompaction()
  schedulePublish()

  private def recover(): Unit =
    val flushed    = lsm.flushedVersion
    val checkpoint = log.checkpoint.filter(_.version > flushed)
    if checkpoint.isDefined && flushed > 0 then
      // Rows deleted between the two versions would come back
      throw StatusCode
        .CORRUPTED_LOG_RECORD
        .newException(s"The log starts after its checkpoint, but the runs end at ${flushed}")
    val base = checkpoint.fold(flushed)(_.version)
    applied = base
    // Flushes on the way, so that a long log doesn't have to fit in memory
    def replay(r: TxnRecord): Unit =
      lsm.apply(Seq(r))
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
    // Runs may have been compacted before the restart, and a checkpoint holds one version
    horizon = base
    if log.lastVersion > applied then
      throw StatusCode
        .CORRUPTED_LOG_RECORD
        .newException(s"The log ends at ${log.lastVersion} but replay reached ${applied}")
    debug(s"Recovered at version ${applied} (${applied - base} records replayed)")

  end recover

  /** Whether a commit failed in a way that stopped the store: it still reads, but never commits */
  def hasFailed: Boolean = failure.nonEmpty

  /** Whether the store is closed and no longer writes to its folder */
  private[oltp] def hasStopped: Boolean =
    !running.get() && Seq(background, compactor, uploader).forall(_.isTerminated)

  /** The newest committed version, which new transactions read at */
  def currentVersion: Long = applied

  /**
    * The committed transactions with versions after `from` up to `to`, in order: the change feed a
    * subscriber applies. A replicated log reads the versions it truncated from its archive. Fails
    * with `VERSION_EXPIRED` when neither the log nor the archive holds version `from + 1`, which a
    * [[pin]] at `from` prevents, and with `CORRUPTED_LOG_RECORD` when the archive holds it but
    * misses a later version.
    */
  def changes(from: Long, to: Long): IndexedSeq[TxnRecord] =
    if from < 0 || to < from || to > applied then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"No changes from ${from} to ${to} (the latest version is ${applied})")
    if from == to then
      IndexedSeq.empty
    else
      def expired = StatusCode
        .VERSION_EXPIRED
        .newException(s"The log no longer holds version ${from + 1}")
      val records =
        try
          log.readFrom(from + 1, to).toIndexedSeq
        catch
          case e: java.io.IOException =>
            throw StatusCode
              .VERSION_EXPIRED
              .newException(s"The log no longer holds version ${from + 1}", e)
      if records.headOption.forall(_.version != from + 1) || records.size != to - from then
        throw expired
      records

  /**
    * Pins `version` under `name`: the log keeps every record after it until the pin moves or is
    * dropped. A store with a folder keeps its pins across restarts.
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
  private def truncationPoint(v: Long): Long = pins.lowest.fold(v)(p => v.min(p + 1))

  private def truncateLog(): Unit =
    try
      val v = truncationPoint(lsm.savedVersion + 1)
      if v > 1 then
        log.truncateBefore(v)
    catch
      case e: Throwable =>
        error("Log truncation failed", e)

  /** Starts a transaction reading the latest committed snapshot */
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
    lsm.get(key, v)

  /** The live entries in `range` at version `v`, in key order */
  override def scan(range: KeyRange, v: Long): SnapshotScan =
    checkReadable(v)
    lsm.scan(range.from, range.until, v)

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
    failure.foreach(e => throw StatusCode.INTERNAL_ERROR.newException("The store failed", e))
    if !running.get() then
      throw StatusCode.UNEXPECTED_STATE.newException("The store is closed")
    val p = Pending(req, CompletableFuture[Long]())
    queue.put(p)
    // The sequencer may have stopped between the check above and the put
    if !running.get() && queue.remove(p) then
      throw StatusCode.UNEXPECTED_STATE.newException("The store is closed")
    try
      p.result.get()
    catch
      case e: ExecutionException =>
        throw e.getCause

  private def runSequencer(): Unit =
    val group = mutable.ArrayBuffer.empty[Pending]
    while running.get() || !queue.isEmpty do
      val first = queue.poll(50, TimeUnit.MILLISECONDS)
      if first != null && !(first eq wakeUp) then
        group += first
        try
          awaitFlushes()
          drainInto(group)
          commitGroup(group.toIndexedSeq)
        catch
          case e: Throwable =>
            // A throwing check leaves the store's state unknown; stop as a failed append does
            fail(e, group)
        group.clear()

  // A flush that failed, such as on a full disk, is tried again each second meanwhile
  private def awaitFlushes(): Unit =
    def behind: Boolean =
      lsm.current.frozen.size > config.maxFrozenMemtables && running.get() && failure.isEmpty
    if behind then
      flushes.synchronized {
        while behind do
          flushes.wait(1000)
          if behind then
            submit(background)(flush())
      }

  private def drainInto(group: mutable.ArrayBuffer[Pending]): Unit =
    var next = queue.poll()
    while next != null && group.size < config.maxGroupSize do
      if !(next eq wakeUp) then
        group += next
      if group.size < config.maxGroupSize then
        next = queue.poll()
      else
        next = null

  private def commitGroup(group: IndexedSeq[Pending]): Unit =
    if failure.nonEmpty then
      val e = StatusCode.INTERNAL_ERROR.newException("The store failed", failure.get)
      group.foreach(_.result.completeExceptionally(e))
    else
      val accepted = mutable.ArrayBuffer.empty[(Pending, TxnRecord)]
      var version  = applied
      group.foreach { p =>
        commitCheck.check(p.req, version + 1) match
          case None =>
            version += 1
            accepted += p -> TxnRecord(version, p.req.writes)
          case Some(reason) =>
            abortCount.incrementAndGet()
            p.result.completeExceptionally(StatusCode.COMMIT_CONFLICT.newException(reason))
      }
      if accepted.nonEmpty then
        try
          val records = accepted.map(_._2).toIndexedSeq
          log.append(records)
          lsm.apply(records)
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
              applied = version
              progress.notifyAll()
            }
            listeners.forEach(_(records))
          }
          groupCount.incrementAndGet()
          commitCount.addAndGet(accepted.size)
          accepted.foreach { case (p, r) =>
            p.result.complete(r.version)
          }
          if lsm.freezeIfAbove(config.memtableBytes) then
            submit(background)(flush())
        catch
          case e: Throwable =>
            // The log may or may not hold the group; only a restart, which replays the log, knows
            fail(e, accepted.map(_._1))
      end if

  private def fail(e: Throwable, pending: Iterable[Pending]): Unit =
    val first = failure.isEmpty
    if first then
      failure = Some(e)
    // Before logging, which may fail too when the heap is full
    pending.foreach(_.result.completeExceptionally(e))
    if first then
      error("Commit failed; the store stops accepting commits", e)

  private def flush(): Unit =
    try
      var flushed = lsm.flushOldest()
      while flushed.nonEmpty do
        flushes.synchronized(flushes.notifyAll())
        log.truncateBefore(truncationPoint(flushed.get + 1))
        flushed = lsm.flushOldest()
      scheduleCompaction()
      schedulePublish()
    catch
      case e: Throwable =>
        // Frozen memtables stay readable and are retried after the next freeze
        error("Flush failed", e)

  private def scheduleCompaction(): Unit =
    if lsm.needsMerge(policy) && compacting.compareAndSet(false, true) then
      submit(compactor)(compact())

  private def compact(): Unit =
    var done = false
    try
      val minVersion = snapshots.oldest(applied)
      horizon = minVersion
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
      collector.foreach(_.collect())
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
      queue.forEach(
        _.result
          .completeExceptionally(StatusCode.UNEXPECTED_STATE.newException("The store is closed"))
      )
      lsm.stopCompaction()
      background.shutdown()
      uninterruptibly(background.awaitTermination(1, TimeUnit.MINUTES))
      compactor.shutdown()
      uninterruptibly(compactor.awaitTermination(1, TimeUnit.MINUTES))
      uploader.shutdown()
      uninterruptibly(uploader.awaitTermination(1, TimeUnit.MINUTES))
      log.close()
      closeRunsIfUnused()

end OltpStore

object OltpStore:
  /** The default memory for the resolvers' recent writes, and for the replicas' recent records */
  private def defaultRecentBytes: Long = (Runtime.getRuntime.maxMemory() / 16).max(32L << 20)

  private def daemonThread(name: String): ExecutorService = Executors.newSingleThreadExecutor { r =>
    val t = Thread(r, name)
    t.setDaemon(true)
    t
  }

  private case class Pending(req: CommitRequest, result: CompletableFuture[Long])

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
