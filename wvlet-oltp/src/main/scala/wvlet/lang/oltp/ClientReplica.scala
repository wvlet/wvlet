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

import java.util.concurrent.TimeUnit

/**
  * A client replica that starts from a [[Checkpoint]] of runs published to object storage, fetches
  * their blocks only when a read needs them, and applies log tail batches into a memtable. It
  * serves reads at any version from the checkpoint's horizon to the newest one it applied, as the
  * log prefix up to that version (`Replica.lean`, `replica_reads`).
  *
  *   - [[offer]] applies a tail batch's versions after the applied one, and rejects a batch that
  *     skips versions.
  *   - [[switchTo]] moves to a newer checkpoint and keeps the tail above it, so the memtable stays
  *     small. It returns false, so the caller retries later, while a transaction reads below the
  *     new horizon.
  *   - [[begin]] with a session token waits until the replica applied it, so a client reads its own
  *     commits (`read_your_writes`).
  *   - [[holdLease]] sets until when the store keeps its checkpoint for this replica; after that,
  *     reads fail with `VERSION_EXPIRED`, since the store may have deleted its runs
  *     (`Checkpoints.lean`). A replica that never holds a lease reads without that limit.
  *   - A read keeps the checkpoint it started on until it ends, even across a switch:
  *     [[leasedCheckpoint]], which the lease names, stays at or below it. A point read ends when
  *     [[get]] returns; a [[scan]] iterator reads lazily, so it holds its checkpoint only while it
  *     is consumed inside [[reading]], as a [[Transaction]] does.
  *
  * One thread offers batches and switches checkpoints; any thread reads.
  *
  * @param commitTo
  *   sends a transaction's commit to the store and returns its version
  */
class ClientReplica(
    checkpoints: CheckpointStore,
    start: Checkpoint,
    val cache: BlockCache = BlockCache(),
    commitTo: CommitRequest => Long =
      _ => throw StatusCode.NOT_IMPLEMENTED.newException("This replica has no commit path"),
    isolation: Isolation = Isolation.SSI
) extends TransactionSource:
  import ClientReplica.*

  require(start.horizon <= start.version, s"Checkpoint ${start.version} has a later horizon")

  private val snapshots = SnapshotTracker()
  // The number of reads in flight on each checkpoint version with runs; one without runs needs no lease
  private val pins     = scala.collection.mutable.TreeMap.empty[Long, Int]
  private val progress = Object()

  // System.nanoTime() until which the store keeps this replica's checkpoint; MaxValue for no limit
  @volatile
  private var leaseUntil: Long = Long.MaxValue

  @volatile
  private var view: View = View(
    start.version,
    start.horizon,
    start.version,
    runsOf(start, Vector.empty),
    Memtable()
  )

  /** The runs of `c`, reusing the loaded index of a run `current` already reads */
  private def runsOf(c: Checkpoint, current: Vector[VersionedSource]): Vector[VersionedSource] =
    val known =
      current
        .collect { case r: RemoteRun =>
          r.ref.name -> r
        }
        .toMap
    c.runs
      .map(r =>
        known.getOrElse(r.name, RemoteRun(r, checkpoints.store, checkpoints.runUri(r.name), cache))
      )
      .toVector

  /** The newest version the replica applied */
  def appliedVersion: Long = view.applied

  /** The version of the checkpoint the replica reads */
  def checkpointVersion: Long = view.checkpoint

  /**
    * The oldest checkpoint a read may still use: the current one, or an older one a read in flight
    * started on. A read that starts later uses the current checkpoint or a newer one, so a lease
    * renewed at this version covers every read.
    */
  def leasedCheckpoint: Long = pins.synchronized {
    pins.headOption.fold(view.checkpoint)(_._1.min(view.checkpoint))
  }

  /** The number of runs in the checkpoint the replica reads */
  def checkpointRuns: Int = view.runs.size

  /** The oldest version the replica can read */
  def horizon: Long = view.horizon

  /** Reads are allowed until `System.nanoTime()` reaches `untilNanos` */
  def holdLease(untilNanos: Long): Unit = leaseUntil = untilNanos

  /** Whether the store may have dropped this replica's lease, so its runs may be gone */
  def leaseExpired: Boolean = leaseUntil != Long.MaxValue && System.nanoTime() - leaseUntil > 0

  /** The approximate memory the tail takes */
  def tailBytes: Long = view.tail.sizeBytes

  /**
    * Applies a tail batch of consecutive versions. Versions at or below the applied one are
    * skipped. Returns false, applying nothing, when the batch starts after the next version.
    * Returns false as well when it has a large transaction, and applies only the versions before
    * that: the store publishes a checkpoint after each one, which [[switchTo]] takes.
    */
  def offer(batch: IndexedSeq[TxnRecord]): Boolean = synchronized {
    val large   = batch.indexWhere(r => r.isLarge && r.version > view.applied)
    val records =
      if large >= 0 then
        batch.take(large)
      else
        batch
    val v = view
    if records.isEmpty then
      large < 0
    else if records.head.version > v.applied + 1 then
      false
    else
      var next = records.head.version
      records.foreach { r =>
        if r.version != next then
          throw StatusCode
            .CORRUPTED_LOG_RECORD
            .newException(s"A tail batch has version ${r.version} after ${next - 1}")
        next += 1
      }
      val fresh = records.filter(_.version > v.applied)
      if fresh.nonEmpty then
        fresh.foreach(r => r.writes.foreach(w => v.tail.put(w.key, r.version, w.value)))
        progress.synchronized {
          view = v.copy(applied = fresh.last.version)
          progress.notifyAll()
        }
      large < 0
  }

  /**
    * Moves to checkpoint `c` and keeps the tail above its version. Returns false, changing nothing,
    * when `c` is older than the current checkpoint, its horizon is above its version, or an open
    * transaction reads below its horizon.
    */
  def switchTo(c: Checkpoint): Boolean = synchronized {
    val v = view
    if c.version < v.checkpoint || c.horizon > c.version then
      false
    else
      // Under the tracker's lock, so no transaction opens below the new horizon meanwhile
      snapshots.synchronized {
        if snapshots.oldest(Long.MaxValue) < c.horizon then
          false
        else
          val tail = Memtable()
          v.tail
            .entries
            .filter(_.version > c.version)
            .foreach(e => tail.put(e.key, e.version, e.value))
          progress.synchronized {
            view = View(c.version, c.horizon, v.applied.max(c.version), runsOf(c, v.runs), tail)
            progress.notifyAll()
          }
          true
      }
  }

  /** Waits until the replica applied `version`; false on a timeout */
  def waitFor(version: Long, timeoutMillis: Long): Boolean =
    val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis)
    progress.synchronized {
      var remaining = deadline - System.nanoTime()
      while view.applied < version && remaining > 0 do
        progress.wait(TimeUnit.NANOSECONDS.toMillis(remaining).max(1))
        remaining = deadline - System.nanoTime()
    }
    view.applied >= version

  /**
    * Starts a transaction at the newest applied version once the replica applied `token`, the
    * newest version the session committed or read, so it sees the session's commits and never an
    * older state than it saw before
    */
  def begin(
      token: Long = 0L,
      timeoutMillis: Long = 60000,
      iso: Isolation = isolation
  ): Transaction =
    if !waitFor(token, timeoutMillis) then
      throw StatusCode
        .OPERATION_TIMED_OUT
        .newException(s"The replica did not reach version ${token} (it is at ${view.applied})")
    Transaction(this, snapshots.open(view.applied), iso)

  /** Starts a transaction reading the snapshot at version `v`, which the replica must have */
  def beginAt(v: Long, iso: Isolation = isolation): Transaction =
    val rv = snapshots.open(v)
    try
      checkReadable(view, rv)
      Transaction(this, rv, iso)
    catch
      case e: Throwable =>
        snapshots.close(rv)
        throw e

  // Reads the view under the pins' lock, so a lease computed meanwhile is at or below its checkpoint
  private def pin(): View = pins.synchronized {
    val s = view
    if s.runs.nonEmpty then
      pins.updateWith(s.checkpoint)(n => Some(n.getOrElse(0) + 1))
    s
  }

  private def unpin(s: View): Unit =
    if s.runs.nonEmpty then
      pins.synchronized {
        pins.updateWith(s.checkpoint)(_.map(_ - 1).filter(_ > 0))
      }

  /** Runs `body` with the current checkpoint kept in [[leasedCheckpoint]] until it returns */
  override private[oltp] def reading[A](body: => A): A =
    val s = pin()
    try body
    finally unpin(s)

  override def get(key: Bytes, v: Long): Option[Bytes] =
    val s = pin()
    try
      checkReadable(s, v)
      if HistoryMarks.isMark(key) then
        None
      else
        LsmStore.getFrom(s.sources, key, v)
    finally
      unpin(s)

  override def scan(range: KeyRange, v: Long): SnapshotScan =
    val s = view
    checkReadable(s, v)
    HistoryMarks.hide(range, SnapshotScan(LsmStore.scanFrom(s.sources, range.from, range.until, v)))

  private def checkReadable(s: View, v: Long): Unit =
    if leaseExpired then
      throw StatusCode
        .VERSION_EXPIRED
        .newException(s"The replica lost its lease on checkpoint ${s.checkpoint}")
    if v < s.horizon then
      throw StatusCode
        .VERSION_EXPIRED
        .newException(s"Version ${v} is below the replica's checkpoint horizon (${s.horizon})")
    if v > s.applied then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"The replica has not applied version ${v} yet (it is at ${s.applied})")

  /** Commits through the store and waits until this replica applied the commit */
  override private[oltp] def commit(req: CommitRequest): Long =
    val v = commitTo(req)
    if !waitFor(v, 60000) then
      throw StatusCode
        .OPERATION_TIMED_OUT
        .newException(s"The replica did not reach committed version ${v}")
    v

  override private[oltp] def closeSnapshot(v: Long): Unit = snapshots.close(v)

end ClientReplica

object ClientReplica:
  /** What a read sees: the checkpoint's runs under the tail of versions after it */
  private case class View(
      checkpoint: Long,
      horizon: Long,
      applied: Long,
      runs: Vector[VersionedSource],
      tail: Memtable
  ):
    val sources: Vector[VersionedSource] = tail +: runs
