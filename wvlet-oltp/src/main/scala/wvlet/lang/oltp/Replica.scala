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
import wvlet.uni.log.LogSupport

import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit

/**
  * A client replica: it copies the store's snapshot at the version it starts from, then follows the
  * store's commits in order into its own LSM and serves reads at any version it has applied.
  * Transactions begun on it read locally and commit through the store's sequencer; a commit returns
  * once the replica has applied it, so the client reads its own writes.
  *
  * It receives committed groups in memory and copies the whole snapshot, which suits a benchmark in
  * one process. A replica in another process is a [[ReplicaClient]]: it starts from a published
  * checkpoint, fetches blocks lazily, and follows the tail over HTTP.
  */
class Replica private[oltp] (store: OltpStore)
    extends TransactionSource
    with AutoCloseable
    with LogSupport:
  private val config                                  = store.config
  private val lsm                                     = LsmStore.inMemory()
  private val snapshots                               = SnapshotTracker()
  private val queue                                   = LinkedBlockingQueue[IndexedSeq[TxnRecord]]()
  private val stop                                    = IndexedSeq.empty[TxnRecord]
  private val listener: IndexedSeq[TxnRecord] => Unit = rs => queue.put(rs)
  private val progress                                = Object()

  @volatile
  private var applied: Long = 0L

  // The version the replica started from; it has no history before it
  @volatile
  private var horizon: Long = 0L

  private val policy = CompactionPolicy(config.mergeWidth)

  @volatile
  private var failure: Option[Throwable] = None

  start()

  private val follower = Thread(() => follow(), "oltp-replica")
  follower.setDaemon(true)
  follower.start()

  private def start(): Unit =
    val v0 = store.subscribe(listener)
    try
      val writes =
        store.scan(KeyRange(Bytes.empty, None), v0).map((k, v) => Write(k, Some(v))).toIndexedSeq
      if writes.nonEmpty then
        lsm.apply(Seq(TxnRecord(v0, writes)))
      applied = v0
      horizon = v0
    catch
      case e: Throwable =>
        store.unsubscribe(listener)
        throw e
    finally
      store.closeSnapshot(v0)

  private def follow(): Unit =
    var running = true
    while running do
      val records = queue.take()
      if records eq stop then
        running = false
      else
        try
          lsm.apply(records)
          progress.synchronized {
            applied = records.last.version
            progress.notifyAll()
          }
          if lsm.freezeIfAbove(config.memtableBytes) then
            while lsm.flushOldest().nonEmpty do
              (
            )
            while lsm.needsMerge(policy) do
              val minVersion = snapshots.oldest(applied)
              horizon = horizon.max(minVersion)
              lsm.mergeNext(policy, minVersion)
        catch
          case e: Throwable =>
            error("The replica stopped following the store", e)
            store.unsubscribe(listener)
            queue.clear()
            failure = Some(e)
            running = false
            progress.synchronized(progress.notifyAll())

  end follow

  /** The newest version the replica has applied */
  def appliedVersion: Long = applied

  /** How many versions the replica is behind the store */
  def lag: Long = store.currentVersion - applied

  /** Waits until the replica has applied `version`; returns false on a timeout */
  def waitFor(version: Long, timeoutMillis: Long = 60000): Boolean =
    val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis)
    progress.synchronized {
      var remaining = deadline - System.nanoTime()
      while applied < version && failure.isEmpty && remaining > 0 do
        progress.wait(TimeUnit.NANOSECONDS.toMillis(remaining).max(1))
        remaining = deadline - System.nanoTime()
    }
    if applied >= version then
      true
    else
      failure.foreach(e => throw StatusCode.INTERNAL_ERROR.newException("The replica failed", e))
      false

  /** Starts a transaction reading the replica's latest version */
  def begin(iso: Isolation = config.isolation): Transaction = Transaction(
    this,
    snapshots.open(applied),
    iso
  )

  /** Starts a transaction reading the snapshot at version `v`, which the replica must have */
  def beginAt(v: Long, iso: Isolation = config.isolation): Transaction =
    val rv = snapshots.open(v)
    try
      checkReadable(rv)
      Transaction(this, rv, iso)
    catch
      case e: Throwable =>
        snapshots.close(rv)
        throw e

  override def get(key: Bytes, v: Long): Option[Bytes] =
    checkReadable(v)
    if HistoryMarks.isMark(key) then
      None
    else
      lsm.get(key, v)

  override def scan(range: KeyRange, v: Long): SnapshotScan =
    checkReadable(v)
    HistoryMarks.hide(range, lsm.scan(range.from, range.until, v))

  private def checkReadable(v: Long): Unit =
    if v < horizon then
      throw StatusCode
        .VERSION_EXPIRED
        .newException(s"Version ${v} is below the oldest version the replica keeps (${horizon})")
    if v > applied then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"The replica has not applied version ${v} yet (it is at ${applied})")

  /** Commits through the store, then waits until this replica has applied the commit */
  override private[oltp] def commit(req: CommitRequest): Long =
    val v = store.commit(req)
    if !waitFor(v) then
      throw StatusCode
        .OPERATION_TIMED_OUT
        .newException(s"The replica did not reach committed version ${v}")
    v

  override private[oltp] def closeSnapshot(v: Long): Unit = snapshots.close(v)

  override def close(): Unit =
    store.unsubscribe(listener)
    queue.put(stop)
    follower.join()

end Replica
