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

import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID

/**
  * A [[ClientReplica]] connected to a store: it starts from the latest published checkpoint, and a
  * thread follows the store's tail over HTTP ([[ReplicaServer]]). Every tail request renews the
  * replica's lease on the oldest checkpoint it reads ([[ClientReplica.leasedCheckpoint]]), so the
  * store keeps that checkpoint, every newer one, and their runs (`Checkpoints.lean`). The replica
  * moves to the latest checkpoint when the store no longer holds the next version, when the tail in
  * memory grows past `maxTailBytes`, and at least every `checkpointLookMillis`, so its lease
  * doesn't hold old checkpoints for long. Commits go to the store and return once the replica
  * applied them.
  *
  * @param batchRecords
  *   the most records one tail request returns
  * @param waitMillis
  *   how long one tail request waits for a new record
  */
class ReplicaClient(
    store: RemoteStore,
    val checkpoints: CheckpointStore,
    cache: BlockCache = BlockCache(),
    maxTailBytes: Long = 64L << 20,
    batchRecords: Int = 10000,
    waitMillis: Long = 1000,
    isolation: Isolation = Isolation.SSI,
    checkpointLookMillis: Long = 10000
) extends AutoCloseable
    with LogSupport:

  /** The id this replica's lease goes by */
  val id: String = ULID.newULIDString

  private val empty = Checkpoint(0, 0, IndexedSeq.empty)

  /**
    * Leases the latest checkpoint, then reads it again: one still there after the store took the
    * lease is kept from then on, while one refused or collected in between is replaced by the
    * then-latest
    */
  private def leaseLatest(): (Checkpoint, Long, TailBatch) =
    var leased = Option.empty[(Checkpoint, Long, TailBatch)]
    while leased.isEmpty do
      val c    = checkpoints.latest.getOrElse(empty)
      val sent = System.nanoTime()
      val ans  = store.tail(c.version + 1, 1, 0, Some(id -> c.version))
      if c.runs.isEmpty || ans.leased && checkpoints.readOption(c.version).isDefined then
        leased = Some((c, sent, ans))
    leased.get

  private val (start, startSent, startAnswer) = leaseLatest()

  /** The replica reads are served from */
  val replica: ClientReplica = ClientReplica(checkpoints, start, cache, store.commit, isolation)

  holdLease(startSent, startAnswer)

  @volatile
  private var storeVersion: Long = startAnswer.storeVersion

  @volatile
  private var running = true

  // When the follower last looked for a newer checkpoint
  private var lastLook = System.currentTimeMillis()

  @volatile
  private var failure: Option[Throwable] = None

  private val follower = Thread(() => follow(), "oltp-replica-follower")
  follower.setDaemon(true)
  follower.start()

  // The replica stops reading a tenth of the lease before the store, which counts from later, drops it
  private def holdLease(sentNanos: Long, ans: TailBatch): Unit = replica.holdLease(
    sentNanos + java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(ans.leaseMillis * 9 / 10)
  )

  private def follow(): Unit =
    while running do
      try
        val c = replica.leasedCheckpoint
        // A pinned checkpoint below the current one always has runs
        val runs =
          if c < replica.checkpointVersion then
            1
          else
            replica.checkpointRuns
        val sent  = System.nanoTime()
        val batch = store.tail(replica.appliedVersion + 1, batchRecords, waitMillis, Some(id -> c))
        // Unexpired once the answer is back, the store got the request while the lease was live.
        // After a lapse the store may have collected the checkpoint: hold the lease only once it
        // is still there, else move to the latest one, which a later renewal leases.
        val lapsed = replica.leaseExpired
        if runs == 0 || batch.leased && (!lapsed || checkpoints.readOption(c).isDefined) then
          holdLease(sent, batch)
        else
          replica.holdLease(sent)
          lastLook = 0L
          moveToLatest()
        storeVersion = storeVersion.max(batch.storeVersion)
        batch.records match
          case Some(records) =>
            if !replica.offer(records) then
              catchUp()
            else if replica.tailBytes > maxTailBytes ||
              System.currentTimeMillis() - lastLook >= checkpointLookMillis
            then
              moveToLatest()
          case None =>
            catchUp()
        failure = None
      catch
        case e: Throwable =>
          if running then
            if failure.isEmpty then
              warn(s"Following the store's tail failed; retrying: ${e.getMessage}")
            failure = Some(e)
            Thread.sleep(waitMillis.min(1000))

  /** The store dropped the next version: only a newer checkpoint lets the replica continue */
  private def catchUp(): Unit =
    if !moveToLatest() then
      Thread.sleep(waitMillis.min(1000))

  /**
    * Moves to the latest checkpoint when newer; looks it up at most once a second. The lease names
    * the current checkpoint, which is older, so the store keeps the latest too.
    */
  private def moveToLatest(): Boolean =
    val now = System.currentTimeMillis()
    if now - lastLook < 1000 then
      false
    else
      lastLook = now
      checkpoints.latest.exists(c => c.version > replica.checkpointVersion && replica.switchTo(c))

  /** How many versions the replica is behind the newest store version it heard of */
  def lag: Long = (storeVersion - replica.appliedVersion).max(0L)

  /** The last error following the tail, while it keeps failing */
  def lastFailure: Option[Throwable] = failure

  /** A session that reads its own commits on this replica */
  def newSession(): ReplicaSession = ReplicaSession()

  override def close(): Unit =
    running = false
    // The follower stops after its current tail request
    follower.join()
    store.close()

end ReplicaClient

/**
  * A client's session token: the newest version it committed or read. A transaction begun through
  * the session, on any replica, waits until that replica applied the token, so the client sees its
  * own commits and never an older state than it saw before (`Replica.lean`, `read_your_writes`).
  */
class ReplicaSession:
  @volatile
  private var last: Long = 0L

  /** The session's token */
  def token: Long = last

  /** Starts a transaction on `replica` that sees everything the session committed or read */
  def begin(replica: ClientReplica, timeoutMillis: Long = 60000): Transaction =
    val t = replica.begin(last, timeoutMillis)
    observe(t.readVersion)
    t

  /** Commits `txn` and remembers its version */
  def commit(txn: Transaction): Long =
    val v = txn.commit()
    observe(v)
    v

  /** Raises the token to `v`, for a version learned elsewhere */
  def observe(v: Long): Unit = synchronized {
    last = last.max(v)
  }

end ReplicaSession
