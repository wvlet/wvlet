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
package wvlet.lang.lstore

import wvlet.lang.api.StatusCode
import wvlet.uni.util.ULID

import java.io.IOException
import scala.collection.mutable
import scala.util.control.NonFatal

/** The outcome of a submitted transaction */
enum CommitResult:
  /** In the log at `seq`, exactly once */
  case Committed(seq: Long)

  /** Rejected by the [[CommitRules]]; not in the log */
  case Conflict(reason: String)

  /**
    * The committer couldn't learn whether the batch landed, or died. The transaction is in the log
    * at most once; reading the log later tells which. `cause` is the error that stopped the
    * committer, if one did
    */
  case Unknown(txId: String, cause: Option[Throwable] = None)

/**
  * The wait of a contended committer: one that saw another committer's batch (a lost race, or a
  * catch-up that applied batches it didn't write) within the last `windowMillis` waits a uniformly
  * random time below `jitterMillis` before it catches up and puts. Winners wait too, so the one
  * that won last, already caught up, doesn't keep winning while the others starve; an uncontended
  * committer never waits
  */
case class CommitBackoff(jitterMillis: Long = 50, windowMillis: Long = 1000):
  def withJitterMillis(ms: Long): CommitBackoff = copy(jitterMillis = ms)
  def withWindowMillis(ms: Long): CommitBackoff = copy(windowMillis = ms)

object CommitBackoff:
  /** No wait: a loser catches up and tries the next seq at once */
  val none: CommitBackoff = CommitBackoff(0, 0)

/** The consumer's validation: the log store only knows that a transaction passes or fails */
trait CommitRules:
  /**
    * None when `tx` may commit on top of the state at `baseSeq` followed by `earlier`, the
    * transactions ahead of it in the same batch; otherwise the reason it can't
    */
  def validate(baseSeq: Long, earlier: Seq[LogTransaction], tx: LogTransaction): Option[String]

  /**
    * Whether `tx` must wait for the next batch, after `earlier`, the transactions ahead of it in
    * this one: it may commit, but not at the same seq as them
    */
  def defers(earlier: Seq[LogTransaction], tx: LogTransaction): Boolean = false

/**
  * Commits transactions to a log with group commit: transactions submitted while a batch is being
  * written wait and go out together in the next one. The caller that finds no batch in flight
  * writes batches until the queue is empty, so no thread of its own is needed and the same code
  * runs on JS.
  *
  * For each batch it catches up the follower, validates each transaction against the state at
  * `seq - 1` plus the transactions accepted before it, and puts `log/<seq>` if absent:
  *   - a lost race replays the winner through the follower, validates again, and tries the next
  *     seq; while other committers' batches keep showing up, each try first waits a jittered
  *     [[CommitBackoff]]
  *   - after an I/O error the same bytes are put again at the same seq. When the name is taken,
  *     `log/<seq>` is read: our batch id means committed, another means a lost race. After
  *     `maxTries` unresolved tries the batch's transactions are reported Unknown
  *   - a transaction whose check can't read the storage is checked again, up to `maxTries`
  *   - an interrupt of the thread that writes for all callers counts as an I/O error, and the
  *     thread is interrupted again when it is done
  *   - a process suspended for days between the catch-up and the put may have reused the name of a
  *     batch that a truncation deleted, which no reader would see: the marks tell, and the
  *     committer stops before it applies the batch
  *
  * Any other error (a crash) stops the committer: in-flight and queued transactions are reported
  * Unknown, and so are later submissions. A new committer may go on over the same follower.
  */
class Committer(
    storage: LogStorage,
    follower: Follower,
    rules: CommitRules,
    val committerId: String = ULID.newULIDString,
    maxBatch: Int = 256,
    maxTries: Int = 10,
    clock: () => Long = () => System.currentTimeMillis(),
    backoff: CommitBackoff = CommitBackoff(),
    sleep: Long => Unit = CommitterCompat.sleep
):
  private class Pending(val tx: LogTransaction):
    private val signal = CommitterCompat.newSignal()
    @volatile
    private var result: CommitResult = null

    def complete(r: CommitResult): Unit =
      val first = synchronized {
        val unset = result == null
        if unset then
          result = r
        unset
      }
      if first then
        signal.fire()

    def isDone: Boolean = result != null

    def await(): CommitResult =
      if result == null then
        signal.await()
      result

  private val queue    = mutable.Queue.empty[Pending]
  private var draining = false
  @volatile
  private var failure: Throwable = null

  @volatile
  private var races = 0L

  // The latest seq this committer knew of, and when it last saw another committer's batch; only
  // the draining caller reads and writes them
  private var known       = -1L
  private var contendedAt = System.nanoTime() - Long.MaxValue / 2
  // Whether the draining thread was interrupted
  private var interrupted = false

  /** The error that stopped this committer, if any */
  def stoppedBy: Option[Throwable] = Option(failure)

  /** How many times another committer took the seq this one tried */
  def lostRaces: Long = races

  /**
    * Blocks until the transaction is committed, rejected, or unknown. Must not be called from this
    * committer's rules, applier, or storage: the caller may be the one writing the batch it waits
    * for
    */
  def submit(tx: LogTransaction): CommitResult = submitAll(Seq(tx)).head

  /** Submits several transactions at once, so they can share a batch; results are in order */
  def submitAll(txs: Seq[LogTransaction]): Seq[CommitResult] =
    val pending = txs.map(Pending(_))
    // (stopped, lead): a stopped committer takes nothing; the first caller of an idle one drains
    val (stopped, lead) = synchronized {
      if failure != null then
        (true, false)
      else
        queue.enqueueAll(pending)
        val idle = !draining
        draining = true
        (false, idle)
    }
    if stopped then
      pending.foreach(p => p.complete(CommitResult.Unknown(p.tx.txId, stoppedBy)))
    if lead && drain() then
      CommitterCompat.interrupt()
    pending.map(_.await())

  // An interrupted thread can't write files, and the batch may hold what others submitted
  private def clearInterrupt(): Unit =
    if CommitterCompat.clearInterrupt() then
      interrupted = true

  // Returns whether the thread was interrupted meanwhile
  private def drain(): Boolean =
    var done           = false
    var wasInterrupted = false
    while !done do
      val group = synchronized {
        if queue.isEmpty then
          draining = false
          done = true
          wasInterrupted = interrupted
          interrupted = false
          Seq.empty
        else
          (0 until (maxBatch min queue.size)).map(_ => queue.dequeue())
      }
      if group.nonEmpty then
        try
          commitGroup(group)
        catch
          case e: Throwable =>
            val rest = synchronized {
              failure = e
              draining = false
              done = true
              wasInterrupted = interrupted
              queue.dequeueAll(_ => true)
            }
            (group ++ rest).foreach(p => p.complete(CommitResult.Unknown(p.tx.txId, Some(e))))
    wasInterrupted

  private enum PutOutcome:
    case Won,
      Lost,
      Unresolved

  private def commitGroup(group: Seq[Pending]): Unit =
    var live  = group
    var tries = 0
    while live.nonEmpty do
      if backoff.jitterMillis > 0 &&
        (System.nanoTime() - contendedAt) / 1000000 < backoff.windowMillis
      then
        try
          sleep((scala.util.Random.nextDouble() * backoff.jitterMillis).toLong)
        catch
          case _: InterruptedException =>
            interrupted = true
      clearInterrupt()
      val startedAt = clock()
      val base      =
        try
          follower.catchUp()
        catch
          case _: IOException =>
            -1L
          case _: InterruptedException =>
            interrupted = true
            -1L
      if base < 0 then
        tries += 1
        if tries >= maxTries then
          live.foreach(p => p.complete(CommitResult.Unknown(p.tx.txId)))
          live = Seq.empty
      else
        if base > known then
          // Batches this committer didn't write
          if known >= 0 then
            contendedAt = System.nanoTime()
          known = base
        var accepted = Vector.empty[Pending]
        var deferred = Vector.empty[Pending]
        var txs      = Vector.empty[LogTransaction]
        val waiting  = live.iterator
        var unread   = false
        while waiting.hasNext && !unread do
          val p = waiting.next()
          if rules.defers(txs, p.tx) then
            deferred :+= p
          else
            def unchecked(e: Throwable) = Some(s"its conditions can't be checked: ${e.getMessage}")
            val refused                 =
              try
                rules.validate(base, txs, p.tx)
              catch
                case e @ (_: IOException | _: InterruptedException) =>
                  interrupted ||= e.isInstanceOf[InterruptedException]
                  tries += 1
                  unread = tries < maxTries
                  unchecked(e)
                // The state at `base` can't be read, so nothing is written. After an accepted
                // transaction, an error may be of that one, which stops the committer
                case NonFatal(e) if txs.isEmpty =>
                  unchecked(e)
            refused match
              case None =>
                accepted :+= p
                txs :+= p.tx
              case Some(reason) =>
                if !unread then
                  p.complete(CommitResult.Conflict(reason))
        end while
        if unread then
          live = group.filterNot(_.isDone)
        else
          live = accepted
        if !unread && live.nonEmpty then
          val seq = base + 1
          // Strictly increasing per log, so a time resolves to one version
          val time  = clock() max (follower.state.appliedTimeMillis + 1)
          val batch = LogBatch(ULID.newULIDString, committerId, time, txs)
          put(seq, batch) match
            case PutOutcome.Won =>
              if clock() - startedAt >= Follower.DefaultGapCheckMillis then
                checkNotTruncated(seq)
              applyWon(batch, seq)
              known = seq
              live.foreach(_.complete(CommitResult.Committed(seq)))
              live = deferred
            case PutOutcome.Lost =>
              races += 1
              contendedAt = System.nanoTime()
              live = group.filter(p => live.contains(p) || deferred.contains(p))
            case PutOutcome.Unresolved =>
              live.foreach(p => p.complete(CommitResult.Unknown(p.tx.txId)))
              live = deferred
      end if
    end while

  end commitGroup

  // The batch is in the log whatever happens here. When what it needs can't be read, the next
  // catch-up applies it
  private def applyWon(batch: LogBatch, seq: Long): Unit =
    var tries = 0
    var done  = false
    while !done && tries < maxTries do
      tries += 1
      clearInterrupt()
      try
        follower.state.applyNext(batch, seq)
        done = true
      catch
        case _: IOException =>
          ()
        case _: InterruptedException =>
          interrupted = true

  private def checkNotTruncated(seq: Long): Unit =
    val marks = LogTruncationMarks.readAfter(storage, LogTruncationMarks.Empty)
    if marks.deleted(seq) then
      try
        storage.delete(LogStorage.logPath(seq))
      catch
        case _: IOException =>
          // Readers don't trust it, and the next truncation deletes it
          ()
      throw StatusCode
        .UNEXPECTED_STATE
        .newException(
          s"The log was truncated below ${marks.horizon} while a commit at ${seq} was suspended"
        )

  private def put(seq: Long, batch: LogBatch): PutOutcome =
    val path    = LogStorage.logPath(seq)
    val bytes   = LogBatchCodec.encode(batch)
    var tries   = 0
    var outcome = Option.empty[PutOutcome]
    while outcome.isEmpty && tries < maxTries do
      tries += 1
      clearInterrupt()
      try
        // Again also after an error of a put that landed: the store may not have made it durable
        if storage.putIfAbsent(path, bytes) then
          outcome = Some(PutOutcome.Won)
        else
          // Taken, by another committer or by an earlier put of these bytes that was delayed
          outcome = storage
            .read(path)
            .map { found =>
              if LogBatchCodec.decode(found).batchId == batch.batchId then
                PutOutcome.Won
              else
                PutOutcome.Lost
            }
      catch
        case _: IOException =>
          ()
        case _: InterruptedException =>
          interrupted = true
    outcome.getOrElse(PutOutcome.Unresolved)

end Committer
