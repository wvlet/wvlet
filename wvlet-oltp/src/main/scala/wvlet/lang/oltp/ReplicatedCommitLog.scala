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

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLongArray
import java.util.concurrent.locks.Condition
import java.util.concurrent.locks.ReentrantLock
import scala.util.control.NonFatal

/**
  * A [[CommitLog]] replicated on log nodes: an append returns once a majority of them synced it.
  * Opening takes the next epoch in the [[LogArchive]], seals a majority of the nodes, starts from
  * the most up to date log among them, and makes that log durable in the new epoch. A node that a
  * later writer sealed answers "fenced", and an append that can't reach a majority in time fails,
  * which stops the store.
  *
  * One thread per node sends it what it lacks, and tries again after a failure, so a node that was
  * away catches up by itself. A node that lost its disk gets the whole log, and then becomes a
  * member in place of the lost one with the writer's next claim.
  *
  * [[truncateBefore]] archives the acknowledged records below the cut and lets the nodes that took
  * this log through the cut drop them; [[readFrom]] reads the archive first.
  *
  * @param timeoutMillis
  *   how long an append or the open waits for a majority
  * @param checkMillis
  *   how often the writer asks the nodes for their disks, to find one that came back empty
  * @param leaseMillis
  *   how long a majority of the nodes must not have heard from a writer before the next one opens.
  *   A writer that answers reads only while it [[isHeld]] then never shows an old state
  *   (`ReadLease.lean`). Every writer of the log needs the same. 0 for none
  */
class ReplicatedCommitLog private (
    val writer: EpochWriter,
    val claims: OwnClaims,
    archive: LogArchive,
    timeoutMillis: Long,
    checkMillis: Long,
    leaseMillis: Long
) extends CommitLog
    with LogSupport:
  import ReplicatedCommitLog.*

  private val nodes = writer.nodes

  // Guards the fields below. The writer's own state has its own lock, taken after this one
  private val lock = ReentrantLock()
  // A node answered, for the thread that waits for a majority
  private val answered = lock.newCondition()
  // There is something to send, for the thread of each node
  private val toSend = nodes.map(_ => lock.newCondition())
  // The version up to which each node may drop its records once it took this log so far
  private var truncateTo = 0L
  private val truncated  = Array.fill(nodes.size)(0L)
  // The later epoch that each node promised, or 0
  private val fencedBy = Array.fill(nodes.size)(0L)
  // Until when each node's answer lets this writer answer reads, by `nanoTime`, or 0
  private val heldUntil = AtomicLongArray(nodes.size)
  // When each node that sealed won't have heard from the writer before for `leaseMillis`
  private val silentAt = Array.fill(nodes.size)(0L)
  // The last failure of each node since it answered
  private val failures = Array.fill(nodes.size)(Option.empty[Throwable])
  // Nodes that answered the seal with a disk that isn't a member's, so aren't asked again
  private val isNewDisk = Array.fill(nodes.size)(false)
  private var closing   = false
  // Makes new disks members, when there are any. It waits for the archive, which commits must not
  private var admitter: Option[Thread] = None

  private val senders = nodes
    .indices
    .map(i => daemon(s"oltp-log-node-${nodes(i).id}")(runSender(i)))

  private def daemon(name: String)(body: => Unit): Thread =
    val t = Thread(() => body, name)
    t.setDaemon(true)
    t

  private def locked[A](body: => A): A =
    lock.lock()
    try body
    finally lock.unlock()

  /** The epoch this log writes in */
  def epoch: Long = writer.epoch

  private def open(): Unit =
    senders.foreach(_.start())
    val deadline  = deadlineOf()
    var recovered = false
    var retry     = minPauseMillis
    while !recovered do
      waitFor("seal", deadline)(writer.isQuorum(writer.sealedNodes))
      writer
        .mostUpToDate(writer.sealedNodes)
        .foreach { r =>
          try
            writer.startFrom(r, writer.readLog(r))
            recovered = true
            debug(
              s"Epoch ${epoch} starts from node ${r.node}'s log of epoch ${r.epoch} (${r.length})"
            )
          catch
            case NonFatal(e) =>
              warn(s"Could not read the log of node ${nodes(r.node).id}: ${e.getMessage}")
              locked {
                failures(r.node) = Some(e)
                // Another majority will do, or this node once it answers again
                writer.forgetSeal(r.node)
                toSend(r.node).signalAll()
                if System.nanoTime() >= deadline then
                  throw e
                pause(answered, retry)
              }
              retry = (retry * 2).min(maxPauseMillis)
        }
    // Versions read from the new log must survive the next failover
    sync(writer.length, deadlineOf())
    awaitSilence()

  end open

  /** Waits until the writer before can't answer reads any more */
  private def awaitSilence(): Unit =
    // The time by which a majority of all nodes was silent for long enough
    val at   = locked(writer.sealedNodes.map(silentAt(_)).sorted.apply(nodes.size / 2))
    val left = TimeUnit.NANOSECONDS.toMillis(at - System.nanoTime()) + 1
    if leaseMillis > 0 && left > 0 then
      Thread.sleep(left)

  /** Whether no later writer can have opened yet, so that reads see the last state */
  def isHeld: Boolean =
    val now = System.nanoTime()
    writer.isQuorum(
      nodes
        .indices
        .filter { i =>
          val until = heldUntil.get(i)
          until != 0 && until - now > 0
        }
    )

  /** Whether so many nodes promised a later epoch that this writer can't commit any more */
  def isReplaced: Boolean = locked(isFenced)

  /** Whether a later writer reached some node, though maybe too few to go on */
  def isContested: Boolean = locked(fencedBy.exists(_ > 0))

  private def isFenced: Boolean = !writer.isQuorum(nodes.indices.filter(fencedBy(_) == 0))

  override def append(records: IndexedSeq[TxnRecord]): Unit =
    if records.nonEmpty then
      writer.append(records)
      sync(records.last.version, deadlineOf())

  // A node may have taken them, and the next writer recovers from it
  override def mayKeepFailedAppends: Boolean = true

  // The store uploads the files, so that the next writer finds them
  override def takesFiles: Boolean = true

  override def archives: Boolean = true

  // A node takes it in one request, and has to answer in time over a slow network, too
  override def maxTransactionBytes: Long = 256L << 20

  private def deadlineOf(): Long = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis)

  /** Waits until a majority took the first `n` versions */
  private def sync(n: Long, deadline: Long): Unit =
    locked(toSend.foreach(_.signalAll()))
    waitFor("append", deadline)(writer.ackIfHeld(n))

  /**
    * Waits until `isDone`, which a majority of the nodes brings about. Fails at the deadline, or
    * once a later epoch has too many of them
    */
  private def waitFor(what: String, deadline: Long)(isDone: => Boolean): Unit = locked {
    while !isDone do
      val left = deadline - System.nanoTime()
      if closing then
        throw StatusCode.UNEXPECTED_STATE.newException("The replicated log is closed")
      if isFenced || (left <= 0 && fencedBy.exists(_ > 0)) then
        throw StatusCode
          .LOG_FENCED
          .newException(
            s"Log nodes promised epoch ${fencedBy.max}, after this writer's epoch ${epoch}"
          )
      if left <= 0 then
        val failure = failures.flatten.headOption
        val newDisk =
          if isNewDisk.contains(true) then
            ". A node that lost its disk doesn't count until a writer gave it the log"
          else
            ""
        throw StatusCode
          .INTERNAL_ERROR
          .newException(
            s"No majority of the ${nodes.size} log nodes took the ${what} of epoch ${epoch}" +
              newDisk + failure.fold("")(e => s": ${e.getMessage}"),
            failure.orNull
          )
      answered.awaitNanos(left)
  }

  // ---------------------------------------------------------------- the thread of one node

  private def runSender(i: Int): Unit =
    var pauseMillis = 0L
    var lastCheck   = System.nanoTime()
    var running     = true
    while running do
      val work = locked {
        def left = checkMillis - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - lastCheck)
        var next = nextWork(i)
        while next == Work.Wait && left > 0 do
          toSend(i).await(left, TimeUnit.MILLISECONDS)
          next = nextWork(i)
        // Also of a busy node, since only these answers renew the lease
        if next != Work.Stop && next != Work.Seal && left <= 0 then
          Work.Check
        else
          next
      }
      if work == Work.Stop then
        running = false
      else
        val failure =
          try
            run(i, work)
            None
          catch
            case e: Throwable =>
              Some(e)
        if work == Work.Check then
          lastCheck = System.nanoTime()
        locked {
          failures(i) = failure
          failure match
            case None =>
              pauseMillis = 0
            case Some(e) =>
              debug(s"Log node ${nodes(i).id} failed: ${e.getMessage}")
              // A log that is closed sends what it still can, but doesn't wait for a node
              if closing then
                running = false
              else
                pauseMillis = (pauseMillis * 2).max(minPauseMillis).min(maxPauseMillis)
                pause(toSend(i), pauseMillis)
          answered.signalAll()
        }
    end while

  end runSender

  /** Waits for `millis`, whatever else happens, unless the log is closed */
  private def pause(c: Condition, millis: Long): Unit =
    var left = TimeUnit.MILLISECONDS.toNanos(millis)
    while left > 0 && !closing do
      left = c.awaitNanos(left)

  private def nextWork(i: Int): Work =
    if fencedBy(i) > 0 then
      Work.Stop
    else if !writer.hasLog then
      if closing then
        Work.Stop
      else if writer.sealedNodes.contains(i) || isNewDisk(i) then
        Work.Wait
      else
        Work.Seal
    else if truncated(i) < truncateTo && writer.tookBy(i) >= truncateTo then
      // Before the next delivery, since a slow node always lacks something
      Work.Truncate
    else if writer.tookBy(i) < 0 || writer.tookBy(i) < writer.length then
      Work.Deliver
    else if closing then
      Work.Stop
    else
      Work.Wait

  private def run(i: Int, work: Work): Unit =
    val node = nodes(i)
    val to   = LogEpoch(writer.group, epoch)
    work match
      case Work.Seal =>
        node.seal(to) match
          case Some(r) =>
            locked {
              silentAt(i) =
                System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(leaseMillis - r.silentMillis)
            }
            if !writer.recordSeal(r.copy(node = i)) && !writer.hasLog then
              warn(s"Log node ${node.id} has another disk than before, so it doesn't count yet")
              locked {
                isNewDisk(i) = true
              }
          case None =>
            // The node doesn't say which later epoch it promised
            fenced(i, epoch + 1)
      case Work.Deliver =>
        writer.deliverTo(i, writer.length) match
          case Some(Delivery.Fenced(p)) =>
            fenced(i, p)
          case _ =>
            startAdmitter()
      case Work.Truncate =>
        val v = locked(truncateTo)
        node.truncateBefore(to, v + 1)
        locked {
          truncated(i) = v
        }
      case Work.Check =>
        val sentAt = System.nanoTime()
        val answer = node.info(Some(to))
        writer.observe(i, answer.disk)
        if answer.promised > epoch then
          fenced(i, answer.promised)
        else if answer.promised == epoch && writer.members.contains(answer.disk) then
          // A tenth less, as the clocks may not run equally fast
          heldUntil.set(i, sentAt + TimeUnit.MILLISECONDS.toNanos(leaseMillis * 9 / 10))
        startAdmitter()
      case Work.Wait | Work.Stop =>
    end match

  end run

  private def fenced(i: Int, by: Long): Unit = locked {
    fencedBy(i) = by
  }

  // ---------------------------------------------------------------- members

  private def startAdmitter(): Unit =
    if writer.admission().nonEmpty then
      locked {
        if admitter.isEmpty && !claims.isReplaced && !closing then
          val t = daemon("oltp-log-members")(admit())
          admitter = Some(t)
          t.start()
      }

  /** Makes new disks members, each with the next claim, unless another writer took that */
  private def admit(): Unit =
    var next = nextAdmission()
    while next.nonEmpty do
      val members = next.get
      try
        claims.take(_.withMembers(members))
        // Not the answer of this call: another thread's may have found out that an earlier try,
        // whose answer was lost, made the claim
        val claimed = claims.last.members == members
        locked {
          writer.admitted(claimed)
          // The new members may already have what an append waits for
          answered.signalAll()
        }
        if claimed then
          info(s"The log ${writer.group} has the members ${members.mkString(", ")} from now on")
      catch
        case NonFatal(e) =>
          // The claim may have been made, so the next try makes the same one
          warn(s"Could not make a new log node a member: ${e.getMessage}")
          locked(pause(answered, maxPauseMillis))
      next = nextAdmission()

  /** The next members, or None when there is nothing to change, which ends the thread */
  private def nextAdmission(): Option[IndexedSeq[String]] = locked {
    val next =
      if closing || claims.isReplaced then
        None
      else
        writer.admission()
    if next.isEmpty then
      admitter = None
    next
  }

  override def readFrom(version: Long): Iterator[TxnRecord] = readFrom(version, Long.MaxValue)

  /**
    * Reads the archive's segments only as far as `until`, one at a time. Fails with
    * `VERSION_EXPIRED` when the archive no longer holds `version`, and with `CORRUPTED_LOG_RECORD`
    * at a hole in the archive or between the archive and the tail.
    */
  override def readFrom(version: Long, until: Long): Iterator[TxnRecord] =
    val from             = version.max(1L)
    val (archived, tail) = writer.archivedAndTail(from, until)
    archive.read(from, archived.min(until)) ++ tail.iterator

  override def lastVersion: Long = writer.length

  override def truncateBefore(version: Long): Unit =
    val cut  = (version - 1).min(writer.acknowledged)
    var done = false
    while !done && writer.archived < cut do
      val from    = writer.archived
      val records = writer.tailFrom(from + 1, cut)
      val end     = archive.write(from, records)
      if end <= writer.length then
        writer.archivedThrough(end)
      else
        // A later epoch archived past this log; this writer is fenced
        done = true
    // Each node drops them on its own thread, once it took this log so far. A node that holds an
    // older epoch's records there refuses, as they can differ from the archive's
    locked {
      truncateTo = truncateTo.max(writer.archived)
      toSend.foreach(_.signalAll())
    }

  /** Sends the nodes what they still lack, but waits for none that fails */
  override def close(): Unit =
    val running = locked {
      closing = true
      answered.signalAll()
      toSend.foreach(_.signalAll())
      senders ++ admitter
    }
    running.foreach(_.join(TimeUnit.MINUTES.toMillis(1)))

end ReplicatedCommitLog

object ReplicatedCommitLog:
  private val minPauseMillis = 20L
  private val maxPauseMillis = 1000L

  /** What the thread of a node does next */
  private enum Work:
    case Seal,
      Deliver,
      Truncate,
      Check,
      Wait,
      Stop

  /**
    * Takes the next epoch under `archive` as writer `writerId` and opens the log on `nodes`.
    * Returns once the recovered log is durable in the new epoch. The first open creates the log,
    * for which a majority of the nodes must answer, and none may be part of another log.
    *
    * @param after
    *   take only the claim after this one ([[LogArchive.claimNext]])
    */
  def open(
      nodes: IndexedSeq[LogNodeClient],
      archive: LogArchive,
      writerId: String,
      timeoutMillis: Long = 30000,
      checkMillis: Long = 5000,
      leaseMillis: Long = 0,
      after: Option[Long] = None
  ): ReplicatedCommitLog =
    val (e, claim) = archive.claimNext(writerId, after = after)(firstMembers(nodes))
    if claim.members.size != nodes.size then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"The log at ${archive.root} has ${claim.members.size} log nodes, not ${nodes.size}"
        )
    val log = ReplicatedCommitLog(
      EpochWriter(e, nodes, claim.group, claim.members),
      OwnClaims(archive, e, claim),
      archive,
      timeoutMillis,
      checkMillis,
      leaseMillis
    )
    try
      log.open()
      log
    catch
      case e: Throwable =>
        log.close()
        throw e

  end open

  /** The disks of the nodes of a new log. A node that doesn't answer becomes a member later */
  private def firstMembers(nodes: IndexedSeq[LogNodeClient]): IndexedSeq[String] =
    val infos = nodes.map(n => scala.util.Try(n.info()))
    infos
      .zip(nodes)
      .foreach { (info, n) =>
        info
          .toOption
          .flatMap(_.group)
          .foreach { g =>
            throw StatusCode
              .CORRUPTED_LOG_RECORD
              .newException(s"Log node ${n.id} is part of the log ${g}, which isn't in the archive")
          }
      }
    val disks = infos.flatMap(_.toOption).map(_.disk)
    if 2 * disks.size <= nodes.size then
      throw StatusCode
        .INTERNAL_ERROR
        .newException(
          s"Only ${disks.size} of ${nodes.size} log nodes answered, too few to create a log",
          infos.flatMap(_.failed.toOption).headOption.orNull
        )
    if disks.distinct.size < disks.size then
      throw StatusCode.INVALID_ARGUMENT.newException("Two of the log nodes are the same node")
    infos.map(_.toOption.fold(LogNode.randomId())(_.disk))

end ReplicatedCommitLog
