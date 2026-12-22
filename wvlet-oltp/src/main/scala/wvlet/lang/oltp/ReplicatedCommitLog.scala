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

import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import scala.util.Failure
import scala.util.Success
import scala.util.Try

/**
  * A [[CommitLog]] replicated on log nodes: an append returns once a majority of them synced it.
  * Opening takes the next epoch in the [[LogArchive]], seals a majority of the nodes, starts from
  * the most up to date log among them, and makes that log durable in the new epoch. A node that a
  * later writer sealed answers "fenced", and an append that can't reach a majority fails, which
  * stops the store.
  *
  * [[truncateBefore]] archives the acknowledged records below the cut as one segment and lets the
  * nodes that took this log through the cut drop them; [[readFrom]] reads the archive first.
  *
  * @param timeoutMillis
  *   how long an append or the open waits for a majority
  */
class ReplicatedCommitLog private (
    val writer: EpochWriter,
    archive: LogArchive,
    timeoutMillis: Long
) extends CommitLog
    with LogSupport:

  private val nodes = writer.nodes
  // One thread per node keeps the deliveries to a node in order
  private val senders: IndexedSeq[ExecutorService] = nodes.map { n =>
    Executors.newSingleThreadExecutor { r =>
      val t = Thread(r, s"oltp-log-node-${n.id}")
      t.setDaemon(true)
      t
    }
  }

  /** The epoch this log writes in */
  def epoch: Long = writer.epoch

  private def open(): Unit =
    val replied = onQuorum("seal")(i => writer.seal(i))
    writer.recover(replied) match
      case Some(r) =>
        debug(s"Epoch ${epoch} starts from node ${r.node}'s log of epoch ${r.epoch} (${r.length})")
      case None =>
        throw StatusCode.LOG_FENCED.newException(s"Epoch ${epoch} could not recover")
    // Versions read from the new log must survive the next failover
    sync(writer.length)

  override def append(records: IndexedSeq[TxnRecord]): Unit =
    if records.nonEmpty then
      writer.append(records)
      sync(records.last.version)

  /** Waits until a majority took the first `n` versions */
  private def sync(n: Long): Unit =
    val took =
      onQuorum("append") { i =>
        writer.deliverTo(i, n) match
          case Some(Delivery.Taken(_)) =>
            true
          case Some(Delivery.Stale(e, len)) =>
            e == epoch && len >= n
          case Some(Delivery.Fenced(p)) =>
            throw StatusCode
              .LOG_FENCED
              .newException(s"Node ${i} promised epoch ${p}, after this writer's ${epoch}")
          case None =>
            false
      }
    if !writer.ack(n, took) then
      throw StatusCode.INTERNAL_ERROR.newException(s"Versions up to ${n} were not acknowledged")

  /**
    * Runs `f` for every node on its sender and returns the nodes it succeeded on once they form a
    * majority; a fencing failure or too few successes fail the call
    */
  private def onQuorum(what: String)(f: Int => Boolean): Seq[Int] =
    val results = LinkedBlockingQueue[(Int, Try[Boolean])]()
    nodes
      .indices
      .foreach { i =>
        senders(i).execute(() => results.put(i -> Try(f(i))))
      }
    val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis)
    var ok       = Vector.empty[Int]
    var failed   = Vector.empty[Throwable]
    var answered = 0
    // Stop at a majority, or once the nodes yet to answer can't make one
    while !writer.isQuorum(ok) && 2 * (ok.size + nodes.size - answered) > nodes.size do
      val r = results.poll((deadline - System.nanoTime()).max(0L), TimeUnit.NANOSECONDS)
      if r == null then
        throw StatusCode
          .INTERNAL_ERROR
          .newException(s"No majority of log nodes answered the ${what} of epoch ${epoch}")
      answered += 1
      r match
        case (i, Success(true)) =>
          ok :+= i
        case (_, Success(false)) =>
          ()
        case (_, Failure(e)) =>
          failed :+= e
    if writer.isQuorum(ok) then
      ok
    else
      val fenced = failed.collectFirst {
        case e: wvlet.lang.api.WvletLangException if e.statusCode == StatusCode.LOG_FENCED =>
          e
      }
      throw fenced.getOrElse(
        StatusCode
          .INTERNAL_ERROR
          .newException(
            s"Only ${ok.size} of ${nodes.size} log nodes took the ${what} of epoch ${epoch}",
            failed.headOption.orNull
          )
      )

  end onQuorum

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
    val through = writer.archived
    // A node that holds no log of this epoch up to the cut may hold an older epoch's records there,
    // which can differ from the archive's. Checked on the sender, after the deliveries sent before:
    // a check here would skip a node that is still taking them
    nodes
      .indices
      .foreach { i =>
        senders(i).execute { () =>
          try
            if writer.tookBy(i) >= through then
              nodes(i).truncateBefore(through + 1)
          catch
            case e: Throwable =>
              warn(s"Node ${nodes(i).id} could not drop versions up to ${through}: ${e}")
        }
      }

  override def close(): Unit =
    senders.foreach(_.shutdown())
    senders.foreach(_.awaitTermination(1, TimeUnit.MINUTES))

end ReplicatedCommitLog

object ReplicatedCommitLog:
  /**
    * Takes the next epoch under `archive` as writer `writerId` and opens the log on `nodes`.
    * Returns once the recovered log is durable in the new epoch.
    */
  def open(
      nodes: IndexedSeq[LogNodeClient],
      archive: LogArchive,
      writerId: String,
      timeoutMillis: Long = 30000
  ): ReplicatedCommitLog =
    val e   = archive.claimNext(writerId)
    val log = ReplicatedCommitLog(EpochWriter(e, nodes), archive, timeoutMillis)
    try
      log.open()
      log
    catch
      case e: Throwable =>
        log.close()
        throw e

end ReplicatedCommitLog
