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
package wvlet.lang.runner.activity

import wvlet.uni.weaver.Weaver

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

/** Keeps the rows of a [[JournaledItemStore]] by key. One process at a time owns it */
trait ItemJournal:
  /** All rows, in any order */
  def load(): Seq[(String, String)]

  /** Sets each key to its value, or deletes it, all or nothing. It is durable on return */
  def write(entries: Seq[(String, Option[String])]): Unit

/** An item as the journal holds it. `seq` keeps the order in which items were added */
case class JournaledItem(seq: Long, item: ItemRecord)

/**
  * An item store in memory that writes each change to a journal before it counts. For journals
  * whose writes take long, such as on an object store: changes of different items don't wait for
  * each other.
  *
  * Renewed leases aren't written, since they come with every heartbeat. An attempt that runs when
  * the store opens gets a new lease instead, so a worker that lives on has time to report.
  *
  * @param retentionMillis
  *   when opening, runs are deleted whose last item ended before that
  */
class JournaledItemStore(
    journal: ItemJournal,
    retentionMillis: Long = TimeUnit.DAYS.toMillis(90),
    clock: () => Long = () => System.currentTimeMillis()
) extends ItemStore:
  import JournaledItemStore.*

  private val memory  = InMemoryItemStore()
  private val lastSeq = AtomicLong(0L)
  private val seqs    = java.util.concurrent.ConcurrentHashMap[String, Long]()
  private val stripes = Array.fill(64)(Object())

  open()

  private def open(): Unit =
    val now             = clock()
    val (expired, kept) = journal
      .load()
      .map((key, json) => key -> weaver.fromJson(json))
      .groupBy(_._2.item.runId)
      .values
      .partition(
        _.forall((_, r) =>
          r.item.isTerminal && r.item.finishedAtMillis.exists(_ < now - retentionMillis)
        )
      )
    kept
      .flatten
      .map(_._2)
      .toSeq
      .sortBy(_.seq)
      .foreach { r =>
        seqs.put(r.item.itemId, r.seq)
        lastSeq.set(r.seq)
        val i = r.item
        memory.saveItem(
          i.copy(leaseExpiresAtMillis =
            i.leaseExpiresAtMillis
              .map(_.max(now + TaskQueue.leaseMillisOf(ActivityConfig(None, i.heartbeatMillis))))
          )
        )
      }
    val gone = expired.flatten.map(_._1 -> None).toSeq
    if gone.nonEmpty then
      journal.write(gone)

  end open

  private def stripeOf(itemId: String): Int = Math.floorMod(itemId.hashCode, stripes.length)

  private def entryOf(r: ItemRecord): (String, Option[String]) =
    val seq = seqs.computeIfAbsent(r.itemId, _ => lastSeq.incrementAndGet())
    keyOf(r) -> Some(weaver.toJson(JournaledItem(seq, r)))

  /** Applies `op` to a copy of the item, and to the store once its result is written */
  private def change[A](itemId: String)(op: ItemStore => A): A = stripes(stripeOf(itemId))
    .synchronized {
      val copy   = InMemoryItemStore()
      val before = memory.getItem(itemId)
      before.foreach(copy.saveItem)
      val result = op(copy)
      copy
        .getItem(itemId)
        .filterNot(before.contains)
        .foreach { r =>
          journal.write(Seq(entryOf(r)))
          memory.saveItem(r)
        }
      result
    }

  override def saveItem(record: ItemRecord): Unit = change(record.itemId)(_.saveItem(record))

  override def saveItems(records: Seq[ItemRecord]): Unit = records
    .grouped(MaxItemsPerWrite)
    .foreach { rs =>
      // In one order, so that two calls never wait for each other
      val locks = rs.map(r => stripeOf(r.itemId)).distinct.sorted
      val save  =
        () =>
          journal.write(rs.map(entryOf))
          rs.foreach(memory.saveItem)
      locks.foldRight(save)((i, next) => () => stripes(i).synchronized(next()))()
    }

  override def reportResult(
      itemId: String,
      attemptId: String,
      state: String,
      output: Option[String],
      error: Option[String],
      finishedAtMillis: Long
  ): Boolean =
    change(itemId)(_.reportResult(itemId, attemptId, state, output, error, finishedAtMillis))

  override def claimItem(
      itemId: String,
      attemptId: String,
      workerId: String,
      startedAtMillis: Long,
      leaseExpiresAtMillis: Long
  ): Boolean =
    change(itemId)(_.claimItem(itemId, attemptId, workerId, startedAtMillis, leaseExpiresAtMillis))

  override def markCancelling(itemId: String, attemptId: String): Boolean =
    change(itemId)(_.markCancelling(itemId, attemptId))

  override def refreshItemLease(
      itemId: String,
      attemptId: String,
      leaseExpiresAtMillis: Long
  ): Unit = stripes(stripeOf(itemId)).synchronized {
    memory.refreshItemLease(itemId, attemptId, leaseExpiresAtMillis)
  }

  override def deleteItems(runId: String): Unit =
    val items = memory.listItemsOf(runId)
    if items.nonEmpty then
      journal.write(items.map(keyOf(_) -> None))
      memory.deleteItems(runId)
      items.foreach(i => seqs.remove(i.itemId))

  override def getItem(itemId: String): Option[ItemRecord] = memory.getItem(itemId)

  override def listItems(runId: String, stageName: String): List[ItemRecord] = memory.listItems(
    runId,
    stageName
  )

  override def listActiveItems(): List[ItemRecord] = memory.listActiveItems()

  override def listItemsPage(
      runId: String,
      stageName: String,
      state: Option[String],
      offset: Int,
      limit: Int
  ): List[ItemRecord] = memory.listItemsPage(runId, stageName, state, offset, limit)

  override def countItemsByState(runId: String, stageName: String): Map[String, Int] = memory
    .countItemsByState(runId, stageName)

end JournaledItemStore

object JournaledItemStore:
  private val MaxItemsPerWrite = 1000

  private val weaver = Weaver.of[JournaledItem]

  private def keyOf(r: ItemRecord): String = s"${r.runId}/${r.itemId}"
