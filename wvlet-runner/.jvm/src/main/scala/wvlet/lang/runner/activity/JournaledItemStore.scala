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
  * When opening, runs are deleted whose last item ended more than [[ItemStore.RetentionMillis]] ago
  */
class JournaledItemStore(journal: ItemJournal, clock: () => Long = () => System.currentTimeMillis())
    extends ItemStore:
  import JournaledItemStore.*

  private val memory  = InMemoryItemStore()
  private val lastSeq = AtomicLong(0L)
  private val seqs    = java.util.concurrent.ConcurrentHashMap[String, Long]()
  private val stripes = Array.fill(64)(Object())

  open()

  private def open(): Unit =
    val now = clock()
    journal
      .load()
      .map((_, json) => weaver.fromJson(json))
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
    deleteEndedRuns(now - ItemStore.RetentionMillis)

  end open

  private def stripeOf(itemId: String): Int = Math.floorMod(itemId.hashCode, stripes.length)

  /** Hold the stripes, given in ascending order so that two calls never wait for each other */
  private def withStripes(sorted: Seq[Int])(body: => Unit): Unit =
    sorted.headOption match
      case Some(i) =>
        stripes(i).synchronized(withStripes(sorted.tail)(body))
      case None =>
        body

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
      withStripes(rs.map(r => stripeOf(r.itemId)).distinct.sorted) {
        journal.write(rs.map(entryOf))
        rs.foreach(memory.saveItem)
      }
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

  override def deleteItems(runId: String): Unit = delete(memory.listItemsOf(runId))

  override def deleteEndedRuns(endedBeforeMillis: Long): Unit =
    if memory.itemsOfEndedRuns(endedBeforeMillis).nonEmpty then
      // A resume may queue the items of an old run again meanwhile
      withStripes(stripes.indices) {
        delete(memory.itemsOfEndedRuns(endedBeforeMillis))
      }

  private def delete(items: List[ItemRecord]): Unit =
    if items.nonEmpty then
      journal.write(items.map(keyOf(_) -> None))
      items.foreach { i =>
        memory.deleteItem(i.itemId)
        seqs.remove(i.itemId)
      }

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
