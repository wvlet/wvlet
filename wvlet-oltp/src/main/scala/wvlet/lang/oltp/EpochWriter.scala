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

import scala.collection.mutable

/**
  * The log writer of one epoch, with the steps of `Epoch.step`
  * (`formal/WvletFormal/Oltp/Epoch.lean`) as methods: [[seal]], [[recover]], [[append]],
  * [[deliver]], and [[ack]]. Each returns whether the step applied. Taking the epoch
  * ([[LogArchive.claim]]) comes before.
  *
  * The writer's log is the archive up to [[archived]] and then its tail in memory. A delivery sends
  * the node the tail after the version the node is known to hold in this epoch, or after
  * [[archived]] when it holds none: the archive holds only acknowledged prefixes, and those are in
  * every later epoch's log, so the node's log becomes this log's prefix of the delivered length.
  */
class EpochWriter(val epoch: Long, val nodes: IndexedSeq[LogNodeClient]):
  private val replies           = mutable.ArrayBuffer.empty[SealReply]
  private var recovered         = false
  private var base              = 0L
  private var archivedTo        = 0L
  private val tail              = mutable.ArrayBuffer.empty[TxnRecord]
  private val took: Array[Long] = Array.fill(nodes.size)(-1L)
  private var durable           = 0L

  /** Whether the writer has a log: it recovered, or it is epoch 0's, which starts empty */
  def hasLog: Boolean = synchronized(recovered)

  /** The writer's log length, its last version */
  def length: Long = synchronized(archivedTo + tail.size)

  /** The length of the log this epoch recovered with */
  def baseLength: Long = synchronized(base)

  /** The last version the archive holds for this writer */
  def archived: Long = synchronized(archivedTo)

  /** The longest prefix acknowledged by a quorum */
  def acknowledged: Long = synchronized(durable)

  /** Whether `m` is a quorum: more than half of the nodes */
  def isQuorum(m: Iterable[Int]): Boolean =
    val s = m.iterator.filter(i => i >= 0 && i < nodes.size).toSet
    2 * s.size > nodes.size

  /** Seals node `i`: applies before the writer recovered, when the node promised no later epoch */
  def seal(i: Int): Boolean =
    if hasLog || !nodes.indices.contains(i) then
      false
    else
      nodes(i).seal(epoch).exists(recordSeal)

  /**
    * Records node `r.node`'s reply to this epoch's seal, sent on its own (as over a network); false
    * once the writer recovered
    */
  def recordSeal(r: SealReply): Boolean = synchronized {
    if recovered || !nodes.indices.contains(r.node) then
      false
    else
      replies += r
      true
  }

  /** The nodes that replied to this epoch's seal */
  def sealedNodes: Seq[Int] = synchronized(replies.map(_.node).distinct.toSeq)

  /**
    * Starts the log from the most up to date seal reply of the nodes `m`, which must be a quorum
    * that all replied: the highest epoch, then the longest log. Returns the log it starts from.
    */
  def recover(m: Seq[Int]): Option[SealReply] = synchronized {
    if recovered || !isQuorum(m) || !m.forall(i => replies.exists(_.node == i)) then
      None
    else
      val best = EpochWriter.best(replies.filter(r => m.contains(r.node)).toSeq)
      best.foreach { r =>
        recovered = true
        archivedTo = r.start
        tail.clear()
        tail ++= r.records
        base = r.length
      }
      best
  }

  /** The writer's records from `version` through `until`, after [[archived]] */
  def tailFrom(version: Long, until: Long = Long.MaxValue): IndexedSeq[TxnRecord] = synchronized {
    val start = (version - archivedTo - 1).max(0L)
    val end   = (until - archivedTo).min(tail.size.toLong)
    if start >= end then
      IndexedSeq.empty
    else
      tail.slice(start.toInt, end.toInt).toIndexedSeq
  }

  /** [[archived]] and the records [[tailFrom]] gives, read together */
  def archivedAndTail(version: Long, until: Long): (Long, IndexedSeq[TxnRecord]) = synchronized {
    (archivedTo, tailFrom(version, until))
  }

  /** Appends records whose versions continue the log */
  def append(records: IndexedSeq[TxnRecord]): Boolean = synchronized {
    if !recovered then
      false
    else
      var v = archivedTo + tail.size
      records.foreach { r =>
        v += 1
        require(r.version == v, s"version ${r.version} does not follow the log at ${v - 1}")
      }
      tail ++= records
      true
  }

  /**
    * Sends node `i` the first `n` versions of the log; applies when n lies between the base and the
    * log's length, and the node takes it
    */
  def deliver(i: Int, n: Long): Boolean =
    deliverTo(i, n) match
      case Some(Delivery.Taken(_)) =>
        true
      case _ =>
        false

  /** [[deliver]] with the node's answer, or None when the writer can't send the length */
  def deliverTo(i: Int, n: Long): Option[Delivery] = deliveryFor(i, n).map {
    case (start, records) =>
      recordDelivery(i, nodes(i).deliver(epoch, start, records))
  }

  /**
    * The `start` and records to send node `i` for the first `n` versions of the log, as
    * [[deliverTo]] sends them, or None when the writer can't send the length. [[recordDelivery]]
    * records the answer.
    */
  def deliveryFor(i: Int, n: Long): Option[(Long, IndexedSeq[TxnRecord])] = synchronized {
    if !recovered || !nodes.indices.contains(i) || n < base || n > archivedTo + tail.size ||
      n < archivedTo
    then
      None
    else
      val known = took(i)
      val start =
        if known >= archivedTo && known <= n then
          known
        else
          archivedTo
      Some((start, tail.slice((start - archivedTo).toInt, (n - archivedTo).toInt).toIndexedSeq))
  }

  /** Records node `i`'s answer `d` to a delivery of this epoch, and returns it */
  def recordDelivery(i: Int, d: Delivery): Delivery =
    d match
      case _ if !nodes.indices.contains(i) =>
      case Delivery.Taken(len)             =>
        synchronized {
          took(i) = took(i).max(len)
        }
      case Delivery.Stale(e, len) if e == epoch =>
        synchronized {
          took(i) = took(i).max(len)
        }
      case _ =>
    d

  /** The longest log of this epoch node `i` took, or -1 when it took none */
  def tookBy(i: Int): Long = synchronized(took(i))

  /** Acknowledges the first `n` versions once every node of the quorum `m` took them */
  def ack(n: Long, m: Seq[Int]): Boolean = synchronized {
    if recovered && n <= archivedTo + tail.size && isQuorum(m) &&
      m.forall(i => nodes.indices.contains(i) && took(i) >= n)
    then
      durable = durable.max(n)
      true
    else
      false
  }

  /** Drops the tail through version `v`, which the archive now holds */
  def archivedThrough(v: Long): Unit = synchronized {
    if v > archivedTo then
      tail.remove(0, (v - archivedTo).min(tail.size.toLong).toInt)
      archivedTo = v
  }

end EpochWriter

object EpochWriter:
  /** The writer of epoch 0, the first, which starts with the empty log without sealing */
  def first(nodes: IndexedSeq[LogNodeClient]): EpochWriter =
    val w = EpochWriter(0, nodes)
    w.synchronized {
      w.recovered = true
    }
    w

  /** `Epoch.best`: the most up to date reply, the first of equally up to date ones */
  def best(rs: Seq[SealReply]): Option[SealReply] =
    rs.foldRight(Option.empty[SealReply]) {
      case (r, None) =>
        Some(r)
      case (r, Some(b)) =>
        if b.epoch < r.epoch || (b.epoch == r.epoch && b.length <= r.length) then
          Some(r)
        else
          Some(b)
    }

end EpochWriter
