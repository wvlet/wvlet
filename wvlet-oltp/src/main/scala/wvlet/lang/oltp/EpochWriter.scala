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

import scala.collection.mutable

/**
  * The log writer of one epoch, with the steps of `Epoch.step`
  * (`formal/WvletFormal/Oltp/Epoch.lean`) as methods: [[seal]], [[recover]], [[append]],
  * [[deliver]], [[ack]], and [[admission]] with [[admitted]]. Taking the epoch
  * ([[LogArchive.claim]]) comes before.
  *
  * The writer's log is the archive up to [[archived]] and then its tail in memory. A delivery sends
  * the node a part of the tail after the version the node is known to hold in this epoch, or after
  * [[archived]] when it holds none: the archive holds only acknowledged prefixes, and those are in
  * every later epoch's log, so the node's log becomes this log's prefix.
  *
  * Each node is known by its disk, whatever its place in `nodes`. Every node gets deliveries, but
  * only the answers of the disks that the last claim names as members count for a majority. A node
  * that lost its disk answers with another one, and becomes a member with the writer's next claim.
  *
  * @param group
  *   the log's id
  * @param firstMembers
  *   the members that this writer's claim names, as many as there are nodes
  */
class EpochWriter(
    val epoch: Long,
    val nodes: IndexedSeq[LogNodeClient],
    val group: String,
    firstMembers: IndexedSeq[String]
):
  import EpochWriter.*

  require(firstMembers.size == nodes.size, s"${firstMembers.size} members in ${nodes.size} slots")

  private val target     = LogEpoch(group, epoch)
  private val replies    = mutable.ArrayBuffer.empty[SealReply]
  private var recovered  = false
  private var base       = 0L
  private var archivedTo = 0L
  private val tail       = mutable.ArrayBuffer.empty[TxnRecord]
  private var durable    = 0L
  private val slots      = Array.fill(nodes.size)(Slot(""))
  private var current    = firstMembers
  // The members of a claim that this writer may have made. Until it knows, both sets must agree
  private var proposed: Option[IndexedSeq[String]] = None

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

  /** The disks whose answers count */
  def members: IndexedSeq[String] = synchronized(current)

  /** Whether the nodes `m` are more than half of them */
  def isQuorum(m: Iterable[Int]): Boolean = 2 * m.toSet.count(nodes.indices.contains) > nodes.size

  /**
    * Seals node `i`: applies before the writer recovered, when the node promised no later epoch.
    * The reply of a node that isn't a member applies, too, but doesn't count
    */
  def seal(i: Int): Boolean =
    if hasLog || !nodes.indices.contains(i) then
      false
    else
      nodes(i)
        .seal(target)
        .exists { r =>
          recordSeal(r.copy(node = i))
          !hasLog
        }

  /**
    * Records node `r.node`'s reply to this epoch's seal, sent on its own (as over a network). False
    * when it doesn't count: the writer recovered, or the node isn't a member, as one that lost its
    * disk
    */
  def recordSeal(r: SealReply): Boolean = synchronized {
    if recovered || !nodes.indices.contains(r.node) then
      false
    else
      observe(r.node, r.disk)
      // A disk that two nodes answer with counts once
      val counts =
        current.contains(r.disk) && !replies.exists(o => o.disk == r.disk && o.node != r.node)
      if counts then
        replies += r
      counts
  }

  /** The members that replied to this epoch's seal */
  def sealedNodes: Seq[Int] = synchronized(replies.map(_.node).distinct.toSeq)

  /** Drops the seal replies of node `i`, whose log can't be read, until it replies again */
  def forgetSeal(i: Int): Unit = synchronized {
    replies.filterInPlace(_.node != i)
  }

  /**
    * The most up to date seal reply of the nodes `m`, which must be a quorum that all replied: the
    * highest epoch, then the longest log
    */
  def mostUpToDate(m: Seq[Int]): Option[SealReply] = synchronized {
    if recovered || !isQuorum(m) || !m.forall(i => replies.exists(_.node == i)) then
      None
    else
      EpochWriter.best(replies.filter(r => m.contains(r.node)).toSeq)
  }

  /** Reads the records that `r`'s node holds, `maxBytes` at a time */
  def readLog(r: SealReply, maxBytes: Long = partBytes): IndexedSeq[TxnRecord] =
    val records = IndexedSeq.newBuilder[TxnRecord]
    var last    = r.start
    while last < r.length do
      val part = nodes(r.node).read(target, last + 1, maxBytes)
      part.foreach { t =>
        last += 1
        if t.version != last then
          throw StatusCode
            .CORRUPTED_LOG_RECORD
            .newException(s"Log node ${r.node} gave version ${t.version} instead of ${last}")
      }
      if part.isEmpty then
        throw StatusCode
          .CORRUPTED_LOG_RECORD
          .newException(s"Log node ${r.node} gave no records after version ${last}")
      records ++= part
    records.result()

  /** Starts the log from the reply [[mostUpToDate]] gave, whose records are `records` */
  def startFrom(r: SealReply, records: IndexedSeq[TxnRecord]): Boolean = synchronized {
    require(records.size == r.length - r.start, s"${records.size} records for ${r}")
    if recovered then
      false
    else
      recovered = true
      archivedTo = r.start
      tail.clear()
      tail ++= records
      base = r.length
      true
  }

  /**
    * Starts the log from the most up to date seal reply of the nodes `m`, which must be a quorum
    * that all replied. Returns the reply
    */
  def recover(m: Seq[Int]): Option[SealReply] = mostUpToDate(m).filter(r =>
    startFrom(r, readLog(r))
  )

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
    * Sends node `i` the first `n` versions of the log, in as many parts as it takes; applies when n
    * lies between the base and the log's length, and the node takes it
    */
  def deliver(i: Int, n: Long): Boolean =
    // A node that lacks the start of a part gets the log again from the archive's end, once
    @annotation.tailrec
    def loop(again: Boolean): Boolean =
      deliverTo(i, n) match
        case Some(Delivery.Taken(len)) if len >= n =>
          true
        case Some(Delivery.Taken(_) | Delivery.Staged(_)) =>
          loop(again)
        case Some(Delivery.Missing) if again =>
          loop(again = false)
        case _ =>
          false
    loop(again = true)

  /** Sends node `i` the next part of the first `n` versions, or None when that can't be sent */
  def deliverTo(i: Int, n: Long): Option[Delivery] = deliveryFor(i, n).map(p =>
    recordDelivery(i, nodes(i).deliver(target, p))
  )

  /**
    * The part of the first `n` versions of the log to send node `i` next, as [[deliverTo]] sends
    * it, or None when the writer can't send the length. [[recordDelivery]] records the answer.
    */
  def deliveryFor(i: Int, n: Long, maxBytes: Long = partBytes): Option[LogPart] = synchronized {
    if !recovered || !nodes.indices.contains(i) || n < base || n > archivedTo + tail.size ||
      n < archivedTo
    then
      None
    else
      val held  = slots(i).position
      val start =
        if held >= archivedTo && held <= n then
          held
        else
          archivedTo
      val rest = tail.view.slice((start - archivedTo).toInt, (n - archivedTo).toInt)
      val part = rest.take(TxnRecordCodec.countWithin(rest.iterator, maxBytes)).toIndexedSeq
      Some(LogPart(start, start == archivedTo, base, part))
  }

  /** Records node `i`'s answer to a delivery of this epoch, and returns the outcome */
  def recordDelivery(i: Int, reply: DeliveryReply): Delivery = synchronized {
    if nodes.indices.contains(i) then
      observe(i, reply.disk)
      val s = slots(i)
      reply.delivery match
        case Delivery.Taken(len) =>
          s.took = s.took.max(len)
          s.position = s.took
        case Delivery.Stale(e, len) if e == epoch =>
          s.took = s.took.max(len)
          s.position = s.took
        case Delivery.Staged(len) =>
          s.position = len
        case Delivery.Missing =>
          s.position = -1
        case _ =>
    reply.delivery
  }

  /** Notes that the disk of the node in slot `i` is `disk`; nothing is known of a new one */
  def observe(i: Int, disk: String): Unit = synchronized {
    if slots(i).disk != disk then
      slots(i) = Slot(disk)
  }

  /** The longest log of this epoch that the disk in slot `i` took, or -1 when it took none */
  def tookBy(i: Int): Long = synchronized(slots(i).took)

  /** Whether the first `n` versions are on more than half of the disks `of`, by the nodes `in` */
  private def isHeldBy(of: IndexedSeq[String], n: Long, in: Seq[Int] = nodes.indices): Boolean =
    2 * of.count(d => in.exists(i => slots(i).disk == d && slots(i).took >= n)) > of.size

  /**
    * Acknowledges the first `n` versions once every node of `m` took them, and the members among
    * them are a quorum
    */
  def ack(n: Long, m: Seq[Int]): Boolean = synchronized {
    m.forall(i => nodes.indices.contains(i) && slots(i).took >= n) && ackIfHeldBy(m, n)
  }

  /** Acknowledges the first `n` versions once a quorum took them */
  def ackIfHeld(n: Long): Boolean = ackIfHeldBy(nodes.indices, n)

  private def ackIfHeldBy(m: Seq[Int], n: Long): Boolean = synchronized {
    if recovered && n <= archivedTo + tail.size &&
      (current +: proposed.toSeq).forall(isHeldBy(_, n, m))
    then
      durable = durable.max(n)
      true
    else
      false
  }

  /**
    * The members with a new disk in place of a lost one, for this writer's next claim, once the
    * disk holds the log this writer recovered, and a quorum of these members everything it
    * acknowledged. The disk itself may be behind that, or a slow one would never be a member. From
    * then on, a quorum of both the old and these members must take a version, until [[admitted]]
    * tells how the claim ended.
    */
  def admission(): Option[IndexedSeq[String]] = synchronized {
    // A claim whose outcome isn't known is made again before any other
    if recovered && proposed.isEmpty then
      val n = durable.max(base)
      proposed = nodes
        .indices
        .iterator
        .filter(i => slots(i).took >= base && !current.contains(slots(i).disk))
        .flatMap(i => lostMember(i).map(current.updated(_, slots(i).disk)))
        .find(isHeldBy(_, n))
    proposed
  }

  /** The place of a member that no node answers with: the one node `i` had, when it is one */
  private def lostMember(i: Int): Option[Int] = (i +: current.indices).find(j =>
    !slots.exists(_.disk == current(j))
  )

  /**
    * Ends an [[admission]]: the writer's claim with the new members was made, or can't be any more
    */
  def admitted(claimed: Boolean): Unit = synchronized {
    if claimed then
      proposed.foreach(current = _)
    proposed = None
  }

  /** Drops the tail through version `v`, which the archive now holds */
  def archivedThrough(v: Long): Unit = synchronized {
    if v > archivedTo then
      tail.remove(0, (v - archivedTo).min(tail.size.toLong).toInt)
      archivedTo = v
  }

end EpochWriter

object EpochWriter:
  /** The encoded size of the parts that a log is sent and read in */
  val partBytes: Long = 16L << 20

  /**
    * What the writer knows of the disk in a slot
    *
    * @param disk
    *   its id, or empty before the first answer
    */
  private class Slot(val disk: String):
    /** The longest log of this epoch it took, or -1 */
    var took: Long = -1L

    /** The version after which the next part starts, or -1 for the archive's end */
    var position: Long = -1L

  /** The writer of epoch 0, the first, which starts with the empty log without sealing */
  def first(
      nodes: IndexedSeq[LogNodeClient],
      group: String,
      members: IndexedSeq[String]
  ): EpochWriter =
    val w = EpochWriter(0, nodes, group, members)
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
