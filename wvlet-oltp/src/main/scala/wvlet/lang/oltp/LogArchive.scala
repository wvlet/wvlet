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
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.cloud.storage.StorageException

import java.nio.charset.StandardCharsets

/**
  * What a writer writes to take an epoch (`Epoch.lean`). The claims are in one order, so they also
  * order the changes of the members and of the checkpoints.
  *
  * @param group
  *   the log's own id, drawn with its first claim. A log node takes requests of one log only
  * @param writer
  *   the name of the writer, for people
  * @param token
  *   tells this writer's claims from any other's, also when the answer to a claim was lost
  * @param members
  *   the disks of the log nodes. Only these count for a majority
  * @param checkpoints
  *   the names of the checkpoints that are kept, oldest first. A store opens from the last one
  * @param pins
  *   the store's pins by name: the archive keeps the records after each of them
  * @param epoch
  *   the epoch that the writer writes in, which is the number of its first claim
  */
case class EpochClaim(
    group: String,
    writer: String,
    token: String,
    members: IndexedSeq[String],
    checkpoints: IndexedSeq[String] = IndexedSeq.empty,
    pins: Map[String, Long] = Map.empty,
    epoch: Long = 0
):
  def withMembers(m: IndexedSeq[String]): EpochClaim     = copy(members = m)
  def withCheckpoints(c: IndexedSeq[String]): EpochClaim = copy(checkpoints = c)
  def withPins(p: Map[String, Long]): EpochClaim         = copy(pins = p)
  def withEpoch(e: Long): EpochClaim                     = copy(epoch = e)

/**
  * The claims of one writer, which are the only way to change what a claim names. The first one,
  * `claim`, took the epoch `epoch`. The writer takes the next number for each change, until another
  * writer has it: from then on this writer changes nothing.
  *
  * Several threads change different parts of the claim, so each change starts from the last claim.
  */
class OwnClaims(archive: LogArchive, val epoch: Long, claim: EpochClaim, keptClaims: Int = 100):
  private var number                      = epoch
  private var made                        = claim
  private var pending: Option[EpochClaim] = None
  // Read without the lock, which `take` holds during its requests
  @volatile
  private var replaced = false

  /** The last claim that this writer knows it made */
  def last: EpochClaim = synchronized(made)

  /** Whether another writer took the claim after this writer's last one */
  def isReplaced: Boolean = replaced

  /**
    * Takes the next claim with `change` made to the last one. False when another writer has it. An
    * error leaves open whether the claim was made. The next change finds out first, so whoever saw
    * the error compares [[last]] with what it wanted.
    */
  def take(change: EpochClaim => EpochClaim): Boolean = synchronized {
    settle()
    if !replaced then
      val next = change(made)
      if next != made then
        pending = Some(next)
        settle()
    !replaced
  }

  /**
    * Deletes the archived records through `version` that no pin of the last claim keeps, and old
    * claims. The last claim must name no checkpoint below `version`, so that a writer that was
    * replaced deletes nothing that the new one needs (`SharedLog.lean`).
    */
  def deleteOld(version: Long): Unit =
    val (n, pins) = synchronized((number, made.pins))
    archive.deleteThrough(pins.values.foldLeft(version)(_ min _))
    archive.deleteClaimsBefore(n - keptClaims)

  private def settle(): Unit = pending.foreach { c =>
    if archive.claim(number + 1, c, Some(made)) then
      number += 1
      made = c
    else
      replaced = true
    pending = None
  }

end OwnClaims

/**
  * The object-store side of the replicated log under `root`: the epoch claims (`epochs/<e>`) and
  * the archived log segments (`segments/<first version>`). Every object is created once with
  * put-if-absent and never changed. The oldest ones are deleted, in order.
  *
  * Epoch 0 is the initial state and has no object; a writer takes epoch e by creating `epochs/<e>`
  * after `epochs/<e-1>` exists, so epochs are taken in order and each by one writer. The writer of
  * the last claim takes the next one, too, to change the members of the log.
  *
  * Only acknowledged prefixes are archived, so segments written by different epochs agree, and each
  * segment starts right after the previous one ends.
  *
  * @param segmentBytes
  *   the encoded size at which a segment takes no further record. One record may be larger
  */
class LogArchive(val store: ObjectStore, val root: ObjectUri, segmentBytes: Long = 64L << 20):
  import LogArchive.*

  private def epochUri(e: Long): ObjectUri   = root.resolve(f"epochs/${e}%020d")
  private def segmentUri(v: Long): ObjectUri = root.resolve(f"segments/${v}%020d")

  // The first and last version of a segment read or written here. Segments never change
  @volatile
  private var known: Option[(Long, Long)] = None

  /**
    * Takes epoch `e` when it is the next one; false when it is taken or an earlier one is not. True
    * also when an earlier try with the same claim took it and its answer was lost.
    *
    * A number is also free when its claim was deleted. The claim before it is deleted first, so
    * that one must still be there afterwards.
    *
    * @param before
    *   what claim `e - 1` says, when the caller knows it
    */
  def claim(e: Long, c: EpochClaim, before: Option[EpochClaim] = None): Boolean =
    def isNext = getClaim(e - 1).exists(b => before.forall(x => encodeClaim(x).sameElements(b)))
    e >= 1 &&
    (e == 1 || isNext) &&
    (store.putIfAbsent(epochUri(e), encodeClaim(c)).isDefined || isMine(e, c)) && (
      if e == 1 then
        latestEpoch == 1
      else
        isNext
    )

  private def getClaim(e: Long): Option[Array[Byte]] = getIfPresent(epochUri(e))

  private def getIfPresent(uri: ObjectUri): Option[Array[Byte]] =
    try
      Some(store.get(uri))
    catch
      case e: StorageException if e.isNotFound =>
        None

  /** Deletes the claims before `e`, oldest first. The caller made a later claim than `e` */
  private[oltp] def deleteClaimsBefore(e: Long): Unit =
    if e > 1 then
      store
        .list(root.resolve("epochs/"))
        .flatMap(i => numberOf(i.uri))
        .filter(_ < e)
        .sorted
        .foreach(n => store.delete(epochUri(n)))

  /**
    * Deletes the segments whose records are all at or below `version`, oldest first, but keeps the
    * last segment, which says where the archive ends
    */
  private[oltp] def deleteThrough(version: Long): Unit =
    val firsts = segmentFirsts
    firsts
      .zip(firsts.drop(1))
      .takeWhile((_, next) => next <= version + 1)
      .foreach((first, _) => store.delete(segmentUri(first)))

  // Compares what is stored, since the encoding changes some names
  private def isMine(e: Long, c: EpochClaim): Boolean = getClaim(e).exists(
    _.sameElements(encodeClaim(c))
  )

  /** What the writer of epoch `e`, which is taken, wrote */
  def claimOf(e: Long): EpochClaim = decodeClaim(store.get(epochUri(e)), epochUri(e))

  /** The latest epoch taken, or 0 when none is */
  def latestEpoch: Long = store
    .list(root.resolve("epochs/"))
    .flatMap(i => numberOf(i.uri))
    .maxOption
    .getOrElse(0L)

  /**
    * Takes the next epoch for `writer`, with the group and the members of the claim before it, and
    * returns it with its claim; tries again when another writer takes it first
    *
    * @param firstMembers
    *   the members of a log that has no claim yet
    * @param after
    *   take only the number after this one, and fail with `LOG_FENCED` when another claim has it
    */
  def claimNext(writer: String, maxTries: Int = 100, after: Option[Long] = None)(
      firstMembers: => IndexedSeq[String]
  ): (Long, EpochClaim) =
    val token = LogNode.randomId()
    Iterator
      .continually {
        val latest = latestEpoch
        val before = Option.when(latest > 0)(claimOf(latest))
        val c      = before
          .fold(EpochClaim(LogNode.randomId(), writer, token, firstMembers))(
            _.copy(writer = writer, token = token)
          )
          .withEpoch(latest + 1)
        Option.when(after.forall(_ == latest) && claim(latest + 1, c, before))((latest + 1, c))
      }
      .take(
        if after.isDefined then
          1
        else
          maxTries
      )
      .collectFirst { case Some(taken) =>
        taken
      }
      .getOrElse {
        throw StatusCode
          .LOG_FENCED
          .newException(
            after match
              case Some(e) =>
                s"Another claim followed number ${e}"
              case None =>
                s"Could not take an epoch at ${root} after ${maxTries} tries"
          )
      }

  end claimNext

  /**
    * Archives the first of `records`, which follow version `after`, as one segment of up to
    * `segmentBytes`. Returns the last version the archive holds from `after + 1` on: that of the
    * segment, the end of a segment another writer archived there first, which may be shorter or
    * longer, or the archive's end when it already holds versions past `after`. The caller goes on
    * from there.
    */
  def write(after: Long, records: IndexedSeq[TxnRecord]): Long =
    require(records.nonEmpty && records.head.version == after + 1)
    // A writer that recovered from a node that missed a truncate starts behind the archive; a
    // segment from there would overlap the archived ones
    val end = lastVersion
    if end > after then
      end
    else
      val part = records.take(TxnRecordCodec.countWithin(records.iterator, segmentBytes))
      if store.putIfAbsent(segmentUri(after + 1), TxnRecordCodec.encode(part)).isDefined then
        known = Some((after + 1, part.last.version))
        part.last.version
      else
        lastOf(after + 1)

  /** The last archived version, or 0 when the archive is empty */
  def lastVersion: Long = segmentFirsts.lastOption.fold(0L)(lastOf)

  /** The last version of the segment that starts at `first`, which is read only once */
  private def lastOf(first: Long): Long = known
    .filter(_._1 == first)
    .map(_._2)
    .getOrElse(readSegment(first).last.version)

  private def readSegment(first: Long): IndexedSeq[TxnRecord] =
    val uri = segmentUri(first)
    val rs  = decodeAll(store.get(uri), uri)
    known = Some((first, rs.last.version))
    rs

  private def segmentFirsts: Seq[Long] =
    store.list(root.resolve("segments/")).flatMap(i => numberOf(i.uri)).sorted

  /**
    * The archived records from `from` through `until`, in order, decoding one segment at a time as
    * the iterator advances. Fails with `VERSION_EXPIRED` when the archive is empty or starts after
    * `from`, and the iterator fails with `CORRUPTED_LOG_RECORD` at a missing segment or when the
    * archive ends before `until`.
    */
  def read(from: Long, until: Long): Iterator[TxnRecord] =
    if from > until then
      Iterator.empty
    else
      val firsts = segmentFirsts.toIndexedSeq
      if firsts.headOption.forall(_ > from) then
        throw StatusCode
          .VERSION_EXPIRED
          .newException(s"The archive at ${root} no longer holds version ${from}")
      // The segment holding `from` starts at or before it
      val start = firsts.lastIndexWhere(_ <= from)
      var next  = firsts(start)
      Iterator
        .from(start)
        .takeWhile(i => i < firsts.size && firsts(i) <= until)
        .flatMap { i =>
          if firsts(i) != next then
            throw StatusCode
              .CORRUPTED_LOG_RECORD
              .newException(s"The archive at ${root} has no segment at version ${next}")
          // Deleted since it was listed, once no pin kept it
          val rs =
            try
              readSegment(firsts(i))
            catch
              case e: StorageException if e.isNotFound =>
                throw StatusCode
                  .VERSION_EXPIRED
                  .newException(s"The archive at ${root} no longer holds version ${next}", e)
          next = rs.last.version + 1
          rs.iterator.filter(r => r.version >= from && r.version <= until)
        }
        .++ {
          // Evaluated once the segments are read
          if next <= until then
            throw StatusCode
              .CORRUPTED_LOG_RECORD
              .newException(s"The archive at ${root} ends at version ${next - 1}, before ${until}")
          Iterator.empty
        }

end LogArchive

object LogArchive:
  private val claimHeader = "wvlet-oltp-epoch 1"

  private def encodeClaim(c: EpochClaim): Array[Byte] =
    val fields =
      Seq(
        "group"  -> c.group,
        "writer" -> c.writer.replaceAll("\\s", " "),
        "token"  -> c.token,
        "epoch"  -> c.epoch.toString
      ) ++ c.members.map("member" -> _) ++ c.checkpoints.map("checkpoint" -> _) ++
        c.pins.toSeq.sorted.map((n, v) => "pin" -> s"${n} ${v}")
    (claimHeader +: fields.map((k, v) => s"${k} ${v}"))
      .mkString("", "\n", "\n")
      .getBytes(StandardCharsets.UTF_8)

  private def decodeClaim(bytes: Array[Byte], uri: ObjectUri): EpochClaim =
    val lines = String(bytes, StandardCharsets.UTF_8).linesIterator.toIndexedSeq
    def of(name: String): Seq[String] = lines
      .drop(1)
      .collect {
        case l if l.startsWith(s"${name} ") =>
          l.drop(name.length + 1)
      }
    def damaged = StatusCode
      .CORRUPTED_LOG_RECORD
      .newException(s"${uri} is damaged, or a later version of Wvlet wrote it")
    def pins  = of("pin").map(p => LogPins.parse(p).getOrElse(throw damaged)).toMap
    val epoch = of("epoch").flatMap(_.toLongOption)
    (lines.headOption, of("group"), of("writer"), of("token"), epoch, of("member")) match
      case (Some(`claimHeader`), Seq(group), Seq(writer), Seq(token), Seq(e), members)
          if members.nonEmpty =>
        EpochClaim(
          group,
          writer,
          token,
          members.toIndexedSeq,
          of("checkpoint").toIndexedSeq,
          pins,
          e
        )
      case _ =>
        throw damaged

  private def numberOf(uri: ObjectUri): Option[Long] = uri.key.split('/').last.toLongOption

  private def decodeAll(bytes: Array[Byte], uri: ObjectUri): IndexedSeq[TxnRecord] =
    val rs = TxnRecordCodec.decodeAll(bytes)
    if rs.isEmpty then
      throw StatusCode.CORRUPTED_LOG_RECORD.newException(s"${uri} is empty")
    rs

end LogArchive
