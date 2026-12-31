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
import wvlet.uni.io.CRC32
import wvlet.uni.io.FileSystem
import wvlet.uni.io.FileSystemBase
import wvlet.uni.io.IOPath
import wvlet.uni.io.NoSuchFileException
import wvlet.uni.io.WriteMode
import wvlet.uni.io.WriteOptions
import wvlet.uni.log.LogSupport
import wvlet.uni.util.SecureRandom

import java.nio.charset.StandardCharsets
import scala.util.control.NonFatal

/** The log that a request is for, and the epoch of the writer that sends it */
case class LogEpoch(group: String, epoch: Long)

/**
  * The disk of a log node, and the log it is part of, or None for one that never took a request
  *
  * @param silentMillis
  *   how long the node hasn't heard from the writer it promised its log to, or since it started
  * @param promised
  *   the epoch of that writer
  */
case class LogNodeInfo(
    disk: String,
    group: Option[String],
    silentMillis: Long = 0,
    promised: Long = 0
)

/**
  * A node's answer to a seal: its disk, the epoch of the log it holds, the version before its first
  * local record (the archive holds the versions up to it), and the log's length, which is its last
  * version since versions are dense
  *
  * @param silentMillis
  *   how long the node hadn't heard from the writer before (`ReadLease.lean`)
  */
case class SealReply(
    node: Int,
    disk: String,
    epoch: Long,
    start: Long,
    length: Long,
    silentMillis: Long = 0
)

/**
  * A part of a writer's log: the versions after `start`.
  *
  * @param fromArchive
  *   whether the archive holds the versions up to `start`. A node that lacks them takes the part
  *   only then
  * @param base
  *   the length that a log of the epoch has at least. A node keeps its older log until it has that
  *   much of the new one
  */
case class LogPart(start: Long, fromArchive: Boolean, base: Long, records: IndexedSeq[TxnRecord]):
  /** The last version of the part */
  def end: Long = start + records.size

/** The outcome of a delivery to a log node */
enum Delivery:
  /** The node took the log; it now holds `length` versions of the epoch */
  case Taken(length: Long)

  /**
    * Not newer than the node's log: the same epoch and no longer. The node holds `length` versions
    * of epoch `epoch`
    */
  case Stale(epoch: Long, length: Long)

  /** The node promised a later epoch */
  case Fenced(promised: Long)

  /** The node has the log up to `length`, too little to replace its older one with */
  case Staged(length: Long)

  /** The node lacks versions before the part, which the archive may not hold either */
  case Missing

/** A node's answer to a delivery, and its disk */
case class DeliveryReply(disk: String, delivery: Delivery)

/** The requests a log writer sends to a log node; an RPC client would implement it too */
trait LogNodeClient:
  def id: Int

  /**
    * @param by
    *   the epoch of the writer that asks, which tells the node that it is alive, or None for others
    */
  def info(by: Option[LogEpoch] = None): LogNodeInfo

  /** Promises to reject every epoch below `to`'s, or None when the node promised a later one */
  def seal(to: LogEpoch): Option[SealReply]

  /**
    * The node's records from `version` on, of up to about `maxBytes` and at least one, for the
    * writer that sealed it last
    */
  def read(to: LogEpoch, version: Long, maxBytes: Long): IndexedSeq[TxnRecord]

  /** Offers a part of the log of `to`'s epoch */
  def deliver(to: LogEpoch, part: LogPart): DeliveryReply

  /**
    * Lets the node drop its records below `version`, which the archive holds, when its log is of
    * `to`'s epoch
    */
  def truncateBefore(to: LogEpoch, version: Long): Unit

/**
  * One node of the replicated log tier (`Epoch.lean`). It keeps its disk's id, its log's group, its
  * promise, the epoch of its log, and the version its local records start after in a meta file, and
  * the records in a [[SegmentCommitLog]] folder per replacement. Every change is synced before the
  * node answers.
  *
  * The id is drawn when an empty folder is first opened. So a node that lost its disk comes back as
  * another one, and doesn't count for a majority until a writer made it a member.
  *
  * A delivery of its own epoch that continues its log appends the missing records. Any other newer
  * delivery replaces the log: the node writes a new folder, in several parts for a long log, syncs
  * it, switches the meta file, and deletes the old folder, so a crash in between leaves the old
  * log.
  *
  * After a failed change, the memory may not match the disk, so the next request opens the folder
  * again first.
  *
  * @param fs
  *   where the node's files are; a simulation passes a faulty one
  * @param newDisk
  *   draws the id of a new disk
  */
class LogNode(
    val id: Int,
    val dir: IOPath,
    segmentBytes: Long = 64L << 20,
    fs: FileSystemBase = FileSystem,
    newDisk: () => String = () => LogNode.randomId()
) extends LogNodeClient
    with AutoCloseable
    with LogSupport:
  import LogNode.*

  private var meta: Meta            = null
  private var log: SegmentCommitLog = null
  // A new log on its way, which replaces `log` once it is long enough
  private var staged: Option[Staged] = None
  // Whether a change failed since the folder was opened
  private var isUnsure = false
  private var closed   = false
  // When the writer with the node's promise was last heard of, by `nanoTime`
  private var heardAt = System.nanoTime()

  open()

  private def open(): Unit =
    SegmentCommitLog.createDirectoryDurably(fs, dir)
    // A process that died after a rename leaves names that only the OS has
    fs.syncDirectory(dir)
    val logs = fs.list(dir).filter(_.fileName.startsWith("log-"))
    readMeta(fs, dir) match
      case Some(m) =>
        meta = m
      case None if logs.isEmpty =>
        writeMeta(Meta(newDisk(), None, 0, 0, 0, 0))
      case None =>
        throw StatusCode
          .CORRUPTED_LOG_RECORD
          .newException(s"${dir} has a log but no ${metaFile}, so its promises are lost")
    val current = logDirName(meta)
    // Folders of a replacement that crashed before switching, or of a log replaced since
    logs.filter(_.fileName != current).foreach(fs.deleteRecursively)
    log = SegmentCommitLog(dir / current, segmentBytes, fs)
    staged = None
    isUnsure = false

  /** Runs `body` on the state that the disk has */
  private def checked[A](body: => A): A = synchronized {
    if closed then
      throw StatusCode.UNEXPECTED_STATE.newException(s"Log node ${id} is closed")
    if isUnsure then
      closeLogs()
      open()
    body
  }

  /** [[checked]], for a change that a request to the log `to` makes */
  private def changing[A](to: LogEpoch)(body: => A): A = checked {
    checkGroup(to)
    var done = false
    try
      val a = body
      done = true
      hear(to)
      a
    finally
      isUnsure = !done
  }

  /** The id of the node's disk */
  def disk: String = synchronized(meta.disk)

  /** The epoch this node promised; it rejects every epoch below it */
  def promised: Long = synchronized(meta.promised)

  /** The epoch of the log the node holds */
  def epoch: Long = synchronized(meta.epoch)

  /** The number of versions of the node's log */
  def length: Long = synchronized(lengthOf)

  private def lengthOf: Long = log.lastVersion.max(meta.start)

  /** The node's records from `version` on */
  def readFrom(version: Long): IndexedSeq[TxnRecord] = checked {
    log.readFrom(version.max(meta.start + 1)).toIndexedSeq
  }

  override def info(by: Option[LogEpoch]): LogNodeInfo = checked {
    by.foreach(hear)
    LogNodeInfo(meta.disk, meta.group, silentMillis, meta.promised)
  }

  private def silentMillis: Long = (System.nanoTime() - heardAt) / 1000000

  // A writer that was replaced doesn't count, or it would keep a dead one's place
  private def hear(from: LogEpoch): Unit =
    if meta.group.contains(from.group) && from.epoch == meta.promised then
      heardAt = System.nanoTime()

  /** Fails for another log's request. A new node becomes part of the log that asks first */
  private def checkGroup(to: LogEpoch): Unit = meta
    .group
    .filter(_ != to.group)
    .foreach { g =>
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Log node ${id} at ${dir} is part of the log ${g}, not of ${to.group}")
    }

  override def seal(to: LogEpoch): Option[SealReply] =
    changing(to) {
      if meta.promised > to.epoch then
        None
      else
        if meta.promised < to.epoch || meta.group.isEmpty then
          writeMeta(meta.copy(group = Some(to.group), promised = to.epoch))
        Some(SealReply(id, meta.disk, meta.epoch, meta.start, lengthOf, silentMillis))
    }

  override def read(to: LogEpoch, version: Long, maxBytes: Long): IndexedSeq[TxnRecord] = checked {
    checkGroup(to)
    if meta.promised != to.epoch then
      throw StatusCode
        .LOG_FENCED
        .newException(s"Log node ${id} promised epoch ${meta.promised}, not ${to.epoch}")
    if version <= meta.start || version > lengthOf then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Log node ${id} holds versions after ${meta.start} up to ${lengthOf}, not ${version}"
        )
    val records = log.readFrom(version).buffered
    val part    = IndexedSeq.newBuilder[TxnRecord]
    var bytes   = 0L
    while records.hasNext &&
      (bytes == 0 || bytes + TxnRecordCodec.encodedSize(records.head) <= maxBytes)
    do
      bytes += TxnRecordCodec.encodedSize(records.head)
      part += records.next()
    part.result()
  }

  override def deliver(to: LogEpoch, part: LogPart): DeliveryReply =
    changing(to) {
      DeliveryReply(meta.disk, take(to, part))
    }

  private def take(to: LogEpoch, part: LogPart): Delivery =
    val len = lengthOf
    if meta.promised > to.epoch then
      Delivery.Fenced(meta.promised)
    else if meta.epoch == to.epoch && part.end <= len then
      Delivery.Stale(meta.epoch, len)
    else if meta.epoch == to.epoch && part.start <= len then
      if meta.group.isEmpty then
        writeMeta(meta.copy(group = Some(to.group)))
      // The node's log is a prefix of the writer's, so only the records past it are new
      log.append(part.records.drop((len - part.start).toInt))
      Delivery.Taken(part.end)
    else
      stagedFor(to, part) match
        case None =>
          Delivery.Missing
        case Some(s) =>
          s.log.append(part.records.drop((s.length - part.start).toInt))
          if s.length < part.base then
            Delivery.Staged(s.length)
          else
            switchTo(s)
            Delivery.Taken(lengthOf)

  /** The log that `part` continues, begun when the archive has all before it */
  private def stagedFor(to: LogEpoch, part: LogPart): Option[Staged] = staged
    .filter(s => s.meta.epoch == to.epoch && s.meta.start <= part.start && part.start <= s.length)
    .orElse {
      Option.when(part.fromArchive) {
        staged.foreach(_.log.close())
        staged = None
        val next = Meta(
          meta.disk,
          Some(to.group),
          to.epoch,
          to.epoch,
          part.start,
          meta.generation + 1
        )
        val path = dir / logDirName(next)
        fs.deleteRecursively(path)
        // Opening the log syncs `dir`, so the new folder's name is durable before the meta switches
        val s = Staged(next, SegmentCommitLog(path, segmentBytes, fs))
        staged = Some(s)
        s
      }
    }

  private def switchTo(s: Staged): Unit =
    val old    = log
    val oldDir = dir / logDirName(meta)
    writeMeta(s.meta)
    log = s.log
    staged = None
    old.close()
    fs.deleteRecursively(oldDir)

  override def truncateBefore(to: LogEpoch, version: Long): Unit =
    changing(to) {
      // A later writer that sealed the node may be reading its log, and the log of an older epoch may
      // differ from the archive
      if meta.epoch == to.epoch && meta.promised == to.epoch then
        val v = version.min(lengthOf + 1)
        if v - 1 > meta.start then
          writeMeta(meta.copy(start = v - 1))
          log.truncateBefore(v)
    }

  private def writeMeta(m: Meta): Unit =
    val tmp = dir / (metaFile + ".tmp")
    fs.writeBytes(tmp, encodeMeta(m), WriteOptions().withMode(WriteMode.Create).withSync(true))
    fs.atomicReplace(tmp, dir / metaFile)
    fs.syncDirectory(dir)
    meta = m

  private def closeLogs(): Unit =
    try
      staged.foreach(_.log.close())
      if log != null then
        log.close()
    catch
      case NonFatal(e) =>
        warn(s"Could not close the log of node ${id}: ${e.getMessage}")

  override def close(): Unit = synchronized {
    closed = true
    closeLogs()
  }

end LogNode

object LogNode:
  private val metaFile = "node.meta"

  // The first line of the meta file. An older build fails on another one
  private val metaHeader = "wvlet-log-node 1"

  /** An id that no other disk, writer, or log has: 128 random bits */
  def randomId(): String =
    val r = SecureRandom.getInstance
    f"${r.nextLong()}%016x${r.nextLong()}%016x"

  /**
    * @param generation
    *   counts replacements; it names the log folder, so a truncate, which moves `start`, keeps it
    */
  private case class Meta(
      disk: String,
      group: Option[String],
      promised: Long,
      epoch: Long,
      start: Long,
      generation: Long
  )

  private class Staged(val meta: Meta, val log: SegmentCommitLog):
    def length: Long = log.lastVersion.max(meta.start)

  private def logDirName(m: Meta): String = f"log-${m.generation}%020d"

  private def encodeMeta(m: Meta): Array[Byte] =
    val body =
      s"${metaHeader}\n${m.disk} ${m.group.getOrElse("-")} ${m.promised} ${m.epoch} ${m.start} ${m
          .generation}\n"
    val bytes = body.getBytes(StandardCharsets.UTF_8)
    bytes ++ s"${CRC32.compute(bytes, 0, bytes.length)}\n".getBytes(StandardCharsets.UTF_8)

  /** The meta file, or None when there is none. A disk that fails is an error, not a new node */
  private def readMeta(fs: FileSystemBase, dir: IOPath): Option[Meta] =
    val p     = dir / metaFile
    val bytes =
      try
        Some(fs.readBytes(p))
      catch
        case e: NoSuchFileException =>
          None
    bytes.map { b =>
      def damaged = StatusCode
        .CORRUPTED_LOG_RECORD
        .newException(s"${p} is damaged, or another version of Wvlet wrote it")
      val lines = String(b, StandardCharsets.UTF_8).split("\n").toSeq
      lines match
        case Seq(`metaHeader`, fields, _) =>
          val m =
            fields.split(" ") match
              case Array(disk, group, a, b, c, d) =>
                for
                  promised   <- a.toLongOption
                  epoch      <- b.toLongOption
                  start      <- c.toLongOption
                  generation <- d.toLongOption
                yield Meta(disk, Some(group).filter(_ != "-"), promised, epoch, start, generation)
              case _ =>
                None
          m.filter(x => encodeMeta(x).sameElements(b)).getOrElse(throw damaged)
        case _ =>
          throw damaged
    }

  end readMeta

end LogNode
