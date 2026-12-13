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
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.WriteMode
import wvlet.uni.io.WriteOptions
import wvlet.uni.log.LogSupport

/**
  * A node's answer to a seal: the epoch of the log it holds, the version before its first local
  * record (the archive holds the versions up to it), and its local records.
  */
case class SealReply(node: Int, epoch: Long, start: Long, records: IndexedSeq[TxnRecord]):
  /** The log's length, which is its last version since versions are dense */
  def length: Long = start + records.size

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

/** The requests a log writer sends to a log node; an RPC client would implement it too */
trait LogNodeClient:
  def id: Int

  /** Promises to reject every epoch below `epoch`, or None when the node promised a later one */
  def seal(epoch: Long): Option[SealReply]

  /**
    * Offers the first `length` versions of epoch `epoch`'s log. The node holds the versions up to
    * `start` already or can take them from the archive, and `records` are the versions after
    * `start`.
    */
  def deliver(epoch: Long, start: Long, records: IndexedSeq[TxnRecord]): Delivery

  /** Lets the node drop its records below `version`, which the archive holds */
  def truncateBefore(version: Long): Unit

/**
  * One node of the replicated log tier (`Epoch.lean`). It keeps its promise, the epoch of its log,
  * and the version its local records start after in a meta file, and the records in a
  * [[SegmentCommitLog]] folder per replacement. Every change is synced before the node answers.
  *
  * A delivery of its own epoch that continues its log appends the missing records. Any other newer
  * delivery replaces the log: the node writes a new folder, syncs it, switches the meta file, and
  * deletes the old folder, so a crash in between leaves the old log.
  */
class LogNode(val id: Int, val dir: IOPath, segmentBytes: Long = 64L << 20)
    extends LogNodeClient
    with AutoCloseable
    with LogSupport:
  import LogNode.*

  private var meta: Meta            = Meta(0, 0, 0, 0)
  private var log: SegmentCommitLog = null

  open()

  private def open(): Unit =
    FileSystem.createDirectoryIfNotExists(dir)
    meta = readMeta(dir).getOrElse(Meta(0, 0, 0, 0))
    val current = logDirName(meta)
    // Folders of a replacement that crashed before switching, or of a log replaced since
    FileSystem
      .list(dir)
      .filter(p => p.fileName.startsWith("log-") && p.fileName != current)
      .foreach(FileSystem.deleteRecursively)
    log = segmentLog(dir / current, segmentBytes)

  /** The epoch this node promised; it rejects every epoch below it */
  def promised: Long = synchronized(meta.promised)

  /** The epoch of the log the node holds */
  def epoch: Long = synchronized(meta.epoch)

  /** The number of versions of the node's log */
  def length: Long = synchronized(lengthOf)

  private def lengthOf: Long = log.lastVersion.max(meta.start)

  /** The node's records from `version` on */
  def readFrom(version: Long): IndexedSeq[TxnRecord] = synchronized {
    log.readFrom(version.max(meta.start + 1)).toIndexedSeq
  }

  override def seal(e: Long): Option[SealReply] = synchronized {
    if meta.promised > e then
      None
    else
      if meta.promised < e then
        writeMeta(meta.copy(promised = e))
      Some(SealReply(id, meta.epoch, meta.start, log.readFrom(meta.start + 1).toIndexedSeq))
  }

  override def deliver(e: Long, start: Long, records: IndexedSeq[TxnRecord]): Delivery =
    synchronized {
      val n   = start + records.size
      val len = lengthOf
      if meta.promised > e then
        Delivery.Fenced(meta.promised)
      else if meta.epoch == e && n <= len then
        Delivery.Stale(meta.epoch, len)
      else
        if meta.epoch == e && start >= meta.start && start <= len then
          // The node's log is a prefix of the writer's, so only the records past it are new
          log.append(records.drop((len - start).toInt))
        else
          replace(e, start, records)
        Delivery.Taken(n)
    }

  private def replace(e: Long, start: Long, records: IndexedSeq[TxnRecord]): Unit =
    val next = Meta(e, e, start, meta.generation + 1)
    val path = dir / logDirName(next)
    FileSystem.deleteRecursively(path)
    val fresh = segmentLog(path, segmentBytes)
    fresh.append(records)
    FileSystem.syncDirectory(dir)
    val old    = log
    val oldDir = dir / logDirName(meta)
    writeMeta(next)
    log = fresh
    old.close()
    FileSystem.deleteRecursively(oldDir)

  override def truncateBefore(version: Long): Unit = synchronized {
    val v = version.min(lengthOf + 1)
    if v - 1 > meta.start then
      writeMeta(meta.copy(start = v - 1))
      log.truncateBefore(v)
  }

  private def writeMeta(m: Meta): Unit =
    val tmp = dir / (metaFile + ".tmp")
    FileSystem.writeString(
      tmp,
      s"${m.promised} ${m.epoch} ${m.start} ${m.generation}\n",
      WriteOptions().withMode(WriteMode.Create).withSync(true)
    )
    FileSystem.atomicReplace(tmp, dir / metaFile)
    FileSystem.syncDirectory(dir)
    meta = m

  override def close(): Unit = synchronized(log.close())

end LogNode

object LogNode:
  private val metaFile = "node.meta"

  /**
    * @param generation
    *   counts replacements; it names the log folder, so a truncate, which moves `start`, keeps it
    */
  private case class Meta(promised: Long, epoch: Long, start: Long, generation: Long)

  private def logDirName(m: Meta): String = f"log-${m.generation}%020d"

  // SegmentCommitLog takes a java.nio Path until it moves to uni's FileSystem
  private def segmentLog(p: IOPath, segmentBytes: Long): SegmentCommitLog = SegmentCommitLog(
    java.nio.file.Path.of(p.path),
    segmentBytes
  )

  private def readMeta(dir: IOPath): Option[Meta] =
    val p = dir / metaFile
    Option.when(FileSystem.exists(p)) {
      FileSystem.readString(p).trim.split(" ") match
        case Array(a, b, c, d) =>
          Meta(a.toLong, b.toLong, c.toLong, d.toLong)
        case _ =>
          throw StatusCode.CORRUPTED_LOG_RECORD.newException(s"${p} is damaged")
    }

end LogNode
