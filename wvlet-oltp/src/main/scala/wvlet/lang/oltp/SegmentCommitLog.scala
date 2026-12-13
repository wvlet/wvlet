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
import wvlet.uni.io.FileHandle
import wvlet.uni.io.FileSystem
import wvlet.uni.io.FileSystemBase
import wvlet.uni.io.IOPath
import wvlet.uni.io.OpenMode
import wvlet.uni.io.OpenOptions
import wvlet.uni.log.LogSupport

import java.nio.ByteBuffer

/**
  * A [[CommitLog]] in local segment files named by their first version. The last segment stays
  * open; an append writes one group of records to it and syncs its data once. A segment rolls over
  * once it passes `segmentBytes`.
  *
  * On open, a torn tail of the last segment (a record cut or damaged by a crash before its sync) is
  * truncated; its transactions were never acknowledged. Damage in an earlier segment is an error.
  *
  * @param fs
  *   where the segment files are; a simulation passes a faulty one
  */
class SegmentCommitLog(
    val dir: IOPath,
    segmentBytes: Long = 64L << 20,
    fs: FileSystemBase = FileSystem
) extends CommitLog
    with LogSupport:
  import SegmentCommitLog.*

  // First version and path of each segment, in order
  private var segments: Vector[(Long, IOPath)] = Vector.empty
  private var last                             = 0L
  // Bytes in the last segment, or -1 when the next append starts a new one
  private var lastSize = -1L
  // The last segment, open for appends; null when there is none
  private var handle: FileHandle = null

  open()

  private def open(): Unit =
    createDirectoryDurably(fs, dir)
    segments = listSegments(fs, dir)
    segments
      .zipWithIndex
      .foreach { case ((first, path), i) =>
        val bytes   = fs.readBytes(path)
        val (rs, n) = decodePrefix(bytes)
        if n < bytes.length then
          if i < segments.size - 1 then
            throw StatusCode
              .CORRUPTED_LOG_RECORD
              .newException(s"${path} is damaged at byte ${n} but is not the last segment")
          if !isTornTail(bytes, n) then
            throw StatusCode
              .CORRUPTED_LOG_RECORD
              .newException(s"${path} is damaged at byte ${n}, before the end of its records")
          warn(s"Cut a torn tail of ${bytes.length - n} bytes from ${path}")
        last = rs.lastOption.map(_.version).getOrElse(first - 1)
        if rs.nonEmpty && rs.head.version != first then
          throw StatusCode
            .CORRUPTED_LOG_RECORD
            .newException(s"${path} starts at version ${rs.head.version}")
        if i == segments.size - 1 then
          handle = fs.openFile(path, OpenOptions.default)
          if n < bytes.length then
            handle.truncate(n)
            handle.datasync()
          lastSize = n
      }

  end open

  override def append(records: IndexedSeq[TxnRecord]): Unit = synchronized {
    if records.nonEmpty then
      val bytes = TxnRecordCodec.encode(records)
      if lastSize < 0 || lastSize >= segmentBytes then
        val path = dir / segmentName(records.head.version)
        val next = fs.openFile(path, OpenOptions.default.withMode(OpenMode.CreateNew))
        try
          next.append(bytes)
          next.datasync()
          // Makes the new segment's name durable
          fs.syncDirectory(dir)
        catch
          case e: Throwable =>
            next.close()
            throw e
        closeHandle()
        handle = next
        segments = segments :+ (records.head.version -> path)
        lastSize = bytes.length
      else
        handle.append(bytes)
        handle.datasync()
        lastSize += bytes.length
      last = records.last.version
  }

  override def readFrom(version: Long): Iterator[TxnRecord] = synchronized {
    val segs = segments
    val from = segs.lastIndexWhere(_._1 <= version).max(0)
    segs
      .drop(from)
      .iterator
      .flatMap { case (_, p) =>
        decodePrefix(fs.readBytes(p))._1
      }
      .filter(_.version >= version)
  }

  override def lastVersion: Long = synchronized(last)

  override def truncateBefore(version: Long): Unit = synchronized {
    // A segment holds versions below the next segment's first one; the last one is kept
    val (drop, keep) = segments
      .zipWithIndex
      .partition { case (_, i) =>
        i < segments.size - 1 && segments(i + 1)._1 <= version
      }
    drop.foreach { case ((_, p), _) =>
      fs.deleteIfExists(p)
    }
    segments = keep.map(_._1)
  }

  /** The segment files, oldest first */
  def segmentPaths: Seq[IOPath] = synchronized(segments.map(_._2))

  private def closeHandle(): Unit =
    if handle != null then
      handle.close()
      handle = null

  override def close(): Unit = synchronized(closeHandle())

end SegmentCommitLog

object SegmentCommitLog:
  private val suffix = ".log"

  /**
    * Creates `dir` and its missing parents, and syncs the parent of each, so their names survive a
    * crash: files synced into a folder whose name was lost are lost with it. The parent of `dir` is
    * synced even when `dir` exists, in case a crash came between its creation and that sync.
    */
  private[oltp] def createDirectoryDurably(fs: FileSystemBase, dir: IOPath): Unit =
    if !fs.exists(dir) then
      dir.parent.foreach(createDirectoryDurably(fs, _))
      fs.createDirectory(dir)
    dir.parent.foreach(fs.syncDirectory)

  private def segmentName(firstVersion: Long): String = f"${firstVersion}%020d${suffix}"

  private def listSegments(fs: FileSystemBase, dir: IOPath): Vector[(Long, IOPath)] = fs
    .list(dir)
    .filter(_.fileName.endsWith(suffix))
    .map(p => p.fileName.stripSuffix(suffix).toLong -> p)
    .toVector
    .sortBy(_._1)

  /** The whole records at the start of `bytes`, and the number of bytes they take */
  private def decodePrefix(bytes: Array[Byte]): (IndexedSeq[TxnRecord], Int) =
    val out = IndexedSeq.newBuilder[TxnRecord]
    var pos = 0
    var end = false
    while !end && pos < bytes.length do
      TxnRecordCodec.decode(bytes, pos, bytes.length) match
        case TxnRecordCodec.Decoded.Record(r, size) =>
          out += r
          pos += size
        case _ =>
          end = true
    (out.result(), pos)

  /**
    * Whether the bytes from `n` on are a record cut or damaged by a crash: an append writes one
    * group at the end, so a damaged record followed by more bytes means later records were synced
    */
  private def isTornTail(bytes: Array[Byte], n: Int): Boolean =
    TxnRecordCodec.decode(bytes, n, bytes.length) match
      case TxnRecordCodec.Decoded.Corrupt(_) =>
        val bodyLen = ByteBuffer.wrap(bytes, n, 4).getInt()
        bodyLen < 12 || n.toLong + TxnRecordCodec.headerSize + bodyLen >= bytes.length
      case _ =>
        true

end SegmentCommitLog
