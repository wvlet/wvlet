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

import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import scala.jdk.CollectionConverters.*

/**
  * A [[CommitLog]] in local segment files named by their first version. An append writes one group
  * of records and syncs the file once. A segment rolls over once it passes `segmentBytes`.
  *
  * On open, a torn tail of the last segment (a record cut or damaged by a crash before its sync) is
  * cut off; its transactions were never acknowledged. Damage in an earlier segment is an error.
  */
class SegmentCommitLog(val dir: Path, segmentBytes: Long = 64L << 20)
    extends CommitLog
    with LogSupport:
  import SegmentCommitLog.*

  // First version and path of each segment, in order
  private var segments: Vector[(Long, Path)] = Vector.empty
  private var last                           = 0L
  private var channel: Option[FileChannel]   = None

  open()

  private def open(): Unit =
    Files.createDirectories(dir)
    segments = listSegments(dir)
    segments
      .zipWithIndex
      .foreach { case ((first, path), i) =>
        val bytes   = Files.readAllBytes(path)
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
          val ch = FileChannel.open(path, StandardOpenOption.WRITE)
          try
            ch.truncate(n)
            ch.force(true)
          finally
            ch.close()
        last = rs.lastOption.map(_.version).getOrElse(first - 1)
        if rs.nonEmpty && rs.head.version != first then
          throw StatusCode
            .CORRUPTED_LOG_RECORD
            .newException(s"${path} starts at version ${rs.head.version}")
      }

  end open

  override def append(records: IndexedSeq[TxnRecord]): Unit = synchronized {
    if records.nonEmpty then
      val ch    = channel.getOrElse(openSegment(records.head.version))
      val bytes = TxnRecordCodec.encode(records)
      val buf   = ByteBuffer.wrap(bytes)
      while buf.hasRemaining do
        ch.write(buf)
      ch.force(false)
      last = records.last.version
      if ch.size() >= segmentBytes then
        ch.close()
        channel = None
  }

  private def openSegment(firstVersion: Long): FileChannel =
    val (path, isNew) =
      segments.lastOption match
        case Some((_, p)) if Files.size(p) < segmentBytes =>
          (p, false)
        case _ =>
          val p = dir.resolve(segmentName(firstVersion))
          segments = segments :+ (firstVersion -> p)
          (p, true)
    val ch = FileChannel.open(
      path,
      StandardOpenOption.CREATE,
      StandardOpenOption.WRITE,
      StandardOpenOption.APPEND
    )
    if isNew then
      // Makes the new segment's name durable
      syncDir(dir)
    channel = Some(ch)
    ch

  override def readFrom(version: Long): Iterator[TxnRecord] = synchronized {
    val segs = segments
    val from = segs.lastIndexWhere(_._1 <= version).max(0)
    segs
      .drop(from)
      .iterator
      .flatMap { case (_, p) =>
        decodePrefix(Files.readAllBytes(p))._1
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
      Files.deleteIfExists(p)
    }
    segments = keep.map(_._1)
  }

  /** The segment files, oldest first */
  def segmentPaths: Seq[Path] = synchronized(segments.map(_._2))

  override def close(): Unit = synchronized {
    channel.foreach(_.close())
    channel = None
  }

end SegmentCommitLog

object SegmentCommitLog:
  private val suffix = ".log"

  private def segmentName(firstVersion: Long): String = f"${firstVersion}%020d${suffix}"

  private def listSegments(dir: Path): Vector[(Long, Path)] =
    val s = Files.list(dir)
    try s
        .iterator()
        .asScala
        .filter(_.getFileName.toString.endsWith(suffix))
        .map(p => p.getFileName.toString.stripSuffix(suffix).toLong -> p)
        .toVector
        .sortBy(_._1)
    finally s.close()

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

  private[oltp] def syncDir(dir: Path): Unit =
    // Directories can be opened for reading and forced on Linux and macOS
    try
      val ch = FileChannel.open(dir, StandardOpenOption.READ)
      try ch.force(true)
      finally ch.close()
    catch
      case _: java.io.IOException =>
        ()

end SegmentCommitLog
