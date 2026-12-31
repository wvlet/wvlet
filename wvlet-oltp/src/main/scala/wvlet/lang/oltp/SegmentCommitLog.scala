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
import wvlet.uni.io.WriteOptions
import wvlet.uni.log.LogSupport

/**
  * A [[CommitLog]] in local segment files named by their first version. The last segment stays
  * open; an append writes one group of records at the end of its records and syncs its data once. A
  * segment rolls over once it passes `segmentBytes`.
  *
  * Appends write into a zero-filled region ahead of the records, so the sync flushes data without
  * also committing a new file size. When a group passes that region, the same append zero-fills the
  * next `preallocateBytes` (capped at `segmentBytes`). Zero bytes never decode as a record, so the
  * records of a segment end at the first position that doesn't decode.
  *
  * On open, everything from the first invalid record of the last segment on is a torn tail of the
  * one unsynced group (a crash can save any of its pages): it was never acknowledged, so it is
  * zeroed. The segment is then written again and synced, as nothing may be read that a power loss
  * still takes back. An earlier segment must hold only zeros after its records; anything else is an
  * error.
  *
  * @param fs
  *   where the segment files are; a simulation passes a faulty one
  * @param cutAfter
  *   the last acknowledged version of a log that failed in this process: opening cuts the records
  *   after it. After a failed sync, the OS may return data that never reached the disk
  */
class SegmentCommitLog(
    val dir: IOPath,
    segmentBytes: Long = 64L << 20,
    fs: FileSystemBase = FileSystem,
    preallocateBytes: Long = 4L << 20,
    cutAfter: Option[Long] = None
) extends CommitLog
    with LogSupport:
  import SegmentCommitLog.*

  // Each segment in order; the last one's end moves with appends
  private var segments: Vector[Segment] = Vector.empty
  private var last                      = 0L
  // The end of the zero-filled region of the last segment
  private var zeroEnd = 0L
  // The last segment, open for appends; null when there is none
  private var handle: FileHandle = null
  private var closed             = false

  try
    open()
  catch
    case e: Throwable =>
      closeHandle()
      throw e

  private def open(): Unit =
    createDirectoryDurably(fs, dir)
    val found = cutAfter.fold(listSegments(fs, dir))(dropSegmentsAfter)
    segments = found
      .zipWithIndex
      .map { case ((first, path), i) =>
        val bytes   = readFile(path, None)
        val (rs, n) = decodePrefix(bytes, bytes.length, cutAfter.getOrElse(Long.MaxValue))
        val tail    = endOfData(bytes)
        if n < tail then
          if i < found.size - 1 then
            throw StatusCode
              .CORRUPTED_LOG_RECORD
              .newException(s"${path} is damaged at byte ${n} but is not the last segment")
          warn(s"Cut a torn tail of ${tail - n} bytes from ${path}")
        last = rs.lastOption.map(_.version).getOrElse(first - 1)
        if rs.nonEmpty && rs.head.version != first then
          throw StatusCode
            .CORRUPTED_LOG_RECORD
            .newException(s"${path} starts at version ${rs.head.version}")
        if i == found.size - 1 then
          cutAfter
            .filter(_ != last)
            .foreach { v =>
              throw StatusCode
                .CORRUPTED_LOG_RECORD
                .newException(s"${path} ends at version ${last}, but ${v} was acknowledged")
            }
          handle = fs.openFile(path, OpenOptions.default)
          if cutAfter.nonEmpty then
            // Truncated, since the failed sync may have lost the file's size too
            handle.truncate(n)
            handle.sync()
            fs.syncDirectory(dir)
          else
            // Zeroed rather than truncated, so the zero-filled region stays
            java.util.Arrays.fill(bytes, n, tail.max(n), 0.toByte)
            // A process that died before or after a failed sync leaves records, or a segment's name,
            // that only the OS has. A sync alone would skip the pages that a failed one lost, so
            // every page is written again, those of the zero-filled region too
            writeAll(handle, bytes)
            handle.sync()
            fs.syncDirectory(dir)
          zeroEnd = handle.size
        Segment(first, path, n)
      }

  end open

  /**
    * The segments that may hold version `v` or the one after it. Later ones hold only records to
    * cut, and are deleted before the cut, which would leave a gap in front of them
    */
  private def dropSegmentsAfter(v: Long): Vector[(Long, IOPath)] =
    val (keep, drop) = listSegments(fs, dir).partition(_._1 <= v + 1)
    if keep.isEmpty then
      // The log doesn't reach back to `v`, which opening it reports
      drop
    else
      // Newest first, each made durable before the next, so that a crash leaves no gap either
      drop
        .reverseIterator
        .foreach { (_, path) =>
          fs.deleteIfExists(path)
          fs.syncDirectory(dir)
        }
      keep

  override def append(records: IndexedSeq[TxnRecord]): Unit = synchronized {
    if closed then
      throw StatusCode.UNEXPECTED_STATE.newException(s"The commit log at ${dir} is closed")
    if records.nonEmpty then
      if !filesAllowed && records.exists(_.isLarge) then
        allowFiles()
      val bytes = TxnRecordCodec.encode(records)
      if segments.isEmpty || handle == null || segments.last.end >= segmentBytes then
        val path  = dir / segmentName(records.head.version)
        val next  = fs.openFile(path, OpenOptions.default.withMode(OpenMode.CreateNew))
        val zeros =
          try
            val z = writeGroup(next, 0, 0, bytes)
            next.datasync()
            // Makes the new segment's name durable
            fs.syncDirectory(dir)
            z
          catch
            case e: Throwable =>
              next.close()
              throw e
        closeHandle()
        handle = next
        zeroEnd = zeros
        segments = segments :+ Segment(records.head.version, path, bytes.length)
      else
        val seg   = segments.last
        val zeros = writeGroup(handle, seg.end, zeroEnd, bytes)
        handle.datasync()
        zeroEnd = zeros
        segments = segments.updated(segments.size - 1, seg.copy(end = seg.end + bytes.length))
      last = records.last.version
  }

  /**
    * Writes `bytes` at `pos` and, when they pass the zero-filled region ending at `zeros`, extends
    * the region by a step past them, to be synced with them
    *
    * @return
    *   the new end of the zero-filled region
    */
  private def writeGroup(h: FileHandle, pos: Long, zeros: Long, bytes: Array[Byte]): Long =
    val end = pos + bytes.length
    h.write(pos, bytes)
    if end <= zeros then
      zeros
    else
      val target = end.max((end + preallocateBytes).min(segmentBytes))
      // The file ends at `end` here, so this zero-fills exactly [end, target)
      h.preallocate(target)
      target

  override def readFrom(version: Long): Iterator[TxnRecord] = synchronized {
    val segs = segments
    val from = segs.lastIndexWhere(_.first <= version).max(0)
    segs
      .drop(from)
      .iterator
      .flatMap { s =>
        val bytes = readPrefix(s)
        decodePrefix(bytes, bytes.length)._1
      }
      .filter(_.version >= version)
  }

  override def readFrom(version: Long, until: Long): Iterator[TxnRecord] =
    if synchronized(segments.headOption.forall(_.first > until)) then
      Iterator.empty
    else
      super.readFrom(version, until)

  override def takesFiles: Boolean = true

  private var filesAllowed = false

  /** Makes builds that don't know records with files refuse the log from now on */
  private def allowFiles(): Unit =
    val path = dir / filesMarker
    if !fs.exists(path) then
      fs.writeBytes(path, Array.emptyByteArray, WriteOptions.default.withSync(true))
    fs.syncDirectory(dir)
    filesAllowed = true

  override def lastVersion: Long = synchronized(last)

  override def truncateBefore(version: Long): Unit = synchronized {
    // A segment holds versions below the next segment's first one; the last one is kept
    val (drop, keep) = segments
      .zipWithIndex
      .partition { case (_, i) =>
        i < segments.size - 1 && segments(i + 1).first <= version
      }
    drop.foreach { case (s, _) =>
      fs.deleteIfExists(s.path)
    }
    segments = keep.map(_._1)
  }

  /** The segment files, oldest first */
  def segmentPaths: Seq[IOPath] = synchronized(segments.map(_.path))

  /** The bytes of a segment's records, without the zero-filled region after them */
  private def readPrefix(s: Segment): Array[Byte] =
    if s.end == 0 then
      Array.emptyByteArray
    else
      readFile(s.path, Some(s.end))

  // Not with readBytes, which takes many times the file's size of memory on Scala Native
  private def readFile(path: IOPath, length: Option[Long]): Array[Byte] =
    val h = fs.openFile(path, OpenOptions.default.withMode(OpenMode.Read))
    try
      val buf = new Array[Byte](Math.toIntExact(length.getOrElse(h.size)))
      h.readFully(0, buf, 0, buf.length)
      buf
    finally
      h.close()

  private def closeHandle(): Unit =
    if handle != null then
      handle.close()
      handle = null

  override def close(): Unit = synchronized {
    closed = true
    closeHandle()
  }

end SegmentCommitLog

object SegmentCommitLog:
  private val suffix = ".log"

  /**
    * A file that says that the log may have records with files. Builds that don't know them would
    * cut such a record as a torn tail. They take this name for a segment's, and fail to open the
    * log because it isn't a version, before they change anything
    */
  private[oltp] val filesMarker = s"files${suffix}"

  /** A segment file, its first version, and the end of its records */
  private case class Segment(first: Long, path: IOPath, end: Long)

  // In pieces, since a write may copy its bytes to memory outside the heap
  private def writeAll(h: FileHandle, bytes: Array[Byte]): Unit =
    val step = 1 << 20
    (0 until bytes.length by step).foreach { pos =>
      h.write(pos, bytes, pos, step.min(bytes.length - pos))
    }

  /** The position after the last non-zero byte */
  private def endOfData(bytes: Array[Byte]): Int =
    var i = bytes.length
    while i > 0 && bytes(i - 1) == 0 do
      i -= 1
    i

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
    .filter(p => p.fileName.endsWith(suffix) && p.fileName != filesMarker)
    .map { p =>
      val first = p
        .fileName
        .stripSuffix(suffix)
        .toLongOption
        .getOrElse {
          throw StatusCode
            .CORRUPTED_LOG_RECORD
            .newException(s"${p} is not named by the first version of a segment")
        }
      first -> p
    }
    .toVector
    .sortBy(_._1)

  /**
    * The whole records at the start of `bytes(0 until limit)` with versions up to `through`, and
    * the number of bytes they take
    */
  private def decodePrefix(
      bytes: Array[Byte],
      limit: Int,
      through: Long = Long.MaxValue
  ): (IndexedSeq[TxnRecord], Int) =
    val out = IndexedSeq.newBuilder[TxnRecord]
    var pos = 0
    var end = false
    while !end && pos < limit do
      TxnRecordCodec.decode(bytes, pos, limit) match
        case TxnRecordCodec.Decoded.Record(r, size) if r.version <= through =>
          out += r
          pos += size
        case _ =>
          end = true
    (out.result(), pos)

end SegmentCommitLog
