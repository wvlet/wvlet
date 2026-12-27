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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.ObjectDatabases
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.exec.SpillCompat
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LocalLogStorage
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.index.IndexFiles
import wvlet.lang.lstore.index.IndexSettings
import wvlet.uni.log.LogSupport

import java.util.BitSet
import scala.collection.mutable

/**
  * A data file with an index segment
  *
  * @param source
  *   the file with its deleted rows left out, for when the segment turns out to be damaged
  * @param base
  *   the file with all rows, whose numbers the segment has
  */
class FileWithSegment[Segment <: AnyRef](
    val source: TableSource,
    base: LogPart,
    hidden: => Option[BitSet],
    val segment: Segment
):
  /** Has later searches open the segment again */
  def forgetSegment(): Unit = OpenedSegments.forget(segment)

  /** The number of rows, with the hidden ones */
  def rowCount: Int = base.file.rows.toInt

  /** The rows that delete files hide, by their number in the file; None when they hide none */
  def hiddenRows: Option[BitSet] = hidden

  /**
    * What reads the columns `spec` names of the rows `rows` (in ascending order), as calls that may
    * run in parallel, each with the position in `rows` of its first one
    */
  def readers(rows: Array[Int], spec: ScanSpec): IndexedSeq[(Int, () => Batch)] =
    base.fileParts(spec) match
      case Some(parts) =>
        val starts = parts.map(_.rows).scanLeft(0L)(_ + _)
        parts
          .indices
          .flatMap { g =>
            val from          = FileWithSegment.firstAtLeast(rows, starts(g))
            val until         = FileWithSegment.firstAtLeast(rows, starts(g + 1))
            def read(): Batch = parts(g).read(
              Array.tabulate(until - from)(i => (rows(from + i) - starts(g)).toInt)
            )
            Option.when(until > from)((from, () => read()))
          }
      case None =>
        def read(): Batch =
          val out  = mutable.ArrayBuffer.empty[Batch]
          val in   = base.scan(spec)
          var from = 0
          var i    = 0
          while i < rows.length && in.hasNext do
            val b     = in.next()
            val until = FileWithSegment.firstAtLeast(rows, from.toLong + b.size)
            if until > i then
              val first = from
              out += LogPart.select(b, Array.tabulate(until - i)(k => rows(i + k) - first))
              i = until
            from += b.size
          val names = base.schema.names
          Batch.concat(
            Schema(spec.columns.get.map(c => base.schema(names.indexOf(c))).toIndexedSeq),
            out.toSeq
          )
        IndexedSeq((0, () => read()))

end FileWithSegment

object FileWithSegment:
  private def firstAtLeast(rows: Array[Int], row: Long): Int =
    if row > Int.MaxValue then
      rows.length
    else
      val i = java.util.Arrays.binarySearch(rows, row.toInt)
      if i >= 0 then
        i
      else
        -i - 1

end FileWithSegment

/** Files of a table next to each other in its order: one with a segment, or some without */
enum TableFiles[Segment <: AnyRef]:
  case Indexed(file: FileWithSegment[Segment])
  case Unindexed(source: TableSource, files: Int)

/** Finds the index segments of one kind of a table's files */
abstract class SegmentLookup[Segment <: AnyRef, Settings <: IndexSettings] extends LogSupport:
  /** The segment at `path`. Throws CORRUPTED_LOG_RECORD when it is damaged */
  protected def open(storage: LogStorage, path: String, settings: Settings): Option[Segment]
  protected def rowCount(segment: Segment): Long

  /** The most memory that a segment keeps once it is read, in bytes */
  protected def retainedBytes(segment: Segment): Long

  /**
    * The files of the L-Store table `source` in the order of its rows, with their segments of the
    * index that `settingsOf` finds by the table's properties and columns. None when it finds none,
    * or no file has a segment
    */
  protected def filesOf(source: TableSource)(
      settingsOf: (Map[String, String], Seq[LogColumn]) => Option[Settings]
  ): Option[IndexedSeq[TableFiles[Segment]]] =
    source match
      case t: LogTable if !t.isInstanceOf[LogPart] =>
        settingsOf(t.properties, t.columns).flatMap { settings =>
          // A scan reads a list of files by their paths
          val files = t.logFiles.sortBy(_.path)
          val parts = files.map(f => t.partOf(f))
          lookup(files, settings)(i => (parts(i), parts(i), () => None)) { group =>
            t.over(group.map(files(_)))
          }
        }
      case t: DeletedLogTable if t.parts.forall(_.applied.isInstanceOf[FileDeletes]) =>
        settingsOf(t.properties, t.columns).flatMap { settings =>
          lookup(t.parts.map(_.file._1), settings)(i =>
            (t.parts(i), t.parts(i).base, () => t.parts(i).hiddenRows)
          ) { group =>
            t.withParts(group.map(t.parts(_)))
          }
        }
      case _ =>
        None

  private def lookup(files: IndexedSeq[DataFile], settings: Settings)(
      part: Int => (TableSource, LogPart, () => Option[BitSet])
  )(unindexed: IndexedSeq[Int] => TableSource): Option[IndexedSeq[TableFiles[Segment]]] =
    // Files outside the database have no segment, and other folders
    val storage  = files.find(!_.isExternal).map(f => storageOf(f.path))
    val segments =
      LogCatalog.parallelCalls(files.size)(i =>
        storage.filter(_ => !files(i).isExternal).flatMap(segmentOf(_, files(i), settings))
      )
    Option.when(segments.exists(_.isDefined)) {
      val out              = IndexedSeq.newBuilder[TableFiles[Segment]]
      val rest             = mutable.ArrayBuffer.empty[Int]
      def endGroup(): Unit =
        if rest.nonEmpty then
          out += TableFiles.Unindexed(unindexed(rest.toIndexedSeq), rest.size)
          rest.clear()
      files
        .indices
        .foreach { i =>
          segments(i) match
            case Some(s) =>
              endGroup()
              val (source, base, hidden) = part(i)
              out += TableFiles.Indexed(FileWithSegment(source, base, hidden(), s))
            case None =>
              rest += i
        }
      endGroup()
      out.result()
    }

  end lookup

  private def rootOf(path: String): String = path.stripSuffix(s"/${LogTable.dataPath(path)}")

  private def storageOf(path: String): LogStorage =
    ObjectDatabases.databaseOf(path) match
      case Some(d) =>
        LogDatabases.storage(d)
      case None =>
        LocalLogStorage(rootOf(path))

  private def segmentOf(storage: LogStorage, file: DataFile, settings: Settings): Option[Segment] =
    IndexFiles
      .pathOf(LogTable.dataPath(file.path), settings)
      .filter(_ => file.rows <= Int.MaxValue)
      .flatMap { path =>
        val key = s"${rootOf(file.path)}/${path}"
        // The name of a segment says its kind
        OpenedSegments
          .get(key)
          .map(_.asInstanceOf[Segment])
          .orElse {
            try
              val s = open(storage, path, settings)
              s.foreach(s => OpenedSegments.keep(key, s, retainedBytes(s)))
              s
            catch
              case e: WvletLangException if SegmentLookup.isDamaged(e) =>
                warn(s"Scanning ${file.path}, as its index file is damaged: ${e.getMessage}")
                None
          }
          .filter(rowCount(_) == file.rows)
      }

end SegmentLookup

object SegmentLookup:
  /** Runs the check of the files' sizes that a scan of the table starts with */
  def checkFiles(source: TableSource): Unit =
    source match
      case t: LogTable =>
        t.checkSizes()
      case t: DeletedLogTable =>
        t.checkSizes()
      case _ =>

  /**
    * The rows of `source` in the data files that task `task` of `tasks` reads: about as many rows
    * for each task, and every file for one. It depends only on the files, so all tasks agree. None
    * for a source without files that can have segments
    */
  def filesOfTask(source: TableSource, task: Int, tasks: Int): Option[TableSource] =
    def mine[A](files: IndexedSeq[A])(rows: A => Long): IndexedSeq[A] =
      val load = Array.fill(tasks)(0L)
      val kept = files
        .indices
        .sortBy(i => -rows(files(i)))
        .filter { i =>
          val t = load.indices.minBy(load(_))
          load(t) += rows(files(i))
          t == task
        }
      kept.sorted.map(files(_))
    source match
      case t: LogTable if !t.isInstanceOf[LogPart] =>
        Some(t.over(mine(t.logFiles)(_.rows)))
      case t: DeletedLogTable =>
        Some(t.withParts(mine(t.parts)(_.file._1.rows)))
      case _ =>
        None

  /** Whether reading a segment failed with `e` because its file is damaged or gone */
  def isDamaged(e: WvletLangException): Boolean = e.statusCode == StatusCode.CORRUPTED_LOG_RECORD

  /** The failure of a reader that numbers in a segment sent outside of its bytes */
  def damaged(e: IndexOutOfBoundsException): WvletLangException = StatusCode
    .CORRUPTED_LOG_RECORD
    .newException(s"An index file has numbers out of range: ${e.getMessage}", e)

end SegmentLookup

/**
  * The opened segments of all kinds by their absolute paths. One stays right for as long as it is
  * kept, unless a rebuild writes its file again: reading it then fails a checksum
  */
private[engine] object OpenedSegments:
  private class Entry(val segment: AnyRef, val bytes: Long)

  // The least recently used first
  private val opened = mutable.LinkedHashMap.empty[String, Entry]
  private var bytes  = 0L

  private def maxBytes: Long = math.min(SpillCompat.defaultThresholdBytes / 4, 1L << 30)

  def get(key: String): Option[AnyRef] = synchronized {
    val e = opened.remove(key)
    e.foreach(opened(key) = _)
    e.map(_.segment)
  }

  def keep(key: String, segment: AnyRef, size: Long): Unit = synchronized {
    opened.remove(key).foreach(e => bytes -= e.bytes)
    opened(key) = Entry(segment, size)
    bytes += size
    while bytes > maxBytes && opened.size > 1 do
      val (oldest, e) = opened.head
      opened.remove(oldest)
      bytes -= e.bytes
  }

  def forget(segment: AnyRef): Unit = synchronized {
    opened
      .find(_._2.segment eq segment)
      .foreach { (key, e) =>
        opened.remove(key)
        bytes -= e.bytes
      }
  }

  /** Forgets all of them, as their files may be written again */
  def clear(): Unit = synchronized {
    opened.clear()
    bytes = 0
  }

end OpenedSegments
