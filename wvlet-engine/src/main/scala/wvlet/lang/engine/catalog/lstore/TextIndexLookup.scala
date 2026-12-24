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
import wvlet.lang.api.search.PostingsSource
import wvlet.lang.api.search.TextAnalyzer
import wvlet.lang.engine.catalog.ObjectDatabases
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.exec.SpillCompat
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LocalLogStorage
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.index.IndexFiles
import wvlet.lang.lstore.index.TextIndexSettings
import wvlet.lang.lstore.index.TextSegment
import wvlet.uni.log.LogSupport

import java.util.BitSet
import scala.collection.immutable.ArraySeq
import scala.collection.mutable

/**
  * A data file with a text segment
  *
  * @param source
  *   the file with its deleted rows left out, for when the segment turns out to be damaged
  * @param base
  *   the file with all rows, whose numbers the segment has
  * @param fields
  *   for each searched column, the index of its field in the segment
  */
class IndexedTextFile(
    val source: TableSource,
    base: LogPart | MappedLogPart,
    hidden: => Option[BitSet],
    segment: TextSegment,
    fields: IndexedSeq[Int]
):
  /** Has later searches open the segment again */
  def forgetSegment(): Unit = TextIndexLookup.forget(segment)

  /** The number of parts that can be searched on their own */
  def partCount: Int = segment.chunks.size

  /** The row of the file that is row 0 of a part */
  def firstRow(part: Int): Int = segment.chunks(part).firstRow.toInt

  /** The postings of a part, for one thread */
  def postings(part: Int): PostingsSource = segment.chunks(part).source(fields, hidden)

  /**
    * What reads the columns `spec` names of the rows `rows` (in ascending order), as calls that may
    * run in parallel, each with the position in `rows` of its first one
    */
  def readers(rows: Array[Int], spec: ScanSpec): IndexedSeq[(Int, () => Batch)] =
    base match
      case p: ParquetSource if !p.mustReadAsFiles =>
        val f      = p.openForScan(spec)
        val groups =
          try f.rowGroups.map(_.numRows)
          finally f.close()
        val starts = groups.scanLeft(0L)(_ + _)
        groups
          .indices
          .flatMap { g =>
            val from          = IndexedTextFile.firstAtLeast(rows, starts(g))
            val until         = IndexedTextFile.firstAtLeast(rows, starts(g + 1))
            def read(): Batch =
              val f = p.openForScan(spec)
              try
                val positions = ArraySeq.tabulate(until - from)(i => rows(from + i).toLong)
                p.readRowGroup(f, g, spec, Some(positions))
              finally
                f.close()
            Option.when(until > from)((from, () => read()))
          }
      case _ =>
        def read(): Batch =
          val out  = mutable.ArrayBuffer.empty[Batch]
          val in   = base.scan(spec)
          var from = 0
          var i    = 0
          while i < rows.length && in.hasNext do
            val b     = in.next()
            val until = IndexedTextFile.firstAtLeast(rows, from.toLong + b.size)
            if until > i then
              val first = from
              out += IndexedTextFile.select(b, Array.tabulate(until - i)(k => rows(i + k) - first))
              i = until
            from += b.size
          val names = base.schema.names
          Batch.concat(
            Schema(spec.columns.get.map(c => base.schema(names.indexOf(c))).toIndexedSeq),
            out.toSeq
          )
        IndexedSeq((0, () => read()))

end IndexedTextFile

object IndexedTextFile:
  private def select(b: Batch, rows: Array[Int]): Batch = Batch(
    Array.tabulate(b.numColumns)(b.column(_).gather(rows, rows.length)),
    rows.length
  )

  private def firstAtLeast(rows: Array[Int], row: Long): Int =
    if row > Int.MaxValue then
      rows.length
    else
      val i = java.util.Arrays.binarySearch(rows, row.toInt)
      if i >= 0 then
        i
      else
        -i - 1

end IndexedTextFile

/** Files of a table next to each other in its order: one with a segment, or some without */
enum TextFiles:
  case Indexed(file: IndexedTextFile)
  case Unindexed(source: TableSource, files: Int)

/** Finds the text segments of a table's files */
object TextIndexLookup extends LogSupport:
  /**
    * The files of the L-Store table `source` for a search in `columns`, in the order of its rows.
    * None when it has no index of these columns with this tokenizer, or no file has a segment
    */
  def filesOf(
      source: TableSource,
      columns: Seq[String],
      analyzer: TextAnalyzer
  ): Option[IndexedSeq[TextFiles]] =
    source match
      case t: LogTable if t.getClass == classOf[LogTable] =>
        settingsOf(t.properties, t.columns, columns, analyzer).flatMap { (settings, ids) =>
          // A scan reads a list of files by their paths
          val files = t.logFiles.sortBy(_.path)
          val parts = files.map(f => LogTableFiles.part(t.name, t.path, f, t.isOlder(f), t.columns))
          lookup(files, settings, ids)(i => (parts(i), parts(i), () => None)) { group =>
            t.over(group.map(files(_)))
          }
        }
      case t: DeletedLogTable if t.parts.forall(_.applied.isInstanceOf[FileDeletes]) =>
        settingsOf(t.properties, t.columns, columns, analyzer).flatMap { (settings, ids) =>
          lookup(t.parts.map(_.file._1), settings, ids)(i =>
            (t.parts(i), t.parts(i).base, () => t.parts(i).hiddenRows)
          ) { group =>
            t.withParts(group.map(t.parts(_)))
          }
        }
      case _ =>
        None

  private def settingsOf(
      properties: Map[String, String],
      table: Seq[LogColumn],
      columns: Seq[String],
      analyzer: TextAnalyzer
  ): Option[(TextIndexSettings, IndexedSeq[Int])] = TextIndexes
    .declared(properties)
    .filter(_.analyzer == analyzer)
    .flatMap { settings =>
      val ids = columns.flatMap(c => table.find(_.name == c).map(_.id)).toIndexedSeq
      Option.when(ids.size == columns.size && ids.forall(settings.columnIds.contains))(
        (settings, ids)
      )
    }

  private def lookup(
      files: IndexedSeq[DataFile],
      settings: TextIndexSettings,
      ids: IndexedSeq[Int]
  )(part: Int => (TableSource, LogPart | MappedLogPart, () => Option[BitSet]))(
      unindexed: IndexedSeq[Int] => TableSource
  ): Option[IndexedSeq[TextFiles]] =
    val storage  = files.headOption.map(f => storageOf(f.path))
    val segments =
      LogCatalog.parallelCalls(files.size)(i => segmentOf(storage.get, files(i), settings))
    Option.when(segments.exists(_.isDefined)) {
      val out              = IndexedSeq.newBuilder[TextFiles]
      val rest             = mutable.ArrayBuffer.empty[Int]
      def endGroup(): Unit =
        if rest.nonEmpty then
          out += TextFiles.Unindexed(unindexed(rest.toIndexedSeq), rest.size)
          rest.clear()
      files
        .indices
        .foreach { i =>
          segments(i) match
            case Some(s) =>
              endGroup()
              val (source, base, hidden) = part(i)
              out +=
                TextFiles.Indexed(IndexedTextFile(source, base, hidden(), s, ids.map(s.fieldOf)))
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

  // Opened segments by their absolute paths, the least recently used first. One stays right for as
  // long as it is kept, unless a rebuild writes its file again: reading it then fails a checksum
  private val opened      = mutable.LinkedHashMap.empty[String, TextSegment]
  private var openedBytes = 0L

  private def maxOpenedBytes: Long = math.min(SpillCompat.defaultThresholdBytes / 4, 1L << 30)

  private def segmentOf(
      storage: LogStorage,
      file: DataFile,
      settings: TextIndexSettings
  ): Option[TextSegment] = IndexFiles
    .pathOf(LogTable.dataPath(file.path), settings)
    .filter(_ => file.rows <= Int.MaxValue)
    .flatMap { path =>
      val key = s"${rootOf(file.path)}/${path}"
      synchronized {
        val s = opened.remove(key)
        s.foreach(opened(key) = _)
        s
      }.orElse {
          try
            val s = TextSegment.open(storage, path, settings)
            s.foreach(keep(key, _))
            s
          catch
            case e: WvletLangException if isDamaged(e) =>
              warn(s"Scanning ${file.path}, as its text index is damaged: ${e.getMessage}")
              None
        }
        .filter(_.rowCount == file.rows)
    }

  private def keep(key: String, s: TextSegment): Unit = synchronized {
    opened.remove(key).foreach(o => openedBytes -= o.retainedBytes)
    opened(key) = s
    openedBytes += s.retainedBytes
    while openedBytes > maxOpenedBytes && opened.size > 1 do
      val (oldest, segment) = opened.head
      opened.remove(oldest)
      openedBytes -= segment.retainedBytes
  }

  /** Has later searches open `s` again */
  def forget(s: TextSegment): Unit = synchronized {
    opened
      .find(_._2 eq s)
      .foreach { (key, _) =>
        opened.remove(key)
        openedBytes -= s.retainedBytes
      }
  }

  /** Runs the check of the files' sizes that a scan of the table starts with */
  def checkFiles(source: TableSource): Unit =
    source match
      case t: LogTable =>
        t.checkFiles()
      case t: DeletedLogTable =>
        t.checkFiles()
      case _ =>

  /** Forgets the opened segments, whose files may be written again */
  private[engine] def clear(): Unit = synchronized {
    opened.clear()
    openedBytes = 0
  }

  /** Whether reading a segment failed with `e` because its file is damaged or gone */
  def isDamaged(e: WvletLangException): Boolean = e.statusCode == StatusCode.CORRUPTED_LOG_RECORD

end TextIndexLookup
