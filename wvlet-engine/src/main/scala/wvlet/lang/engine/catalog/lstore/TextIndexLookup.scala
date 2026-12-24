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
import wvlet.uni.cloud.parquet.ParquetFile
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.log.LogSupport

import java.util.BitSet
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
                val at  = Array.tabulate(until - from)(i => (rows(from + i) - starts(g)).toInt)
                val few = IndexedTextFile.fewRows(p, f, g, groups(g).toInt, at, spec)
                few.getOrElse(IndexedTextFile.select(p.readRowGroup(f, g, spec), at))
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
  /**
    * A few integers that a filter looks for among many: most others fail the test of one bit
    *
    * @param sorted
    *   the distinct integers in ascending order, at least one
    */
  private class FewIntegers(sorted: Array[Long]) extends ParquetFilter.IntegerSet:
    private val shift = 64 - math.min(20, 38 - Integer.numberOfLeadingZeros(sorted.length))
    private val bits  = new Array[Long](1 << (58 - shift))
    sorted.foreach { v =>
      val s = slot(v)
      bits(s >>> 6) |= 1L << s
    }

    private inline def slot(v: Long): Int = ((v * 0x9e3779b97f4a7c15L) >>> shift).toInt

    override def contains(v: Long): Boolean =
      val s = slot(v)
      (bits(s >>> 6) & (1L << s)) != 0 && java.util.Arrays.binarySearch(sorted, v) >= 0

    override def min: Long = sorted.head
    override def max: Long = sorted.last

  /** How many integer columns [[fewRows]] tries */
  private val MaxKeyColumns = 3

  private def select(b: Batch, rows: Array[Int]): Batch = Batch(
    Array.tabulate(b.numColumns)(b.column(_).gather(rows, rows.length)),
    rows.length
  )

  /**
    * The rows `at` of a row group with `size` rows, without decoding the pages and strings of the
    * others: the Parquet reader takes no row numbers, but a filter on an integer column. This reads
    * such a column first, filters by the values it has in the rows, and picks these rows from the
    * others with one of the values. None when that wouldn't save much, or no column fits
    */
  private def fewRows(
      p: ParquetSource,
      f: ParquetFile,
      g: Int,
      size: Int,
      at: Array[Int],
      spec: ScanSpec
  ): Option[Batch] =
    val maxRows                      = size / 20
    val read                         = spec.columns.get
    def isInteger(t: PType): Boolean = t == PType.Int64 || t == PType.Int32
    val hasOthers = p.schema.fields.exists(c => read.contains(c.name) && !isInteger(c.ptype))
    if at.length > maxRows || !hasOthers then
      None
    else
      p.schema
        .fields
        .iterator
        .filter(c => isInteger(c.ptype))
        .take(MaxKeyColumns)
        .flatMap { c =>
          val keys = p.readRowGroup(f, g, ScanSpec(columns = Some(Seq(c.name)))).column(0)
          val values: Array[Long] =
            keys match
              case v: LongVec =>
                v.values
              case v: IntVec =>
                v.values.map(_.toLong)
              case v =>
                Array.tabulate(size)(i =>
                  if v.isNull(i) then
                    0L
                  else
                    v.get(i).asInstanceOf[Number].longValue
                )
          if at.exists(keys.isNull) then
            None
          else
            val wanted = FewIntegers(at.map(values(_)).distinct.sorted)
            // Where each of `at` is among the rows with one of the values
            val places = new Array[Int](at.length)
            var found  = 0
            var next   = 0
            var i      = 0
            while i < size && found <= maxRows do
              if wanted.contains(values(i)) && !keys.isNull(i) then
                if next < at.length && at(next) == i then
                  places(next) = found
                  next += 1
                found += 1
              i += 1
            Option.when(found <= maxRows)(
              select(
                p.readRowGroup(f, g, spec.copy(rowFilter = Some(ParquetFilter.In(c.name, wanted)))),
                places
              )
            )
        }
        .nextOption()
    end if

  end fewRows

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
