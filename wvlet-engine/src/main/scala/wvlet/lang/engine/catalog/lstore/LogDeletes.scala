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
import wvlet.lang.engine.catalog.ColumnPartRange
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.ScanSplits
import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.catalog.TableRead
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.catalog.ValueCounts
import wvlet.lang.engine.catalog.WarehousePart
import wvlet.lang.engine.catalog.WarehouseTable
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.vector.*
import wvlet.uni.cloud.parquet.ParquetFilter

import java.util.BitSet
import scala.collection.mutable

/** The keys of one delete file, read with the table's current column types */
class DeleteKeys(val columns: Seq[String], val keys: DeleteKeySet):
  def size: Int = keys.size
  export keys.mark

/** Which rows of a data file a scan keeps, by the values of the key columns it reads */
trait RowFilter:
  /** Whether it keeps every row */
  def isEmpty: Boolean

  /** The key columns the filter reads */
  def columns: Seq[String]

  /** Whether it keeps each row of `b`, with the columns `names` */
  def kept(b: Batch, names: Seq[String]): Array[Boolean]

  /** The same filter reading key column `c` as `to(c)` */
  def renamed(to: String => String): RowFilter

/**
  * The delete files that apply to one data file, grouped by their key columns. A row is deleted
  * when its key columns equal a key of one of them
  */
case class AppliedDeletes(groups: Seq[(Seq[String], Seq[DeleteKeys])]) extends RowFilter:
  def isEmpty: Boolean = groups.isEmpty

  def columns: Seq[String] = groups.flatMap(_._1).distinct

  def renamed(to: String => String): AppliedDeletes = AppliedDeletes(
    groups.map((cs, ks) => (cs.map(to), ks))
  )

  /** Whether each row of `b` (with the columns `names`) is hidden */
  def hidden(b: Batch, names: Seq[String]): Array[Boolean] =
    val out = new Array[Boolean](b.size)
    groups.foreach { (cols, sets) =>
      val vecs = cols.map(c => b.column(names.indexOf(c))).toArray
      sets.foreach(_.mark(vecs, out))
    }
    out

  def kept(b: Batch, names: Seq[String]): Array[Boolean] =
    val mask = hidden(b, names)
    var i    = 0
    while i < mask.length do
      mask(i) = !mask(i)
      i += 1
    mask

end AppliedDeletes

/**
  * The rows of a data file whose visibility a transaction changed, from the delete files `before`
  * to `after`: with `hiddenNow`, the rows `after` hides and `before` doesn't (deletes), else the
  * rows `before` hides and `after` doesn't (inserts), as `hiddenBy` in `DeleteFiles.lean`
  */
case class ToggledRows(before: AppliedDeletes, after: AppliedDeletes, hiddenNow: Boolean)
    extends RowFilter:
  def isEmpty: Boolean                           = false
  def columns: Seq[String]                       = (before.columns ++ after.columns).distinct
  def renamed(to: String => String): ToggledRows = ToggledRows(
    before.renamed(to),
    after.renamed(to),
    hiddenNow
  )

  def kept(b: Batch, names: Seq[String]): Array[Boolean] =
    val (hb, ha) = (before.hidden(b, names), after.hidden(b, names))
    Array.tabulate(b.size)(i =>
      if hiddenNow then
        !hb(i) && ha(i)
      else
        hb(i) && !ha(i)
    )

/** `filter`, giving which rows of each batch it keeps to `seen` */
class SeenRows(filter: RowFilter, seen: Array[Boolean] => Unit) extends RowFilter:
  def isEmpty: Boolean                        = filter.isEmpty
  def columns: Seq[String]                    = filter.columns
  def renamed(to: String => String): SeenRows = SeenRows(filter.renamed(to), seen)

  def kept(b: Batch, names: Seq[String]): Array[Boolean] =
    val mask = filter.kept(b, names)
    seen(mask)
    mask

object AppliedDeletes:
  val none: AppliedDeletes = AppliedDeletes(Nil)

/**
  * Reads delete files' keys, each file once while its keys stay cached: a delete file never
  * changes. Scans that need the same file at once wait for one read of it
  */
class DeleteKeyCache(maxFiles: Int = 256):
  // A failed read is tried again by the next one that needs the keys
  private class Entry(read: () => Seq[DeleteKeys]):
    lazy val keys: Seq[DeleteKeys] = read()

  private type Entries[K] = mutable.LinkedHashMap[K, Entry]
  private val cache: Entries[String]        = mutable.LinkedHashMap.empty
  private val merging: Entries[Seq[String]] = mutable.LinkedHashMap.empty
  private val room                          = MergingKeySet.Room()

  /** The rows that these delete files were found to hide */
  val hiddenRows: HiddenRowCache = HiddenRowCache()

  private def cached[K](entries: Entries[K], max: Int, key: K)(
      read: => Seq[DeleteKeys]
  ): Seq[DeleteKeys] =
    val entry = synchronized {
      val e = entries.remove(key).getOrElse(Entry(() => read))
      entries(key) = e
      while entries.size > max do
        entries.remove(entries.head._1)
      e
    }
    entry.keys

  /** Names the keys of `d`, as columns of these types */
  private[lstore] def nameOf(d: LogDeleteFile): String =
    s"${d.file.path}:${d.keyColumns.map(_.dataType).mkString(",")}"

  /**
    * The keys of the delete files `ds`, which have the same key columns, as a [[MergingKeySet]]
    * that the scans of every data file under the same delete files share
    */
  def mergedKeysOf(location: String, ds: Seq[LogDeleteFile]): Seq[DeleteKeys] =
    if ds.size < 2 then
      ds.map(keysOf(location, _))
    else
      cached(merging, maxFiles, ds.map(nameOf)) {
        val sets = ds.map(keysOf(location, _))
        Seq(DeleteKeys(sets.head.columns, MergingKeySet(sets.map(_.keys), room)))
      }

  /** The keys of delete file `d` of the table at `location`, read by column id */
  def keysOf(location: String, d: LogDeleteFile): DeleteKeys =
    val path  = d.file.path
    val names = d.keyColumns.map(_.name)
    cached(cache, maxFiles, nameOf(d)) {
      val t = LogTable(
        LogTableVersion(
          path,
          location,
          IndexedSeq(d.file),
          d.keyColumns,
          Nil,
          Map.empty,
          olderFiles = Set(path)
        )
      )
      Seq(DeleteKeys(names, DeleteKeySet.of(LogDeletes.read(t, ScanSpec(columns = Some(names))))))
    }.head

end DeleteKeyCache

/**
  * The delete files that apply to one data file of the table at `location`, resolved and read
  * through `cache` when the file is scanned, and the keys `changed` after the table's version
  * ([[FreshTable]])
  */
class FileDeletes(
    location: String,
    cache: DeleteKeyCache,
    resolve: () => Seq[LogDeleteFile],
    val changed: Option[DeleteKeys] = None
) extends (() => AppliedDeletes):
  /** The delete files, or why the table's schema can't read them */
  lazy val files: Seq[LogDeleteFile] = resolve()

  def apply(): AppliedDeletes = applied(_.map(cache.keysOf(location, _)))

  /** The same deletes, with one [[MergingKeySet]] for the files of the same key columns */
  def merged: AppliedDeletes = applied(cache.mergedKeysOf(location, _))

  private def applied(keysOf: Seq[LogDeleteFile] => Seq[DeleteKeys]): AppliedDeletes =
    AppliedDeletes(
      files
        .groupBy(_.keyColumns)
        .toSeq
        .sortBy(_._1.map(_.id).mkString(","))
        .map((cols, ds) => cols.map(_.name) -> keysOf(ds)) ++ changed.map(k => k.columns -> Seq(k))
    )

  /** The key columns that hiding the file's rows reads; none when nothing hides any */
  def keyColumns: Seq[String] =
    (files.flatMap(_.keyColumns.map(_.name)) ++ changed.toSeq.flatMap(_.columns)).distinct

  /** These deletes, which also hide the rows of `keys` */
  def withChanged(keys: DeleteKeys): FileDeletes = FileDeletes(
    location,
    cache,
    () => files,
    Some(keys)
  )

  /** Where the rows that delete files hide are remembered */
  def hiddenRows: HiddenRowCache = cache.hiddenRows

  /** What the hidden rows of the data file at `path` are remembered by */
  def hiddenRowsKey(path: String): HiddenRowCache.Key = HiddenRowCache
    .Key
    .of(path, files.map(cache.nameOf))

  /**
    * Reads the delete files into the cache, from the `start`-th on, so that scans of one data
    * file's parts read different ones at the same time
    */
  def prefetch(start: Int): Unit = files
    .indices
    .foreach(k => cache.keysOf(location, files((start + k) % files.size)))

end FileDeletes

object LogDeletes:
  /** For tables without delete files */
  private[lstore] val noKeys: DeleteKeyCache = DeleteKeyCache(0)

  /**
    * The delete files that apply to data file `f` (with row `p`): those dated after its rows, and
    * with `pruning` (`lstore_delete_pruning`), only those whose key statistics overlap the file's
    */
  def applying(
      f: FileId,
      p: PartitionRow,
      deletes: Seq[(FileId, PartitionRow)],
      pruning: Boolean
  ): Seq[(FileId, PartitionRow)] = deletes.filter((d, dp) =>
    p.sinceOf(f) < d.seq && (!pruning || CatalogSemantics.mayHide(dp, p.file))
  )

  /** The batches of a scan, its parts read in parallel */
  private[lstore] def read(source: TableSource, spec: ScanSpec): Seq[Batch] =
    source.scanSplits(spec) match
      case Some(s) =>
        try
          TaskRunner
            .inParallel(TaskRunner.default, s.parts.size)(k => s.parts(k)().map(_.compact()).toList)
            .flatten
        finally s.close()
      case None =>
        source.scan(spec).map(_.compact()).toList

  /** The names of the key columns `ids` in the table's current schema, or why they can't be read */
  def keyNames(columns: Seq[LogColumn], ids: Seq[Int], table: String): Seq[LogColumn] = ids.map {
    id =>
      columns
        .find(_.id == id)
        .getOrElse(
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"${table} has a delete file of column ${id}, which its schema no longer has: " +
                "compact it with rewrite_files"
            )
        )
  }

  /**
    * The scan `spec` of a table of the columns `all` reading the columns `keys` too, and what turns
    * its batches into those of `spec` that a [[RowFilter]] keeps
    */
  def withKeys(
      spec: ScanSpec,
      all: Seq[String],
      keys: Seq[String]
  ): (ScanSpec, RowFilter => Batch => Batch) =
    val wanted   = spec.columns.getOrElse(all)
    val extra    = keys.filterNot(c => wanted.exists(_.equalsIgnoreCase(c)))
    val names    = wanted ++ extra
    val wantedAt = Array.range(0, wanted.size)
    (
      spec.copy(columns = Some(names)),
      filter =>
        val keyAt   = filter.columns.map(c => c -> names.find(_.equalsIgnoreCase(c)).get).toMap
        val renamed = filter.renamed(keyAt)
        b =>
          // Without the key columns first, so that their values aren't copied
          val read =
            if extra.isEmpty then
              b
            else
              b.select(wantedAt)
          if b.size == 0 || renamed.isEmpty then
            read
          else
            read.takeWhere(renamed.kept(b, names))
    )

  /** Scans `source` with the key columns `applied` reads, and keeps the rows it keeps */
  def scan(source: TableSource, spec: ScanSpec, applied: RowFilter): Iterator[Batch] =
    if applied.isEmpty then
      source.scan(spec)
    else
      val (read, keep) = withKeys(spec, source.schema.names, applied.columns)
      // Compacted, since callers that collect a whole scan would hold the hidden rows too
      source.scan(read).map(keep(applied)(_).compact())

end LogDeletes

/** One data file of an L-Store table, with the delete files that apply to it */
class DeletedLogPart(val base: LogPart, val applied: () => RowFilter) extends WarehousePart:
  override def name: String                          = base.name
  override def schema: Schema                        = base.schema
  override def filePath: String                      = base.filePath
  override def uniqueKeys: Seq[Seq[String]]          = base.uniqueKeys
  override def scan(spec: ScanSpec): Iterator[Batch] = LogDeletes.scan(base, spec, applied())

  /** The data file, and whether it holds other columns than the table's */
  def file: (DataFile, Boolean) = (base.file, base.isOlder)

  /** The rows that the delete files hide, by their number in the file; None when it hides none */
  lazy val hiddenRows: Option[BitSet] =
    val filter = applied()
    if filter.isEmpty then
      None
    else
      val names = filter.columns
      val out   = BitSet()
      var from  = 0
      base
        .scan(ScanSpec(columns = Some(names)))
        .foreach { b =>
          val kept = filter.kept(b, names)
          kept
            .indices
            .foreach(i =>
              if !kept(i) then
                out.set(from + i)
            )
          from += b.size
        }
      Option.when(!out.isEmpty)(out)

  /** The key columns that hiding its rows reads; none when no delete file applies to it */
  def keyColumns: Seq[String] =
    applied match
      case d: FileDeletes =>
        d.keyColumns
      case f =>
        f().columns

  /**
    * What turns the batches of the file's parts into the rows it keeps, by `keep`
    * ([[LogDeletes.withKeys]]), read when part `k` of them first needs it. With `merged`, the keys
    * of its delete files are one set. A part with `seen` gives it the rows it keeps
    */
  def hiding(
      keep: RowFilter => Batch => Batch,
      merged: Boolean
  ): (Int, Option[Array[Boolean] => Unit]) => Batch => Batch =
    lazy val filter =
      applied match
        case d: FileDeletes if merged =>
          d.merged
        case _ =>
          applied()
    lazy val hide = keep(filter)
    (k, seen) =>
      applied match
        case d: FileDeletes if d.files.size > 1 =>
          d.prefetch(k)
        case _ =>
      seen.fold(hide)(s => keep(SeenRows(filter, s)))

  /** Where the rows that its delete files hide are remembered; None when none applies to it */
  private[lstore] def hiddenRowCache: Option[HiddenRowCache] =
    applied match
      // The changed keys are of one statement
      case d: FileDeletes if d.files.nonEmpty && d.changed.isEmpty =>
        Some(d.hiddenRows)
      case _ =>
        None

  /** What they are remembered by, made on first use since it names every delete file */
  private[lstore] lazy val hiddenRowsKey: Option[HiddenRowCache.Key] =
    applied match
      case d: FileDeletes =>
        Some(d.hiddenRowsKey(base.filePath))
      case _ =>
        None

end DeletedLogPart

/**
  * A table of a [[LogWarehouse]] with delete files: its data files, each scanned with the delete
  * files that apply to it. `sizes` checks its files before the first scan.
  *
  * With `fileScans` (`lstore_delete_file_scans`), it plans and scans as a [[LogTable]] of its data
  * files does: with `catalogStats`, from the catalog's statistics, which describe the rows that
  * delete files hide too, so that row counts are upper bounds and value ranges may be wider than
  * the visible values. A scan skips files ([[pruned]]) and row groups by its filters, and each row
  * group is a part. Otherwise it reads every file whole, without statistics.
  *
  * With `hiddenRows` (`lstore_hidden_rows`), a scan reads no key columns of a file whose hidden
  * rows earlier scans found ([[HiddenRowCache]]).
  *
  * `whole` is the table before [[pruned]] left files out, and `opened` reads the same data files,
  * to share what it has read of their footers
  */
class DeletedLogTable(
    val name: String,
    val path: String,
    val schema: Schema,
    keys: Seq[Seq[String]],
    val properties: Map[String, String],
    val parts: IndexedSeq[DeletedLogPart],
    val columns: Seq[LogColumn],
    sizes: Option[LogTable.SizeCheck] = None,
    val fileScans: Boolean = true,
    val catalogStats: Boolean = true,
    whole: Option[DeletedLogTable] = None,
    parallelOpen: Boolean = false,
    mergedKeys: Boolean = true,
    hiddenRows: Boolean = true,
    override val read: Option[TableRead] = None,
    opened: Option[LogTable] = None
) extends WarehouseTable:
  override def hasNoFiles: Boolean          = false
  override def uniqueKeys: Seq[Seq[String]] = keys

  private lazy val sizeCheck: LogTable.SizeCheck = sizes.getOrElse(
    LogTable.SizeCheck(name, parts.map(_.file._1))
  )

  private[lstore] def checkSizes(): Unit = sizeCheck.run()

  // The data files with the rows that delete files hide
  private lazy val files: LogTable = opened.getOrElse(
    LogTable(
      LogTableVersion(
        name,
        path,
        parts.map(_.base.file),
        columns,
        keys,
        properties,
        catalogStats,
        sizes = Some(sizeCheck),
        olderFiles = parts.map(_.base).filter(_.isOlder).map(_.filePath).toSet,
        parallelOpen = parallelOpen,
        written =
          parts.map(_.base).filter(_.written.nonEmpty).map(p => p.filePath -> p.written).toMap
      )
    )
  )

  /** The tasks of a distributed query share this table ([[LogTable.sharePlanning]]) */
  private[catalog] def sharePlanning(): Unit =
    if fileScans then
      files.sharePlanning()

  private def like(
      parts: IndexedSeq[DeletedLogPart] = parts,
      fileScans: Boolean = fileScans,
      catalogStats: Boolean = catalogStats,
      mergedKeys: Boolean = mergedKeys,
      hiddenRows: Boolean = hiddenRows,
      sizes: Option[LogTable.SizeCheck] = sizes,
      whole: Option[DeletedLogTable] = None,
      opened: Option[LogTable] = None
  ): DeletedLogTable = DeletedLogTable(
    name,
    path,
    schema,
    keys,
    properties,
    parts,
    columns,
    sizes,
    fileScans,
    catalogStats,
    whole,
    parallelOpen,
    mergedKeys,
    hiddenRows,
    read,
    opened
  )

  /** This table without the rows of `keys`, which can only be in the files that `holds` accepts */
  private[lstore] def withoutKeys(keys: DeleteKeys, holds: DataFile => Boolean): DeletedLogTable =
    like(
      parts = parts.map { p =>
        p.applied match
          case d: FileDeletes if holds(p.file._1) =>
            DeletedLogPart(p.base, d.withChanged(keys))
          case _ =>
            p
      },
      sizes = Some(sizeCheck),
      opened = Some(files)
    )

  private lazy val withoutFileScans: DeletedLogTable = like(fileScans = false)
  // By `catalogStats`, `mergedKeys`, and `hiddenRows`
  private val variants = mutable.Map.empty[(Boolean, Boolean, Boolean), DeletedLogTable]

  /** This table as a planner with these optimizations on or off reads it */
  def planned(
      fileScans: Boolean,
      catalogStats: Boolean,
      mergedKeys: Boolean,
      hiddenRows: Boolean = true
  ): DeletedLogTable =
    val stats    = this.catalogStats && catalogStats
    val merge    = this.mergedKeys && mergedKeys
    val remember = this.hiddenRows && hiddenRows
    if !this.fileScans then
      this
    else if !fileScans then
      withoutFileScans
    else if (stats, merge, remember) == (this.catalogStats, this.mergedKeys, this.hiddenRows) then
      this
    else
      variants.synchronized {
        variants.getOrElseUpdate(
          (stats, merge, remember),
          like(catalogStats = stats, mergedKeys = merge, hiddenRows = remember)
        )
      }

  // Pruned tables by their files, so that a repeated query reuses one table's opened footers
  private val prunedTables = mutable.LinkedHashMap.empty[Seq[String], TableSource]

  /**
    * This table over only the data files whose catalog statistics can hold a row that `filter`
    * keeps, pruning from all files of the version every time ([[LogTable.pruned]])
    */
  def pruned(filter: ParquetFilter): TableSource =
    if !fileScans || !catalogStats then
      this
    else
      val all       = whole.getOrElse(this)
      val predicate = ColumnStatistics.ranges(
        filter,
        c => columns.find(_.name.equalsIgnoreCase(c)).map(c => (c.id, c.ptype))
      )
      val kept = all.parts.filter(p => CatalogSemantics.mayMatch(p.file._1, predicate))
      if kept.size == parts.size && kept.corresponds(parts)(_ eq _) then
        this
      else
        all.withParts(kept)

  private[lstore] def withParts(kept: IndexedSeq[DeletedLogPart]): TableSource =
    if kept.size == parts.size then
      this
    else
      prunedTables.synchronized {
        prunedTables.getOrElseUpdate(
          kept.map(_.filePath), {
            if prunedTables.size >= LogTable.MaxPrunedTables then
              prunedTables.remove(prunedTables.head._1)
            if kept.isEmpty then
              EmptyLogTable(name, path, schema, keys, properties)
            else
              like(parts = kept, sizes = Some(sizeCheck), whole = Some(this))
          }
        )
      }

  override def scan(spec: ScanSpec): Iterator[Batch] =
    sizes.foreach(_.run())
    parts.iterator.flatMap(_.scan(spec))

  override def canSplit: Boolean = fileScans || parts.size > 1

  override def scanSplits(spec: ScanSpec): Option[ScanSplits] =
    sizes.foreach(_.run())
    (
      if fileScans then
        rowGroupSplits(spec)
      else
        None
    ) match
      case Some(s) if s.parts.size > 1 =>
        Some(s)
      case Some(s) =>
        s.close()
        None
      case None =>
        Option.when(parts.size > 1)(ScanSplits(parts.map(p => () => p.scan(spec)), () => ()))

  /**
    * One part per row group that the filters don't skip; None when the files don't open one by one
    */
  private def rowGroupSplits(spec: ScanSpec): Option[ScanSplits] =
    val paths   = parts.map(_.filePath)
    val keyed   = parts.map(_.keyColumns)
    val records = mutable.ListBuffer.empty[() => Unit]
    // A row filter leaves rows out before their positions count
    val remembers        = hiddenRows && spec.rowFilter.isEmpty
    val (known, unkeyed) =
      if remembers then
        knownHiddenRows(spec, paths, records)
      else
        (Map.empty[Int, Map[Int, HiddenRows]], None)
    // A scan per set of key columns, so that files without deletes don't read any
    val scans = parts
      .indices
      .filterNot(known.contains)
      .map(keyed)
      .distinct
      .map { ks =>
        val (read, keep) =
          if ks.isEmpty then
            (spec, null)
          else
            LogDeletes.withKeys(spec, schema.names, ks)
        val splits = files.fileScanSplits(
          read,
          paths,
          i => !known.contains(i) && keyed(i) == ks,
          records += _
        )
        (splits, keep)
      }
    def close(): Unit = (scans.flatMap(_._1) ++ unkeyed).foreach(_.close())
    if scans.exists(_._1.isEmpty) then
      close()
      None
    else
      try
        def partsOf(splits: ScanSplits)(hide: Int => Option[Batch => Batch]) = splits
          .parts
          .indices
          .map { k =>
            val part = splits.parts(k)
            val read =
              hide(k) match
                case Some(h) =>
                  () => part().map(h)
                case None =>
                  part
            (splits.buckets(k), read, splits.rows(k), splits.bytes(k))
          }
        val keyedParts = scans.flatMap { (s, keep) =>
          val splits = s.get
          val hiding =
            if keep == null then
              Map.empty[Int, (Int, Option[Array[Boolean] => Unit]) => Batch => Batch]
            else
              splits.buckets.distinct.map(i => i -> parts(i).hiding(keep, mergedKeys)).toMap
          partsOf(splits) { k =>
            val i = splits.buckets(k)
            hiding
              .get(i)
              .map { hide =>
                val seen =
                  if remembers then
                    parts(i).hiddenRowCache.map(remember(_, parts(i), splits, k))
                  else
                    None
                // Read when the part runs: its first batch reads the delete files
                lazy val h = hide(k, seen)
                b => h(b)
              }
          }
        }
        val knownParts = unkeyed
          .toIndexedSeq
          .flatMap(s => partsOf(s)(k => Some(known(s.buckets(k))(s.groups(k)).visible)))
        val read = keyedParts ++ knownParts
        // Stable, so that each file's row groups stay in order
        val ordered = read.sortBy(_._1)
        // Fewer parts are read by `scan`, which counts them itself
        if ordered.size > 1 then
          records.foreach(_())
        Some(
          ScanSplits(
            ordered.map(_._2),
            () => close(),
            ordered.map(_._3),
            ordered.map(_._4),
            remote = (scans.flatMap(_._1) ++ unkeyed).exists(_.remote),
            exactRows = keyed.forall(_.isEmpty)
          )
        )
      catch
        case e: Throwable =>
          close()
          throw e
    end if

  end rowGroupSplits

  /** What puts the rows kept of part `k`, a whole row group, into `cache` */
  private def remember(
      cache: HiddenRowCache,
      part: DeletedLogPart,
      splits: ScanSplits,
      k: Int
  ): Array[Boolean] => Unit =
    kept =>
      if splits.groups.nonEmpty && kept.length == splits.rows(k) then
        part.hiddenRowsKey.foreach(cache.put(_, splits.groups(k), HiddenRows.of(kept)))

  /**
    * The hidden rows of the files for which earlier scans found those of every row group that
    * `spec` reads, by file and row group, and the parts that read these files without key columns
    */
  private def knownHiddenRows(
      spec: ScanSpec,
      paths: IndexedSeq[String],
      records: mutable.ListBuffer[() => Unit]
  ): (Map[Int, Map[Int, HiddenRows]], Option[ScanSplits]) =
    val held =
      parts
        .indices
        .flatMap { i =>
          for
            cache <- parts(i).hiddenRowCache
            if !cache.isEmpty
            key <- parts(i).hiddenRowsKey
            if cache.contains(key)
          yield i -> (cache, key)
        }
        .toMap
    if held.isEmpty then
      (Map.empty, None)
    else
      val found = mutable.ListBuffer.empty[() => Unit]
      files.fileScanSplits(spec, paths, held.contains, found += _) match
        case Some(all) =>
          val groups = all.buckets.zip(all.groups).groupMap(_._1)(_._2)
          val known  = held.flatMap { case (i, (cache, key)) =>
            cache.get(key, groups.getOrElse(i, Nil)).map(i -> _)
          }
          if known.size == held.size then
            records ++= found
            (known, Some(all))
          else
            all.close()
            val some =
              if known.isEmpty then
                None
              else
                files.fileScanSplits(spec, paths, known.contains, records += _)
            if some.isEmpty then
              (Map.empty, None)
            else
              (known, some)
        case None =>
          (Map.empty, None)

  end knownHiddenRows

  // Tables pruned to the same files of one version read the same rows
  override def key: Any =
    whole match
      case Some(w) =>
        (w, parts.map(_.filePath))
      case None =>
        this

  override def countsRows: Boolean                     = fileScans
  override def supportsFilter: Boolean                 = fileScans
  override def canFilterOn(column: String): Boolean    = fileScans && files.canFilterOn(column)
  override def supportsRowFilter: Boolean              = fileScans && files.supportsRowFilter
  override def canRowFilterOn(column: String): Boolean = fileScans && files.canRowFilterOn(column)
  override def canCompareRealsOn(column: String): Boolean =
    fileScans && files.canCompareRealsOn(column)

  override def supportsKeySetRowGroups: Boolean = fileScans && files.supportsKeySetRowGroups
  override def noNulls(column: String): Boolean = fileScans && files.noNulls(column)

  private def planned[A](stat: LogTable => Option[A]): Option[A] =
    if fileScans then
      stat(files)
    else
      None

  /** An upper bound: some of the rows may be deleted */
  override def estimatedRows: Option[Long]                         = planned(_.estimatedRows)
  override def columnRange(column: String): Option[(Long, Long)]   = planned(_.columnRange(column))
  override def realRange(column: String): Option[(Double, Double)] = planned(_.realRange(column))
  override def partRanges(column: String): Option[IndexedSeq[ColumnPartRange]] = planned(
    _.partRanges(column)
  )

  override def estimatedDistinct(column: String): Option[Double] = planned(
    _.estimatedDistinct(column)
  )

  override def valueCounts(column: String): Option[ValueCounts] = planned(_.valueCounts(column))
  override def keyRunLength(column: String): Option[Double]     = planned(_.keyRunLength(column))

  /** None when a part shows the rows that a change of delete files toggled ([[ToggledRows]]) */
  override def descriptor: Option[SourceDescriptor] =
    val described = parts.flatMap(p =>
      p.applied match
        case d: FileDeletes if d.changed.isEmpty =>
          val (file, older) = p.file
          Some(LogDataFile(file, older, d.files, p.base.written))
        case _ =>
          None
    )
    Option
      .when(described.size == parts.size)(
        LogTableFiles(
          name,
          path,
          columns,
          keys,
          described,
          described.size,
          catalogStats = fileScans && catalogStats,
          deletable = true,
          fileScans = fileScans,
          mergedKeys = mergedKeys,
          indexes = LogTableFiles.indexesOf(properties)
        )
      )
      .flatMap(LogTableFiles.descriptor)

  override def explainDetail(indent: Int): Option[String] = Some(
    whole.map(_.parts.size).filter(_ > parts.size) match
      case Some(n) =>
        s"${"  " * indent}catalog files: ${parts.size} of ${n}, with delete files"
      case None =>
        s"${"  " * indent}catalog files: ${parts.size}, with delete files"
  )

end DeletedLogTable
