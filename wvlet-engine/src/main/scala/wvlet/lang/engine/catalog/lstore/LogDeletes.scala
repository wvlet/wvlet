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
import wvlet.lang.engine.catalog.ParquetFolder
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.ScanSplits
import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.catalog.ValueCounts
import wvlet.lang.engine.catalog.WarehousePart
import wvlet.lang.engine.catalog.WarehouseTable
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.vector.*
import wvlet.uni.cloud.parquet.ParquetFilter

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

object AppliedDeletes:
  val none: AppliedDeletes = AppliedDeletes(Nil)

/**
  * Reads delete files' keys, each file once while its keys stay cached: a delete file never
  * changes. Scans that need the same file at once wait for one read of it
  */
class DeleteKeyCache(maxFiles: Int = 256, maxMerged: Int = 8):
  // A failed read is tried again by the next one that needs the keys
  private class Entry(read: () => Seq[DeleteKeys]):
    lazy val keys: Seq[DeleteKeys] = read()

  private type Entries[K] = mutable.LinkedHashMap[K, Entry]
  private val cache: Entries[String]       = mutable.LinkedHashMap.empty
  private val merged: Entries[Seq[String]] = mutable.LinkedHashMap.empty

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

  private def nameOf(d: LogDeleteFile): String =
    s"${d.file.path}:${d.keyColumns.map(_.dataType).mkString(",")}"

  /**
    * The keys of the delete files `ds`, which have the same key columns, as one set, or as a set
    * per file when their types don't pack
    */
  def mergedKeysOf(location: String, ds: Seq[LogDeleteFile]): Seq[DeleteKeys] =
    if ds.size < 2 then
      ds.map(keysOf(location, _))
    else
      cached(merged, maxMerged, ds.map(nameOf)) {
        val sets = ds.map(keysOf(location, _))
        DeleteKeySet
          .merged(sets.map(_.keys))
          .fold(sets)(all => Seq(DeleteKeys(sets.head.columns, all)))
      }

  /** The keys of delete file `d` of the table at `location`, read by column id */
  def keysOf(location: String, d: LogDeleteFile): DeleteKeys =
    val path  = d.file.path
    val names = d.keyColumns.map(_.name)
    cached(cache, maxFiles, nameOf(d)) {
      val t = LogTable(
        path,
        location,
        IndexedSeq(d.file),
        d.keyColumns,
        Nil,
        Map.empty,
        olderFiles = Set(path)
      )
      Seq(DeleteKeys(names, DeleteKeySet.of(LogDeletes.read(t, ScanSpec(columns = Some(names))))))
    }.head

end DeleteKeyCache

/**
  * The delete files that apply to one data file of the table at `location`, resolved and read
  * through `cache` when the file is scanned
  */
class FileDeletes(location: String, cache: DeleteKeyCache, resolve: () => Seq[LogDeleteFile])
    extends (() => AppliedDeletes):
  /** The delete files, or why the table's schema can't read them */
  lazy val files: Seq[LogDeleteFile] = resolve()

  def apply(): AppliedDeletes = applied(_.map(cache.keysOf(location, _)))

  /** The same deletes with the keys of all files merged, for one lookup per row */
  def merged: AppliedDeletes = applied(cache.mergedKeysOf(location, _))

  private def applied(keysOf: Seq[LogDeleteFile] => Seq[DeleteKeys]): AppliedDeletes =
    AppliedDeletes(
      files
        .groupBy(_.keyColumns)
        .toSeq
        .sortBy(_._1.map(_.id).mkString(","))
        .map((cols, ds) => cols.map(_.name) -> keysOf(ds))
    )

  /**
    * Reads the delete files into the cache, from the `start`-th on, so that scans of one data
    * file's parts read different ones at the same time
    */
  def prefetch(start: Int): Unit = files
    .indices
    .foreach(k => cache.keysOf(location, files((start + k) % files.size)))

object LogDeletes:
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
class DeletedLogPart(val base: LogPart | MappedLogPart, val applied: () => RowFilter)
    extends WarehousePart:
  override def name: String                          = base.name
  override def schema: Schema                        = base.schema
  override def filePath: String                      = base.filePath
  override def uniqueKeys: Seq[Seq[String]]          = base.uniqueKeys
  override def scan(spec: ScanSpec): Iterator[Batch] = LogDeletes.scan(base, spec, applied())

  /** The data file, and whether it holds other columns than the table's */
  def file: (DataFile, Boolean) =
    base match
      case m: MappedLogPart =>
        (m.logFiles.head, true)
      case l: LogPart =>
        (l.file, false)

  /** The delete files that apply to it, when they are known without reading them */
  def deleteFiles: Seq[DataFile] =
    applied match
      case d: FileDeletes =>
        d.files.map(_.file)
      case _ =>
        Nil

  /** The key columns that hiding its rows reads; none when no delete file applies to it */
  def keyColumns: Seq[String] =
    applied match
      case d: FileDeletes =>
        d.files.flatMap(_.keyColumns.map(_.name)).distinct
      case f =>
        f().columns

  /**
    * What turns the batches of the file's parts into the rows it keeps, by `keep`
    * ([[LogDeletes.withKeys]]), read when part `k` of them first needs it. With `merged`, the keys
    * of its delete files are one set
    */
  def hiding(keep: RowFilter => Batch => Batch, merged: Boolean): Int => Batch => Batch =
    lazy val hide = keep(
      applied match
        case d: FileDeletes if merged =>
          d.merged
        case _ =>
          applied()
    )
    k =>
      applied match
        case d: FileDeletes if d.files.size > 1 =>
          d.prefetch(k)
        case _ =>
      hide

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
  * `whole` is the table before [[pruned]] left files out
  */
class DeletedLogTable(
    val name: String,
    val path: String,
    val schema: Schema,
    keys: Seq[Seq[String]],
    val properties: Map[String, String],
    val parts: IndexedSeq[DeletedLogPart],
    columns: Seq[LogColumn],
    sizes: Option[LogTable.SizeCheck] = None,
    val fileScans: Boolean = true,
    val catalogStats: Boolean = true,
    whole: Option[DeletedLogTable] = None,
    parallelOpen: Boolean = false,
    mergedKeys: Boolean = true
) extends WarehouseTable:
  override def hasNoFiles: Boolean          = false
  override def uniqueKeys: Seq[Seq[String]] = keys

  private lazy val sizeCheck: LogTable.SizeCheck = sizes.getOrElse(
    LogTable.SizeCheck(name, parts.map(_.file._1))
  )

  // The data files with the rows that delete files hide
  private lazy val files: LogTable = LogTable(
    name,
    path,
    parts.map(_.file._1),
    columns,
    keys,
    properties,
    catalogStats,
    sizes = Some(sizeCheck),
    olderFiles =
      parts
        .map(_.file)
        .collect { case (f, true) =>
          f.path
        }
        .toSet,
    parallelOpen = parallelOpen
  )

  /** The tasks of a distributed query share this table ([[ParquetFolder.sharedPlanning]]) */
  private[catalog] def sharePlanning(): Unit =
    if fileScans then
      files.folder match
        case Some(f: ParquetFolder) =>
          f.sharedPlanning = true
        case _ =>

  private def like(
      parts: IndexedSeq[DeletedLogPart] = parts,
      fileScans: Boolean = fileScans,
      catalogStats: Boolean = catalogStats,
      mergedKeys: Boolean = mergedKeys,
      sizes: Option[LogTable.SizeCheck] = sizes,
      whole: Option[DeletedLogTable] = None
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
    mergedKeys
  )

  private lazy val withoutFileScans: DeletedLogTable = like(fileScans = false)
  // By `catalogStats` and `mergedKeys`
  private val variants = mutable.Map.empty[(Boolean, Boolean), DeletedLogTable]

  /** This table as a planner with these optimizations on or off reads it */
  def planned(fileScans: Boolean, catalogStats: Boolean, mergedKeys: Boolean): DeletedLogTable =
    val stats = this.catalogStats && catalogStats
    val merge = this.mergedKeys && mergedKeys
    if !this.fileScans then
      this
    else if !fileScans then
      withoutFileScans
    else if stats == this.catalogStats && merge == this.mergedKeys then
      this
    else
      variants.synchronized {
        variants.getOrElseUpdate((stats, merge), like(catalogStats = stats, mergedKeys = merge))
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

  private def withParts(kept: IndexedSeq[DeletedLogPart]): TableSource =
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
    * The data files to read with the keys of their delete files merged: those that share several
    * delete files, when `splits` read enough of their rows to make up for merging the keys
    */
  private def filesToMerge(splits: Seq[ScanSplits]): Set[Int] =
    if !mergedKeys then
      Set.empty
    else
      splits
        .flatMap(s => s.buckets.zip(s.rows))
        .groupMapReduce(_._1)(_._2)(_ + _)
        .toSeq
        .collect {
          case (i, rows) if parts(i).deleteFiles.size > 1 =>
            (i, rows, parts(i).deleteFiles)
        }
        .groupBy(_._3)
        .collect {
          case (deletes, files)
              if files.map(_._2).sum >=
                DeletedLogTable.RowsPerMergedKey * deletes.map(_.rows).sum =>
            files.map(_._1)
        }
        .flatten
        .toSet

  /**
    * One part per row group that the filters don't skip; None when the files don't open one by one
    */
  private def rowGroupSplits(spec: ScanSpec): Option[ScanSplits] =
    val paths   = parts.map(_.filePath)
    val keyed   = parts.map(_.keyColumns)
    val records = mutable.ListBuffer.empty[() => Unit]
    // A scan per set of key columns, so that files without deletes don't read any
    val scans = keyed
      .distinct
      .map { ks =>
        val (read, keep) =
          if ks.isEmpty then
            (spec, null)
          else
            LogDeletes.withKeys(spec, schema.names, ks)
        (files.fileScanSplits(read, paths, i => keyed(i) == ks, records += _), keep)
      }
    def close(): Unit = scans.foreach(_._1.foreach(_.close()))
    if scans.exists(_._1.isEmpty) then
      close()
      None
    else
      try
        val merged = filesToMerge(scans.map(_._1.get))
        val read   = scans.flatMap { (s, keep) =>
          val splits = s.get
          val hiding =
            if keep == null then
              Map.empty[Int, Int => Batch => Batch]
            else
              splits.buckets.distinct.map(i => i -> parts(i).hiding(keep, merged(i))).toMap
          splits
            .parts
            .indices
            .map { k =>
              val i    = splits.buckets(k)
              val part = splits.parts(k)
              val rows = splits.rows(k)
              val size = splits.bytes(k)
              hiding.get(i) match
                case Some(h) =>
                  (i, () => part().map(h(k)), rows, size)
                case None =>
                  (i, part, rows, size)
            }
        }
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
            remote = scans.exists(_._1.get.remote),
            exactRows = keyed.forall(_.isEmpty)
          )
        )
      catch
        case e: Throwable =>
          close()
          throw e
    end if

  end rowGroupSplits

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
  override def supportsKeySetRowGroups: Boolean        = fileScans && files.supportsKeySetRowGroups
  override def noNulls(column: String): Boolean        = fileScans && files.noNulls(column)

  private def planned[A](stat: LogTable => Option[A]): Option[A] =
    if fileScans then
      stat(files)
    else
      None

  /** An upper bound: some of the rows may be deleted */
  override def estimatedRows: Option[Long]                       = planned(_.estimatedRows)
  override def columnRange(column: String): Option[(Long, Long)] = planned(_.columnRange(column))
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
        case d: FileDeletes =>
          val (file, older) = p.file
          Some(LogDataFile(file, older, d.files))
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
          fileScans = fileScans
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

object DeletedLogTable:
  // Rows a scan reads for each key of several delete files before it merges them. Merging costs
  // about as much per key as looking up a few rows in one more set
  private val RowsPerMergedKey = 2L
