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
package wvlet.lang.engine.catalog

import wvlet.lang.engine.udf.ScriptFunctions
import wvlet.lang.engine.udf.UserFunction
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.LayeredMap
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.compiler.remote.RemoteLocation
import wvlet.lang.engine.catalog.lstore.FooterIndex
import wvlet.lang.engine.catalog.lstore.LogDataFiles
import wvlet.lang.engine.exec.OperatorStats
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.exec.RemoteCall
import wvlet.lang.engine.exec.ScanDecodeBudget
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.lang.model.DataType
import wvlet.uni.cloud.parquet.*
import wvlet.uni.cloud.parquet.format.ColumnChunkMeta
import wvlet.uni.cloud.parquet.format.LogicalType
import wvlet.uni.cloud.parquet.format.PhysicalType
import wvlet.uni.cloud.parquet.format.RowGroupMeta
import wvlet.uni.cloud.parquet.format.TimeUnit

import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * Scan request pushed down to a table source. `filter` is implied by the query's own filter: a
  * source may use it to skip data that can't match (e.g. Parquet row groups by statistics), but
  * rows it returns are still filtered by the engine. `rowFilter` is exact: the source returns only
  * the rows it matches, and the engine doesn't evaluate it again. Only a source that
  * [[TableSource.supportsRowFilter]] gets one; its columns may be outside `columns`. With
  * `dictionaryCodes`, Parquet strings decoded from a dictionary carry their codes
  * ([[StrVec.codes]]). With `dictionaryEntries`, Parquet sources read such strings as their
  * dictionary entries only, without copying each row's bytes. With `lazyStrings` (and
  * `dictionaryCodes`), such vectors hold only the codes and their entries' strings, building the
  * per-row strings on first use ([[StrVec.ofEntries]]). With `decodeRunner`, a Parquet scan that
  * reads a single row group without a row filter decodes its columns as tasks of that runner
  * (`parallel_column_decode`); with `parallelStrings` too, the Strings of its PLAIN string columns
  * are built by row ranges as tasks of their own (`parallel_string_decode`). With
  * `plainStringBytes`, strings without a dictionary are held as their bytes ([[StrVec.ofBytes]]).
  * `keyFilters` are the build keys of hash joins above, given only to a source that
  * [[TableSource.takesKeyFilters]]: like `filter`, the source may return rows they reject, as may
  * it for `stringKeyFilters`, the string build keys over columns it
  * [[TableSource.takesStringKeys]]. With `flatFloatLists`, Parquet lists of FLOAT or DOUBLE are
  * held as [[FlatDoubles]]
  */
case class ScanSpec(
    columns: Option[Seq[String]] = None,
    filter: Option[ParquetFilter] = None,
    footerCache: Boolean = false,
    rowFilter: Option[ParquetFilter] = None,
    dictionaryCodes: Boolean = false,
    dictionaryEntries: Boolean = false,
    lazyStrings: Boolean = false,
    decodeRunner: Option[TaskRunner] = None,
    parallelStrings: Boolean = false,
    plainStringBytes: Boolean = false,
    keyFilters: Seq[KeyFilter] = Nil,
    stringKeyFilters: Seq[StringKeyFilter] = Nil,
    flatFloatLists: Boolean = false
):
  /** Whether a source may skip data by the spec */
  def isFiltered: Boolean =
    filter.nonEmpty || rowFilter.nonEmpty || keyFilters.nonEmpty || stringKeyFilters.nonEmpty

/**
  * The non-NULL build keys of a hash join over an integer or date (epoch days) column of a probe
  * scan: probe rows with other keys have no match. `keys` holds them in ascending order when the
  * build has at most [[KeyFilter.MaxKeys]] distinct keys the filter keeps exactly; otherwise only
  * their [min, max] range is known
  */
case class KeyFilter(column: String, min: Long, max: Long, keys: Option[IndexedSeq[Long]])

object KeyFilter:
  /** Up to how many build keys a remote probe query lists in `in (...)` */
  val MaxKeys: Int = 10000

  /**
    * Up to how many bytes of UTF-8 text, counting each key's quotes and separator, a remote probe
    * query lists as string keys: the inline limit of small-side shipping
    */
  val MaxStringBytes: Int = 256 * 1024

/**
  * The distinct non-NULL string build keys of a hash join over a string column of a probe scan, in
  * ascending order: probe rows with other keys have no match. Only builds with at most
  * [[KeyFilter.MaxKeys]] keys within [[KeyFilter.MaxStringBytes]] give one
  */
case class StringKeyFilter(column: String, keys: IndexedSeq[String])

/** A readable table: its columns and a batch iterator over the requested columns */
trait TableSource:
  def name: String
  def schema: Schema

  /** This source with more columns that have the text of CSV columns, or None if it isn't CSV */
  private[engine] def withTexts(texts: Seq[CsvText]): Option[TableSource] = None

  /** Batches with exactly the requested columns (all columns when not given), in that order */
  def scan(spec: ScanSpec): Iterator[Batch]

  /**
    * Whether a scan of no columns (`spec.columns` is empty) returns batches with the row counts
    * only, for less than the scan of one column costs (`row_count_scans`)
    */
  def countsRows: Boolean = false

  /** Whether `scan` uses `spec.filter` to skip data; otherwise the filter is ignored */
  def supportsFilter: Boolean = false

  /** Whether `spec.filter` may refer to this column */
  def canFilterOn(column: String): Boolean = supportsFilter

  /**
    * Whether `scan` reads only the key range or keys that `spec.filter` implies (an OLTP table), so
    * that the filter directly over its scan reaches it, over the columns [[canFilterOn]] accepts,
    * though it doesn't [[supportsFilter]] (`key_range_scans`). The engine still tests the rows
    */
  def takesKeyRanges: Boolean = false

  /**
    * Whether `scan` returns only the rows matching `spec.rowFilter`, decoding the other columns
    * only for those rows. A source without it never gets a row filter
    */
  def supportsRowFilter: Boolean = false

  /** Whether `spec.rowFilter` may compare this column, exactly as the engine compares its values */
  def canRowFilterOn(column: String): Boolean = false

  /**
    * Whether `column` is a floating-point column whose values the source's row filter compares as
    * the engine does by `<`, `<=`, and `=`
    */
  def canCompareRealsOn(column: String): Boolean = false

  /**
    * Whether `scan` uses [[ScanSpec.keyFilters]] over the columns [[canRowFilterOn]] accepts to
    * read fewer rows (a remote query lists the keys in its SQL), so that hash joins above give
    * their probe scans of this source their build keys (`remote_key_filters`, or
    * `keyed_join_filters` for a source that [[takesKeyRanges]]). The engine still tests the rows it
    * gets
    */
  def takesKeyFilters: Boolean = false

  /**
    * Whether `scan` reads fewer rows by [[ScanSpec.stringKeyFilters]] over this string column,
    * comparing it with each key so that every row equal to a key is returned
    * (`remote_string_key_filters`). Only for a source that [[takesKeyFilters]]
    */
  def takesStringKeys(column: String): Boolean = false

  /**
    * Whether `scan` uses `In` conjuncts of `spec.filter` over a set of keys to skip the parts (row
    * groups, or files of other partition values) holding none of them (`key_set_row_groups`), for
    * the columns [[canRowFilterOn]] accepts. Such conjuncts only skip parts: rows are still tested
    * by the engine
    */
  def supportsKeySetRowGroups: Boolean = supportsRowFilter

  /**
    * The [min, max] range of an integer (or date, in epoch days) column's non-null values, from
    * metadata only, for estimating how many rows a range condition keeps. None when unknown
    */
  def columnRange(column: String): Option[(Long, Long)] = None

  /** The min and max of a floating-point column, for estimates only: some of its rows may be NaN */
  def realRange(column: String): Option[(Double, Double)] = None

  /**
    * The [min, max] range of an integer (or date) column's non-null values in each part of the
    * source (Parquet row groups) holding any, with the part's row count, from metadata only. None
    * when unknown
    */
  def partRanges(column: String): Option[IndexedSeq[ColumnPartRange]] = None

  /**
    * The smallest and largest non-null values of a signed integer (or date) column of the rows a
    * scan without a filter returns now, exactly, for answering a query from metadata
    * (`footer_min_max`); [[columnRange]] and [[partRanges]] are estimates, which deletes, loose
    * bounds, or a rewritten file may make wider or stale. None when unknown or without such values
    */
  def exactRange(column: String): Option[(Long, Long)] = None

  /**
    * Whether the scan emits rows in non-decreasing order of integer (or date) column `column`
    * (NULLs anywhere), as the writer recorded, so that a merge join can read it without sorting
    */
  def sortedOn(column: String): Boolean = false

  /**
    * Whether the rows come sorted on `column` because the producers of a distributed exchange
    * sorted them for a merge join, so that merging them costs nothing a hash join would save
    */
  def mergeOrdered(column: String): Boolean = false

  /** Row count estimate for join ordering */
  def estimatedRows: Option[Long] = None

  /** Whether its rows are input of the query, not ones it made itself, as those of an exchange */
  def isInput: Boolean = true

  /**
    * The rows and decoded bytes that [[scan]] reads before it tests rows, to measure what a query
    * uses; None for what isn't known, as when the scan skips data by a filter
    */
  def scanned(spec: ScanSpec): (Option[Long], Option[Long]) =
    val mayFilter = supportsFilter || supportsRowFilter || takesKeyRanges || takesKeyFilters
    if mayFilter && spec.isFiltered then
      (None, None)
    else
      (estimatedRows, None)

  /**
    * Estimate of the number of distinct non-null values of a column, for join ordering. None when
    * unknown
    */
  def estimatedDistinct(column: String): Option[Double] = None

  /**
    * The distinct values of a string column in a sample of its rows, with their counts, for
    * estimating how many rows a condition over the column keeps. None when unknown
    */
  def valueCounts(column: String): Option[ValueCounts] = None

  /**
    * The mean number of consecutive rows sharing a column's value (NULL counting as a value) in a
    * sample of the rows in storage order, for estimating the groups of filtered rows: the lines of
    * an order share its customer and date, so a filter keeps or drops them together. None when
    * unknown
    */
  def keyRunLength(column: String): Option[Double] = None

  /**
    * Column sets declared unique (primary keys included), by column name: no two rows share the
    * values of all of a set's columns, except rows with a NULL among them ([[noNulls]]). Join
    * estimates read them, so a source that declares none of its keys is estimated as before; a
    * source declaring some is taken to declare all of them
    */
  def uniqueKeys: Seq[Seq[String]] = Nil

  /**
    * Whether the column is known to hold no NULL, by the data's statistics, never by a declaration,
    * which not every write checks. A declared unique key may hold several NULLs, as they never
    * collide in a unique constraint
    */
  def noNulls(column: String): Boolean = false

  /** Foreign keys declared for this source (recorded; join estimates don't read them yet) */
  def foreignKeys: Seq[ForeignKey] = Nil

  /** EXPLAIN lines of what a scan of this source reads, nested above the scan (at `indent`) */
  def explainDetail(indent: Int): Option[String] = None

  /** Whether [[scanSplits]] may cut a scan into parts */
  def canSplit: Boolean = false

  /**
    * The scan cut into parts that can be read independently and concurrently (e.g. Parquet row
    * groups), whose batches in part order are the batches of `scan(spec)`. None when the source
    * can't split, or the scan has a single part
    */
  def scanSplits(spec: ScanSpec): Option[ScanSplits] = None

  /**
    * The scan of a source held in memory as one batch, cut into at most `parts` row ranges, for
    * pipelines whose per-row work is large (`slice_single_batch_probes`). None for other sources
    */
  def sliceSplits(spec: ScanSpec, parts: Int): Option[ScanSplits] = None

  /**
    * The N of an Iceberg `bucket[N]` partition of `column` that every file of the source has, so
    * that rows with equal values of the column are in files of the same bucket. None otherwise
    */
  def bucketCount(column: String): Option[Int] = None

  /**
    * The scan cut into parts, even a single one or none, with the bucket of `column` that each part
    * holds ([[ScanSplits.buckets]]); None when [[bucketCount]] of the column is None
    */
  def bucketSplits(spec: ScanSpec, column: String): Option[ScanSplits] = None

  /**
    * The identity of the data this source reads: sources with equal keys read the same rows, so
    * that plans over them can be shared. The source itself by default; sources created per
    * reference of the same file use their path
    */
  def key: Any = this

  /**
    * The values from which another process of the same build re-opens a source reading the same
    * data ([[SourceDescriptor.open]]). None for a source it can't re-open: data held in memory,
    * remote files without a pinned version, and sources that hold more than their path
    */
  def descriptor: Option[SourceDescriptor] = None

end TableSource

/**
  * Independently readable parts of a scan; `close` releases what the parts share. `rows` holds the
  * row count of each part when the source knows it (e.g. from Parquet row-group metadata), and is
  * empty otherwise. `bytes` holds the estimated bytes reading each part holds at once (a Parquet
  * row group's decode, [[ScanDecodeBudget.rowGroupBytes]]) when the source knows them, and is empty
  * otherwise. `remote` tells that reading a part waits for requests to another host. Without
  * `exactRows`, a part may return fewer rows than `rows` says. `groups` holds the number of each
  * part's row group in its file, for parts that are row groups of the files `buckets` tells
  */
case class ScanSplits(
    parts: IndexedSeq[() => Iterator[Batch]],
    close: () => Unit,
    rows: IndexedSeq[Long] = IndexedSeq.empty,
    bytes: IndexedSeq[Long] = IndexedSeq.empty,
    ranges: String => Option[IndexedSeq[Option[ColumnPartRange]]] = _ => None,
    buckets: IndexedSeq[Int] = IndexedSeq.empty,
    remote: Boolean = false,
    exactRows: Boolean = true,
    groups: IndexedSeq[Int] = IndexedSeq.empty
)

object ScanSplits:
  /**
    * One batch cut into at most `parts` row ranges of about equal size, as parts; None for a batch
    * of fewer than two rows
    */
  def slices(batch: Batch, parts: Int): Option[ScanSplits] =
    val n = math.min(parts, batch.size)
    Option.when(n > 1) {
      val bounds = IndexedSeq.tabulate(n + 1)(i => (batch.size.toLong * i / n).toInt)
      ScanSplits(
        // Positions into the batch, so that no column is copied until a range's pipeline reads it
        IndexedSeq.tabulate(n) { i =>
          val (from, size) = (bounds(i), bounds(i + 1) - bounds(i))
          () => Iterator.single(batch.take(Array.tabulate(size)(from + _), size))
        },
        () => (),
        IndexedSeq.tabulate(n)(i => (bounds(i + 1) - bounds(i)).toLong)
      )
    }

/** The [min, max] range of a column's non-null values in a part of a source, holding `rows` rows */
case class ColumnPartRange(min: Long, max: Long, rows: Long)

object ColumnPartRange:
  /** Whether each part's values are at most the next part's */
  def ascending(parts: IndexedSeq[ColumnPartRange]): Boolean = parts
    .indices
    .drop(1)
    .forall(i => parts(i - 1).max <= parts(i).min)

/** An in-memory table */
class MemTable(
    val name: String,
    val schema: Schema,
    batches: Seq[Batch],
    override val uniqueKeys: Seq[Seq[String]] = Nil
) extends TableSource:
  override def estimatedRows: Option[Long] = Some(batches.map(_.size.toLong).sum)

  // Whether each column asked about so far holds no NULL
  private val withoutNulls = java.util.concurrent.ConcurrentHashMap[String, Option[Boolean]]()

  override def noNulls(column: String): Boolean =
    val i = schema.names.indexOf(column)
    i >= 0 &&
    Option(withoutNulls.get(column))
      .flatten
      .getOrElse {
        val known = batches.forall { b =>
          val v = b.column(i)
          v.nulls == null || !(0 until b.size).exists(v.isNull)
        }
        withoutNulls.put(column, Some(known))
        known
      }

  def scan(spec: ScanSpec): Iterator[Batch] =
    spec.columns match
      case None =>
        batches.iterator
      case Some(cols) =>
        val idx = cols.map(c => schema.names.indexOf(c)).toArray
        batches.iterator.map(_.select(idx))

end MemTable

/**
  * A Parquet file, a directory of Parquet files (Hive partitions), or an Iceberg table. With
  * `footerCache`, planning reads (schema, row count, statistics) of a single file open it through
  * [[ParquetFooterCache]]; scans do when their [[ScanSpec]] says so. With `folderFiles`, a folder
  * of plain Parquet files is read as its files' single-file sources ([[ParquetFolder]],
  * `folder_file_scans`). With `datasetFiles`, a local Iceberg table is read file by file through
  * uni's dataset reader ([[DatasetFiles]], `dataset_file_scans`), and a folder's files may lack
  * some of its columns (schema evolution), read as NULLs. With `partitionRowFilters`, a folder of
  * Hive partitions read as its files takes a row filter, its partition-key conjuncts decided by
  * each file's values (`partition_row_filters`). With `files` ([[ParquetSource.ofFiles]]), the
  * source reads that fixed list of local files instead of what `path` lists. With `local`
  * ([[ParquetSource.pinned]]), it is one query's own source, which reads the versions of the local
  * files that the snapshot holds, or fails. With `binaryAsString`, a binary column without a string
  * annotation, as some older writers leave text, is read as text
  */
class ParquetSource(
    val name: String,
    val path: String,
    val footerCache: Boolean = false,
    val declaredKeys: Seq[Seq[String]] = Nil,
    val folderFiles: Boolean = true,
    val datasetFiles: Boolean = true,
    val partitionRowFilters: Boolean = true,
    val icebergRowGroups: Boolean = true,
    val s3: S3Settings = S3Settings.default,
    perQuery: Boolean = false,
    val files: Option[IndexedSeq[String]] = None,
    val remoteFileScans: Boolean = true,
    val parallelFooters: Boolean = false,
    private[catalog] val local: Option[LocalSnapshot] = None,
    val binaryAsString: Boolean = false
) extends TableSource:
  /**
    * Whether `path` is on https or an object store, read as [[RemoteFiles]] allows. A fixed list of
    * an L-Store database's files on an object store reads as a local list does, each file through
    * the database's store ([[ObjectDatabases]])
    */
  val isRemote: Boolean =
    RemoteAccess.isRemote(path) &&
      !files.exists(fs => fs.nonEmpty && fs.forall(ObjectDatabases.contains))

  // The version of a single remote file that this source reads, for its whole life
  private lazy val remoteFile: RemoteFile =
    if pinnedFile != null then
      // Its location, as the table's rule for its files resolved its name
      RemoteAccess.check(pinnedFile.location)
      pinnedFile
    else if pinnedBy == null then
      RemoteFiles.open(path, s3)
    else
      pinnedBy.remoteFile

  // The version of a data file of a remote dataset, which the dataset's table pinned for the query
  private var pinnedFile: RemoteFile = null

  // The listings of the query's snapshot of a remote glob that another process took
  private var knownListings: Seq[RemoteListing] = Nil

  // The version of a remote Iceberg table that another process opened
  private var knownTable: Option[RemoteTableVersion] = None

  // What the source reads within: its location, or the policy of that process
  private var within: RemoteAccessPolicy =
    if isRemote then
      RemoteAccess.within(path)
    else
      RemoteAccessPolicy.Open

  // The source whose version this one reads, when a query reads one file under several names
  private var pinnedBy: ParquetSource = null

  // The snapshot of a remote dataset that this source reads, for its whole life
  private lazy val queryTable: RemoteTable =
    if pinnedBy == null then
      RemoteTable(path, s3, remoteFileScans, knownListings, knownTable, within)
    else
      pinnedBy.queryTable

  /** The remote dataset, of this query's snapshot when this source is the query's own */
  private def openRemoteDataset(): ParquetDataset = ParquetSource.openRemoteDataset(
    path,
    if perQuery then
      queryTable
    else
      RemoteTable(path, s3, within = within)
  )

  /** This source, reading the version that `other` (of the same path) does */
  private[engine] def sharing(other: ParquetSource): ParquetSource =
    val s = ParquetSource(
      name,
      path,
      other.footerCache,
      declaredKeys,
      s3 = s3,
      perQuery = true,
      remoteFileScans = other.remoteFileScans,
      binaryAsString = binaryAsString
    )
    s.pinnedBy = other
    s

  /**
    * Two sources of the same path and different S3 endpoints, or different versions, aren't the
    * same data
    */
  override def key: Any =
    if isRemote && isSingleFile then
      ("parquet", remoteFile.cacheKey, remoteFile.version)
    else if isRemote then
      ("parquet", path, s3)
    else if files.isDefined then
      ("parquet", path, files.get)
    else
      ("parquet", path)

  // Subclasses hold more than these values (a catalog version's statistics, a warehouse)
  override def descriptor: Option[SourceDescriptor] =
    if isRemote && getClass == classOf[ParquetSource] then
      remoteDescriptor
    else
      localDescriptor

  // The versions that this query's source reads. Without a way to tell a later version, or for bytes
  // or credentials that only this process holds, the query stays here
  private def remoteDescriptor: Option[SourceDescriptor] =
    if !perQuery || s3.credentials.isDefined || HeldFiles.contains(path) ||
      ObjectDatabases.contains(path)
    then
      None
    else
      val loc = RemoteLocation.parse(path)
      def of(
          file: Option[ObjectVersion],
          listings: Seq[RemoteListing],
          table: Option[RemoteTableVersion]
      ) = SourceDescriptor.RemoteParquet(
        name,
        path,
        if loc.isHttp then
          S3Settings.default
        else
          RemoteS3.resolved(s3, Some(loc.host))
        ,
        footerCache,
        declaredKeys,
        file,
        listings,
        (within, RemoteAccess.policy) match
          case (p: RemoteAccessPolicy.AllowPrefixes, _) =>
            Some(p.paths)
          case (_, p: RemoteAccessPolicy.AllowPrefixes) =>
            Some(p.paths)
          case _ =>
            None
        ,
        table,
        binaryAsString
      )
      if isSingleFile then
        Option.when(remoteFile.version.isPinned)(of(Some(remoteFile.version), Nil, None))
      else if queryTable.isTable then
        // Reading the schema opens the table
        schema
        queryTable.openedVersion.map(v => of(None, Nil, Some(v)))
      else
        remoteFolder
          .flatMap(f => queryTable.listingsOf(f.listing.files.map(_._1)))
          .map(of(None, _, None))

  private def localDescriptor: Option[SourceDescriptor] =
    Option.when(
      getClass == classOf[ParquetSource] && !RemoteAccess.isRemote(path) &&
        !files.exists(_.exists(RemoteAccess.isRemote)) && local.forall(_.described.isDefined)
    ) {
      SourceDescriptor.Parquet(
        name,
        SourceDescriptor.absolute(path),
        files.map(_.map(SourceDescriptor.absolute)),
        footerCache,
        declaredKeys,
        folderFiles,
        datasetFiles,
        partitionRowFilters,
        icebergRowGroups,
        local.flatMap(_.described),
        binaryAsString
      )
    }

  /** Whether this source reads local files that [[pinned]] can hold to one version */
  private[engine] def isPinnable: Boolean = getClass == classOf[ParquetSource] && isUnpinnedLocal

  private[catalog] def isUnpinnedLocal: Boolean =
    !isRemote && !path.contains("://") && local.isEmpty

  /** The keys declared for the rows that `snapshot` holds, which its [[pinned]] source has */
  private[catalog] def keysOf(snapshot: LocalSnapshot): Seq[Seq[String]] = declaredKeys

  // The source that pinned gave last, reused with all it has read while its files stay the same
  @volatile
  private var lastPinned: ParquetSource = null

  /**
    * A source for one query that reads these local files at the versions they have now, whichever
    * process reads them, or fails (`distributed_local_versions`). This source itself for a table
    * that uni opens only from a file system, such as an Iceberg table with files outside its
    * location or a Delta table that lists `file:` URIs, and for a folder that holds links to
    * folders. Only this process then reads it
    */
  private[engine] def pinned(): ParquetSource =
    val last = lastPinned
    try
      val now =
        ParquetSource.withDatasetErrors(path) {
          if last == null then
            LocalSnapshot.of(path, files)
          else
            last.local.get.renewed()
        }
      if last != null && last.local.exists(_ eq now) then
        last
      else
        val s = copied(local = Some(now), declaredKeys = keysOf(now))
        lastPinned = s
        s
    catch
      // The snapshot's own error, that a file changed or is missing: without a snapshot, the files
      // would be read at no fixed version
      case e: WvletLangException if e.getCause == null =>
        throw e
      case e: Exception if ParquetSource.readsUnpinned(path) =>
        this

  /** This source, reading the versions that `other`, a [[pinned]] source of its path, does */
  private[engine] def pinnedAs(other: ParquetSource): ParquetSource =
    val keys = other.local.fold(declaredKeys)(keysOf)
    if name == other.name && keys == other.declaredKeys then
      other
    else
      copied(local = other.local, declaredKeys = keys)

  /** A file that this [[pinned]] source and `other` read at different versions */
  private[engine] def conflict(other: ParquetSource): Option[String] = local
    .zip(other.local)
    .flatMap(_.conflict(_))

  private def copied(
      folderFiles: Boolean = folderFiles,
      datasetFiles: Boolean = datasetFiles,
      partitionRowFilters: Boolean = partitionRowFilters,
      icebergRowGroups: Boolean = icebergRowGroups,
      local: Option[LocalSnapshot] = local,
      declaredKeys: Seq[Seq[String]] = declaredKeys
  ): ParquetSource = ParquetSource(
    name,
    path,
    footerCache,
    declaredKeys,
    folderFiles,
    datasetFiles,
    partitionRowFilters,
    icebergRowGroups,
    s3,
    files = files,
    parallelFooters = parallelFooters,
    local = local,
    binaryAsString = binaryAsString
  )

  /**
    * A source in a catalog outlives a query, and one of a remote file or table reads one version: a
    * query reads it through a source of its own
    */
  def forQuery(cacheFooters: Boolean, fileScans: Boolean = true): ParquetSource =
    if isRemote then
      ParquetSource(
        name,
        path,
        cacheFooters,
        declaredKeys,
        s3 = s3,
        perQuery = true,
        remoteFileScans = fileScans,
        binaryAsString = binaryAsString
      )
    else
      this

  // Keys of a sidecar file (`<name>.keys.json`, or `_keys.json` in a folder), read when first asked
  private lazy val sidecarKeys: TableKeys = TableKeys.forPath(path).over(schema.names)

  /** The keys given at registration, or else those of the data's sidecar key file */
  override def uniqueKeys: Seq[Seq[String]] =
    if declaredKeys.nonEmpty then
      declaredKeys
    else
      sidecarKeys.uniqueKeys

  override def foreignKeys: Seq[ForeignKey] = sidecarKeys.foreignKeys

  /** Whether `path` names one Parquet file, rather than a folder or a glob */
  val isSingleFile: Boolean =
    if files.isDefined then
      false
    else if isRemote then
      RemoteFiles.isSingleFile(path)
    else
      ParquetSource.isLocalFile(path)

  // When the folder was last listed (System.nanoTime), how long until it is listed again, its
  // listing, its files, and the ParquetSource.folderAppends it was listed at
  @volatile
  private var checkedFolder: (Long, Long, Option[FolderListing], Option[FolderFiles], Long) = null

  /** How many selections of a folder's row groups its scans share (for tests) */
  private[engine] def keptSelections: Int =
    folder match
      case Some(f: ParquetFolder) =>
        f.keptSelections
      case _ =>
        0

  /**
    * The files of a folder of Parquet files (plain, or Hive partitions), read as single-file
    * sources ([[ParquetFolder]], `folder_file_scans`), or of an Iceberg table, read one by one
    * through uni's dataset reader ([[DatasetFiles]], `dataset_file_scans`); None for a single file,
    * or a folder that uni's dataset reader reads. An Iceberg table is reopened whenever it is
    * listed again, since its deletes may change while its files don't. A source in a catalog
    * outlives a query, so the folder is listed again after [[ParquetSource.VersionRecheckNanos]],
    * or [[ParquetSource.FolderRecheckFactor]] times as long as listing it took if longer (TPC-DS
    * store_sales in 1823 date partitions takes ~125 ms to list), and its files are reopened only
    * when the listing changed
    */
  private[catalog] def folder: Option[FolderFiles] =
    if isRemote then
      remoteFolder
    else if local.isDefined then
      pinnedFolder
    else if files.isDefined then
      checkFiles()
      listedFiles
    else if !mayReadAsFiles then
      None
    else
      val now     = VersionClock.nanoTime()
      val checked = checkedFolder
      // Read before listing, so an append during the listing has the folder listed again
      val writes = ParquetSource.folderAppends.get()
      if checked != null && checked._5 == writes && now - checked._1 < checked._2 then
        checked._4
      else
        val start              = System.nanoTime()
        var took               = 0L
        val (listing, current) =
          try
            val (l, ds) = ParquetFolder.listing(path)
            took = System.nanoTime() - start
            if checked != null && checked._3.contains(l) && checked._4.forall(_.reusable) then
              ds.close()
              (Some(l), checked._4)
            else
              val f =
                try
                  openFiles(
                    l,
                    ds,
                    if checked == null then
                      None
                    else
                      checked._4
                  )
                catch
                  case e: Throwable =>
                    ds.close()
                    throw e
              if f.isEmpty then
                ds.close()
              // A replaced folder's dataset only picks files, and a local dataset's per-file
              // readers (withFiles) keep their own files open: no scan reads through it
              if checked != null then
                checked._4.foreach(_.close())
              (Some(l), f)
          catch
            case _: Exception =>
              (None, None)
        checkedFolder = (
          VersionClock.nanoTime(),
          math.max(ParquetSource.VersionRecheckNanos, ParquetSource.FolderRecheckFactor * took),
          listing,
          current,
          writes
        )
        current
      end if

  // A pinned source's files are listed and opened once
  private lazy val pinnedFolder: Option[FolderFiles] =
    if files.isDefined then
      listedFiles
    else if !mayReadAsFiles then
      None
    else
      try
        val (l, ds) = ParquetFolder.listing(openLocalDataset())
        openFiles(l, ds, None)
      catch
        // The scan reads through uni's dataset reader, and fails when a file has changed
        case _: Exception =>
          None

  /**
    * The files of a remote glob or Iceberg table of the query's own source (`remote_file_scans`),
    * listed once for the query and never again. A glob's files are read as a folder's single files,
    * their footers read in parallel. A table's files are a [[DatasetFiles]] split by the files' row
    * groups, whose footers are read only for the files that the manifests don't skip. None for a
    * single file, a held table, or a dataset that uni's reader reads as one stream
    */
  private lazy val remoteFolder: Option[FolderFiles] =
    if pinnedBy != null then
      pinnedBy.remoteFolder
    else if isSingleFile || !perQuery || !queryTable.readsFiles || HeldFiles.table(path).isDefined
    then
      None
    else
      val ds = openRemoteDataset()
      try
        val (l, _) = ParquetFolder.listing(ds)
        queryTable.expect(l.files)
        val f =
          if queryTable.isTable then
            DatasetFiles.open(
              l,
              ds,
              schema,
              Some(RemoteRowGroups(queryTable, ds, name, columnTypes, footerCache, binaryAsString)),
              binaryAsString
            )
          else if ds.tableProperties.isEmpty && l.files.nonEmpty &&
            l.files.forall((p, _) => RemoteFiles.isSingleFile(p))
          then
            val sources =
              RemoteCall.inParallel(l.files.map(_._1), RemoteTable.FooterParallelism) { p =>
                val s = ParquetSource.ofRemoteFile(
                  name,
                  p,
                  queryTable.file(p),
                  footerCache,
                  binaryAsString
                )
                // Its footer, read here in parallel rather than one by one when the folder opens
                s.columnTypes
                s
              }
            ParquetFolder.open(
              name,
              l,
              ds,
              footerCache,
              schema,
              columnTypes,
              evolved = datasetFiles,
              reuse = sources
            )
          else
            None
        if f.isEmpty then
          ds.close()
        f
      catch
        case e: Exception =>
          ds.close()
          throw RemoteFiles.datasetError(path, e)
      end try

  /**
    * Called before a fixed file list is opened; a catalog that records its files' sizes overrides
    * it to fail with a clear error before a footer of a truncated or missing file is read
    */
  protected def checkFiles(): Unit = ()

  // A fixed file list is listed and its files opened once, as a folder is
  private lazy val listedFiles: Option[FolderFiles] =
    if !folderFiles then
      None
    else
      try
        val (l, ds) = ParquetFolder.listing(openLocalDataset())
        val f       =
          try
            openListed(l, ds)
          catch
            case e: Throwable =>
              ds.close()
              throw e
        if f.isEmpty then
          ds.close()
        f
      catch
        case _: Exception if !mustReadAsFiles =>
          None

  /**
    * The files of a fixed file list's listing `l` as a folder's single files; a catalog that maps
    * each file's columns to the table's overrides it
    */
  private[catalog] def openListed(l: FolderListing, ds: ParquetDataset): Option[FolderFiles] =
    ParquetFolder.open(
      name,
      l,
      ds,
      footerCache,
      schema,
      columnTypes,
      datasetFiles,
      parallelFooters = parallelFooters,
      local = local
    )

  /**
    * Whether a fixed file list must be read file by file, failing rather than falling back to uni's
    * dataset reader, which matches columns by name
    */
  private[catalog] def mustReadAsFiles: Boolean = false

  /** The local dataset of the file list, or of what `path` lists */
  private def openLocalDataset(): ParquetDataset =
    files match
      case _ if local.isDefined =>
        ParquetSource.withDatasetErrors(path)(local.get.open())
      case Some(fs) =>
        checkFiles()
        ParquetSource.openFiles(fs)
      case None =>
        ParquetSource.openDataset(path)

  // Whether `path` may be a folder or table read file by file, decided without listing it
  private lazy val mayReadAsFiles: Boolean =
    !isSingleFile && (
      folderFiles && ParquetFolder.mayBePlain(path) ||
        datasetFiles && ParquetFolder.mayReadAsFiles(path)
    )

  /**
    * An Iceberg table's files read through `ds` file by file, or a plain or Hive-partitioned
    * folder's files as single-file sources. An Iceberg table read as plain files reuses
    * `previous`'s file sources (and their footers) when its listing is unchanged
    */
  private def openFiles(
      l: FolderListing,
      ds: ParquetDataset,
      previous: Option[FolderFiles]
  ): Option[FolderFiles] =
    if ParquetSource.isIcebergPath(path) then
      if !datasetFiles then
        None
      else
        // With iceberg_row_groups, files that read as plain files are a folder's single files;
        // their partition columns are in the files
        val plain =
          if icebergRowGroups && ds.files.nonEmpty && ds.files.forall(ds.readsAsPlainFile) then
            val listing = FolderListing(l.files)
            val reuse   =
              previous match
                case Some(p: ParquetFolder) if p.listing == listing =>
                  p.files
                case _ =>
                  IndexedSeq.empty
            // A footer the single-file reader can't open leaves the table to DatasetFiles
            try
              ParquetFolder.open(
                name,
                listing,
                ds,
                footerCache,
                schema,
                columnTypes,
                evolved = true,
                table = true,
                reuse,
                parallelFooters,
                local = local,
                binaryAsString = binaryAsString
              )
            catch
              case _: Exception =>
                None
          else
            None
        plain.orElse(DatasetFiles.open(l, ds, schema, None, binaryAsString))
    else if folderFiles && ds.tableProperties.isEmpty then
      // Files lacking some of the folder's columns only with dataset_file_scans
      ParquetFolder.open(
        name,
        l,
        ds,
        footerCache,
        schema,
        columnTypes,
        evolved = datasetFiles,
        parallelFooters = parallelFooters,
        local = local,
        binaryAsString = binaryAsString
      )
    else
      None

  /**
    * The top-level columns' names with their Parquet physical and logical types (a nested column's
    * engine type), which a folder's files must share to be read as single files
    */
  private[catalog] lazy val columnTypes: IndexedSeq[(String, Any)] =
    parquetSchema
      .fields
      .map {
        case p: ParquetField.Primitive =>
          (p.name, (p.physicalType, p.logicalType, p.isRepeated))
        case f =>
          (f.name, ParquetSource.columnPtypeOf(f))
      }
      .toIndexedSeq

  /** The same source, with nothing read yet: its folder may hold other columns and keys now */
  def reopened: ParquetSource = ParquetSource(
    name,
    path,
    footerCache,
    declaredKeys,
    folderFiles,
    datasetFiles,
    partitionRowFilters,
    icebergRowGroups,
    s3,
    perQuery,
    files,
    parallelFooters = parallelFooters,
    binaryAsString = binaryAsString
  )

  /** This source without `folderFiles`: a folder is read through uni's dataset reader */
  lazy val withoutFolderFiles: ParquetSource =
    if isSingleFile || isRemote || !folderFiles then
      this
    else
      copied(folderFiles = false)

  /** This source without `datasetFiles`: an Iceberg table is read through uni's dataset reader */
  lazy val withoutDatasetFiles: ParquetSource =
    if isSingleFile || isRemote || !datasetFiles then
      this
    else
      copied(datasetFiles = false)

  /** This source without `partitionRowFilters`: a partitioned folder takes no row filter */
  lazy val withoutPartitionRowFilters: ParquetSource =
    if isSingleFile || isRemote || !folderFiles || !partitionRowFilters then
      this
    else
      copied(partitionRowFilters = false)

  /**
    * This source without `icebergRowGroups`: an Iceberg table is read file by file through uni's
    * dataset reader even when its files read as plain files
    */
  lazy val withoutIcebergRowGroups: ParquetSource =
    if isSingleFile || isRemote || files.isDefined || !icebergRowGroups then
      this
    else
      copied(icebergRowGroups = false)

  /** Open the single file, through the footer cache when `cached` */
  private def openFile(cached: Boolean): ParquetFooterCache.Opened =
    FileErrors.naming(path) {
      if isRemote then
        remoteFile.open(cached)
      else
        def open() =
          if cached then
            ParquetFooterCache.open(path)
          else
            ParquetFooterCache.Opened(ParquetFooterCache.read(path), None, false)
        local.fold(open())(
          _.checked(filePath, (o: ParquetFooterCache.Opened) => o.file.close())(open())
        )
    }

  /**
    * What `body` reads of the single file. Every read of its data goes through here, so that a
    * [[pinned]] source never returns rows of another version
    */
  private def reading[A](body: => A): A =
    FileErrors.naming(path) {
      if isRemote then
        RemoteFiles.guardedFile(remoteFile.location)(body)
      else
        local.fold(body)(_.checked(filePath)(body))
    }

  // The single file as its snapshot names it
  private lazy val filePath: String = LocalSnapshot.absolute(path)

  private def rowGroup(f: ParquetFile, g: Int, options: ParquetReadOptions): ColumnBatch = reading(
    f.readRowGroup(g, options)
  )

  /** The footer key-value metadata of a single file; empty for a folder */
  private[catalog] lazy val keyValueMetadata: Map[String, String] =
    if isSingleFile then
      val f = openFile(footerCache).file
      try f.keyValueMetadata
      finally f.close()
    else
      Map.empty

  private[catalog] lazy val parquetSchema: ParquetSchema =
    if binaryAsString then
      ParquetSource.withStringBinaries(fileSchema)
    else
      fileSchema

  private lazy val fileSchema: ParquetSchema =
    if isSingleFile then
      val f = openFile(footerCache).file
      try f.schema
      finally f.close()
    else if isRemote && pinnedBy != null then
      pinnedBy.fileSchema
    else
      val ds =
        if isRemote then
          openRemoteDataset()
        else
          openLocalDataset()
      try
        if isRemote && perQuery then
          // uni reads every file's footer for a dataset's schema
          RemoteFiles.datasetSchema(path, s3, queryTable.listedVersions(ds))(ds.schema)
        else if isRemote then
          ds.schema
        else if local.isDefined then
          local.get.datasetSchema
        else
          ParquetFooterCache.datasetSchema(ds)(ds.schema)
      catch
        case e: Exception if isRemote =>
          throw RemoteFiles.datasetError(path, e)
      finally
        ds.close()

  lazy val schema: Schema = readSchema

  // Columns are read by name, so the second of two would have the first one's values
  private def checkedFields: IndexedSeq[ParquetField] =
    val fields = parquetSchema.fields
    val names  = fields.map(_.name)
    names
      .diff(names.distinct)
      .headOption
      .foreach(n => throw unreadable(s"has two columns named '${n}'"))
    fields.foreach(checkDecimals)
    fields

  // A damaged scale makes a value of millions of digits
  private def checkDecimals(f: ParquetField): Unit =
    f match
      case p: ParquetField.Primitive =>
        p.logicalType match
          case Some(LogicalType.Decimal(scale, precision))
              if scale < 0 || scale > PType.MaxDecimalScale || scale > precision =>
            throw unreadable(
              s"has a column '${p
                  .name}' of the type decimal(${precision}, ${scale}), which doesn't exist"
            )
          case _ =>
      case g: ParquetField.Group =>
        g.children.foreach(checkDecimals)

  private def unreadable(problem: String): WvletLangException = StatusCode
    .INVALID_ARGUMENT
    .newException(s"${RemoteFiles.display(path)} ${problem}")

  /** The columns, from the first file's footer */
  protected def readSchema: Schema = Schema(
    checkedFields.map { f =>
      val variant =
        f match
          case g: ParquetField.Group =>
            g.logicalType.contains(LogicalType.Variant)
          case _ =>
            false
      val narrow =
        f match
          case p: ParquetField.Primitive if !p.isRepeated =>
            p.logicalType
              .collect {
                case LogicalType.Integer(8, true) =>
                  "tinyint"
                case LogicalType.Integer(16, true) =>
                  "smallint"
                case LogicalType.Integer(8, false) =>
                  "utinyint"
                case LogicalType.Integer(16, false) =>
                  "usmallint"
                case LogicalType.Integer(32, false) =>
                  "uinteger"
              }
          case g if ParquetTypes.isUnsignedLongList(g) =>
            Some(Field.UnsignedLongs)
          case _ =>
            None
      Field(f.name, ParquetSource.columnPtypeOf(f), List(name), variant, narrow)
    }
  )

  /** The top-level columns' names and types, those of nested columns included */
  def columnDataTypes: IndexedSeq[(String, DataType)] =
    parquetSchema.fields.map(f => (f.name, ParquetTypes.dataTypeOf(f))).toIndexedSeq

  override def supportsFilter: Boolean = true

  /**
    * UINT64 columns are read as decimals, while uni compares their statistics as signed longs, so a
    * filter on them could skip row groups holding matching rows. UUID columns are read as their
    * text while their statistics hold the 16 bytes. uni has no predicate on bytes
    */
  override def canFilterOn(column: String): Boolean = parquetSchema
    .field(column)
    .forall {
      case p: ParquetField.Primitive =>
        !ParquetSource.isUnsignedLong(p) && !ParquetSource.isUuid(p) &&
        !ParquetSource.isInterval(p) && ParquetSource.ptypeOf(p) != PType.BinaryT
      case _ =>
        true
    }

  /**
    * Single files, and folders read as their files but schema-evolved ones (partitioned ones with
    * `partitionRowFilters`; an Iceberg table read file by file filters each file's rows through
    * uni's dataset reader); otherwise uni's dataset reader still filters rows after decoding them
    */
  override def supportsRowFilter: Boolean =
    isSingleFile ||
      folder.exists {
        case f: ParquetFolder =>
          f.rowFilters || (partitionRowFilters && f.partitionRowFilters)
        case f =>
          f.rowFilters
      }

  /**
    * A folder or Iceberg table too: uni skips each file's row groups by the row-group filter, and
    * the files whose partition value isn't in the set
    */
  override def supportsKeySetRowGroups: Boolean = true

  /**
    * Top-level primitive columns that uni's row filter compares as the engine compares their
    * values: signed integers, dates, booleans, MILLIS or MICROS timestamps (the engine floors NANOS
    * to micros, while uni would compare the nanos), and strings
    */
  override def canRowFilterOn(column: String): Boolean = parquetSchema
    .fields
    .find(_.name == column)
    .exists {
      case p: ParquetField.Primitive if !p.isRepeated =>
        (p.physicalType, p.logicalType) match
          case (PhysicalType.BOOLEAN, None) =>
            true
          case (PhysicalType.INT32 | PhysicalType.INT64, None) =>
            true
          case (PhysicalType.INT32 | PhysicalType.INT64, Some(LogicalType.Integer(_, true))) =>
            true
          case (PhysicalType.INT32, Some(LogicalType.Date)) =>
            true
          case (PhysicalType.INT64, Some(LogicalType.Timestamp(_, unit))) =>
            unit == TimeUnit.MILLIS || unit == TimeUnit.MICROS
          case (PhysicalType.BYTE_ARRAY, Some(LogicalType.String | LogicalType.Enum)) =>
            true
          case _ =>
            false
      case _ =>
        false
    }

  override def canCompareRealsOn(column: String): Boolean = parquetSchema
    .fields
    .find(_.name == column)
    .exists {
      case p: ParquetField.Primitive =>
        !p.isRepeated && p.logicalType.isEmpty &&
        (p.physicalType == PhysicalType.DOUBLE || p.physicalType == PhysicalType.FLOAT)
      case _ =>
        false
    }

  // Column statistics of the single file, summed over its row groups, read once per source
  private lazy val fileStatistics: Map[String, ColumnStatistics] =
    try
      val opened = openFile(footerCache)
      try opened.columnStatistics
      finally opened.file.close()
    catch
      case _: Exception =>
        Map.empty

  /**
    * From the file's column statistics, for signed integer and date columns (canFilterOn excludes
    * UINT64, whose statistics are ordered unsigned)
    */
  override def columnRange(column: String): Option[(Long, Long)] =
    def asLong(v: Any): Option[Long] =
      v match
        case i: Int =>
          Some(i.toLong)
        case l: Long =>
          Some(l)
        case d: java.time.LocalDate =>
          Some(d.toEpochDay)
        case _ =>
          None
    schema.fields.find(_.name == column).map(_.ptype) match
      case Some(PType.Int32 | PType.Int64 | PType.Date) if isSingleFile && canFilterOn(column) =>
        for
          s   <- fileStatistics.get(column)
          min <- s.min.flatMap(asLong)
          max <- s.max.flatMap(asLong)
        yield (min, max)
      case Some(PType.Int32 | PType.Int64 | PType.Date) if !isSingleFile =>
        folder.flatMap(_.columnRange(column))
      case _ =>
        None

  override def realRange(column: String): Option[(Double, Double)] =
    def asDouble(v: Any): Option[Double] =
      v match
        case d: Double =>
          Some(d)
        case f: Float =>
          Some(f.toDouble)
        case _ =>
          None
    if !canCompareRealsOn(column) then
      None
    else if !isSingleFile then
      folder.flatMap(_.realRange(column))
    else
      for
        s   <- fileStatistics.get(column)
        min <- s.min.flatMap(asDouble)
        max <- s.max.flatMap(asDouble)
      yield (min, max)

  // The row groups of the single file, read once per source
  private lazy val rowGroupMeta: IndexedSeq[format.RowGroupMeta] =
    try
      val opened = openFile(footerCache)
      try opened.file.rowGroups
      finally opened.file.close()
    catch
      case _: Exception =>
        IndexedSeq.empty

  /**
    * From the statistics of each row group, for the columns [[columnRange]] covers. Row groups
    * holding only nulls are left out; None when any other row group lacks statistics
    */
  override def partRanges(column: String): Option[IndexedSeq[ColumnPartRange]] =
    if columnRange(column).isEmpty then
      None
    else if !isSingleFile then
      folder.flatMap(_.partRanges(column))
    else
      groupRanges(column).map(_.flatten)

  /**
    * The range of `column` in each row group of the single file, None for a row group holding only
    * nulls; None when a row group lacks statistics or the column has no integer range
    */
  private[catalog] def groupRanges(column: String): Option[IndexedSeq[Option[ColumnPartRange]]] =
    parquetSchema.field(column) match
      case Some(p: ParquetField.Primitive)
          if rowGroupMeta.nonEmpty && columnRange(column).nonEmpty =>
        val n =
          p.physicalType match
            case PhysicalType.INT32 =>
              4
            case _ =>
              8
        // The bounds of UINT32 values from 2^31 on have the sign bit
        val isUnsignedInt               = p.logicalType.contains(LogicalType.Integer(32, false))
        def bound(b: Array[Byte]): Long =
          val v = DecimalStats.littleEndian(b, n)
          if isUnsignedInt then
            v & 0xffffffffL
          else
            v
        val ranges = rowGroupMeta.map { rg =>
          rg.columns
            .lift(p.columnIndex)
            .flatMap(ParquetSource.exactBounds(_, n))
            .map(_.map((min, max) => ColumnPartRange(bound(min), bound(max), rg.numRows)))
        }
        if ranges.exists(_.isEmpty) then
          None
        else
          Some(ranges.map(_.get))
      case _ =>
        None
    end match

  end groupRanges

  /**
    * From Parquet `sorting_columns`: every row group sorted by the column first, ascending, and the
    * row groups' ranges in order; for a folder, so is every file, and the files' ranges in order
    */
  override def sortedOn(column: String): Boolean =
    if !isSingleFile then
      folder.exists(_.sortedOn(column))
    else
      parquetSchema.field(column) match
        case Some(p: ParquetField.Primitive) if rowGroupMeta.nonEmpty =>
          rowGroupMeta.forall(
            _.sortingColumns.headOption.exists(c => c.columnIdx == p.columnIndex && !c.descending)
          ) && partRanges(column).exists(ColumnPartRange.ascending)
        case _ =>
          false

  /** By the null counts of every row group of the single file, or of every file of the folder */
  override def noNulls(column: String): Boolean =
    if isSingleFile then
      fileHasNoNulls(column)
    else
      folder.exists(_.noNulls(column))

  // From the footer of a local file as it is now, not as this source first read it: the file may
  // have been rewritten since
  private def fileHasNoNulls(column: String): Boolean =
    if isRemote then
      remoteNoNulls(column)
    else
      try
        val f = openFile(cached = true).file
        try ParquetSource.hasNoNulls(f, column)
        finally f.close()
      catch
        case _: Exception =>
          false

  /** From the footers: of the single file, or of every file of a folder read as its plain files */
  override def exactRange(column: String): Option[(Long, Long)] =
    if !isSingleFile then
      folder.flatMap(_.exactRange(column))
    else if isRemote then
      remoteRanges.get(column)
    else
      // As the file is now, as in fileHasNoNulls
      try
        val f = openFile(cached = true).file
        try ParquetSource.rangeOf(f, column)
        finally f.close()
      catch
        case _: Exception =>
          None

  // As remoteNoNulls
  private lazy val remoteRanges: Map[String, (Long, Long)] =
    val f = openFile(footerCache).file
    try schema.names.flatMap(c => ParquetSource.rangeOf(f, c).map(c -> _)).toMap
    finally f.close()

  // From the footer of the one version this source reads, opened once. A failure or a cancel is the
  // query's, and the next call reads again
  private lazy val remoteNoNulls: Set[String] =
    val f = openFile(footerCache).file
    try schema.names.filter(ParquetSource.hasNoNulls(f, _)).toSet
    finally f.close()

  override def estimatedRows: Option[Long] =
    if isSingleFile then
      fileRows
    else
      folder.flatMap(_.estimatedRows)

  private lazy val fileRows: Option[Long] =
    try
      if isSingleFile then
        val f = openFile(footerCache).file
        try Some(f.numRows)
        finally f.close()
      else
        None
    catch
      case _: Exception =>
        None

  /**
    * Integer and date columns: the width of the [min, max] range in the file statistics, at most
    * the non-null count. Strings of files up to [[ParquetSource.DistinctScanLimit]] rows: counted
    * by reading the column once, as DuckDB keeps distinct-count statistics for join ordering.
    * Estimates are cached per file version (see [[ParquetSource.MaxDistinctEntries]]); a file
    * [[ParquetFooterCache]] wouldn't cache is estimated once per source (a source lives for one
    * query)
    */
  override def estimatedDistinct(column: String): Option[Double] =
    cachedPerVersion(column, ParquetSource.DistinctStat)(computeDistinct(column))

  /**
    * Strings of a single file: counted in up to [[ParquetSource.ValueSampleRowGroups]] row groups
    * spread over the file, until [[ParquetSource.ValueSampleRows]] rows, and per Parquet dictionary
    * code where the pages are dictionary-encoded. None for a column with more than
    * [[ParquetSource.MaxSampleValues]] distinct values in the sample. Cached per file version as
    * [[estimatedDistinct]] is
    */
  override def valueCounts(column: String): Option[ValueCounts] =
    if !schema.fields.exists(f => f.name == column && f.ptype == PType.Str) then
      None
    else
      cachedPerVersion(column, ParquetSource.ValueCountsStat)(computeValueCounts(column))

  /**
    * Integer, date and string columns of a single file: measured in the row groups that
    * [[valueCounts]] samples. Cached per file version as [[estimatedDistinct]] is
    */
  override def keyRunLength(column: String): Option[Double] =
    if !schema
        .fields
        .exists(f =>
          f.name == column && (
            f.ptype == PType.Int32 || f.ptype == PType.Int64 || f.ptype == PType.Date ||
              f.ptype == PType.Str
          )
        )
    then
      None
    else
      cachedPerVersion(column, ParquetSource.RunLengthStat)(computeRunLength(column))

  /**
    * A statistic `stat` of `column`, computed once per file version and shared by the sources of
    * the file (an LRU per statistic, [[ParquetSource.MaxDistinctEntries]] distinct estimates and
    * [[ParquetSource.MaxValueCountsEntries]] value samples); a file [[ParquetFooterCache]] wouldn't
    * cache is computed once per source (a source lives for one query). A folder keeps them per
    * listing, and a remote one shares them by its [[folderStatPath]]
    */
  private def cachedPerVersion[A](column: String, stat: String)(compute: => Option[A]): Option[A] =
    var failed              = false
    def computed: Option[A] =
      val d =
        try
          compute
        catch
          case _: Exception =>
            failed = true
            None
      // A cancelled read gives no estimate: don't keep that for later queries
      QueryToken.check()
      d
    // Computed outside the cache's lock, so that a scan doesn't block other planners
    def shared(path: String, v: (Long, Long), keepsFailures: Boolean): Option[A] =
      ParquetSource.cachedStat(path, column, stat, v) match
        case Some(d) =>
          d.asInstanceOf[Option[A]]
        case None =>
          val d = computed
          if keepsFailures || !failed then
            ParquetSource.putStat(path, column, stat, v, d)
          d
    if !isSingleFile then
      folder.flatMap { f =>
        val path = folderStatPath
        // A failed read gives this query no estimate, and later ones read again
        f.cached(column, stat)(
          path.fold(computed)(shared(_, ParquetSource.FolderVersion, keepsFailures = false))
        )
      }
    else
      def perSource(d: => Option[A]): Option[A] = localStats
        .synchronized(localStats.getOrElseUpdate((column, stat), d))
        .asInstanceOf[Option[A]]
      fileVersion() match
        case None =>
          // A file whose rewrites can't be told apart: not shared with other queries
          perSource(computed)
        case Some(v) if isRemote =>
          // A query plans without what it couldn't read, and later ones read again
          perSource(shared(statPath, v, keepsFailures = false))
        case Some(v) =>
          shared(statPath, v, keepsFailures = true)

  end cachedPerVersion

  // What the statistics of a remote folder or table are cached under, which tells its files'
  // versions and who may read them ([[RemoteTable.contentKey]]); None when they aren't shared
  private lazy val folderStatPath: Option[String] =
    if pinnedBy != null then
      pinnedBy.folderStatPath
    else if !isRemote || !footerCache || !ParquetSource.sharedRemoteStatistics then
      // Without the footers kept, one read again may fail and leave a file out of an estimate
      None
    else
      try
        remoteFolder
          .flatMap(f => queryTable.contentKey(f.listing.files))
          .map(k => s"remote ${k} ${binaryAsString}")
      catch
        case _: Exception =>
          None

  // What the statistics of this file are cached under: a remote file's version is its ETag
  private lazy val statPath: String =
    if isRemote then
      s"${remoteFile.cacheKey} ${remoteFile.version.etag.getOrElse("")}"
    else
      path

  // The file version (None: not trusted) and when it was read (VersionClock)
  @volatile
  private var checkedVersion: (Long, Option[(Long, Long)]) = null

  /**
    * The version (size, last-modified) of the file, read again at most every
    * [[ParquetSource.VersionRecheckNanos]]: join ordering asks for estimates thousands of times per
    * query (TPC-DS q64, 18 joins), and a stat each time took most of the planning time. Read before
    * computing an estimate, so that the entry describes the file read or an older version
    */
  private def fileVersion(): Option[(Long, Long)] =
    val now     = VersionClock.nanoTime()
    val checked = checkedVersion
    if isRemote then
      val v = remoteFile.version
      Option.when(remoteFile.immutable || v.strongETag.isDefined)((v.size, 0L))
    else if local.isDefined then
      local
        .get
        .version(filePath)
        .filterNot(v => ParquetFooterCache.isRecentWrite(v.lastModified))
        .map(v => (v.size, v.lastModified))
    else if checked != null && now - checked._1 < ParquetSource.VersionRecheckNanos then
      checked._2
    else
      val v = ParquetFooterCache
        .fileVersion(path)
        .filterNot((_, mtime) => ParquetFooterCache.isRecentWrite(mtime))
      checkedVersion = (now, v)
      v

  // Estimates of a file without a trusted version, kept for this source only
  private val localStats = scala.collection.mutable.HashMap.empty[(String, String), Option[Any]]

  private def computeValueCounts(column: String): Option[ValueCounts] = ValueCounts.count(
    sampleColumn(column, ParquetSource.ValueSampleRowGroups),
    ParquetSource.MaxSampleValues
  )

  private def computeRunLength(column: String): Option[Double] =
    if isSingleFile then
      val f = openFile(footerCache).file
      try
        val groups = sampledGroups(f, ParquetSource.ValueSampleRowGroups)
        ColumnSample.meanOf(eachRowGroup(f, column, groups)(ColumnSample.runsOf))
      finally
        f.close()
    else
      ColumnSample.meanRunLength(sampleColumn(column, ParquetSource.ValueSampleRowGroups))

  /**
    * Column `column` of up to `samples` row groups spread over the file (or over a folder's files,
    * [[ParquetFolder.sampleColumn]]), string pages as dictionary codes where they are
    * dictionary-encoded
    */
  private[catalog] def sampleColumn(column: String, samples: Int): Iterator[Batch] =
    folder match
      case Some(d) =>
        d.sampleColumn(column, samples)
      case None =>
        val f = openFile(footerCache).file
        try eachRowGroup(f, column, sampledGroups(f, samples))(identity).iterator
        finally f.close()

  /** The single file's row group count */
  private[catalog] def rowGroupCount: Int = rowGroupMeta.size

  /** The rows of the single file's row group `g` */
  private[catalog] def rowGroupRows(g: Int): Long = rowGroupMeta(g).numRows

  /** Column `column` of the single file's row groups `groups`, read for sampling */
  private[catalog] def sampleRowGroups(column: String, groups: Seq[Int]): Iterator[Batch] =
    val f = openFile(footerCache).file
    try eachRowGroup(f, column, groups.toIndexedSeq)(identity).iterator
    finally f.close()

  /**
    * Up to `samples` row groups of `f` spread over it, until [[ParquetSource.ValueSampleRows]] rows
    */
  private def sampledGroups(f: ParquetFile, samples: Int): IndexedSeq[Int] =
    val groups = f.rowGroups
    val n      = groups.size
    val picks  = math.min(n, samples)
    // Spread over the file: generated and appended data is often ordered by a key
    val picked = (0 until picks).map(i => (i.toLong * n / picks).toInt).distinct
    val before = picked.scanLeft(0L)((rows, g) => rows + groups(g).numRows)
    picked.zip(before).takeWhile((_, rows) => rows < ParquetSource.ValueSampleRows).map(_._1)

  /** Reads `column` of a row group of `f` for its statistics */
  private def readSample(f: ParquetFile, column: String): Int => Batch =
    val spec                   = ParquetSource.sampleSpec(column)
    val (cols, types, options) = readOptions(spec)
    g =>
      ParquetSource.toBatch(
        rowGroup(f, g, options),
        cols,
        types,
        spec.dictionaryCodes,
        spec.lazyStrings,
        spec.plainStringBytes,
        spec.flatFloatLists
      )

  /**
    * `stat` of `column` in each of the row groups `groups` of `f`, decoding as many at once as fit
    * in the scans' budget (`parallel_column_samples`)
    */
  private def eachRowGroup[A](f: ParquetFile, column: String, groups: IndexedSeq[Int])(
      stat: Batch => A
  ): IndexedSeq[A] =
    val read = readSample(f, column)
    if ParquetSource.parallelSamples then
      val bytes = groups.map(g => ParquetSource.decodeBytes(f.rowGroups(g), Set(column)))
      ColumnSample
        .withinBudget(bytes, ScanDecodeBudget.process.capacityBytes)
        .flatMap(r =>
          TaskRunner.inParallel(TaskRunner.default, r.size)(i => stat(read(groups(r(i)))))
        )
    else
      groups.map(g => stat(read(g)))

  /** The distinct strings of `column`, in every row */
  private def distinctStrings(column: String): Int =
    if isSingleFile then
      val f = openFile(footerCache).file
      try
        val parts =
          eachRowGroup(f, column, f.rowGroups.indices) { b =>
            val seen = ColumnSample.StringHashes()
            seen.addAll(b.column(0), b.size)
            seen
          }
        parts
          .reduceOption { (a, b) =>
            a.addAll(b)
            a
          }
          .map(_.size)
          .getOrElse(0)
      finally
        f.close()
    else
      val spec = ParquetSource.sampleSpec(column).copy(footerCache = footerCache)
      Option
        .when(isRemote && ParquetSource.parallelSamples)(scanSplits(spec))
        .flatten
        .fold(ColumnSample.distinctStrings(scan(spec)))(distinctInParts)

  /** The distinct strings of `splits`, reading as many parts at once as footers are */
  private def distinctInParts(splits: ScanSplits): Int =
    try
      val seen  = ColumnSample.StringHashes()
      val bytes =
        if splits.bytes.isEmpty then
          splits.parts.map(_ => 0L)
        else
          splits.bytes
      ColumnSample
        .withinBudget(bytes, ScanDecodeBudget.process.capacityBytes)
        .foreach { r =>
          RemoteCall
            .inParallel(r, RemoteTable.FooterParallelism) { i =>
              val part = ColumnSample.StringHashes()
              splits.parts(i)().foreach(b => part.addAll(b.column(0), b.size))
              part
            }
            .foreach(seen.addAll)
        }
      seen.size
    finally
      splits.close()

  private def computeDistinct(column: String): Option[Double] =
    if !isSingleFile then
      // A folder read as its files: their null counts aren't summed, so every row counts
      folder
        .flatMap(_.partitionDistinct(column))
        .orElse(estimatedRows.flatMap(rows => distinctOf(column, rows, rows.toDouble)))
    else
      val opened = openFile(footerCache)
      val f      = opened.file
      try
        val rows    = f.numRows
        val stats   = opened.columnStatistics.get(column)
        val nonNull = stats.flatMap(_.numNulls).map(n => rows - n).getOrElse(rows).toDouble
        distinctOf(column, rows, nonNull)
      finally
        f.close()

  /** [[estimatedDistinct]] of a column of `rows` rows, `nonNull` of them not null */
  private def distinctOf(column: String, rows: Long, nonNull: Double): Option[Double] =
    schema.fields.find(_.name == column).map(_.ptype) match
      case Some(PType.Int32 | PType.Int64 | PType.Date) =>
        columnRange(column).map((min, max) => math.min(nonNull, max.toDouble - min.toDouble + 1))
      case Some(PType.Str) if rows <= ParquetSource.DistinctScanLimit =>
        Some(math.max(1.0, distinctStrings(column).toDouble))
      case _ =>
        None

  private def readOptions(spec: ScanSpec): (Seq[String], Seq[PType], ParquetReadOptions) =
    ParquetSource.readOptions(schema, spec, binaryAsString)

  override def canSplit: Boolean = isSingleFile || folder.isDefined

  // uni takes the row counts from the footers
  override def countsRows: Boolean = true

  override def bucketCount(column: String): Option[Int] =
    if isSingleFile then
      None
    else
      folder.flatMap(_.bucketCount(column))

  override def bucketSplits(spec: ScanSpec, column: String): Option[ScanSplits] =
    if isSingleFile then
      None
    else
      folder.flatMap(_.bucketSplits(spec, column))

  /**
    * The parts of [[scanSplits]] of the files whose path `keep` accepts, even a single one or none,
    * with each part's position in `paths` as its bucket. None when the files aren't read one by
    * one. `record` gets what counts the row groups as read
    */
  private[catalog] def fileScanSplits(
      spec: ScanSpec,
      paths: IndexedSeq[String],
      keep: Int => Boolean,
      record: (() => Unit) => Unit
  ): Option[ScanSplits] =
    folder match
      case Some(f: ParquetFolder) =>
        f.splitsOfFiles(spec, paths, keep, record)
      case _ =>
        None

  /** One part per row group the filter doesn't skip (in every file of a [[folder]]) */
  override def scanSplits(spec: ScanSpec): Option[ScanSplits] =
    if !isSingleFile then
      folder.flatMap(_.scanSplits(spec))
    else
      val (cols, types, options) = readOptions(spec)
      val f                      = openFile(spec.footerCache).file
      val groups                 =
        try
          reading(ParquetSource.selectRowGroups(f, spec, options))
        catch
          case e: Throwable =>
            f.close()
            throw e
      if groups.size <= 1 then
        f.close()
        None
      else
        val parts = groups.map { g => () =>
          Iterator.single(
            ParquetSource.toBatch(
              rowGroup(f, g, options),
              cols,
              types,
              spec.dictionaryCodes,
              spec.lazyStrings,
              spec.plainStringBytes,
              spec.flatFloatLists
            )
          )
        }
        val meta = f.rowGroups
        val read = cols.toSet
        ParquetSource.recordRead(f, groups, read)
        Some(
          ScanSplits(
            parts,
            () => f.close(),
            groups.map(g => meta(g).numRows),
            groups.map(g => ParquetSource.decodeBytes(meta(g), read)),
            column => groupRanges(column).map(rs => groups.map(rs)),
            remote = isRemote
          )
        )
      end if

  // Selects the row groups again only when their footer is at hand
  override def scanned(spec: ScanSpec): (Option[Long], Option[Long]) =
    if isSingleFile && spec.isFiltered && spec.footerCache then
      val groups = selectedRowGroups(spec)
      (Some(groups.map(_._2).sum), Some(groups.map(_._3).sum))
    else
      super.scanned(spec)

  /**
    * The single file's row groups that `spec` doesn't skip, with their row counts and estimated
    * decode bytes ([[ParquetSource.decodeBytes]])
    */
  private[catalog] def selectedRowGroups(spec: ScanSpec): IndexedSeq[(Int, Long, Long)] =
    val f = openForScan(spec)
    try
      val meta              = f.rowGroups
      val (cols, _, option) = readOptions(spec)
      val read              = cols.toSet
      reading(ParquetSource.selectRowGroups(f, spec, option)).map(g =>
        (g, meta(g).numRows, ParquetSource.decodeBytes(meta(g), read))
      )
    finally
      f.close()

  /** [[ParquetSource.recordRead]] of the row groups that [[selectedRowGroups]] returned */
  private[catalog] def recordRead(spec: ScanSpec, groups: Seq[(Int, Long, Long)]): Unit =
    if OperatorStats.isCounting then
      val f = openForScan(spec)
      try ParquetSource.recordRead(f, groups.map(_._1), readOptions(spec)._1.toSet)
      finally f.close()

  /** The single file, opened for a scan with `spec` */
  def openForScan(spec: ScanSpec): ParquetFile = openFile(spec.footerCache).file

  /**
    * Row group `g` of `f` (this single file), read with `spec`: all of its rows, or those at the
    * `positions` in the file, in the file's order
    */
  def readRowGroup(
      f: ParquetFile,
      g: Int,
      spec: ScanSpec,
      positions: Option[IndexedSeq[Long]] = None
  ): Batch =
    val (cols, types, options) = readOptions(spec)
    ParquetSource.toBatch(
      rowGroup(f, g, options.copy(rowPositions = positions)),
      cols,
      types,
      spec.dictionaryCodes,
      spec.lazyStrings,
      spec.plainStringBytes,
      spec.flatFloatLists
    )

  def scan(spec: ScanSpec): Iterator[Batch] =
    val (cols, types, options)       = readOptions(spec)
    def batch(b: ColumnBatch): Batch = ParquetSource.toBatch(
      b,
      cols,
      types,
      spec.dictionaryCodes,
      spec.lazyStrings,
      spec.plainStringBytes,
      spec.flatFloatLists
    )
    if isSingleFile then
      val f                   = openFile(spec.footerCache).file
      val it: Iterator[Batch] =
        try
          if OperatorStats.isCounting then
            ParquetSource.recordRead(f, ParquetSource.selectRowGroups(f, spec, options), cols.toSet)
          parallelDecode(f, spec, cols, options) match
            case Some(b) =>
              Iterator.single(b)
            case None if spec.filter.exists(DecimalStats.hasDecimalCompare(_, f.schema)) =>
              // Read only the row groups the decimal statistics don't skip either
              reading(ParquetSource.selectRowGroups(f, spec, options))
                .iterator
                .map(g => batch(rowGroup(f, g, options)))
            case None =>
              def batches = f.readBatches(options)
              val read    =
                if isRemote then
                  RemoteFiles.guardedFileIterator(remoteFile.location, batches)
                else
                  local.fold(batches)(_.checkedIterator(filePath, batches))
              FileErrors.namingRows(path, read).map(batch)
        catch
          case e: Throwable =>
            f.close()
            throw e
      ParquetSource.closing(it, () => f.close())
    else
      // A partitioned folder's files lack its partition columns: uni's dataset reader adds them
      folder.flatMap(_.scanFiles(spec)) match
        case Some(it) =>
          it
        case None =>
          val ds =
            if isRemote then
              openRemoteDataset()
            else
              openLocalDataset()
          def batches = ds.readBatches(options).map(batch)
          def guarded =
            if isRemote then
              RemoteFiles.guardedIterator(path, batches)
            else if local.isDefined then
              LocalSnapshot.guardedIterator(batches)
            else
              batches
          ParquetSource.closing(FileErrors.namingRows(path, guarded), () => ds.close())
    end if

  end scan

  /**
    * The only row group `f` reads for `spec`, decoded by tasks of `spec.decodeRunner`
    * (`parallel_column_decode`) when there is no row filter and its columns make more than one task
    * ([[ParquetSource.decodeTasks]]); None to read it as before
    */
  private def parallelDecode(
      f: ParquetFile,
      spec: ScanSpec,
      cols: Seq[String],
      options: ParquetReadOptions
  ): Option[Batch] = spec
    .decodeRunner
    .filter(r => r.parallelism > 1 && cols.size > 1 && spec.rowFilter.isEmpty)
    .flatMap { runner =>
      val groups = reading(ParquetSource.selectRowGroups(f, spec, options))
      if groups.size == 1 then
        val tasks = ParquetSource.decodeTasks(f.rowGroups(groups.head), cols)
        Option.when(tasks.size > 1)(
          readColumnsInParallel(f, groups.head, spec, cols, tasks, runner)
        )
      else
        None
    }

  /**
    * Row group `g` of `f` read with one task of `runner` per group of column positions in `tasks`
    * ([[ParquetSource.decodeTasks]], `parallel_column_decode`): each task decompresses and decodes
    * its column chunks and builds their engine vectors, the calling thread taking the first. Only
    * for a read without a row filter, so that every column holds the same rows
    */
  private def readColumnsInParallel(
      f: ParquetFile,
      g: Int,
      spec: ScanSpec,
      cols: Seq[String],
      tasks: IndexedSeq[IndexedSeq[Int]],
      runner: TaskRunner
  ): Batch =
    val vecs = new Array[Vec](cols.size)
    // PLAIN string columns whose Strings are built afterwards by row ranges
    val plain = new Array[ColumnVector.BinaryColumn](cols.size)
    TaskRunner.inParallel(runner, tasks.size) { t =>
      val positions          = tasks(t)
      val (names, types, op) = readOptions(spec.copy(columns = Some(positions.map(cols))))
      val b                  = rowGroup(f, g, op)
      positions
        .indices
        .foreach { k =>
          b.column(names(k)) match
            case x: ColumnVector.BinaryColumn
                if spec.parallelStrings && !spec.plainStringBytes && types(k) == PType.Str &&
                  x.dictionarySize == 0 && x.size >= 2 * ParquetSource.StringRangeRows &&
                  !ParquetSource.isUuid(x.field) =>
              plain(positions(k)) = x
            case c =>
              vecs(positions(k)) = ParquetSource.toVec(
                c,
                types(k),
                spec.dictionaryCodes,
                spec.lazyStrings,
                spec.plainStringBytes,
                spec.flatFloatLists
              )
        }
    }
    ParquetSource.buildStrings(plain, vecs, runner)
    Batch(vecs, f.rowGroups(g).numRows.toInt)

  end readColumnsInParallel

end ParquetSource

object ParquetSource:
  /** Whether the null counts of every row group say that `column` holds no NULL */
  private def hasNoNulls(f: ParquetFile, column: String): Boolean =
    f.schema.field(column) match
      case Some(p: ParquetField.Primitive) if !p.isRepeated =>
        f.rowGroups.nonEmpty &&
        f.rowGroups
          .forall(
            _.columns.lift(p.columnIndex).flatMap(_.statistics).exists(_.nullCount.contains(0L))
          )
      case _ =>
        false

  /**
    * The smallest and largest values of a column chunk as `width` bytes each: Some(None) when it
    * has only NULLs, and None when its statistics don't say. Inexact statistics are no bounds
    */
  private def exactBounds(
      c: ColumnChunkMeta,
      width: Int
  ): Option[Option[(Array[Byte], Array[Byte])]] = c
    .statistics
    .flatMap { s =>
      if s.nullCount.contains(c.numValues) then
        Some(None)
      else if s.isMinExact.contains(false) || s.isMaxExact.contains(false) then
        None
      else
        val min = s.min.filter(_.length == width)
        min.zip(s.max.filter(_.length == width)).map(Some(_))
    }

  /**
    * The smallest and largest values of a signed integer or date column, when every row group with
    * a non-null value has both statistics. Not for unsigned integers, whose order differs, nor
    * types that the engine reads as other values (decimals, times)
    */
  private def rangeOf(f: ParquetFile, column: String): Option[(Long, Long)] =
    val width =
      f.schema.field(column) match
        case Some(p: ParquetField.Primitive) if !p.isRepeated =>
          (p.physicalType, p.logicalType) match
            case (
                  PhysicalType.INT32,
                  None | Some(LogicalType.Integer(_, true) | LogicalType.Date)
                ) =>
              Some((p.columnIndex, 4))
            case (PhysicalType.INT64, None | Some(LogicalType.Integer(_, true))) =>
              Some((p.columnIndex, 8))
            case _ =>
              None
        case _ =>
          None
    width.flatMap { (i, n) =>
      def valueOf(b: Array[Byte]): Long = DecimalStats.littleEndian(b, n)
      // None: unknown; Some(None): no value
      val groups = f
        .rowGroups
        .filter(_.numRows > 0)
        .map { g =>
          g.columns
            .lift(i)
            .flatMap(exactBounds(_, n))
            .map(_.map((min, max) => (valueOf(min), valueOf(max))))
        }
      val known = groups.flatten.flatten
      Option.when(groups.forall(_.isDefined) && known.nonEmpty)(
        (known.map(_._1).min, known.map(_._2).max)
      )
    }

  end rangeOf

  /**
    * At least how many uncompressed bytes of column chunks a task decoding part of a single row
    * group takes (`parallel_column_decode`): a smaller task costs more than it saves. TPC-DS q06
    * read item's three small columns (~1.5 MB at SF10) with 8% more CPU as one task per column
    */
  val ParallelDecodeMinBytes: Long = 2L * 1024 * 1024

  /** The rows of a range of a PLAIN string column whose Strings one task builds */
  val StringRangeRows: Int = 16384

  /**
    * Set `vecs(i)` to the strings of each non-null `plain(i)`, PLAIN binary columns, built by
    * ranges of [[StringRangeRows]] rows as tasks of `runner` (`parallel_string_decode`): the UTF-8
    * decoding of one long string column otherwise runs on one thread after the other columns
    */
  def buildStrings(
      plain: Array[ColumnVector.BinaryColumn],
      vecs: Array[Vec],
      runner: TaskRunner
  ): Unit =
    val cols = plain.indices.filter(plain(_) != null)
    if cols.nonEmpty then
      val out    = cols.map(i => new Array[String](plain(i).size))
      val ranges =
        for
          j    <- cols.indices
          from <- 0 until plain(cols(j)).size by StringRangeRows
        yield (j, from)
      TaskRunner.inParallel(runner, ranges.size) { r =>
        val (j, from) = ranges(r)
        val x         = plain(cols(j))
        val nulls     = x.nullFlags
        val to        = math.min(x.size, from + StringRangeRows)
        val strs      = out(j)
        var i         = from
        while i < to do
          if nulls == null || !nulls(i) then
            strs(i) = x.getString(i)
          i += 1
      }
      cols.indices.foreach(j => vecs(cols(j)) = StrVec(out(j), plain(cols(j)).nullFlags))

  /**
    * The estimated bytes of decoding the column chunks of `cols` in row group `meta`
    * ([[ScanDecodeBudget.rowGroupBytes]]); a nested column counts all its leaves
    */
  def decodeBytes(meta: RowGroupMeta, read: Set[String]): Long =
    var c = 0L
    var u = 0L
    var n = 0
    FooterIndex
      .chunksOf(meta, read)
      .foreach { x =>
        c += x.totalCompressedSize
        u += x.totalUncompressedSize
        n += 1
      }
    ScanDecodeBudget.rowGroupBytes(c, u, meta.numRows, n)

  /**
    * The positions of `cols` grouped into the tasks decoding row group `meta` in parallel, largest
    * first: a column of at least [[ParallelDecodeMinBytes]] (uncompressed) is a task of its own,
    * and smaller ones share tasks of about that size, the last joining the one before when it is
    * smaller. One task (or none) means decoding on one thread
    */
  def decodeTasks(meta: RowGroupMeta, cols: Seq[String]): IndexedSeq[IndexedSeq[Int]] =
    // A nested column's leaves all count toward its top-level name
    val sizes =
      FooterIndex
        .chunksOf(meta, cols.toSet)
        .groupMapReduce(_.path.head)(_.totalUncompressedSize)(_ + _)
    val bytes = cols.map(c => sizes.getOrElse(c, 0L))
    val tasks = IndexedSeq.newBuilder[IndexedSeq[Int]]
    var cur   = IndexedSeq.empty[Int]
    var size  = 0L
    cols
      .indices
      .sortBy(i => -bytes(i))
      .foreach { i =>
        cur :+= i
        size += bytes(i)
        if size >= ParallelDecodeMinBytes then
          tasks += cur
          cur = IndexedSeq.empty
          size = 0L
      }
    val full = tasks.result()
    if cur.isEmpty then
      full
    else if full.isEmpty then
      IndexedSeq(cur)
    else
      full.init :+ (full.last ++ cur)

  /** Up to how many rows a string column is read to count its distinct values */
  val DistinctScanLimit: Long = 1000000

  /**
    * How long a source reuses the file version it read for its distinct-count estimates: a source
    * registered in a catalog, which outlives a query, sees a rewrite after at most this long
    */
  val VersionRecheckNanos: Long = 1000000000L

  /**
    * A folder read as its files ([[ParquetFolder]]) is listed again after at least this many times
    * as long as its last listing took, so that listing a large folder costs at most ~2% of the time
    * between listings
    */
  val FolderRecheckFactor: Long = 50

  /**
    * Counts the appends to Iceberg table folders by path in this process. A write by name registers
    * a new source, but an append by path doesn't know the sources reading the folder: each lists
    * its folder again when this count has changed. An append keeps the columns and keys a source
    * read
    */
  private[catalog] val folderAppends = java.util.concurrent.atomic.AtomicLong()

  /** Up to how many (file, column) distinct-count estimates are kept */
  val MaxDistinctEntries: Int = 4096

  private[catalog] val DistinctStat    = "distinct"
  private[catalog] val ValueCountsStat = "values"
  private[catalog] val RunLengthStat   = "runs"

  /** Up to how many row groups a string column's values are counted in, for [[ValueCounts]] */
  val ValueSampleRowGroups: Int = 4

  /** After how many sampled rows no further row group is read for [[ValueCounts]] */
  val ValueSampleRows: Long = 250000

  /** Reads `column` for statistics: strings only as the dictionary entries its rows use */
  private[catalog] def sampleSpec(column: String): ScanSpec = ScanSpec(
    Some(Seq(column)),
    dictionaryCodes = true,
    dictionaryEntries = true,
    lazyStrings = true,
    plainStringBytes = true
  )

  // The statistics are shared by the process's queries, so this isn't a query's option
  private[catalog] lazy val parallelSamples: Boolean = OptimizerOptions
    .fromSystem()
    .isEnabled(Optimization.ParallelColumnSamples)

  // As above, not a query's option
  private[catalog] lazy val sharedRemoteStatistics: Boolean = OptimizerOptions
    .fromSystem()
    .isEnabled(Optimization.SharedRemoteStatistics)

  // The version of a remote folder's statistics, whose path tells it
  private val FolderVersion: (Long, Long) = (0L, 0L)

  /** Up to how many distinct strings a [[ValueCounts]] sample holds */
  val MaxSampleValues: Int = 4096

  /**
    * Up to how many (file, column) [[ValueCounts]] samples are kept, apart from the distinct-count
    * estimates: each holds up to [[MaxSampleValues]] strings
    */
  val MaxValueCountsEntries: Int = 512

  /** A statistic and the file version (size, last-modified) it was computed from */
  private case class StatEntry(version: (Long, Long), value: Option[Any])

  // Statistics per (file path, column, statistic), shared by the sources of the same file, in
  // one LRU per statistic (access-ordered, so that the eldest entry is the least recently used)
  private def lru(max: Int) =
    new java.util.LinkedHashMap[(String, String, String), StatEntry](16, 0.75f, true):
      override def removeEldestEntry(
          e: java.util.Map.Entry[(String, String, String), StatEntry]
      ): Boolean = size() > max

  private val distinctCache    = lru(MaxDistinctEntries)
  private val valueCountsCache = lru(MaxValueCountsEntries)

  private def statCache(stat: String) =
    if stat == ValueCountsStat then
      valueCountsCache
    else
      distinctCache

  /** The cached `stat` of `column` in `path`, when it was computed from file version `version` */
  private def cachedStat(
      path: String,
      column: String,
      stat: String,
      version: (Long, Long)
  ): Option[Option[Any]] =
    val cache = statCache(stat)
    cache.synchronized {
      Option(cache.get((path, column, stat))).filter(_.version == version).map(_.value)
    }

  private def putStat(
      path: String,
      column: String,
      stat: String,
      version: (Long, Long),
      value: Option[Any]
  ): Unit =
    val cache = statCache(stat)
    cache.synchronized {
      cache.put((path, column, stat), StatEntry(version, value))
    }

  /**
    * Forget every cached statistic (distinct-count estimates, value samples, run lengths) and
    * inferred partition types, so that the next query computes them again: for benchmarks that time
    * a query without what earlier queries learned about the files
    */
  private[engine] def clearCachedStatistics(): Unit =
    Seq(distinctCache, valueCountsCache).foreach(c => c.synchronized(c.clear()))
    partitionTypeCache.synchronized(partitionTypeCache.clear())

  /** The file version the cached estimate of `column` in `path` was computed from (for tests) */
  def cachedDistinctVersion(path: String, column: String): Option[(Long, Long)] = distinctCache
    .synchronized {
      Option(distinctCache.get((path, column, DistinctStat))).map(_.version)
    }

  /**
    * The row groups of `f` that neither uni's row-group filter nor the decimal statistics
    * ([[DecimalStats]]) of `spec.filter` skip
    */
  def selectRowGroups(
      f: ParquetFile,
      spec: ScanSpec,
      options: ParquetReadOptions
  ): IndexedSeq[Int] =
    val groups = f.selectRowGroups(options)
    spec.filter match
      case Some(filter) if DecimalStats.hasDecimalCompare(filter, f.schema) =>
        val meta = f.rowGroups
        groups.filter(g => DecimalStats.mayMatch(filter, f.schema, meta(g)))
      case _ =>
        groups

  /** Row groups `groups` of `f` are read for `cols` by a query that may be profiled */
  private[catalog] def recordRead(f: ParquetFile, groups: Seq[Int], cols: Set[String]): Unit =
    if OperatorStats.isCounting then
      val meta  = f.rowGroups
      val bytes = groups.map { g =>
        FooterIndex.chunksOf(meta(g), cols).map(_.totalCompressedSize).sum
      }
      OperatorStats.recordRowGroups(groups.size, meta.size, bytes.sum)

  /** The columns, their engine types, and uni read options of a scan over `schema` */
  def readOptions(
      schema: Schema,
      spec: ScanSpec,
      binaryAsString: Boolean
  ): (Seq[String], Seq[PType], ParquetReadOptions) =
    val cols  = spec.columns.getOrElse(schema.names)
    val types = cols.map(c => schema.fields.find(_.name == c).map(_.ptype).getOrElse(PType.AnyT))
    // Decimals are unscaled Long values in the engine: INT32 decimals are read as such directly
    var options = ParquetReadOptions
      .default
      .withColumns(cols*)
      .withBinaryAsString(binaryAsString)
      .withInt32DecimalAsLong(true)
    spec.filter.foreach(f => options = options.withRowGroupFilter(f))
    spec.rowFilter.foreach(f => options = options.withFilter(f))
    if spec.dictionaryEntries then
      // Each row's String is its entry's one String: uni need not copy the entry's bytes per row.
      // uni reads the columns its row filter tests as before
      val strings = cols
        .zip(types)
        .collect { case (c, PType.Str) =>
          c
        }
      if strings.nonEmpty then
        options = options.withDictionaryCodesOnly(strings*)
    (cols, types, options)

  /**
    * Data file `path` of a remote dataset, reading `file`, the version that the dataset's query
    * pinned
    */
  private[catalog] def ofRemoteFile(
      name: String,
      path: String,
      file: RemoteFile,
      footerCache: Boolean,
      binaryAsString: Boolean
  ): ParquetSource =
    val s = ParquetSource(name, path, footerCache, perQuery = true, binaryAsString = binaryAsString)
    s.pinnedFile = file
    s

  /** The remote file, glob, or Iceberg table that `d` describes, at the versions it holds */
  private[catalog] def ofRemote(d: SourceDescriptor.RemoteParquet): ParquetSource =
    val s = ParquetSource(
      d.name,
      d.path,
      d.footerCache,
      d.declaredKeys,
      s3 = d.s3,
      perQuery = true,
      binaryAsString = d.binaryAsString
    )
    s.within = d.allowed.fold(RemoteAccessPolicy.Open)(RemoteAccessPolicy.allowPrefixes(_))
    d.file match
      case Some(v) =>
        s.pinnedFile = RemoteFiles.openAt(d.path, d.s3, v, s.within)
      case None =>
        s.knownListings = d.listings
        s.knownTable = d.table
    s

  /**
    * A table of the local Parquet files `files`, read as a folder of them is: split into every
    * file's row groups, with source row filters and the files' statistics, and a file's missing
    * columns read as NULLs. Unlike a folder, the list is never listed again: a new list is a new
    * source. `path` names the table (its key, and where a sidecar key file is looked up)
    */
  def ofFiles(
      name: String,
      path: String,
      files: IndexedSeq[String],
      footerCache: Boolean = false,
      declaredKeys: Seq[Seq[String]] = Nil
  ): ParquetSource =
    if files.isEmpty then
      throw StatusCode.INVALID_ARGUMENT.newException(s"No data file is given for ${name}")
    (path +: files).find(RemoteAccess.isRemote) match
      case Some(p) =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"A list of data files must be local: ${RemoteFiles.display(p)}")
      case None =>
        ParquetSource(name, path, footerCache, declaredKeys, files = Some(files))

  /**
    * The local Parquet files `files` as one dataset, with Hive partition keys typed as a folder's
    * are ([[typedPartitions]])
    */
  private[catalog] def openFiles(files: Seq[String]): ParquetDataset =
    // The files of a database on an object store, read through its store
    val store                          = files.headOption.flatMap(ObjectDatabases.storeOf).map(_._1)
    def open(o: ParquetDatasetOptions) =
      store.fold(Parquet.dataset(files, o))(Parquet.dataset(_, files, o))
    val options =
      if store.isDefined && LogDataFiles.enabled then
        ParquetDatasetOptions.default.withFooterReader(f => RemoteFiles.databaseFooter(f.path))
      else
        ParquetDatasetOptions.default
    val ds    = open(options)
    val types = stringKeyTypes(ds)
    if types.isEmpty then
      ds
    else
      ds.close()
      open(partitionOptions(types))

  /**
    * A Parquet dataset (a folder of Parquet files, a Delta table, or an Iceberg table). What uni
    * refuses to read of an Iceberg table (ORC data files, encryption) is a NOT_IMPLEMENTED error
    * naming the table
    */
  def openDataset(path: String, s3: S3Settings = S3Settings.default): ParquetDataset =
    if RemoteAccess.isRemote(path) then
      openRemoteDataset(path, RemoteTable(path, s3, within = RemoteAccess.within(path)))
    else
      openLocalDataset(path)

  private def openRemoteDataset(path: String, table: => RemoteTable): ParquetDataset =
    try
      RemoteFiles.openDataset(path, table)
    catch
      case e: Exception =>
        throw RemoteFiles.datasetError(path, e)

  private def unreadableTable(path: String, e: Exception) =
    val reason =
      e match
        case _: ClassCastException =>
          "a value in its metadata isn't of the type that Iceberg defines"
        case _ =>
          e.getMessage
    StatusCode
      .NOT_IMPLEMENTED
      .newException(
        s"The wvlet engine can't read the Iceberg table ${RemoteFiles.display(path)}: ${reason}",
        e
      )

  private def openLocalDataset(path: String): ParquetDataset =
    cachedPartitionTypes(path) match
      case Some(types) =>
        // Listed once with the types inferred before. A value that no longer parses, or a key
        // that is gone, infers them again; a new string key is inferred too
        try
          typedPartitions(path, Parquet.dataset(path, partitionOptions(types)), types)
        catch
          case _: ParquetException | _: IllegalArgumentException | _: ClassCastException =>
            partitionTypeCache.synchronized(partitionTypeCache.remove(path))
            typedPartitions(path, openUntyped(path))
      case None =>
        typedPartitions(path, openUntyped(path))

  /**
    * Up to how many folders' inferred partition types are kept, so that each opens with one listing
    */
  val MaxPartitionTypeEntries: Int = 256

  private val partitionTypeCache =
    new java.util.LinkedHashMap[String, Seq[(String, ParquetType.Primitive)]](16, 0.75f, true):
      override def removeEldestEntry(
          e: java.util.Map.Entry[String, Seq[(String, ParquetType.Primitive)]]
      ): Boolean = size() > MaxPartitionTypeEntries

  private def cachedPartitionTypes(path: String): Option[Seq[(String, ParquetType.Primitive)]] =
    partitionTypeCache.synchronized(Option(partitionTypeCache.get(path)))

  private[catalog] def partitionOptions(
      types: Seq[(String, ParquetType.Primitive)]
  ): ParquetDatasetOptions =
    types.foldLeft(ParquetDatasetOptions.default)((o, t) => o.withPartitionType(t._1, t._2))

  /**
    * `ds`, reopened with the types of its Hive partition keys that uni read as strings, inferred
    * from their values ([[ParquetFolder.partitionType]]), as DuckDB types them. Only for local
    * folders of files: a table format records its partition types
    */
  private def typedPartitions(
      path: String,
      ds: ParquetDataset,
      known: Seq[(String, ParquetType.Primitive)] = Nil
  ): ParquetDataset =
    val types =
      if !ParquetFolder.mayBePlain(path) then
        Nil
      else
        stringKeyTypes(ds)
    if types.isEmpty then
      ds
    else
      ds.close()
      val all = known ++ types
      partitionTypeCache.synchronized(partitionTypeCache.put(path, all))
      Parquet.dataset(path, partitionOptions(all))

  /** The types of `ds`'s Hive partition keys read as strings, inferred from their values */
  private[catalog] def stringKeyTypes(ds: ParquetDataset): Seq[(String, ParquetType.Primitive)] =
    if ds.partitionColumns.isEmpty || ds.tableProperties.nonEmpty then
      Nil
    else
      ds.partitionColumns
        .filter(_.physicalType == format.PhysicalType.BYTE_ARRAY)
        .flatMap(c =>
          ParquetFolder
            .partitionType(ds.files.map(_.partitions.getOrElse(c.name, null)))
            .map(c.name -> _)
        )

  private def openUntyped(path: String): ParquetDataset =
    withDatasetErrors(path)(Parquet.dataset(path))

  private def withDatasetErrors[A](path: String)(open: => A): A =
    try
      FileErrors.naming(path)(open)
    catch
      // Damaged metadata may also hold a type or a path that doesn't exist, or a value of another
      // type than the reader casts it to
      case e @ (_: ParquetException | _: IllegalArgumentException | _: ClassCastException)
          if isIcebergPath(path) =>
        throw unreadableTable(path, e)
      case e: ParquetException
          if Option(e.getMessage).exists(_.startsWith("No Parquet files found")) =>
        throw StatusCode.FILE_NOT_FOUND.newException(e.getMessage, e)

  // Whether what is at the local `path` opens without a snapshot
  private def readsUnpinned(path: String): Boolean =
    try
      openLocalDataset(path).close()
      true
    catch
      case _: Exception =>
        false

  /** The error of a query whose local file at `path` was replaced while it ran */
  private[engine] def changed(path: String): Exception = LocalSnapshot.changed(path)

  /** Whether the local `path` names one Parquet file, rather than a folder or a glob */
  private[catalog] def isFilePath(path: String): Boolean =
    path.endsWith(".parquet") && !path.exists(c => c == '*' || c == '{')

  /** Whether a local `path` names one Parquet file, and not a folder that is named like one */
  private[catalog] def isLocalFile(path: String): Boolean =
    isFilePath(path) && !SourceIO.isDirectory(path)

  private[catalog] def isIcebergPath(path: String): Boolean =
    path.endsWith(".metadata.json") || IcebergWriter.isTable(path)

  /** `it`, running `release` once: at its end, when it fails, or when a reader closes it earlier */
  def closing[A](it: Iterator[A], release: () => Unit): ClosingIterator[A] = ClosingIterator(
    it,
    release
  )

  final class ClosingIterator[A](it: Iterator[A], release: () => Unit)
      extends Iterator[A]
      with AutoCloseable:
    private var closed = false

    override def hasNext: Boolean =
      !closed && {
        val h = orClose(it.hasNext)
        if !h then
          close()
        h
      }

    override def next(): A = orClose(it.next())

    override def close(): Unit =
      if !closed then
        closed = true
        release()

    private def orClose[B](body: => B): B =
      try
        body
      catch
        case e: Throwable =>
          try
            close()
          catch
            case NonFatal(x) =>
              e.addSuppressed(x)
          throw e

  end ClosingIterator

  /** The rows of `scans`, one after another. Closing it closes the scan that it is in */
  def concatenated[A](scans: Iterator[Iterator[A]]): ClosingIterator[A] =
    var current = Iterator.empty[A]
    closing(
      scans.flatMap { s =>
        current = s
        s
      },
      () =>
        current match
          case c: AutoCloseable =>
            c.close()
          case _ =>
    )

  /** `schema` with its binary columns and fields without an annotation as strings */
  private def withStringBinaries(schema: ParquetSchema): ParquetSchema =
    def annotated(f: ParquetField): ParquetField =
      f match
        case p: ParquetField.Primitive
            if p.physicalType == PhysicalType.BYTE_ARRAY && p.logicalType.isEmpty =>
          p.copy(logicalType = Some(LogicalType.String))
        case g: ParquetField.Group =>
          g.copy(children = g.children.map(annotated))
        case other =>
          other
    annotated(schema.root) match
      case g: ParquetField.Group =>
        ParquetSchema(g)
      case _ =>
        schema

  def ptypeOf(f: ParquetField): PType =
    f match
      case p: ParquetField.Primitive =>
        (p.physicalType, p.logicalType) match
          case (_, Some(LogicalType.Decimal(scale, precision))) =>
            PType.decimal(precision, scale)
          case (PhysicalType.BOOLEAN, _) =>
            PType.Bool
          case (PhysicalType.INT32, Some(LogicalType.Date)) =>
            PType.Date
          case (PhysicalType.INT32, Some(LogicalType.Integer(32, false))) =>
            PType.Int64
          case (PhysicalType.INT32, Some(LogicalType.Time(false, TimeUnit.MILLIS))) =>
            PType.TimeT
          // A TIME adjusted to UTC is DuckDB's TIMETZ, which the engine lacks
          case (PhysicalType.INT32, Some(LogicalType.Time(_, _))) =>
            PType.AnyT
          case (PhysicalType.INT32, _) =>
            PType.Int32
          // Adjusted to UTC: an instant (TIMESTAMPTZ), as DuckDB reads it
          case (PhysicalType.INT64, Some(LogicalType.Timestamp(true, _))) =>
            PType.TimestampTz
          case (PhysicalType.INT64, Some(LogicalType.Timestamp(_, _))) =>
            PType.Timestamp
          case (PhysicalType.INT64, Some(LogicalType.Time(false, TimeUnit.MICROS))) =>
            PType.TimeT
          // TIME(NANOS) is DuckDB's TIME_NS, which the engine lacks
          case (PhysicalType.INT64, Some(LogicalType.Time(_, _))) =>
            PType.AnyT
          // UINT64: a Long can't hold its upper half. DuckDB's UBIGINT, as casts type it
          case (PhysicalType.INT64, Some(LogicalType.Integer(64, false))) =>
            PType.UInt64
          case (PhysicalType.INT64, _) =>
            PType.Int64
          case (PhysicalType.INT96, _) =>
            PType.Timestamp
          case (PhysicalType.FLOAT, _) | (PhysicalType.DOUBLE, _) =>
            PType.Float64
          case (
                PhysicalType.BYTE_ARRAY,
                Some(LogicalType.String | LogicalType.Enum | LogicalType.Json)
              ) =>
            PType.Str
          case (PhysicalType.BYTE_ARRAY, None) =>
            PType.BinaryT
          case _ if isUuid(p) =>
            PType.Str
          case _ if isInterval(p) =>
            PType.IntervalT
          case _ =>
            PType.AnyT
      case g: ParquetField.Group =>
        PType.AnyT

  /** The reader's null flags, shared without copying (vectors are immutable) */
  private def nullsOf(c: ColumnVector): Array[Boolean] = c.nullFlags

  /** Convert uni column vectors into engine vectors, mostly without copying the value arrays */
  def toBatch(
      b: ColumnBatch,
      cols: Seq[String],
      types: Seq[PType],
      dictionaryCodes: Boolean = false,
      lazyStrings: Boolean = false,
      plainBytes: Boolean = false,
      flatLists: Boolean = false
  ): Batch =
    val vecs = cols
      .indices
      .map { k =>
        val c = b.column(cols(k))
        toVec(c, types(k), dictionaryCodes, lazyStrings, plainBytes, flatLists)
      }
    Batch(vecs.toArray, b.numRows)

  /**
    * The engine vector of a uni column. With `dictionaryCodes`, strings decoded from a dictionary
    * page carry their dictionary codes ([[StrVec.codes]]); with `lazyStrings` too, the vector holds
    * only the codes and the entries' strings when every non-NULL row has a code. With `plainBytes`,
    * strings without a dictionary share the column's bytes ([[StrVec.ofBytes]]). With `flatLists`,
    * lists of floats share the array of the column's elements ([[FlatDoubles]])
    */
  def toVec(
      c: ColumnVector,
      ptype: PType,
      dictionaryCodes: Boolean = false,
      lazyStrings: Boolean = false,
      plainBytes: Boolean = false,
      flatLists: Boolean = false
  ): Vec =
    val nulls = nullsOf(c)
    (c, ptype) match
      case (x: ColumnVector.BooleanColumn, PType.Bool) =>
        BoolVec(x.values, nulls)
      case (x: ColumnVector.IntColumn, PType.Int32 | PType.Date) =>
        IntVec(ptype, x.values, nulls)
      case (x: ColumnVector.IntColumn, PType.Int64) =>
        // unsigned int32
        LongVec(PType.Int64, Vec.mapIntToLong(x.values)(Integer.toUnsignedLong), nulls)
      case (x: ColumnVector.IntColumn, d: PType.Decimal) =>
        LongVec(d, Vec.mapIntToLong(x.values)(_.toLong), nulls)
      case (x: ColumnVector.LongColumn, PType.Int64) =>
        LongVec(PType.Int64, x.values, nulls)
      case (x: ColumnVector.LongColumn, PType.TimeT) =>
        LongVec(PType.TimeT, x.values, nulls)
      case (x: ColumnVector.IntColumn, PType.TimeT) =>
        LongVec(PType.TimeT, Vec.mapIntToLong(x.values)(_ * 1000L), nulls)
      case (x: ColumnVector.LongColumn, d: PType.Decimal) if isUnsignedLong(x.field) =>
        unsignedLongs(x, d, nulls)
      case (x: ColumnVector.LongColumn, d: PType.Decimal) =>
        LongVec(d, x.values, nulls)
      case (x: ColumnVector.LongColumn, t) if t.isTimestamp =>
        val unit =
          x.field.logicalType match
            case Some(LogicalType.Timestamp(_, u)) =>
              u
            case _ =>
              TimeUnit.MICROS
        unit match
          case TimeUnit.MICROS =>
            LongVec(t, x.values, nulls)
          case TimeUnit.MILLIS =>
            LongVec(t, Vec.mapLong(x.values)(ValueOps.millisToMicros), nulls)
          case TimeUnit.NANOS =>
            LongVec(t, Vec.mapLong(x.values)(ValueOps.nanosToMicros), nulls)
      case (x: ColumnVector.FloatColumn, PType.Float64) =>
        DoubleVec(Vec.mapFloatToDouble(x.values), nulls)
      case (x: ColumnVector.DoubleColumn, PType.Float64) =>
        DoubleVec(x.values, nulls)
      case (x: ColumnVector.BinaryColumn, PType.Str)
          if isUuid(x.field) && !(
            dictionaryCodes && lazyStrings && x.dictionarySize > 0 && x.dictionarySize <= x.size
          ) =>
        uuidStrings(x, nulls)
      case (x: ColumnVector.BinaryColumn, PType.IntervalT) =>
        intervals(x, nulls)
      case (x: ColumnVector.BinaryColumn, PType.BinaryT) if x.dictionarySize == 0 =>
        ObjVec.ofBinaryBytes(x.data, x.offsets, nulls, x.size)
      case (x: ColumnVector.BinaryColumn, PType.BinaryT) =>
        val out = new Array[AnyRef](x.size)
        var i   = 0
        while i < x.size do
          if nulls == null || !nulls(i) then
            out(i) = Blob.wrap(x.getBytes(i))
          i += 1
        ObjVec(PType.BinaryT, out, nulls)
      case (x: ColumnVector.BinaryColumn, PType.Str) if dictionaryCodes && x.dictionarySize > 0 =>
        // A dictionary larger than the batch would cost more to hold than the rows' strings
        if lazyStrings && x.dictionarySize <= x.size then
          entryStrings(x, nulls)
        else
          stringsWithCodes(x, nulls)
      case (x: ColumnVector.BinaryColumn, PType.Str) if plainBytes && x.dictionarySize == 0 =>
        // Without a dictionary every row holds its own bytes in `data`
        StrVec.ofBytes(x.data, x.offsets, nulls, x.size)
      case (x: ColumnVector.BinaryColumn, PType.Str) =>
        val n   = x.size
        val out = new Array[String](n)
        var i   = 0
        while i < n do
          if nulls == null || !nulls(i) then
            out(i) = x.getString(i)
          i += 1
        StrVec(out, nulls)
      case (_, t) if t.isTimestamp =>
        val b = VecBuilder(t, c.size)
        var i = 0
        while i < c.size do
          c.getValue(i) match
            case null =>
              b.addNull()
            case t: java.time.Instant =>
              b.add(ValueOps.instantToMicros(t))
            case other =>
              b.add(ValueOps.parseTimestamp(other.toString))
          i += 1
        b.result()
      case (x: ColumnVector.ListColumn, PType.ListT(PType.Float64)) if flatLists =>
        floatLists(x, ptype, nulls)
      case (_, _: PType.ListT | _: PType.StructT | _: PType.MapT) =>
        val b = VecBuilder(ptype, c.size)
        var i = 0
        while i < c.size do
          b.add(typed(c.getValue(i), ptype))
          i += 1
        b.result()
      case _ =>
        val b = VecBuilder(ptype, c.size)
        var i = 0
        while i < c.size do
          b.add(normalize(c.getValue(i)))
          i += 1
        b.result()
    end match

  end toVec

  /** Lists of floats as ranges of the elements' array; a list with a NULL element is boxed */
  private def floatLists(x: ColumnVector.ListColumn, t: PType, nulls: Array[Boolean]): Vec =
    val row: (Int, Int) => AnyRef =
      x.elements match
        case e: ColumnVector.FloatColumn =>
          FlatFloatList(e.values, _, _)
        case e: ColumnVector.DoubleColumn =>
          FlatDoubleList(e.values, _, _)
        case _ =>
          null
    val elementNulls                         = x.elements.nullFlags
    def hasNull(from: Int, to: Int): Boolean =
      elementNulls != null && {
        var j = from
        while j < to && !elementNulls(j) do
          j += 1
        j < to
      }
    val out = new Array[AnyRef](x.size)
    var i   = 0
    while i < out.length do
      if nulls == null || !nulls(i) then
        val from = x.offsets(i)
        val to   = x.offsets(i + 1)
        out(i) =
          if row == null || hasNull(from, to) then
            typed(x.getValue(i), t).asInstanceOf[AnyRef]
          else
            row(from, to - from)
      i += 1
    ObjVec(t, out, nulls)

  end floatLists

  /**
    * Parquet's INTERVAL: 12 bytes of unsigned little-endian 32-bit months, days, and milliseconds
    */
  private def intervals(x: ColumnVector.BinaryColumn, nulls: Array[Boolean]): Vec =
    val n   = x.size
    val out = new Array[AnyRef](n)
    var i   = 0
    while i < n do
      if nulls == null || !nulls(i) then
        out(i) = interval(x.getBytes(i))
      i += 1
    ObjVec(PType.IntervalT, out, nulls)

  private def interval(b: Array[Byte]): Interval =
    def int(at: Int): Int =
      (b(at) & 0xff) | (b(at + 1) & 0xff) << 8 | (b(at + 2) & 0xff) << 16 | b(at + 3) << 24
    Interval(int(0), int(4), Integer.toUnsignedLong(int(8)) * 1000L)

  /** An INTERVAL column, whose min/max statistics have no defined order */
  private[catalog] def isInterval(f: ParquetField): Boolean =
    f match
      case p: ParquetField.Primitive =>
        p.physicalType == PhysicalType.FIXED_LEN_BYTE_ARRAY &&
        p.logicalType.contains(LogicalType.Interval) && p.typeLength == 12
      case _ =>
        false

  /** A column of 16-byte UUIDs, which the engine reads as their canonical text */
  private[catalog] def isUuid(f: ParquetField): Boolean =
    f match
      case p: ParquetField.Primitive =>
        p.physicalType == PhysicalType.FIXED_LEN_BYTE_ARRAY &&
        p.logicalType.contains(LogicalType.Uuid) && p.typeLength == 16
      case _ =>
        false

  /** A UINT64 column, whose values past `Long.MaxValue` are stored as negative longs */
  private[catalog] def isUnsignedLong(f: ParquetField): Boolean =
    f match
      case p: ParquetField.Primitive =>
        p.physicalType == PhysicalType.INT64 &&
        p.logicalType.contains(LogicalType.Integer(64, false))
      case _ =>
        false

  private def unsignedLongs(
      x: ColumnVector.LongColumn,
      d: PType.Decimal,
      nulls: Array[Boolean]
  ): Vec =
    val values = x.values
    var i      = 0
    while i < x.size && (values(i) >= 0 || (nulls != null && nulls(i))) do
      i += 1
    if i == x.size then
      LongVec(d, values, nulls)
    else
      val out = new Array[AnyRef](x.size)
      i = 0
      while i < out.length do
        if nulls == null || !nulls(i) then
          out(i) = java.math.BigDecimal(java.lang.Long.toUnsignedString(values(i)))
        i += 1
      ObjVec(d, out, nulls)

  private def uuidStrings(x: ColumnVector.BinaryColumn, nulls: Array[Boolean]): StrVec =
    val out = new Array[String](x.size)
    var i   = 0
    while i < out.length do
      if nulls == null || !nulls(i) then
        out(i) = uuidString(x.data, x.offsets(i))
      i += 1
    StrVec(out, nulls)

  private def uuidString(bytes: Array[Byte], from: Int): String =
    java.util.UUID(bigEndianLong(bytes, from), bigEndianLong(bytes, from + 8)).toString

  private def bigEndianLong(bytes: Array[Byte], from: Int): Long =
    var v = 0L
    var i = from
    while i < from + 8 do
      v = (v << 8) | (bytes(i) & 0xffL)
      i += 1
    v

  /** The strings of a dictionary-encoded column with the dictionary entry of each row */
  private def stringsWithCodes(x: ColumnVector.BinaryColumn, nulls: Array[Boolean]): StrVec =
    val n     = x.size
    val out   = new Array[String](n)
    val codes = new Array[Int](n)
    var i     = 0
    while i < n do
      if nulls == null || !nulls(i) then
        out(i) = x.getString(i)
        codes(i) = x.dictionaryIndex(i)
      else
        codes(i) = -1
      i += 1
    StrVec(out, nulls, codes, x.dictionarySize)

  /**
    * The codes of a dictionary-encoded column with the strings of the entries its rows use
    * ([[StrVec.ofEntries]]), or one string per row when a non-NULL row has no entry (a PLAIN value
    * after a dictionary fallback). Those of UUIDs carry no codes, as their rows share no strings
    */
  private def entryStrings(x: ColumnVector.BinaryColumn, nulls: Array[Boolean]): StrVec =
    val uuid    = isUuid(x.field)
    val n       = x.size
    val entries = new Array[String](x.dictionarySize)
    val codes   = new Array[Int](n)
    var i       = 0
    while i < n do
      val k = x.dictionaryIndex(i)
      if k >= 0 then
        if entries(k) == null then
          entries(k) =
            if uuid then
              uuidString(x.getBytes(i), 0)
            else
              x.getString(i)
        codes(i) = k
      else if nulls == null || !nulls(i) then
        return if uuid then
          uuidStrings(x, nulls)
        else
          stringsWithCodes(x, nulls)
      else
        codes(i) = -1
      i += 1
    StrVec.ofEntries(entries, codes, nulls, n)

  /** The type of a column. Nested columns are `any` when [[untypedNested]] */
  def columnPtypeOf(f: ParquetField): PType =
    val isNested = f.isRepeated || f.isInstanceOf[ParquetField.Group]
    if isNested && !untypedNested(f) then
      PType.fromDataType(ParquetTypes.dataTypeOf(f))
    else
      ptypeOf(f)

  // The reader decodes a VARIANT group into its value, and UBIGINT may not fit in a long
  private[catalog] def untypedNested(f: ParquetField): Boolean =
    f match
      case g: ParquetField.Group =>
        g.logicalType.contains(LogicalType.Variant) || g.children.exists(untypedNested)
      case p =>
        isUnsignedLong(p)

  /** A value the reader gives, in the engine's class for type `t` */
  private def typed(v: Any, t: PType): Any =
    (v, t) match
      case (null, _) =>
        null
      case (m: Map[?, ?], PType.StructT(fields)) =>
        val src = m.asInstanceOf[Map[Any, Any]]
        scala
          .collection
          .immutable
          .ListMap
          .from(fields.map((n, ft) => n -> typed(src.getOrElse(n, null), ft)))
      case (m: Map[?, ?], PType.MapT(kt, vt)) =>
        scala.collection.immutable.ListMap.from(m.map((k, x) => typed(k, kt) -> typed(x, vt)))
      case (xs: Seq[?], PType.ListT(e)) =>
        xs.map(typed(_, e))
      case (t: java.time.LocalTime, PType.TimeT) =>
        t.toNanoOfDay / 1000L
      case (d: java.time.LocalDate, PType.Date) =>
        d.toEpochDay.toInt
      case (i: java.time.Instant, PType.Timestamp | PType.TimestampTz) =>
        ValueOps.instantToMicros(i)
      case (x: Float, PType.Float64) =>
        x.toDouble
      case (x: Int, PType.Int64) =>
        x.toLong
      case (b: BigInt, _: PType.Decimal) =>
        java.math.BigDecimal(b.bigInteger)
      case (b: Array[Byte], PType.IntervalT) =>
        interval(b)
      case (b: Array[Byte], PType.Str) =>
        String(b, "UTF-8")
      case (x, _: PType.Decimal) =>
        ValueOps.toBigDecimal(normalize(x))
      case _ =>
        normalize(v)

  private def normalize(v: Any): Any =
    v match
      case null =>
        null
      case b: scala.math.BigDecimal =>
        b.bigDecimal
      // As in top-level columns, FLOAT is a DOUBLE
      case f: Float =>
        f.toDouble
      case s: Seq[?] =>
        s.map(normalize)
      case m: Map[?, ?] =>
        m.map((k, x) => normalize(k) -> normalize(x))
      case d: java.time.LocalDate =>
        d.toString
      case t: java.time.Instant =>
        ValueOps.toStr(ValueOps.instantToMicros(t), PType.Timestamp)
      case b: Array[Byte] =>
        Blob.wrap(b)
      case u: java.util.UUID =>
        u.toString
      case other =>
        other

end ParquetSource

/** Named tables visible to queries */
class EngineCatalog private (
    private val tables: mutable.Map[String, TableSource],
    // User-defined functions that the host registered on this session, by name
    private val functions: mutable.Map[String, UserFunction]
):
  def this() = this(
    mutable.LinkedHashMap.empty[String, TableSource],
    mutable.LinkedHashMap.empty[String, UserFunction]
  )

  private val lock: AnyRef = LayeredMap.lockOf(tables)

  def register(source: TableSource): Unit = lock.synchronized {
    tables(source.name.toLowerCase) = source
  }

  /** Register a Parquet file or folder as table `name`, with the column sets declared unique */
  def registerParquet(name: String, path: String, uniqueKeys: Seq[Seq[String]] = Nil): Unit =
    register(ParquetSource(name, path, declaredKeys = uniqueKeys))

  def drop(name: String): Unit = lock.synchronized {
    tables.remove(name.toLowerCase)
  }

  def find(name: String): Option[TableSource] = lock
    .synchronized(tables.get(name.toLowerCase))
    .orElse(fallback.flatMap(_(name)))
    .map {
      // Whoever reads the table (a query, or a statement that rewrites it) reads its version of now
      case p: ParquetSource =>
        p.forQuery(cacheFooters = true)
      case t =>
        t
    }

  def tableNames: Seq[String] = lock.synchronized(tables.values.map(_.name).toSeq)

  /** The registered tables, as registered (not prepared for a query, as [[find]] does) */
  def registeredTables: Seq[TableSource] = lock.synchronized(tables.values.toSeq)

  // Maps a (possibly qualified) table reference to its catalog key, when the owner of this
  // catalog names tables by a scheme of its own (e.g. relative to a default schema)
  private var nameKey: Option[String => String] = None

  private var owner: Option[(wvlet.lang.catalog.Catalog, String)] = None

  /** The compiler's catalog of these tables, and the schema of those named without one */
  def ownerCatalog: Option[(wvlet.lang.catalog.Catalog, String)] = owner

  /** Set [[ownerCatalog]], whose tables a user with grants may see in `information_schema` */
  def withOwnerCatalog(c: wvlet.lang.catalog.Catalog, defaultSchema: String): EngineCatalog =
    owner = Some((c, defaultSchema))
    this

  private var schemaList: () => Seq[(Option[String], String)] = () => Nil

  /**
    * The schemas that the owner of this catalog knows besides those of the registered tables, such
    * as created ones without tables, each with its database, if it isn't the owner's own
    */
  def ownerSchemas: Seq[(Option[String], String)] = schemaList()

  /** Set [[ownerSchemas]], which `information_schema.schemata` lists */
  def withOwnerSchemas(f: () => Seq[(Option[String], String)]): EngineCatalog =
    schemaList = f
    this

  // Tables made on demand for keys that aren't registered, e.g. a table at a catalog version
  private var fallback: Option[String => Option[TableSource]] = None

  /**
    * Resolve keys that aren't registered with `f`, e.g. a table at a catalog version or a catalog's
    * own relations, which change with every commit and so aren't registered
    */
  def withFallback(f: String => Option[TableSource]): EngineCatalog =
    fallback = Some(f)
    this

  /**
    * Name tables by `key`: a reference resolves to exactly the table `key(fullName)`, with no
    * fallback to the bare table name, so `s.t` never silently reads another schema's `t`
    */
  def withNameKey(key: String => String): EngineCatalog =
    nameKey = Some(key)
    this

  /**
    * A copy of this catalog, with the same naming, where `source` replaces the table of its name:
    * for running a query over one part of a table
    */
  def overlay(source: TableSource): EngineCatalog =
    val c = copyOfTables()
    c.register(source)
    c

  /**
    * A copy of this catalog where a reference to exactly `name` reads `source`, whatever the scheme
    * that names the other tables ([[withNameKey]])
    */
  def overlay(name: String, source: TableSource): EngineCatalog =
    val c = copyOfTables()
    c.overlaid += name.toLowerCase -> source
    c

  // Tables that a reference names exactly, before `nameKey` applies
  private var overlaid = Map.empty[String, TableSource]

  private def copyOfTables(): EngineCatalog =
    val c = new EngineCatalog(mutable.LinkedHashMap.empty, functions)
    lock.synchronized(c.tables ++= tables)
    c.scripts = () => scriptFunctions
    c.owner = owner
    c.schemaList = schemaList
    c.nameKey = nameKey
    c.fallback = fallback
    c.viewColumns = viewColumns
    c.overlaid = overlaid
    c

  /**
    * A catalog with the tables, views, and user-defined functions registered now, for an owner that
    * names tables itself ([[withNameKey]], [[withFallback]]). Later changes of either stay its own
    */
  def snapshot(): EngineCatalog =
    val c = EngineCatalog()
    lock.synchronized(c.tables ++= tables)
    functions.synchronized(c.functions ++= functions)
    c.viewColumns = viewColumns
    c

  /**
    * A catalog over the tables and user-defined functions of this one, for an owner that names
    * tables itself. It keeps the tables whose keys `isOwn` picks to itself; changes of the others
    * are seen by both
    */
  def layered(isOwn: String => Boolean): EngineCatalog =
    val c = new EngineCatalog(LayeredMap(tables, isOwn), functions)
    c.viewColumns = viewColumns
    c

  /** Forgets the tables that this [[layered]] catalog kept to itself and that `p` picks by key */
  def dropOwn(p: String => Boolean): Unit = lock.synchronized(LayeredMap.dropOwn(tables)(p))

  /** The registered tables that the catalog under this [[layered]] one has for keys `p` picks */
  def sharedTables(p: String => Boolean): Seq[TableSource] =
    tables match
      case l: LayeredMap[TableSource @unchecked] =>
        lock.synchronized(l.shared.iterator.filter((k, _) => p(k)).map(_._2).toSeq)
      case _ =>
        Nil

  /**
    * The table a reference (`name`, qualified as `fullName`) points to. A registered table comes
    * first, then a built-in benchmark table (`tpch.sf1.lineitem`, see [[BenchmarkCatalogs]])
    */
  def lookup(name: String, fullName: String): Option[TableSource] = overlaid
    .get(fullName.toLowerCase)
    .orElse {
      nameKey match
        case Some(key) =>
          find(key(fullName)).orElse(BenchmarkCatalogs.find(fullName))
        case None =>
          // A qualified reference names its table exactly; the bare name is the fallback
          find(fullName).orElse(BenchmarkCatalogs.find(fullName)).orElse(find(name))
    }

  /** Whether a view is registered */
  def hasViews: Boolean = lock.synchronized(
    tables.valuesIterator.exists(_.isInstanceOf[ViewSource])
  )

  /** The view a reference points to, if [[lookup]] finds a view */
  def findView(name: String, fullName: String): Option[ViewSource] =
    def registered(key: String) = lock.synchronized(tables.get(key.toLowerCase))
    val found                   =
      nameKey match
        case Some(key) =>
          registered(key(fullName))
        case None =>
          registered(fullName).orElse(registered(name))
    found.collect { case v: ViewSource =>
      v
    }

  /**
    * information_schema views of this catalog (`schemata`, `tables`, `columns`); see
    * [[InformationSchema]]
    *
    * @param listed
    *   the tables that a view lists, by its name; None for all
    */
  def informationSchema(
      name: String,
      listed: String => Option[String => Boolean]
  ): Option[TableSource] = InformationSchema.find(this, name, listed)

  // Relations the engine's owner defines outside this catalog (e.g. an embedded engine's models),
  // listed in information_schema as views: (name, (column name, Wvlet type name))
  @volatile
  private var viewColumns: Seq[(String, Seq[(String, String)])] = Nil

  /** Views listed in information_schema, with their columns and Wvlet type names */
  def views: Seq[(String, Seq[(String, String)])] = viewColumns

  /** Replace the views listed in information_schema */
  def setViews(views: Seq[(String, Seq[(String, String)])]): Unit = viewColumns = views

  def get(name: String): TableSource = find(name).getOrElse {
    throw StatusCode.TABLE_NOT_FOUND.newException(s"Table not found: ${name}")
  }

  /** Register a user-defined function, replacing one of the same name */
  def registerFunction(f: UserFunction): Unit = functions.synchronized {
    functions(f.name) = f
  }

  /** Remove a user-defined function */
  def dropFunction(name: String): Unit = functions.synchronized(functions.remove(name))

  /** The user-defined function `name`, if registered */
  def findFunction(name: String): Option[UserFunction] = functions.synchronized(functions.get(name))

  /**
    * The script functions (`= native '<path>'`) of this session, whose processes the host stops
    * with `scriptFunctions.stopIdle()` when a statement ends
    */
  lazy val scriptFunctions: ScriptFunctions = scripts()

  // An overlay for a part of a statement takes those of the catalog it copies, which the host stops
  private var scripts: () => ScriptFunctions = () => ScriptFunctions.newScriptFunctions()

end EngineCatalog

object EngineCatalog:
  val CatalogName = "memory"
  val SchemaName  = "main"

  /**
    * An empty compile-time catalog named `catalogName` that also resolves the built-in benchmark
    * tables (`tpch.sf1.lineitem`, see [[BenchmarkCatalogs]]), so the typer knows their columns, and
    * those of data files through `fileSchema` and `remoteFileSchema` (see
    * [[WvletEngine.fileSchema]]). With `shared`, it has the tables of another one
    */
  def compileCatalog(
      catalogName: String,
      dbType: wvlet.lang.compiler.DBType = wvlet.lang.compiler.DBType.Wvlet,
      fileSchema: String => Option[DataType.SchemaType] = _ => None,
      extra: CompileTables = CompileTables.none,
      remoteFileSchema: String => Option[DataType.SchemaType] = _ => None,
      shared: Option[wvlet.lang.catalog.InMemoryCatalog.Shared] = None
  ): wvlet.lang.catalog.InMemoryCatalog =
    import wvlet.lang.catalog.Catalog
    new wvlet.lang.catalog.InMemoryCatalog(catalogName, Nil, dbType, shared):
      override def currentDatabase: Option[String] = extra.current

      override def database(name: String): Option[Catalog] = extra.database(name)

      override def findFileSchema(path: String): Option[DataType.SchemaType] = fileSchema(path)

      override def findRemoteFileSchema(path: String): Option[DataType.SchemaType] =
        remoteFileSchema(path)

      override def builtInCatalogNames: Seq[String] = BenchmarkCatalogs.catalogNames

      override def builtInCatalog(name: String): Option[Catalog] = BenchmarkCatalogs.catalog(
        name,
        this.dbType
      )

      override def findTable(
          tableName: Catalog.TableName,
          defaultSchema: String
      ): Option[Catalog.TableDef] = extra
        .find(tableName, defaultSchema, None)
        .orElse {
          tableName.catalog match
            // Registered tables come first, as in EngineCatalog.lookup. The default lookup
            // ignores the catalog part, so another catalog's name reaches it only after the
            // benchmarks
            // `<alias>.<table>` names a table of an imported database, which has only `main`
            case None if tableName.schema.exists(extra.isAttached) =>
              super.findTable(s"${tableName.schema.get}.main", tableName.name)
            // The current database (`use <alias>`) holds names without a catalog part
            case None
                if extra.current.nonEmpty && tableName.schema.forall(_.equalsIgnoreCase("main")) =>
              super.findTable(s"${extra.current.get}.main", tableName.name)
            case None =>
              super.findTable(tableName, defaultSchema)
            case Some(c) if c.equalsIgnoreCase(this.catalogName) =>
              super.findTable(tableName, defaultSchema)
            // An attached database's tables are registered under schema `<alias>.<schema>`
            case Some(c) if extra.isAttached(c) =>
              super.findTable(s"${c}.${tableName.schema.getOrElse(defaultSchema)}", tableName.name)
            // Another catalog's name never falls back to this catalog's tables
            case Some(_) =>
              BenchmarkCatalogs.tableDef(tableName)
        }

      override def findTableAt(
          tableName: Catalog.TableName,
          defaultSchema: String,
          pin: wvlet.lang.model.plan.TablePin
      ): Option[Catalog.TableDef] = extra.find(tableName, defaultSchema, Some(pin))
    end new

  end compileCatalog

  /** Tables that the compile-time catalog resolves besides its registered ones */
  trait CompileTables:
    /** Whether catalog `name` is a database attached by alias, whose names never fall back */
    def isAttached(name: String): Boolean

    /** The imported database that names without a catalog part resolve in, if any */
    def current: Option[String] = None

    /** The catalog of the imported database `name` */
    def database(name: String): Option[wvlet.lang.catalog.Catalog] = None

    /**
      * A table at a pinned version, or a relation computed for each statement such as
      * `system.tables`; None leaves the name to the registered tables
      */
    def find(
        name: wvlet.lang.catalog.Catalog.TableName,
        defaultSchema: String,
        pin: Option[wvlet.lang.model.plan.TablePin]
    ): Option[wvlet.lang.catalog.Catalog.TableDef]

  object CompileTables:
    val none: CompileTables =
      new CompileTables:
        override def isAttached(name: String): Boolean = false
        override def find(
            name: wvlet.lang.catalog.Catalog.TableName,
            defaultSchema: String,
            pin: Option[wvlet.lang.model.plan.TablePin]
        ): Option[wvlet.lang.catalog.Catalog.TableDef] = None

  /**
    * A compile-time catalog with the columns of `tables` in the `main` schema, for the `wvlet`
    * dialect: with it, the typer knows each column's type, so stdlib methods such as
    * `o_comment.like(...)` resolve. Pass it to `Compiler.setDefaultCatalog`. `dbType` is the SQL
    * dialect the compiler targets (the catalog decides `Context.dbType`).
    */
  def toCompileCatalog(
      tables: Seq[TableSource],
      dbType: wvlet.lang.compiler.DBType = wvlet.lang.compiler.DBType.Wvlet,
      fileSchema: String => Option[DataType.SchemaType] = _ => None
  ): wvlet.lang.catalog.InMemoryCatalog =
    import wvlet.lang.catalog.Catalog
    val c = compileCatalog(CatalogName, dbType, fileSchema)
    c.createSchema(
      Catalog.TableSchema(Some(CatalogName), SchemaName),
      Catalog.CreateMode.CREATE_IF_NOT_EXISTS
    )
    tables.foreach { t =>
      val columns = t.schema.fields.map(f => Catalog.TableColumn(f.name, f.ptype.toDataType))
      c.createTable(
        Catalog.TableDef(Catalog.TableName(Some(CatalogName), Some(SchemaName), t.name), columns),
        Catalog.CreateMode.CREATE_IF_NOT_EXISTS
      )
    }
    c

end EngineCatalog
