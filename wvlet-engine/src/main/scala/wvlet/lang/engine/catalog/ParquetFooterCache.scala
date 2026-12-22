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

import wvlet.lang.compiler.SourceIO
import wvlet.uni.cloud.parquet.ByteSource
import wvlet.uni.cloud.parquet.ColumnStatistics
import wvlet.uni.cloud.parquet.DatasetFile
import wvlet.uni.cloud.parquet.format.FileMetaData
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetFile
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.cloud.parquet.ParquetDataset
import wvlet.uni.cloud.parquet.ParquetSchema
import wvlet.uni.io.FileSystem

/**
  * Parsed footers of local Parquet files, shared by every [[ParquetSource]] of the process, so that
  * planning and each scan of the same file don't read and parse its footer again (the
  * `parquet_footer_cache` optimization, after DuckDB's `parquet_metadata_cache`).
  *
  * An entry is valid while the file's size and last-modified time stay the same. Both are read
  * before the footer, so a rewrite during the read can't be filed under the new file's key. A
  * symbolic link, a file without a last-modified time, or one modified within [[RecentWriteMillis]]
  * of the read (mtime can be coarse), is opened without caching its footer. At most [[MaxEntries]]
  * files and [[MaxChunks]] column chunks (row groups times columns, about the parsed footers' size)
  * are kept, evicting the least recently used: all of TPC-H SF1000's 500-file tables fit, so a
  * distributed worker parses each footer once across queries. Without `parquet_footer_cache_chunks`
  * in the process's options, at most [[MaxEntriesWithoutChunks]] files are kept.
  */
object ParquetFooterCache:

  /** Up to how many files keep their footer */
  val MaxEntries: Int = 8192

  /** Up to how many column chunks the kept footers describe */
  val MaxChunks: Long = 4_000_000

  /** Up to how many files keep their footer without `parquet_footer_cache_chunks` */
  val MaxEntriesWithoutChunks: Int = 256

  /**
    * The (files, column chunks) limits, by whether `parquet_footer_cache_chunks` is enabled
    */
  def limits(byChunks: Boolean): (Int, Long) =
    if byChunks then
      (MaxEntries, MaxChunks)
    else
      (MaxEntriesWithoutChunks, Long.MaxValue)

  private lazy val processLimits: (Int, Long) = limits(
    OptimizerOptions.fromSystem().isEnabled(Optimization.ParquetFooterCacheChunks)
  )

  /** A file modified this recently is parsed again on every open */
  val RecentWriteMillis: Long = 10000

  /**
    * The footer of one version of a file (its `size` and `lastModified` in epoch milliseconds),
    * with the column statistics of its first [[ParquetFile]], computed once
    */
  final class Entry private[engine] (
      val size: Long,
      val lastModified: Long,
      val metadata: FileMetaData,
      val chunks: Long = 0
  ):
    @volatile
    private var stats: Map[String, ColumnStatistics] = null

    /**
      * The statistics of each leaf column, from `f` (a file opened from this entry) the first time
      */
    def columnStatistics(f: ParquetFile): Map[String, ColumnStatistics] =
      var s = stats
      if s == null then
        s = f.columnStatistics
        stats = s
      s

  /**
    * A file opened through the cache: `entry` is set when its footer is cached, `hit` when reused
    */
  case class Opened(file: ParquetFile, entry: Option[Entry], hit: Boolean):
    /** The file's column statistics, kept with its cache entry when there is one */
    def columnStatistics: Map[String, ColumnStatistics] = entry
      .map(_.columnStatistics(file))
      .getOrElse(file.columnStatistics)

  // Access-ordered, so that the eldest entry is the least recently used
  private val entries = java.util.LinkedHashMap[String, Entry](16, 0.75f, true)
  // The column chunks of the kept entries
  private var chunks = 0L

  /** The column chunks the kept footers describe */
  def keptChunks: Long = entries.synchronized(chunks)

  /** Keep `e` for `path`, evicting the least recently used entries over the limits */
  private[engine] def keep(
      path: String,
      e: Entry,
      maxEntries: Int = MaxEntries,
      maxChunks: Long = MaxChunks
  ): Unit = entries.synchronized {
    Option(entries.put(path, e)).foreach(old => chunks -= old.chunks)
    chunks += e.chunks
    val it = entries.entrySet().iterator()
    while (entries.size() > maxEntries || chunks > maxChunks) && it.hasNext do
      val eldest = it.next()
      if eldest.getKey != path then
        chunks -= eldest.getValue.chunks
        it.remove()
  }

  /**
    * The version (size, last-modified epoch milliseconds) of the local file at `path`, or None when
    * it can't be trusted to change on a rewrite: a symbolic link (uni stats the link itself), a
    * file without a last-modified time, or a path that can't be stat-ed. Take it before reading the
    * file, so that it describes the bytes read or an older version
    */
  def fileVersion(path: String): Option[(Long, Long)] =
    try
      val info = FileSystem.info(path)
      if info.isFile then
        info.lastModified.map(t => (info.size, t.toEpochMilli))
      else
        None
    catch
      case _: Exception =>
        None

  private lazy val directFooters: Boolean = OptimizerOptions
    .fromSystem()
    .isEnabled(Optimization.ParquetDirectFooter)

  /** Open the local file at `path`, reading its footer */
  private[engine] def read(path: String): ParquetFile =
    if directFooters then
      ParquetFooterReader.open(ByteSource.ofFile(path))
    else
      Parquet.open(path)

  /** Whether a file last modified at `mtime` was written too recently for its version to be kept */
  def isRecentWrite(mtime: Long): Boolean = isRecentWrite(mtime, System.currentTimeMillis())

  /** [[isRecentWrite]] for a version that was seen at `now` */
  def isRecentWrite(mtime: Long, now: Long): Boolean = now - mtime < RecentWriteMillis

  /** Open the local Parquet file at `path`, reusing its cached footer when the file is unchanged */
  def open(path: String): Opened =
    val stat = fileVersion(path)
    stat match
      case None =>
        Opened(read(path), None, false)
      case Some((size, mtime)) =>
        val cached = entries.synchronized(entries.get(path))
        if cached != null && cached.size == size && cached.lastModified == mtime then
          Opened(Parquet.open(path, cached.metadata), Some(cached), true)
        else
          // Parse outside the lock, so that opening other files doesn't wait
          val f = read(path)
          if isRecentWrite(mtime) then
            entries.synchronized(Option(entries.remove(path)).foreach(old => chunks -= old.chunks))
            Opened(f, None, false)
          else
            val e = Entry(
              size,
              mtime,
              f.metadata,
              f.rowGroups.iterator.map(_.columns.size.toLong).sum
            )
            val (maxEntries, maxChunks) = processLimits
            keep(path, e, maxEntries, maxChunks)
            Opened(f, Some(e), false)

  end open

  /** Up to how many local folders keep their schema */
  val MaxDatasetSchemas: Int = 64

  private type DatasetKey = (IndexedSeq[(String, Long, Long)], IndexedSeq[Any])

  private val datasetSchemas =
    new java.util.LinkedHashMap[DatasetKey, ParquetSchema](16, 0.75f, true):
      override def removeEldestEntry(e: java.util.Map.Entry[DatasetKey, ParquetSchema]): Boolean =
        size() > MaxDatasetSchemas

  private lazy val processDatasetSchemas: Boolean = OptimizerOptions
    .fromSystem()
    .isEnabled(Optimization.ParquetDatasetSchemaCache)

  /**
    * The schema of the local dataset `ds`, computed by `read` (which parses every file's footer)
    * once across queries while its files and partition columns stay the same: each file's path,
    * size, and last-modified time, read before `read`. A file whose version can't be trusted
    * ([[fileVersion]]), was written within [[RecentWriteMillis]], or whose size differs from the
    * listing's is read each time, as is every dataset without `parquet_dataset_schema_cache`, one
    * without files (whose schema comes from `_common_metadata`), and a table (Iceberg or Delta),
    * whose metadata can change the schema while its files stay the same
    */
  def datasetSchema(ds: ParquetDataset)(read: => ParquetSchema): ParquetSchema =
    datasetSchema(ds, processDatasetSchemas)(read)

  private[engine] def datasetSchema(ds: ParquetDataset, enabled: Boolean)(
      read: => ParquetSchema
  ): ParquetSchema = datasetSchema(ds, enabled && !isTable(ds), f => fileVersion(f.path))(read)

  /** [[datasetSchema]] of a dataset whose files have the versions `version` gives */
  private[catalog] def datasetSchemaAt(
      ds: ParquetDataset,
      isTable: Boolean,
      version: DatasetFile => Option[(Long, Long)]
  )(read: => ParquetSchema): ParquetSchema =
    datasetSchema(ds, processDatasetSchemas && !isTable, version)(read)

  private def datasetSchema(
      ds: ParquetDataset,
      cached: Boolean,
      version: DatasetFile => Option[(Long, Long)]
  )(read: => ParquetSchema): ParquetSchema =
    val versions =
      if cached && ds.files.nonEmpty then
        ds.files
          .map(f =>
            version(f).collect {
              case (size, mtime) if size == f.size && !isRecentWrite(mtime) =>
                (f.path, size, mtime)
            }
          )
      else
        IndexedSeq(None)
    if versions.exists(_.isEmpty) then
      read
    else
      val key: DatasetKey = (versions.flatten, ds.partitionColumns)
      datasetSchemas.synchronized(Option(datasetSchemas.get(key))) match
        case Some(s) =>
          s
        case None =>
          val s = read
          datasetSchemas.synchronized(datasetSchemas.put(key, s))
          s

  private def isTable(ds: ParquetDataset): Boolean =
    ds.tableProperties.nonEmpty || ParquetSource.isIcebergPath(ds.root) ||
      SourceIO.isDirectory(s"${ds.root.stripSuffix("/")}/_delta_log")

  /** Whether `path` has a cached footer (for tests) */
  def contains(path: String): Boolean = entries.synchronized(entries.containsKey(path))

  /** Drop every cached footer */
  def clear(): Unit =
    entries.synchronized {
      entries.clear()
      chunks = 0
    }
    datasetSchemas.synchronized(datasetSchemas.clear())

end ParquetFooterCache
