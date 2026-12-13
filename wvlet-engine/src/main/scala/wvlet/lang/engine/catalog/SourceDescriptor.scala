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

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.distributed.ExchangeInput
import wvlet.lang.engine.vector.PType
import wvlet.uni.io.IOPath

/**
  * A [[TableSource]] as values, which another process of the same build, with the same files,
  * re-opens into a source that reads the same data ([[SourceDescriptor.open]]). Paths are absolute,
  * so the process may run in another working directory
  */
enum SourceDescriptor:
  /**
    * A local Parquet file, folder, glob, or Iceberg table, or a fixed list of local files, with the
    * flags of [[ParquetSource]] that decide how it is read
    */
  case Parquet(
      name: String,
      path: String,
      files: Option[IndexedSeq[String]],
      footerCache: Boolean,
      declaredKeys: Seq[Seq[String]],
      folderFiles: Boolean,
      datasetFiles: Boolean,
      partitionRowFilters: Boolean,
      icebergRowGroups: Boolean
  )

  /** A local JSON, JSON Lines, or NDJSON file, optionally gzipped */
  case Json(name: String, path: String)

  /** A local CSV or TSV file with a header row */
  case Csv(name: String, path: String)

  /** A table of a built-in benchmark catalog (`tpch`, `tpcds`) at a scale factor */
  case Generated(catalog: String, scaleFactor: Double, table: String)

  /**
    * The rows a consumer task reads from producer `stage` of a distributed query, by `mode` (an
    * [[wvlet.lang.engine.distributed.ExchangeMode]] name), with the columns `names` of `types`.
    * Opened, it is a placeholder that the worker binds to the task's buckets before running it.
    * `mergeKey` is the column whose order the producer streams are merged by, or -1
    */
  case Exchange(
      stage: Int,
      mode: String,
      names: IndexedSeq[String],
      types: IndexedSeq[PType],
      mergeKey: Int = -1
  )

  /**
    * The source `source` describes, its scan parts read by tasks by their buckets of `column`, of
    * which it has `buckets`
    */
  case Bucketed(source: SourceDescriptor, column: String, buckets: Int)

end SourceDescriptor

object SourceDescriptor:
  /** `path` from the working directory when it is relative */
  private[catalog] def absolute(path: String): String =
    if IOPath.parse(path).isAbsolute then
      path
    else
      IOPath.currentDir.resolve(path).path

  /** A new source that reads the Parquet data `p` describes */
  def openParquet(p: Parquet): TableSource = parquetSource(p, parallelFooters = false)

  private def parquetSource(p: Parquet, parallelFooters: Boolean): TableSource = ParquetSource(
    p.name,
    p.path,
    p.footerCache,
    p.declaredKeys,
    p.folderFiles,
    p.datasetFiles,
    p.partitionRowFilters,
    p.icebergRowGroups,
    files = p.files,
    parallelFooters = parallelFooters
  )

  /**
    * A new source that reads the Parquet data `p` describes, with its folder listed (and its files
    * opened) before it is returned, so that the tasks sharing it don't each list it. With
    * `sharedPlanning`, a folder of plain files also selects each scan's row groups once for those
    * tasks, reading footers in parallel ([[ParquetFolder.sharedPlanning]]). With `parallelFooters`
    * (`parallel_folder_footers`), the folder reads its files' footers in parallel as it opens
    */
  def openListed(
      p: Parquet,
      sharedPlanning: Boolean = false,
      parallelFooters: Boolean = false
  ): TableSource =
    val s = parquetSource(p, parallelFooters)
    s match
      case ps: ParquetSource =>
        ps.folder match
          case Some(f: ParquetFolder) if sharedPlanning =>
            f.sharedPlanning = true
          case _ =>
      case _ =>
    s

  /** A source that reads the data `d` describes, with its Parquet sources from `parquet` */
  def open(d: SourceDescriptor, parquet: Parquet => TableSource = openParquet): TableSource =
    d match
      case p: Parquet =>
        parquet(p)
      case Json(name, path) =>
        JsonSource(name, path)
      case Csv(name, path) =>
        CsvSource(name, path)
      case Generated(catalog, sf, table) =>
        BenchmarkCatalogs
          .table(catalog, sf, table)
          .getOrElse {
            throw StatusCode
              .TABLE_NOT_FOUND
              .newException(s"No ${catalog} table ${table} at scale factor ${sf}")
          }
      case e: Exchange =>
        ExchangeInput.of(e)
      case Bucketed(source, column, buckets) =>
        BucketedSource(open(source, parquet), column, buckets)

end SourceDescriptor
