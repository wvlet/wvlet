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
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.engine.catalog.lstore.EmptyLogTable
import wvlet.lang.engine.catalog.lstore.DeletedLogTable
import wvlet.lang.engine.catalog.lstore.LogTable
import wvlet.lang.engine.catalog.lstore.LogTableFiles
import wvlet.lang.engine.distributed.ExchangeInput
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.Schema
import wvlet.uni.io.IOPath

/**
  * A [[TableSource]] as values, which another process of the same build, with the same files,
  * re-opens into a source that reads the same data ([[SourceDescriptor.open]]). Paths are absolute,
  * so the process may run in another working directory
  */
enum SourceDescriptor:
  /**
    * A local Parquet file, folder, glob, or Iceberg table, or a fixed list of local files, with the
    * flags of [[ParquetSource]] that decide how it is read. A process that opens it reads the files
    * of `versions`, at those versions, or fails; without `versions`, it reads what it finds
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
      icebergRowGroups: Boolean,
      versions: Option[LocalVersions] = None,
      binaryAsString: Boolean = false
  )

  /**
    * A local JSON, JSON Lines, or NDJSON file, optionally gzipped, read in parts with `parallel`.
    * With `layout`, the parts of `version` of the file, the process that opens it doesn't look for
    * them
    */
  case Json(
      name: String,
      path: String,
      version: Option[FileVersion] = None,
      parallel: Boolean = true,
      fromBytes: Boolean = true,
      layout: Option[JsonLayout] = None
  )

  /** A local CSV or TSV file with a header row, as [[Json]] */
  case Csv(
      name: String,
      path: String,
      version: Option[FileVersion] = None,
      parallel: Boolean = true,
      layout: Option[CsvLayout] = None,
      texts: Seq[CsvText] = Nil
  )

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

  /** The files of one version of an L-Store table on a file system or an object store */
  case LStore(files: LogTableFiles)

  /** An L-Store table at `path` without data files, or whose files a scan's filter all skips */
  case EmptyLStore(name: String, path: String, schema: Schema, keys: Seq[Seq[String]])

  /**
    * A Parquet file on https or S3 at the version `file`, a glob on S3 as `listings` tell its
    * files' versions, or an Iceberg table on https or S3 at the version `table`. A process that
    * opens it reads those versions or fails, with its own credentials. It reads, and follows
    * redirects, only under the prefixes `allowed`, when the server has such a policy
    */
  case RemoteParquet(
      name: String,
      path: String,
      s3: S3Settings,
      footerCache: Boolean,
      declaredKeys: Seq[Seq[String]],
      file: Option[ObjectVersion],
      listings: Seq[RemoteListing],
      allowed: Option[Seq[String]] = None,
      table: Option[RemoteTableVersion] = None,
      binaryAsString: Boolean = false
  )

end SourceDescriptor

object SourceDescriptor:
  /** Sources whose files and footers take time to open, which a query's tasks share */
  type Files = Parquet | RemoteParquet | LStore

  /** `path` from the working directory when it is relative; a remote path is kept */
  private[catalog] def absolute(path: String): String =
    if RemoteAccess.isRemote(path) || IOPath.parse(path).isAbsolute then
      path
    else
      IOPath.currentDir.resolve(path).path

  /** A new source that reads the files `d` describes */
  def openFiles(d: Files): TableSource = filesSource(d, parallelFooters = false)

  private def filesSource(d: Files, parallelFooters: Boolean): TableSource =
    d match
      case p: Parquet =>
        p.versions.foreach(LocalSnapshot.checkVisible)
        ParquetSource(
          p.name,
          p.path,
          footerCache = p.footerCache,
          declaredKeys = p.declaredKeys,
          folderFiles = p.folderFiles,
          datasetFiles = p.datasetFiles,
          partitionRowFilters = p.partitionRowFilters,
          icebergRowGroups = p.icebergRowGroups,
          files = p.files,
          parallelFooters = parallelFooters,
          local = p.versions.map(LocalSnapshot.at(p.path, p.files, _)),
          binaryAsString = p.binaryAsString
        )
      case r: RemoteParquet =>
        ParquetSource.ofRemote(r)
      case LStore(files) =>
        files.open(parallelFooters)

  /**
    * A new source that reads the files `d` describes, with its folder listed (and its files opened)
    * before it is returned, so that the tasks sharing it don't each list it. With `sharedPlanning`,
    * a folder of plain files also selects each scan's row groups once for those tasks, reading
    * footers in parallel ([[ParquetFolder.sharedPlanning]]). With `parallelFooters`
    * (`parallel_folder_footers`), the folder reads its files' footers in parallel as it opens
    */
  def openListed(
      d: Files,
      sharedPlanning: Boolean = false,
      parallelFooters: Boolean = false
  ): TableSource =
    val s = filesSource(d, parallelFooters)
    s match
      case t: LogTable if sharedPlanning =>
        t.sharePlanning()
      case ps: ParquetSource =>
        ps.folder match
          case Some(f: ParquetFolder) if sharedPlanning =>
            f.sharedPlanning = true
          case _ =>
      case d: DeletedLogTable if sharedPlanning =>
        d.sharePlanning()
      case _ =>
    s

  /** A source that reads the data `d` describes, with its [[Files]] sources from `files` */
  def open(d: SourceDescriptor, files: Files => TableSource = openFiles): TableSource =
    d match
      case p: Parquet =>
        files(p)
      case r: RemoteParquet =>
        files(r)
      case l: LStore =>
        files(l)
      case EmptyLStore(name, path, schema, keys) =>
        EmptyLogTable(name, path, schema, keys, Map.empty)
      case Json(name, path, version, parallel, fromBytes, layout) =>
        JsonSource(
          name,
          path,
          version = version,
          parallel = parallel,
          fromBytes = fromBytes,
          known = layout
        )
      case Csv(name, path, version, parallel, layout, texts) =>
        CsvSource(name, path, version = version, parallel = parallel, known = layout, texts = texts)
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
        BucketedSource(open(source, files), column, buckets)

end SourceDescriptor
