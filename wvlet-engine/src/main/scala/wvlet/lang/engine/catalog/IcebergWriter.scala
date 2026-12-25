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
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.SourceIO
import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.vector.*
import wvlet.uni.cloud.iceberg.IcebergSnapshotConflict
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetDatasetBatchWriter
import wvlet.uni.cloud.parquet.ParquetDatasetWriteOptions
import wvlet.uni.cloud.parquet.ParquetException
import wvlet.uni.cloud.parquet.ParquetSchema
import wvlet.uni.cloud.parquet.ParquetTableFormat
import wvlet.uni.cloud.parquet.ParquetWriteMode
import wvlet.uni.cloud.parquet.ParquetWriteOptions

/**
  * Writes engine batches to a local Apache Iceberg table through uni's dataset writer: Parquet data
  * files under `data/` and a Hadoop-style commit (`metadata/vN.metadata.json`,
  * `version-hint.text`). Works on JVM, Scala.js (Node.js), and Native.
  *
  * A folder is an Iceberg table when it has a `metadata/` folder holding `.metadata.json` files.
  * The engine never deletes table files: a failed commit removes only the files it wrote.
  */
object IcebergWriter:
  private val supportedOptions = Set("format", "partition_by", "compression")

  /** Whether `path` is a folder holding an Iceberg table */
  def isTable(path: String): Boolean =
    val metadata = s"${path.stripSuffix("/")}/metadata"
    SourceIO.isDirectory(metadata) &&
    SourceIO.listFiles(metadata).exists(_.toString.endsWith(".metadata.json"))

  /**
    * `save to '<dir>' with format: 'iceberg'`: create a new Iceberg table (snapshot 1) at `path`.
    * Options: `partition_by` (comma-separated identity partition columns) and `compression`. On an
    * existing table, it commits a snapshot that replaces every row, as `save to t` does for a
    * warehouse table: the schema follows the result, and the table keeps its partition spec unless
    * `partition_by` is given or the result drops a partition column. Older snapshots and their
    * files stay. A non-empty folder that isn't an Iceberg table is an error. `reads` are the table
    * versions that the rows were made from: it fails if they are of this table and it changed since
    */
  def create(
      path: String,
      schema: Schema,
      batches: Seq[Batch],
      opts: Map[String, Any],
      reads: Seq[TableRead] = Nil
  ): Unit =
    val own = IcebergRead.of(path, reads)
    IcebergRead.writeAfter(IcebergRead.checkUnchanged(path, path, own))(
      createFrom(path, schema, batches, opts, own)
    )

  private def createFrom(
      path: String,
      schema: Schema,
      batches: Seq[Batch],
      opts: Map[String, Any],
      reads: Seq[IcebergRead]
  ): Unit =
    opts
      .keys
      .filterNot(supportedOptions.contains)
      .foreach { k =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"Unsupported Iceberg write option for the wvlet engine: ${k}")
      }
    val exists = isTable(path)
    if !exists && SourceIO.existsFile(path) &&
      (!SourceIO.isDirectory(path) || SourceIO.listFiles(path).nonEmpty)
    then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Cannot create an Iceberg table at ${path}: the path is not an empty folder")
    val partitionBy = opts
      .get("partition_by")
      .toSeq
      .flatMap(_.toString.split(","))
      .map(_.trim)
      .filter(_.nonEmpty)
    partitionBy.foreach { c =>
      if !schema.names.exists(_ == c) then
        throw StatusCode
          .COLUMN_NOT_FOUND
          .newException(s"Partition column ${c} is not found in the result to save")
    }
    val writeOptions = DataFileWriter.writeOptionsOf(opts)
    if exists then
      val replaced =
        if reads.isEmpty || partitionBy.nonEmpty then
          None
        else
          val ds = ParquetSource.openDataset(path)
          try IcebergRead.replacedFiles(ds, schema)
          finally ds.close()
      replace(
        path,
        schema,
        batches,
        replaced,
        // A replaced warehouse table's declared defaults and constraints no longer apply, as with
        // `save to t`
        Map(TableWriter.SpecProperty -> ""),
        IcebergRead.snapshotOf(reads),
        beforeCommit = () => IcebergRead.checkUnchanged(path, path, reads),
        partitionBy,
        writeOptions
      )
    else
      write(path, schema, batches, ParquetWriteMode.ErrorIfExists, partitionBy, writeOptions)

  end createFrom

  /**
    * `append to '<dir>'`: commit `batches` as a new snapshot of the Iceberg table at `path`.
    * `schema` must be the table's schema (names and types); uni keeps the table's partition spec.
    * It fails if the table changed since `reads`, those of its rows that `batches` were checked
    * against
    */
  def append(path: String, schema: Schema, batches: Seq[Batch], reads: Seq[TableRead] = Nil): Unit =
    val own = IcebergRead.of(path, reads)
    write(
      path,
      schema,
      batches,
      ParquetWriteMode.Append,
      beforeCommit = () => IcebergRead.checkUnchanged(path, path, own)
    )
    ParquetSource.folderAppends.incrementAndGet()

  /**
    * Commit `batches` to the Iceberg table at `path` with uni's `mode`. With `replacedFiles`
    * (Overwrite only), the commit removes just those data files, as [[ParquetSource.dataFiles]]
    * lists them; `properties` are table properties the commit sets. Without `overwriteSchema`, an
    * overwrite keeps the columns that `schema` lacks
    */
  private[engine] def write(
      path: String,
      schema: Schema,
      batches: Seq[Batch],
      mode: ParquetWriteMode,
      partitionBy: Seq[String] = Nil,
      writeOptions: ParquetWriteOptions = DataFileWriter.writeOptionsOf(Map.empty),
      replacedFiles: Seq[String] = Nil,
      properties: Map[String, String] = Map.empty,
      overwriteSchema: Boolean = true,
      beforeCommit: () => Unit = () => ()
  ): Unit =
    val pschema = DataFileWriter.parquetSchemaOf(schema)
    var options = optionsOf(mode)
      .withTableFormat(ParquetTableFormat.Iceberg)
      .withPartitionBy(partitionBy*)
      .withWriteOptions(writeOptions)
      .withTableProperties(properties)
    if !overwriteSchema || replacedFiles.nonEmpty then
      options = options.withOverwriteSchema(false)
    if replacedFiles.nonEmpty then
      options = options.withReplacedFiles(replacedFiles)
    try
      commit(
        Parquet.newDatasetBatchWriter(path, pschema, options),
        pschema,
        schema,
        batches,
        beforeCommit
      )
    catch
      case e: ParquetException =>
        throw failed(path, e)

  end write

  /** Options of `mode`, whose overwrite gives the table exactly the columns of the rows */
  private[catalog] def optionsOf(mode: ParquetWriteMode): ParquetDatasetWriteOptions =
    ParquetDatasetWriteOptions
      .default
      .withMode(mode)
      .withOverwriteSchema(mode == ParquetWriteMode.Overwrite)
      .withWriteOptions(DataFileWriter.writeOptionsOf(Map.empty))

  /**
    * Opens a write that replaces the rows of a table. With `replaced`, it removes only those files,
    * so that rows which another writer adds before the commit stay. A commit can't replace no
    * files, so a table without any is appended to. A table that uni can only replace as a whole,
    * such as one with a partition spec that it can't write, is replaced so. With `snapshot`, the
    * one that the rows were made from, replacing the whole table fails when it has another by then
    */
  private[catalog] def openReplace[A](
      replaced: Option[Seq[String]],
      snapshot: Option[Option[Long]] = None
  )(open: ParquetDatasetWriteOptions => A): A =
    val overwrite = optionsOf(ParquetWriteMode.Overwrite)
    val whole     = snapshot.fold(overwrite)(overwrite.withExpectedSnapshot)
    replaced match
      case Some(files) =>
        val options =
          if files.isEmpty then
            optionsOf(ParquetWriteMode.Append)
          else
            overwrite.withOverwriteSchema(false).withReplacedFiles(files)
        try
          open(options)
        catch
          case _: ParquetException =>
            open(whole)
      case None =>
        open(whole)

  /** Replaces the rows of the table at `path`, as [[openReplace]] does, or creates the table */
  private[catalog] def replace(
      path: String,
      schema: Schema,
      batches: Seq[Batch],
      replaced: Option[Seq[String]],
      properties: Map[String, String],
      snapshot: Option[Option[Long]],
      beforeCommit: () => Unit,
      partitionBy: Seq[String] = Nil,
      writeOptions: ParquetWriteOptions = DataFileWriter.writeOptionsOf(Map.empty)
  ): Unit =
    val pschema = DataFileWriter.parquetSchemaOf(schema)
    try
      val writer =
        openReplace(replaced, snapshot)(options =>
          Parquet.newDatasetBatchWriter(
            path,
            pschema,
            options
              .withTableFormat(ParquetTableFormat.Iceberg)
              .withPartitionBy(partitionBy*)
              .withWriteOptions(writeOptions)
              .withTableProperties(properties)
          )
        )
      commit(writer, pschema, schema, batches, beforeCommit)
    catch
      case e: ParquetException =>
        throw failed(path, e)

  /**
    * Whether the commit that failed with `e` may be in the table anyway. uni's errors for that are
    * subclasses of its plain error
    */
  private[catalog] def mayHaveLanded(e: Throwable): Boolean = Iterator
    .iterate(e)(_.getCause)
    .takeWhile(_ != null)
    .take(20)
    .exists {
      case _: IcebergSnapshotConflict =>
        false
      case p: ParquetException =>
        p.getClass != classOf[ParquetException]
      case _ =>
        false
    }

  private[catalog] def failed(path: String, e: ParquetException): WvletLangException =
    e match
      case _: IcebergSnapshotConflict =>
        IcebergRead.changedMeanwhile(path)
      case _ =>
        StatusCode
          .NOT_IMPLEMENTED
          .newException(s"Cannot write the Iceberg table ${path}: ${e.getMessage}", e)

  /** Write `batches` with `writer`, whose close commits them; an error takes its files back */
  private[catalog] def commit(
      writer: ParquetDatasetBatchWriter,
      pschema: ParquetSchema,
      schema: Schema,
      batches: Seq[Batch],
      beforeCommit: () => Unit = () => ()
  ): Unit =
    try
      batches.foreach { b =>
        if b.size > 0 then
          writer.write(DataFileWriter.columnBatchOf(pschema, schema, b))
      }
      beforeCommit()
      writer.close()
    catch
      case e: Throwable =>
        try
          writer.abort()
        catch
          case s: Throwable =>
            e.addSuppressed(s)
        throw e

end IcebergWriter
