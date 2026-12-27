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
import wvlet.lang.engine.catalog.DataFileWriter
import wvlet.lang.engine.catalog.FolderFiles
import wvlet.lang.engine.catalog.FolderListing
import wvlet.lang.engine.catalog.ObjectDatabases
import wvlet.lang.engine.catalog.ParquetFolder
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.ScanSplits
import wvlet.lang.engine.vector.*
import wvlet.uni.cloud.parquet.ParquetDataset
import wvlet.uni.cloud.parquet.ParquetException
import wvlet.uni.cloud.parquet.ParquetFile
import wvlet.uni.cloud.parquet.ParquetSchema

import java.io.OutputStream
import scala.collection.immutable.ArraySeq

/** Parquet data files, whose fields carry their column ids as `field_id`s */
object ParquetLogFiles extends LogFileFormat:
  override def suffix: String = ".parquet"

  override def write(
      out: OutputStream,
      schema: Schema,
      columnIds: Seq[Int],
      rows: Iterator[Batch],
      rowGroupRows: Option[Int]
  ): Unit = DataFileWriter.writeParquet(
    out,
    schema,
    rows,
    columnIds.zip(schema.fields).flatMap((id, f) => LogTable.fieldIdsOf(id, f.ptype)),
    rowGroupRows.getOrElse(DataFileWriter.defaultRowGroupRows(onObjectStore = false))
  )

  override def table(version: LogTableVersion): LogTable = ParquetLogTable(version)

  override def part(name: String, file: DataFile, columns: => Seq[LogColumn]): LogPart =
    ParquetLogPart(name, file, columns)

  override def olderPart(
      name: String,
      location: String,
      file: DataFile,
      columns: Seq[LogColumn]
  ): LogPart = OlderParquetLogPart(name, location, file, columns)

  /**
    * The table's `columns` that the data file at `path` with Parquet schema `file` holds: each
    * one's name and type in the file, of the field whose `field_id` is the column's
    */
  def columnMap(
      columns: Seq[LogColumn],
      path: String,
      file: ParquetSchema
  ): Map[String, (String, PType)] =
    val byId = file.fields.flatMap(f => f.fieldId.map(_ -> f)).toMap
    if byId.isEmpty then
      throw StatusCode
        .CORRUPTED_DATA_FILE
        .newException(s"Data file ${path} has no Parquet field ids")
    columns
      .flatMap(c =>
        byId
          .get(LogTable.fieldIdOf(c.id))
          .map { f =>
            val inFile = ParquetSource.ptypeOf(f)
            // A text column of the table whose file has no string annotation
            val t =
              if inFile == PType.BinaryT && c.ptype == PType.Str then
                PType.Str
              else
                inFile
            c.name -> (f.name, t)
          }
      )
      .toMap

end ParquetLogFiles

/**
  * Reads the files as a [[ParquetSource]] of a file list does, so a scan splits into row groups and
  * skips and filters rows by them, and what the catalog doesn't know comes from the footers
  */
private class ParquetLogTable(val version: LogTableVersion)
    extends ParquetSource(
      version.name,
      version.location,
      declaredKeys = version.keys,
      files = Some(version.logFiles.map(_.path)),
      parallelFooters = version.parallelOpen
    )
    with LogTable:
  // A file that its first read finds damaged must fail, not be read in another way
  override private[catalog] def mustReadAsFiles: Boolean =
    mapsColumns || LogDataFiles.enabled && ObjectDatabases.contains(version.location)

  override private[catalog] def folder: Option[FolderFiles] =
    try
      super.folder
    catch
      case e: ParquetException =>
        // uni wraps what a read of a footer throws
        throw Iterator
          .iterate[Throwable](e)(_.getCause)
          .takeWhile(_ != null)
          .take(10)
          .collectFirst { case w: WvletLangException =>
            w
          }
          .getOrElse(e)

  override protected def checkFiles(): Unit = checkSizes()

  // Has the footers of the files `paths` ready for the columns that `spec` reads
  private def prefetch(spec: ScanSpec, paths: => Seq[String] = logFiles.map(_.path)): Unit =
    if ObjectDatabases.contains(version.location) then
      checkSizes()
      val names = spec
        .columns
        .map(
          _ ++ spec.filter.toSeq.flatMap(_.columnNames) ++
            spec.rowFilter.toSeq.flatMap(_.columnNames)
        )
      val read =
        names.fold(columns)(ns => columns.filter(c => ns.exists(_.equalsIgnoreCase(c.name))))
      LogDataFiles.prefetch(paths, read.map(c => LogTable.fieldIdOf(c.id)).toSet)

  override def scan(spec: ScanSpec): Iterator[Batch] =
    prefetch(spec)
    super.scan(spec)

  override def scanSplits(spec: ScanSpec): Option[ScanSplits] =
    prefetch(spec)
    super.scanSplits(spec)

  override def bucketSplits(spec: ScanSpec, column: String): Option[ScanSplits] =
    prefetch(spec)
    super.bucketSplits(spec, column)

  override private[catalog] def fileScanSplits(
      spec: ScanSpec,
      paths: IndexedSeq[String],
      keep: Int => Boolean,
      record: (() => Unit) => Unit
  ): Option[ScanSplits] =
    prefetch(spec, paths.indices.filter(keep).map(paths))
    super.fileScanSplits(spec, paths, keep, record)

  override protected def readSchema: Schema = catalogSchema.getOrElse(super.readSchema)

  override private[catalog] def openListed(
      l: FolderListing,
      ds: ParquetDataset
  ): Option[FolderFiles] =
    val opened =
      if mapsColumns then
        None
      else
        super.openListed(l, ds)
    val files =
      opened match
        case Some(f: ParquetFolder) =>
          f.files
        case _ =>
          l.files.map((p, _) => ParquetSource(name, p, footerCache))
    if !mapsColumns && files.forall(hasTableOrder) then
      opened
    else
      val maps = files.map(f => ParquetLogFiles.columnMap(columns, f.path, f.parquetSchema))
      Some(ParquetFolder.mapped(files, l, ds, schema, maps))

  // Older builds wrote a table replaced with other columns in its query's column order
  private def hasTableOrder(f: ParquetSource): Boolean =
    val ids = f.parquetSchema.fields.map(_.fieldId)
    ids.forall(_.isEmpty) || ids == columns.map(c => Some(LogTable.fieldIdOf(c.id)))

  override private[catalog] def sharePlanning(): Unit =
    folder match
      case Some(f: ParquetFolder) =>
        f.sharedPlanning = true
      case _ =>

end ParquetLogTable

private class ParquetLogPart(name: String, val file: DataFile, columns: => Seq[LogColumn])
    extends ParquetSource(name, file.path)
    with LogPart:
  override def isOlder: Boolean = false

  // In the table's order, which the file's fields may not have
  override protected def readSchema: Schema =
    val inFile = super.readSchema
    val ids    = parquetSchema.fields.map(_.fieldId)
    val order  = columns.map(c => ids.indexOf(Some(LogTable.fieldIdOf(c.id)))).toIndexedSeq
    if order.size != inFile.size || order.contains(-1) || order == inFile.fields.indices then
      inFile
    else
      Schema(order.map(inFile.fields))

  /** Its row groups */
  override def fileParts(spec: ScanSpec): Option[IndexedSeq[LogFilePart]] =
    def reading[A](read: ParquetFile => A): A =
      val f = openForScan(spec)
      try read(f)
      finally f.close()
    val sizes  = reading(_.rowGroups.map(_.numRows))
    val starts = sizes.scanLeft(0L)(_ + _)
    Some(
      sizes
        .indices
        .map(g =>
          new LogFilePart:
            override def rows: Long                  = sizes(g)
            override def read(at: Array[Int]): Batch =
              val positions =
                Option.when(at.length < rows)(ArraySeq.unsafeWrapArray(at.map(starts(g) + _)))
              reading(readRowGroup(_, g, spec, positions))
        )
    )

end ParquetLogPart

private class OlderParquetLogPart(
    name: String,
    location: String,
    val file: DataFile,
    columns: Seq[LogColumn]
) extends ParquetLogTable(
      LogTableVersion(
        name,
        location,
        IndexedSeq(file),
        columns,
        Nil,
        Map.empty,
        olderFiles = Set(file.path)
      )
    )
    with LogPart:
  override def isOlder: Boolean                                           = true
  override def fileParts(spec: ScanSpec): Option[IndexedSeq[LogFilePart]] = None
