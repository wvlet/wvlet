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
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.cloud.parquet.ParquetSchema

import java.io.OutputStream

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

  override def part(name: String, file: DataFile): LogPart = ParquetLogPart(name, file)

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
    if !mapsColumns then
      super.openListed(l, ds)
    else
      val files = l.files.map((p, _) => ParquetSource(name, p, footerCache))
      val maps  = files.map(f => ParquetLogFiles.columnMap(columns, f.path, f.parquetSchema))
      Some(ParquetFolder.mapped(files, l, ds, schema, maps))

  override private[catalog] def sharePlanning(): Unit =
    folder match
      case Some(f: ParquetFolder) =>
        f.sharedPlanning = true
      case _ =>

end ParquetLogTable

private class ParquetLogPart(name: String, val file: DataFile)
    extends ParquetSource(name, file.path)
    with LogPart:
  override def isOlder: Boolean = false

  /** Its row groups */
  override def fileParts(spec: ScanSpec): Option[IndexedSeq[LogFilePart]] =
    def reading[A](read: ParquetFile => A): A =
      val f = openForScan(spec)
      try read(f)
      finally f.close()
    val sizes = reading(_.rowGroups.map(_.numRows))
    Some(
      sizes
        .indices
        .map(g =>
          new LogFilePart:
            override def rows: Long                  = sizes(g)
            override def read(at: Array[Int]): Batch = reading { f =>
              ParquetLogPart
                .fewRows(ParquetLogPart.this, f, g, sizes(g).toInt, at, spec)
                .getOrElse(LogPart.select(readRowGroup(f, g, spec), at))
            }
        )
    )

end ParquetLogPart

private object ParquetLogPart:
  /** How many integer columns [[fewRows]] tries */
  private val MaxKeyColumns = 3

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
    val maxRows = size / 20
    val read    = spec.columns.get
    // What costs much to decode, and can be read for some rows only
    val hasStrings = p
      .schema
      .fields
      .exists(c => read.contains(c.name) && (c.ptype == PType.Str || c.ptype == PType.BinaryT))
    if at.length > maxRows || !hasStrings then
      None
    else
      // The wider its range, the fewer rows may share a value. With no more values than this, the
      // average one is in too many
      val minWidth = 20.0
      p.schema
        .fields
        .filter(c => c.ptype == PType.Int64 || c.ptype == PType.Int32)
        .flatMap(c => p.columnRange(c.name).map((min, max) => c -> (max.toDouble - min.toDouble)))
        .filter(_._2 >= minWidth)
        .sortBy(-_._2)
        .map(_._1)
        .iterator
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
            val wanted = ParquetFilter.IntegerSet.of(at.map(values(_)))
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
              LogPart.select(
                p.readRowGroup(f, g, spec.copy(rowFilter = Some(ParquetFilter.In(c.name, wanted)))),
                places
              )
            )
        }
        .nextOption()
    end if

  end fewRows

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
