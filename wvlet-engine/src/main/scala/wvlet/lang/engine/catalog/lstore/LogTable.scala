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
import wvlet.lang.engine.catalog.FolderFiles
import wvlet.lang.engine.catalog.FolderListing
import wvlet.lang.engine.catalog.ParquetFolder
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.catalog.WarehouseTable
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LogValue.LongValue
import wvlet.uni.cloud.parquet.ParquetDataset
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.cloud.parquet.ParquetSchema

import scala.collection.mutable

/** A column of an L-Store table's current schema */
case class LogColumn(id: Int, name: String, dataType: String):
  val ptype: PType = LogWarehouse.ptypeOf(dataType)

/**
  * A table of a [[LogWarehouse]] with data files: the fixed file list of one catalog version, each
  * file with the column statistics the catalog keeps (`files` have absolute paths).
  *
  * With `catalogStats` (`log_catalog_pruning`), the schema, row counts, integer and date ranges
  * (per file for [[partRanges]]), and null-freedom come from the catalog, so planning opens no
  * footer, and [[pruned]] gives the table over only the files whose statistics can match a scan's
  * filter. `all` are the files before pruning, and `query` lists the files of the catalog that can
  * hold a row in some column ranges, reading only the partition sets whose statistics can match.
  *
  * `olderFiles` are the paths of the files written at a schema version whose columns differ from
  * `columns` (after a metadata-only `alter`). With any such file, every file is read by column id
  * ([[LogTable.columnMap]]): a column the file lacks reads as NULL, and a widened one is cast.
  *
  * `tableFiles` counts the version's files when `all` doesn't hold them ([[LogTableFiles]]).
  * `parallelOpen` reads the files' footers in parallel when they are opened.
  */
class LogTable(
    name: String,
    location: String,
    val logFiles: IndexedSeq[DataFile],
    val columns: Seq[LogColumn],
    keys: Seq[Seq[String]],
    val properties: Map[String, String],
    val catalogStats: Boolean = true,
    all: Option[IndexedSeq[DataFile]] = None,
    query: Option[Seq[ColumnRange] => IndexedSeq[DataFile]] = None,
    sizes: Option[LogTable.SizeCheck] = None,
    olderFiles: Set[String] = Set.empty,
    tableFiles: Option[Int] = None,
    parallelOpen: Boolean = false
) extends ParquetSource(
      name,
      location,
      declaredKeys = keys,
      files = Some(logFiles.map(_.path)),
      parallelFooters = parallelOpen
    )
    with WarehouseTable:
  override def hasNoFiles: Boolean = false

  /** Whether some file holds other columns than the table's, so files are read by column id */
  val mapsColumns: Boolean = logFiles.exists(f => olderFiles.contains(f.path))

  override private[catalog] def mustReadAsFiles: Boolean = mapsColumns

  override private[catalog] def openListed(
      l: FolderListing,
      ds: ParquetDataset
  ): Option[FolderFiles] =
    if !mapsColumns then
      super.openListed(l, ds)
    else
      val files = l.files.map((p, _) => ParquetSource(name, p, footerCache))
      val maps  = files.map(f => LogTable.columnMap(columns, f.path, f.parquetSchema))
      Some(ParquetFolder.mapped(files, l, ds, schema, maps))

  // One check of every file of the version, shared by the pruned tables made from this one, which
  // the planner makes per query: a file of a committed version never changes
  private val sizeCheck = sizes.getOrElse(LogTable.SizeCheck(name, all.getOrElse(logFiles)))

  override protected[lstore] def checkFiles(): Unit = sizeCheck.run()

  /** The table's files at its version, before [[pruned]] left some out */
  def allFiles: IndexedSeq[DataFile] = all.getOrElse(logFiles)

  // Whether every catalog type reads back as the engine type it was written from
  private def typedColumns: Boolean = columns.forall(c => LogWarehouse.isTyped(c.dataType))

  override protected def readSchema: Schema =
    if (catalogStats || mapsColumns) && typedColumns then
      Schema(columns.map(c => Field(c.name, c.ptype, List(name))).toIndexedSeq)
    else
      super.readSchema

  /** This table planned from its files' footers, as without `log_catalog_pruning` */
  lazy val withoutCatalogStats: LogTable =
    if !catalogStats then
      this
    else
      LogTable(
        name,
        location,
        logFiles,
        columns,
        keys,
        properties,
        catalogStats = false,
        all,
        query,
        Some(sizeCheck),
        olderFiles,
        tableFiles,
        parallelOpen
      )

  private def column(name: String): Option[LogColumn] = columns.find(_.name.equalsIgnoreCase(name))

  private def columnOf(name: String): Option[(Int, PType)] = column(name).map(c => (c.id, c.ptype))

  // Pruned tables by their files, so that a repeated query reuses one table's opened footers
  private val prunedTables = mutable.LinkedHashMap.empty[Seq[String], TableSource]

  /**
    * This table over only the files whose catalog statistics can hold a row that `filter` keeps
    * ([[CatalogSemantics.mayMatch]]), pruning from all files of the version every time
    */
  def pruned(filter: ParquetFilter): TableSource =
    val predicate = ColumnStatistics.ranges(filter, columnOf)
    over(query.fold(allFiles.filter(CatalogSemantics.mayMatch(_, predicate)))(_(predicate)))

  /** This table over only `kept` of its files */
  private[lstore] def over(kept: IndexedSeq[DataFile]): TableSource =
    if kept.map(_.path) == logFiles.map(_.path) then
      this
    else
      prunedTables.synchronized {
        prunedTables.getOrElseUpdate(
          kept.map(_.path), {
            if prunedTables.size >= LogTable.MaxPrunedTables then
              prunedTables.remove(prunedTables.head._1)
            if kept.isEmpty then
              EmptyLogTable(name, location, schema, uniqueKeys, properties)
            else
              LogTable(
                name,
                location,
                kept,
                columns,
                keys,
                properties,
                catalogStats,
                Some(allFiles),
                query,
                Some(sizeCheck),
                olderFiles,
                tableFiles,
                parallelOpen
              )
          }
        )
      }

  end over

  /** Whether `f` holds other columns than the table's */
  private[lstore] def isOlder(f: DataFile): Boolean = olderFiles.contains(f.path)

  override def explainDetail(indent: Int): Option[String] =
    Option.when(logFiles.size < versionFiles)(
      s"${"  " * indent}catalog files: ${logFiles.size} of ${versionFiles}"
    )

  private def versionFiles: Int = tableFiles.getOrElse(allFiles.size)

  // A part of a table (MappedLogPart) stays with the write that reads it
  override def descriptor: Option[SourceDescriptor] =
    if getClass != classOf[LogTable] then
      None
    else
      LogTableFiles.descriptor(
        LogTableFiles(
          name,
          location,
          columns,
          keys,
          logFiles.map(f => LogDataFile(f, olderFiles.contains(f.path))),
          versionFiles,
          catalogStats,
          deletable = false
        )
      )

  override def estimatedRows: Option[Long] =
    if catalogStats then
      Some(logFiles.map(_.rows).sum)
    else
      super.estimatedRows

  // The [min, max] of an integer or date column in each file holding a non-null value; None when
  // a file has no statistics for it
  private def fileRanges(name: String): Option[IndexedSeq[ColumnPartRange]] = column(name)
    .filter(c =>
      c.ptype match
        case PType.Int32 | PType.Int64 | PType.Date =>
          true
        case _ =>
          false
    )
    .flatMap { c =>
      val ranges = logFiles.map { f =>
        f.stats.find(_.columnId == c.id) match
          case Some(s) if s.nulls >= f.rows =>
            Some(None)
          case Some(ColumnStats(_, LongValue(lo), LongValue(hi), _)) =>
            Some(Some(ColumnPartRange(lo, hi, f.rows)))
          case _ =>
            None
      }
      Option.when(ranges.forall(_.isDefined))(ranges.flatten.flatten)
    }

  override def columnRange(column: String): Option[(Long, Long)] =
    if catalogStats then
      fileRanges(column).filter(_.nonEmpty).map(rs => (rs.map(_.min).min, rs.map(_.max).max))
    else
      super.columnRange(column)

  override def partRanges(column: String): Option[IndexedSeq[ColumnPartRange]] =
    if catalogStats then
      fileRanges(column)
    else
      super.partRanges(column)

  // Its files may hold deleted rows
  override def exactRange(column: String): Option[(Long, Long)] = None

  override def noNulls(column: String): Boolean =
    if catalogStats then
      this
        .column(column)
        .exists(c => logFiles.forall(_.stats.exists(s => s.columnId == c.id && s.nulls == 0)))
    else
      super.noNulls(column)

  /** Integer and date columns: the width of the range, at most the non-null rows */
  override def estimatedDistinct(column: String): Option[Double] =
    if catalogStats then
      fileRanges(column) match
        case Some(rs) if rs.nonEmpty =>
          val width = rs.map(_.max).max.toDouble - rs.map(_.min).min.toDouble + 1.0
          Some(math.max(1.0, math.min(width, rs.map(_.rows).sum.toDouble)))
        case _ =>
          super.estimatedDistinct(column)
    else
      super.estimatedDistinct(column)

end LogTable

object LogTable:
  /** Checks the sizes of a version's files once, on the first call of [[run]] that succeeds */
  class SizeCheck(table: String, files: Seq[DataFile]):
    private lazy val checked: Unit = LogFiles.checkSizes(table, files)
    def run(): Unit                = checked

  /** Pruned file lists a table keeps per catalog version */
  val MaxPrunedTables = 16

  /**
    * The Parquet `field_id` of a column id: ids start at 0, and Iceberg readers reject field id 0
    */
  def fieldIdOf(columnId: Int): Int = columnId + 1

  /**
    * The Parquet `field_id`s of a column of type `t` and of the fields inside it, in the order of
    * [[wvlet.lang.engine.catalog.DataFileWriter.fieldIdsOf]]. Field `k` (from 1) inside column id
    * `c` has the id `(c + 1) * 65536 + k`, so the ids need no place in the catalog
    */
  def fieldIdsOf(columnId: Int, t: PType): IndexedSeq[Int] =
    val id    = fieldIdOf(columnId)
    val count = fieldsInside(t)
    if count > 0 && (id >= MaxNestedFieldId || count >= NestedIds) then
      tooManyFields(t)
    id +: (1 to count).map(k => id * NestedIds + k)

  /** Refuses columns whose [[fieldIdsOf]] don't exist or aren't distinct */
  def checkFieldIds(columns: Seq[(Int, PType)]): Unit =
    val nested = columns.filter(c => fieldsInside(c._2) > 0)
    nested.foreach((id, t) => fieldIdsOf(id, t))
    if columns.exists(c => fieldIdOf(c._1) >= NestedIds) then
      nested.headOption.foreach(c => tooManyFields(c._2))

  private def tooManyFields(t: PType): Nothing =
    throw StatusCode
      .NOT_IMPLEMENTED
      .newException(
        s"L-Store can't store a column of type ${t
            .name}: it has too many fields, or the table has " + "had too many columns"
      )

  // Field ids per nested column
  private val NestedIds = 1 << 16
  // The nested ids of columns below it stay under those that Iceberg reserves at the end of Int
  private val MaxNestedFieldId = (1 << 15) - 1

  private def fieldsInside(t: PType): Int =
    t match
      case PType.ListT(e) =>
        1 + fieldsInside(e)
      case PType.MapT(k, v) =>
        2 + fieldsInside(k) + fieldsInside(v)
      case PType.StructT(fields) =>
        fields.map(f => 1 + fieldsInside(f._2)).sum
      case _ =>
        0

  /** A data file's path from its database's `data/` folder (`data/<table>/<file>`) */
  def dataPath(path: String): String =
    val i = path.lastIndexOf("/data/")
    if i >= 0 then
      path.substring(i + 1)
    else
      path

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
          .get(fieldIdOf(c.id))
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

end LogTable
