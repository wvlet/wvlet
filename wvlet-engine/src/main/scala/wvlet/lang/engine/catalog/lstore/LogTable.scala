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
import wvlet.lang.engine.catalog.WarehousePart
import wvlet.lang.engine.catalog.WarehouseTable
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LogValue.DoubleValue
import wvlet.lang.lstore.LogValue.LongValue
import wvlet.uni.cloud.parquet.ParquetFilter

import java.util.concurrent.ConcurrentHashMap
import scala.collection.mutable

/** A column of an L-Store table's current schema */
case class LogColumn(id: Int, name: String, dataType: String):
  val ptype: PType = LogWarehouse.ptypeOf(dataType)

/**
  * The data files of one version of a table and what the catalog knows of them (`logFiles` have
  * absolute paths), from which a [[LogFileFormat]] makes the [[LogTable]] that reads them.
  *
  * `all` are the files before pruning, and `query` lists the files of the catalog that can hold a
  * row in some column ranges, reading only the partition sets whose statistics can match.
  *
  * `olderFiles` are the paths of the files written at a schema version whose columns differ from
  * `columns` (after a metadata-only `alter`). `tableFiles` counts the version's files when `all`
  * doesn't hold them ([[LogTableFiles]]). `parallelOpen` opens the files in parallel. `written`
  * gives the columns, as they were when it was added, of each file whose columns are found by name.
  * `read` is the version for a write to check for later changes ([[WarehouseTable.read]]).
  */
case class LogTableVersion(
    name: String,
    location: String,
    logFiles: IndexedSeq[DataFile],
    columns: Seq[LogColumn],
    keys: Seq[Seq[String]],
    properties: Map[String, String],
    catalogStats: Boolean = true,
    all: Option[IndexedSeq[DataFile]] = None,
    query: Option[Seq[ColumnRange] => IndexedSeq[DataFile]] = None,
    sizes: Option[LogTable.SizeCheck] = None,
    olderFiles: Set[String] = Set.empty,
    tableFiles: Option[Int] = None,
    parallelOpen: Boolean = false,
    written: Map[String, Seq[LogColumn]] = Map.empty,
    read: Option[TableRead] = None
)

/**
  * Version `seq` of table `table` of branch `branch` of the database with id `database`, where it
  * had the name `name` (`<schema>.<table>`, or `<table>` in `main`), the columns of
  * `schemaVersion`, and the declared constraints and defaults `spec` ([[TableWriter.SpecProperty]])
  */
case class LogTableRead(
    database: String,
    branch: String,
    table: LogId,
    name: String,
    seq: Long,
    schemaVersion: Int,
    spec: Option[String]
) extends TableRead

/**
  * A table of a [[LogWarehouse]] with data files: the fixed file list of one catalog version, each
  * file with the column statistics the catalog keeps. What reads the files is the subclass of their
  * [[LogFileFormat]].
  *
  * With `catalogStats` (`log_catalog_pruning`), the schema, row counts, integer and date ranges
  * (per file for [[partRanges]]), and null-freedom come from the catalog, so planning opens no
  * file, and [[pruned]] gives the table over only the files whose statistics can match a scan's
  * filter. Without it, they come from the reader.
  *
  * With any file of other columns (`olderFiles`), every file is read by column id: a column the
  * file lacks reads as NULL, and a widened one is cast.
  */
trait LogTable extends WarehouseTable:
  def version: LogTableVersion

  def logFiles: IndexedSeq[DataFile]           = version.logFiles
  def columns: Seq[LogColumn]                  = version.columns
  override def properties: Map[String, String] = version.properties
  def catalogStats: Boolean                    = version.catalogStats
  override def read: Option[TableRead]         = version.read
  override def hasNoFiles: Boolean             = false

  /** Whether some file holds other columns than the table's, so files are read by column id */
  lazy val mapsColumns: Boolean = logFiles.exists(isOlder)

  /**
    * The scan's parts of the files whose path in `paths` `keep` accepts, even a single one or none,
    * with each part's position in `paths` as its bucket. None when the files aren't read one by
    * one. `record` gets what counts the parts as read
    */
  private[catalog] def fileScanSplits(
      spec: ScanSpec,
      paths: IndexedSeq[String],
      keep: Int => Boolean,
      record: (() => Unit) => Unit
  ): Option[ScanSplits]

  /** Has the tasks of a distributed query that share this table plan each scan once */
  private[catalog] def sharePlanning(): Unit

  // One check of every file of the version, shared by the pruned tables made from this one, which
  // the planner makes per query: a file of a committed version never changes
  private[lstore] lazy val sizeCheck = version.sizes.getOrElse(LogTable.SizeCheck(name, allFiles))

  /** Fails when a file of the version is missing or has another size, before a reader opens it */
  private[lstore] def checkSizes(): Unit = sizeCheck.run()

  /** The table's files at its version, before [[pruned]] left some out */
  def allFiles: IndexedSeq[DataFile] = version.all.getOrElse(logFiles)

  // Whether every catalog type reads back as the engine type it was written from
  private def typedColumns: Boolean = columns.forall(c => LogWarehouse.isTyped(c.dataType))

  /** The table's schema from the catalog; None when the files' own types tell it */
  protected def catalogSchema: Option[Schema] =
    Option.when((catalogStats || mapsColumns) && typedColumns)(
      Schema(columns.map(c => Field(c.name, c.ptype, List(name))).toIndexedSeq)
    )

  /** This table planned from its files, as without `log_catalog_pruning` */
  lazy val withoutCatalogStats: LogTable =
    if !catalogStats then
      this
    else
      LogTable(version.copy(catalogStats = false, sizes = Some(sizeCheck)))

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
    over(version.query.fold(allFiles.filter(CatalogSemantics.mayMatch(_, predicate)))(_(predicate)))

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
              EmptyLogTable(name, path, schema, uniqueKeys, properties)
            else
              LogTable(version.copy(logFiles = kept, all = Some(allFiles), sizes = Some(sizeCheck)))
          }
        )
      }

  end over

  /** The source of file `f` alone */
  private[lstore] def partOf(f: DataFile): LogPart = LogTableFiles.part(
    name,
    version.location,
    f,
    isOlder(f),
    columns,
    version.written.getOrElse(f.path, Nil)
  )

  /** Whether `f` holds other columns than the table's */
  private[lstore] def isOlder(f: DataFile): Boolean = version.olderFiles.contains(f.path)

  override def explainDetail(indent: Int): Option[String] =
    Option.when(logFiles.size < versionFiles)(
      s"${"  " * indent}catalog files: ${logFiles.size} of ${versionFiles}"
    )

  private def versionFiles: Int = version.tableFiles.getOrElse(allFiles.size)

  // A part of a table stays with the write that reads it
  override def descriptor: Option[SourceDescriptor] =
    if isInstanceOf[WarehousePart] then
      None
    else
      LogTableFiles.descriptor(
        LogTableFiles(
          name,
          version.location,
          columns,
          version.keys,
          logFiles.map(f =>
            LogDataFile(f, isOlder(f), written = version.written.getOrElse(f.path, Nil))
          ),
          versionFiles,
          catalogStats,
          deletable = false,
          indexes = LogTableFiles.indexesOf(properties)
        )
      )

  override def estimatedRows: Option[Long] =
    if catalogStats then
      Some(rowCount)
    else
      super.estimatedRows

  private lazy val rowCount: Long = logFiles.map(_.rows).sum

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

  // The union of a column's file ranges, with all rows of those files. Kept, since every key-prefix
  // or index lookup of a mirrored OLTP table asks for it
  private lazy val totals = ConcurrentHashMap[String, Option[ColumnPartRange]]()

  private def totalOf(column: String): Option[ColumnPartRange] = totals.computeIfAbsent(
    column.toLowerCase,
    _ =>
      fileRanges(column)
        .filter(_.nonEmpty)
        .map(rs => ColumnPartRange(rs.map(_.min).min, rs.map(_.max).max, rs.map(_.rows).sum))
  )

  override def columnRange(column: String): Option[(Long, Long)] =
    if catalogStats then
      totalOf(column).map(t => (t.min, t.max))
    else
      super.columnRange(column)

  override def realRange(column: String): Option[(Double, Double)] =
    if catalogStats then
      this
        .column(column)
        .flatMap { c =>
          // Files of only NULLs don't widen the range
          val ranges = logFiles
            .map(f => (f, f.stats.find(_.columnId == c.id)))
            .collect {
              case (_, Some(ColumnStats(_, DoubleValue(lo), DoubleValue(hi), _))) =>
                Some((lo, hi))
              case (f, stats) if !stats.exists(_.nulls >= f.rows) =>
                None
            }
          Option.when(ranges.nonEmpty && ranges.forall(_.isDefined))(
            (ranges.flatten.map(_._1).min, ranges.flatten.map(_._2).max)
          )
        }
    else
      super.realRange(column)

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
      totalOf(column) match
        case Some(t) =>
          val width = t.max.toDouble - t.min.toDouble + 1.0
          Some(math.max(1.0, math.min(width, t.rows.toDouble)))
        case None =>
          super.estimatedDistinct(column)
    else
      super.estimatedDistinct(column)

end LogTable

object LogTable:
  /** The table that reads `version`'s files */
  def apply(version: LogTableVersion): LogTable =
    if version.logFiles.exists(_.isExternal) then
      MixedLogTable(version)
    else
      LogFileFormat.default.table(version)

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

end LogTable
