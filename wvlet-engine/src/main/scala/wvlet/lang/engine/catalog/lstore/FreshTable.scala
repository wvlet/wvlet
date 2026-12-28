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

import wvlet.lang.engine.catalog.ColumnPartRange
import wvlet.lang.engine.catalog.ParquetFolder
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.ScanSplits
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.catalog.ValueCounts
import wvlet.lang.engine.catalog.WarehouseTable
import wvlet.lang.engine.incremental.ZSet
import wvlet.lang.engine.plan.ScanFilters
import wvlet.lang.engine.vector.*
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.log.LogSupport

import scala.util.control.NonFatal

/** A store whose tables are mirrored into L-Store tables with the same names */
trait MirroredTables:
  /**
    * The mirror as it is now, or None when it can't be read. A statement opens it before the
    * transaction it reads the store in, so that the transaction isn't older than the mirror
    */
  def openMirror(): Option[MirrorSnapshot]

/** The tables of a mirror at one version of its database */
trait MirrorSnapshot:
  /** Table `name`, or None when the mirror doesn't have it as the store does */
  def table(name: String): Option[MirroredTable]

/** A mirrored table at a version of the store that it is copied from */
trait MirroredTable:
  /** The store's version whose rows the mirror holds */
  def version: Long

  def mirror: WarehouseTable

  /**
    * What changed in the store after [[version]] up to its version `to`, or None when `to` is older
    * than the mirror, the store no longer has these changes, or they are too many to hold in memory
    */
  def changes(to: Long): Option[MirrorChanges]

/**
  * The net changes of a table after its mirror's version: the keys written since then, with the
  * columns `keyColumns`, and the rows that those keys have now, with the table's columns
  */
class MirrorChanges(val keyColumns: Seq[String], val keys: Batch, val rows: Batch):
  def isEmpty: Boolean = keys.size == 0

  private[lstore] lazy val deleted: DeleteKeys = DeleteKeys(keyColumns, DeleteKeySet.of(Seq(keys)))

/** A row store's table that reads some scans by its keys, better than its mirror does */
trait KeyedReads extends TableSource:
  /** Whether a scan reads few rows by the keys that its filter and join keys imply */
  def readsFewRows(spec: ScanSpec): Boolean

/**
  * A row store's table read at version `to` from its mirror and the changes after it: the mirror's
  * rows whose keys didn't change, and the rows that the changed keys have now
  * (`WvletFormal/Oltp/FreshRead.lean`). Every changed key hides its row in the mirror, whatever the
  * scan's filter says about the old or the new row.
  *
  * A scan that `keyed` reads by few keys is read from the row store instead, at the same version,
  * and so is every scan when the changes can't be had. The changes are read when a scan first needs
  * them.
  *
  * @param mirror
  *   the L-Store table, over all or some of its files
  * @param whole
  *   the L-Store table that [[pruned]] takes files from
  */
class FreshTable private (
    val name: String,
    val mirror: TableSource,
    whole: TableSource,
    newer: FreshTable.Newer,
    keyed: KeyedReads
) extends TableSource
    with AutoCloseable:

  override val schema: Schema = keyed.schema

  // Only after `readsStore` said no
  private def changes: MirrorChanges = newer.changes.get

  private def readsStore(spec: ScanSpec): Boolean =
    keyed.readsFewRows(spec) || newer.changes.isEmpty

  // The mirror's rows whose keys didn't change
  private lazy val kept: TableSource =
    if changes.isEmpty then
      mirror
    else
      mirror match
        case t: LogTable =>
          FreshTable.withDeletes(t).withoutKeys(changes.deleted, holdsChanged(t.columns))
        case t: DeletedLogTable =>
          t.withoutKeys(changes.deleted, holdsChanged(t.columns))
        case other =>
          other

  // Whether a file may have the row of a changed key, by its statistics
  private def holdsChanged(columns: Seq[LogColumn]): DataFile => Boolean =
    val filter = changes
      .keyColumns
      .indices
      .flatMap { k =>
        val values = changes.keys.column(k)
        ScanFilters.valuesFilter(
          changes.keyColumns(k),
          values.ptype,
          (0 until changes.keys.size).map(values.get)
        )
      }
      .reduceOption(_ && _)
    val ranges = filter
      .toSeq
      .flatMap(
        ColumnStatistics.ranges(
          _,
          c => columns.find(_.name.equalsIgnoreCase(c)).map(f => (f.id, f.ptype))
        )
      )
    CatalogSemantics.mayMatch(_, ranges)

  private def like(mirror: TableSource, whole: TableSource): FreshTable =
    if mirror eq this.mirror then
      this
    else
      FreshTable(name, mirror, whole, newer, keyed)

  /** This table with the scans of its mirror planned as `m` */
  private[engine] def withMirror(m: TableSource): FreshTable = like(m, m)

  /** This table without the mirror's files that can't have a row that `filter` keeps */
  def pruned(filter: ParquetFilter): FreshTable =
    whole match
      case t: LogTable =>
        like(t.pruned(filter), whole)
      case t: DeletedLogTable =>
        like(t.pruned(filter), whole)
      case _ =>
        this

  /** The rows that the changed keys have now, as `spec` asks for them */
  private def changedRows(spec: ScanSpec): Iterator[Batch] =
    if changes.rows.size == 0 then
      Iterator.empty
    else
      Iterator.single(changes.rows).map(selected(_, spec))

  // The rows of `b` that the row filter of `spec` keeps, with the columns it asks for
  private def selected(b: Batch, spec: ScanSpec): Batch =
    val rows =
      spec
        .rowFilter
        .fold(b) { f =>
          b.takeWhere(
            Array.tabulate(b.size)(i =>
              ParquetFolder
                .decideKeys(
                  f,
                  c => Some(schema.names.indexWhere(_.equalsIgnoreCase(c))).map(b.column(_).get(i))
                )
                .isDefined
            )
          )
        }
    spec.columns.fold(rows)(cs => rows.select(cs.map(schema.names.indexOf(_)).toArray))

  // The scan of the row store, which reads every column so that the row filter has its own
  private def keyedRows(spec: ScanSpec): Iterator[Batch] =
    if spec.rowFilter.isEmpty then
      keyed.scan(spec)
    else
      keyed.scan(spec.copy(columns = None, rowFilter = None)).map(selected(_, spec))

  override def scan(spec: ScanSpec): Iterator[Batch] =
    if readsStore(spec) then
      keyedRows(spec)
    else
      kept.scan(spec) ++ changedRows(spec)

  override def canSplit: Boolean = mirror.canSplit

  override def scanSplits(spec: ScanSpec): Option[ScanSplits] =
    if readsStore(spec) then
      None
    else
      kept
        .scanSplits(spec)
        .map { s =>
          val n = changes.rows.size
          if n == 0 then
            s
          else
            def and(known: IndexedSeq[Long], last: Long) =
              if known.isEmpty then
                known
              else
                known :+ last
            ScanSplits(
              s.parts :+ (() => changedRows(spec)),
              s.close,
              and(s.rows, n),
              // Already in memory
              and(s.bytes, 0L),
              remote = s.remote,
              exactRows = s.exactRows && spec.rowFilter.isEmpty
            )
        }

  override def countsRows: Boolean                  = mirror.countsRows
  override def supportsFilter: Boolean              = mirror.supportsFilter
  override def canFilterOn(column: String): Boolean =
    mirror.canFilterOn(column) || keyed.canFilterOn(column)

  override def takesKeyRanges: Boolean    = true
  override def takesKeyFilters: Boolean   = true
  override def supportsRowFilter: Boolean = mirror.supportsRowFilter

  // The types whose filters ParquetFolder.decideKeys decides
  override def canRowFilterOn(column: String): Boolean =
    mirror.canRowFilterOn(column) &&
      schema
        .fields
        .find(_.name.equalsIgnoreCase(column))
        .exists(
          _.ptype match
            case PType.Int32 | PType.Int64 | PType.Date | PType.Str =>
              true
            case _ =>
              false
        )

  override def takesStringKeys(column: String): Boolean = keyed.takesStringKeys(column)
  override def supportsKeySetRowGroups: Boolean         = mirror.supportsKeySetRowGroups

  // Estimates only, for which the mirror's old rows will do
  override def columnRange(column: String): Option[(Long, Long)]   = mirror.columnRange(column)
  override def realRange(column: String): Option[(Double, Double)] = mirror.realRange(column)
  override def partRanges(column: String): Option[IndexedSeq[ColumnPartRange]] = mirror.partRanges(
    column
  )

  override def estimatedRows: Option[Long]                       = mirror.estimatedRows
  override def estimatedDistinct(column: String): Option[Double] = mirror.estimatedDistinct(column)
  override def valueCounts(column: String): Option[ValueCounts]  = mirror.valueCounts(column)
  override def keyRunLength(column: String): Option[Double]      = mirror.keyRunLength(column)

  override def noNulls(column: String): Boolean =
    uniqueKeys.exists(_.exists(_.equalsIgnoreCase(column))) ||
      mirror.noNulls(column) &&
      newer
        .changes
        .exists { c =>
          val v = c.rows.column(schema.names.indexWhere(_.equalsIgnoreCase(column)))
          !(0 until c.rows.size).exists(v.isNull)
        }

  override def uniqueKeys: Seq[Seq[String]] = keyed.uniqueKeys

  override def key: Any = (keyed, mirror.key)

  override def explainDetail(indent: Int): Option[String] =
    val read =
      newer.changes match
        case Some(c) =>
          s"mirror at version ${newer.table.version}, and ${c
              .keys
              .size} keys changed up to version ${newer.to}"
        case None =>
          s"row store, since the changes after version ${newer.table.version} can't be read"
    Some((s"${"  " * indent}${read}" +: mirror.explainDetail(indent).toSeq).mkString("\n"))

  override def close(): Unit =
    keyed match
      case c: AutoCloseable =>
        c.close()
      case _ =>

end FreshTable

object FreshTable extends LogSupport:
  /** The changes of `table` up to the version that the statement reads the store at */
  private class Newer(val table: MirroredTable, version: () => Long):
    lazy val to: Long                       = version()
    lazy val changes: Option[MirrorChanges] = table.changes(to)

  /**
    * Table `keyed` read from its mirror `table`; None when the mirror has other columns, or lacks
    * files. `version` is the version that the statement reads the store at, asked for when a scan
    * first needs it
    */
  def of(
      name: String,
      table: MirroredTable,
      version: () => Long,
      keyed: KeyedReads
  ): Option[FreshTable] =
    def columns(s: Schema) = s.fields.map(f => (f.name.toLowerCase, f.ptype))
    Option.when(columns(table.mirror.schema) == columns(keyed.schema) && hasFiles(table.mirror))(
      FreshTable(name, table.mirror, table.mirror, Newer(table, version), keyed)
    )

  // Whether the files of `mirror` are there, which its first scan would check otherwise
  private def hasFiles(mirror: TableSource): Boolean =
    try
      mirror match
        case t: LogTable =>
          t.checkSizes()
        case t: DeletedLogTable =>
          t.checkSizes()
        case _ =>
      true
    catch
      case NonFatal(e) =>
        debug(s"Can't read the mirror: ${e.getMessage}")
        false

  /** The changes of `keys`, of which `rows` still exist */
  def changesOf(
      schema: Schema,
      keySchema: Schema,
      keys: Seq[ZSet.Row],
      rows: Seq[ZSet.Row]
  ): MirrorChanges = MirrorChanges(
    keySchema.names,
    ZSet.batchOf(keySchema, keys),
    ZSet.batchOf(schema, rows)
  )

  // Table `t`, which has no delete files, as one that can hide rows
  private def withDeletes(t: LogTable): DeletedLogTable = DeletedLogTable(
    t.name,
    t.path,
    t.schema,
    t.uniqueKeys,
    t.properties,
    t.logFiles
      .map(f => DeletedLogPart(t.partOf(f), FileDeletes(t.path, LogDeletes.noKeys, () => Nil))),
    t.columns,
    Some(t.sizeCheck),
    catalogStats = t.catalogStats,
    opened = Some(t)
  )

end FreshTable
