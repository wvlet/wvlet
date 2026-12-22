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
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.ScanSplits
import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.catalog.WarehousePart
import wvlet.lang.engine.catalog.WarehouseTable
import wvlet.lang.engine.vector.*

import scala.collection.mutable

/**
  * The keys of one delete file, read with the table's current column types: one value per key
  * column for a single key column, else a list of the values. Keys with a null hide nothing and are
  * left out
  */
class DeleteKeys(val columns: Seq[String], val keys: java.util.HashSet[Any]):
  def size: Int = keys.size

/** Which rows of a data file a scan keeps, by the values of the key columns it reads */
trait RowFilter:
  /** Whether it keeps every row */
  def isEmpty: Boolean

  /** The key columns the filter reads */
  def columns: Seq[String]

  /** The rows of `b` (with the columns `names`) it keeps; `b` when it keeps all */
  def filter(b: Batch, names: Seq[String]): Batch

  /** The same filter reading key column `c` as `to(c)` */
  def renamed(to: String => String): RowFilter

/**
  * The delete files that apply to one data file, grouped by their key columns. A row is deleted
  * when its key columns equal a key of one of them
  */
case class AppliedDeletes(groups: Seq[(Seq[String], Seq[DeleteKeys])]) extends RowFilter:
  def isEmpty: Boolean = groups.isEmpty

  def columns: Seq[String] = groups.flatMap(_._1).distinct

  def renamed(to: String => String): AppliedDeletes = AppliedDeletes(
    groups.map((cs, ks) => (cs.map(to), ks))
  )

  /** Whether each row of `b` (with the columns `names`) is hidden */
  def hidden(b: Batch, names: Seq[String]): Array[Boolean] =
    val out = Array.fill(b.size)(false)
    groups.foreach { (cols, sets) =>
      val vecs = cols.map(c => b.column(names.indexOf(c))).toArray
      var i    = 0
      while i < b.size do
        if !out(i) then
          val k = AppliedDeletes.keyOf(vecs, i)
          if k != null && sets.exists(_.keys.contains(k)) then
            out(i) = true
        i += 1
    }
    out

  def filter(b: Batch, names: Seq[String]): Batch =
    if b.size == 0 || groups.isEmpty then
      b
    else
      val hide = hidden(b, names)
      if !hide.contains(true) then
        b
      else
        b.filter(hide.map(!_))

end AppliedDeletes

/**
  * The rows of a data file whose visibility a transaction changed, from the delete files `before`
  * to `after`: with `hiddenNow`, the rows `after` hides and `before` doesn't (deletes), else the
  * rows `before` hides and `after` doesn't (inserts), as `hiddenBy` in `DeleteFiles.lean`
  */
case class ToggledRows(before: AppliedDeletes, after: AppliedDeletes, hiddenNow: Boolean)
    extends RowFilter:
  def isEmpty: Boolean                           = false
  def columns: Seq[String]                       = (before.columns ++ after.columns).distinct
  def renamed(to: String => String): ToggledRows = ToggledRows(
    before.renamed(to),
    after.renamed(to),
    hiddenNow
  )

  def filter(b: Batch, names: Seq[String]): Batch =
    if b.size == 0 then
      b
    else
      val (hb, ha) = (before.hidden(b, names), after.hidden(b, names))
      b.filter(
        Array.tabulate(b.size)(i =>
          if hiddenNow then
            !hb(i) && ha(i)
          else
            hb(i) && !ha(i)
        )
      )

object AppliedDeletes:
  val none: AppliedDeletes = AppliedDeletes(Nil)

  /** The key of row `i` of `vecs`, or null when one of its values is null */
  def keyOf(vecs: Array[Vec], i: Int): Any =
    if vecs.length == 1 then
      normalize(vecs(0).get(i))
    else
      val vs = vecs.map(v => normalize(v.get(i)))
      if vs.contains(null) then
        null
      else
        vs.toList

  // Binary values compare by content
  private def normalize(v: Any): Any =
    v match
      case a: Array[Byte] =>
        a.toSeq
      case other =>
        other

/**
  * Reads delete files' keys, each file once while its keys stay cached: a delete file never changes
  */
class DeleteKeyCache(maxFiles: Int = 256):
  private val cache = mutable.LinkedHashMap.empty[String, DeleteKeys]

  def keysOf(path: String, read: => DeleteKeys): DeleteKeys =
    synchronized(cache.get(path)) match
      case Some(k) =>
        k
      case None =>
        val k = read
        synchronized {
          cache.remove(path)
          cache(path) = k
          while cache.size > maxFiles do
            cache.remove(cache.head._1)
        }
        k

  /** The keys of delete file `d` of the table at `location`, read by column id */
  def keysOf(location: String, d: LogDeleteFile): DeleteKeys =
    val path  = d.file.path
    val names = d.keyColumns.map(_.name)
    keysOf(
      s"${path}:${d.keyColumns.map(_.dataType).mkString(",")}", {
        val t = LogTable(
          path,
          location,
          IndexedSeq(d.file),
          d.keyColumns,
          Nil,
          Map.empty,
          olderFiles = Set(path)
        )
        LogDeletes.keysOf(names, t.scan(ScanSpec(columns = Some(names))))
      }
    )

end DeleteKeyCache

/**
  * The delete files that apply to one data file of the table at `location`, resolved and read
  * through `cache` when the file is scanned
  */
class FileDeletes(location: String, cache: DeleteKeyCache, resolve: () => Seq[LogDeleteFile])
    extends (() => AppliedDeletes):
  /** The delete files, or why the table's schema can't read them */
  lazy val files: Seq[LogDeleteFile] = resolve()

  def apply(): AppliedDeletes = AppliedDeletes(
    files
      .groupBy(_.keyColumns)
      .toSeq
      .sortBy(_._1.map(_.id).mkString(","))
      .map((cols, ds) => cols.map(_.name) -> ds.map(cache.keysOf(location, _)))
  )

object LogDeletes:
  /**
    * The delete files that apply to data file `f` (with row `p`): those dated after its rows, and
    * with `pruning` (`lstore_delete_pruning`), only those whose key statistics overlap the file's
    */
  def applying(
      f: FileId,
      p: PartitionRow,
      deletes: Seq[(FileId, PartitionRow)],
      pruning: Boolean
  ): Seq[(FileId, PartitionRow)] = deletes.filter((d, dp) =>
    p.sinceOf(f) < d.seq && (!pruning || CatalogSemantics.mayHide(dp, p.file))
  )

  /** The key set of `batches` read from a delete file of the key columns `columns` */
  def keysOf(columns: Seq[String], batches: Iterator[Batch]): DeleteKeys =
    val set = java.util.HashSet[Any]()
    batches.foreach { b =>
      val vecs = Array.tabulate(columns.size)(b.column)
      var i    = 0
      while i < b.size do
        val k = AppliedDeletes.keyOf(vecs, i)
        if k != null then
          set.add(k)
        i += 1
    }
    DeleteKeys(columns, set)

  /** The names of the key columns `ids` in the table's current schema, or why they can't be read */
  def keyNames(columns: Seq[LogColumn], ids: Seq[Int], table: String): Seq[LogColumn] = ids.map {
    id =>
      columns
        .find(_.id == id)
        .getOrElse(
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"${table} has a delete file of column ${id}, which its schema no longer has: " +
                "compact it with rewrite_files"
            )
        )
  }

  /** Scans `source` with the key columns `applied` reads, and keeps the rows it keeps */
  def scan(source: TableSource, spec: ScanSpec, applied: RowFilter): Iterator[Batch] =
    if applied.isEmpty then
      source.scan(spec)
    else
      val wanted  = spec.columns.getOrElse(source.schema.names)
      val extra   = applied.columns.filterNot(c => wanted.exists(_.equalsIgnoreCase(c)))
      val names   = wanted ++ extra
      val keyAt   = applied.columns.map(c => c -> names.find(_.equalsIgnoreCase(c)).get).toMap
      val renamed = applied.renamed(keyAt)
      source
        .scan(spec.copy(columns = Some(names)))
        .map { b =>
          val kept = renamed.filter(b, names)
          if extra.isEmpty then
            kept
          else
            kept.select(Array.range(0, wanted.size))
        }

end LogDeletes

/** One data file of an L-Store table, with the delete files that apply to it */
class DeletedLogPart(val base: TableSource & WarehousePart, val applied: () => RowFilter)
    extends WarehousePart:
  override def name: String                          = base.name
  override def schema: Schema                        = base.schema
  override def filePath: String                      = base.filePath
  override def uniqueKeys: Seq[Seq[String]]          = base.uniqueKeys
  override def scan(spec: ScanSpec): Iterator[Batch] = LogDeletes.scan(base, spec, applied())

/**
  * A table of a [[LogWarehouse]] with delete files: its data files, each scanned with the delete
  * files that apply to it. It reads every file, without the statistics a [[LogTable]] plans from.
  * `sizes` checks its files before the first scan
  */
class DeletedLogTable(
    val name: String,
    val path: String,
    val schema: Schema,
    keys: Seq[Seq[String]],
    val properties: Map[String, String],
    val parts: IndexedSeq[DeletedLogPart],
    columns: Seq[LogColumn],
    sizes: Option[LogTable.SizeCheck] = None
) extends WarehouseTable:
  override def hasNoFiles: Boolean          = false
  override def uniqueKeys: Seq[Seq[String]] = keys

  override def scan(spec: ScanSpec): Iterator[Batch] =
    sizes.foreach(_.run())
    parts.iterator.flatMap(_.scan(spec))

  override def canSplit: Boolean = parts.size > 1

  override def scanSplits(spec: ScanSpec): Option[ScanSplits] =
    Option.when(parts.size > 1) {
      sizes.foreach(_.run())
      ScanSplits(parts.map(p => () => p.scan(spec)), () => ())
    }

  /** None when a part shows the rows that a change of delete files toggled ([[ToggledRows]]) */
  override def descriptor: Option[SourceDescriptor] =
    val files = parts.flatMap(p =>
      (p.base, p.applied) match
        case (m: MappedLogPart, d: FileDeletes) =>
          Some(LogDataFile(m.logFiles.head, older = true, d.files))
        case (l: LogPart, d: FileDeletes) =>
          Some(LogDataFile(l.file, older = false, d.files))
        case _ =>
          None
    )
    Option
      .when(files.size == parts.size)(
        LogTableFiles(
          name,
          path,
          columns,
          keys,
          files,
          files.size,
          catalogStats = false,
          deletable = true
        )
      )
      .flatMap(LogTableFiles.descriptor)

  override def explainDetail(indent: Int): Option[String] = Some(
    s"${"  " * indent}catalog files: ${parts.size}, with delete files"
  )

end DeletedLogTable
