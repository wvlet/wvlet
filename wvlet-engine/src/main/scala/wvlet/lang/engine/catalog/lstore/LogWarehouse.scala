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
import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.catalog.DataFileWriter
import wvlet.lang.engine.catalog.MemTable
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.TableAlteration
import wvlet.lang.engine.catalog.Warehouse
import wvlet.lang.engine.catalog.WarehousePart
import wvlet.lang.engine.catalog.WarehouseTable
import wvlet.lang.engine.catalog.lstore.CatalogCondition.*
import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LocalLogStorage
import wvlet.uni.io.FileSystem

import scala.collection.mutable
import scala.util.control.NonFatal

/** A table of a [[LogWarehouse]] with data files: the fixed file list of one catalog version */
class LogTable(
    name: String,
    location: String,
    files: IndexedSeq[String],
    keys: Seq[Seq[String]],
    val properties: Map[String, String]
) extends ParquetSource(name, location, declaredKeys = keys, files = Some(files))
    with WarehouseTable:
  override def hasNoFiles: Boolean = false

/** A table of a [[LogWarehouse]] without data files at its catalog version */
class EmptyLogTable(
    name: String,
    val path: String,
    schema: Schema,
    keys: Seq[Seq[String]],
    val properties: Map[String, String]
) extends MemTable(name, schema, Nil, keys)
    with WarehouseTable:
  override def hasNoFiles: Boolean = true

/** One data file of a [[LogWarehouse]] table */
class LogPart(name: String, path: String) extends ParquetSource(name, path) with WarehousePart:
  override def filePath: String = path

/**
  * Persistent tables in an L-Store catalog at the local folder `root`, behind the connector
  * property `lstore`. Each write is one transaction staged through [[StagedChanges]] and committed
  * at one catalog version; data files go under `data/<table_id>/<tx_id>-<n>.parquet`, or under
  * `data/<tx_id>.<op>/` for a table the same transaction creates, whose id isn't known yet.
  *
  * Tables read the catalog at the version pinned by [[refresh]] before each statement. The catalog
  * has no schemas, so every table is in the default schema.
  */
class LogWarehouse(val root: String, val catalog: LogCatalog, val defaultSchema: String = "main")
    extends Warehouse:
  // The catalog version the registered tables read
  private var pinned: Long = catalog.appliedSeq

  // The version each table's parts were listed at, the base of a copy-on-write rewrite
  private val listedAt = mutable.HashMap.empty[String, Long]

  private def absolute(rel: String): String = s"${root.stripSuffix("/")}/${rel}"

  private def location(id: LogId): String = absolute(s"data/${id}")

  /** The catalog's table name of a table key */
  private def nameOf(key: String): String =
    key.split("\\.").toList match
      case t :: Nil =>
        t
      case s :: t :: Nil if s.equalsIgnoreCase(defaultSchema) =>
        t
      case _ =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"Table ${key} is outside this L-Store database, which has no schemas")

  private def lookup(view: CatalogView, key: String): Option[(LogId, TableRow)] =
    val name = nameOf(key)
    view.tableNamed(name).orElse(view.tables.find(_._2.name.equalsIgnoreCase(name)))

  private def require(view: CatalogView, key: String): (LogId, TableRow) = lookup(view, key)
    .getOrElse(throw StatusCode.TABLE_NOT_FOUND.newException(s"Table not found: ${key}"))

  private def tableAt(view: CatalogView, id: LogId, row: TableRow): WarehouseTable =
    val schema = Schema(
      view.schema(id).map((_, c) => Field(c.name, LogWarehouse.ptypeOf(c.dataType))).toIndexedSeq
    )
    val keys =
      try
        row
          .properties
          .get(TableWriter.SpecProperty)
          .filter(_.nonEmpty)
          .map(TableWriter.specFromJson(_, schema).uniqueKeys)
          .getOrElse(Nil)
      catch
        case NonFatal(_) =>
          Nil
    val files = view.files(id).map((_, p) => absolute(p.file.path)).toIndexedSeq
    if files.isEmpty then
      EmptyLogTable(row.name, location(id), schema, keys, row.properties)
    else
      LogTable(row.name, location(id), files, keys, row.properties)

  override def schemas: Seq[String] = Seq(defaultSchema)

  override def hasSchema(name: String): Boolean = name.equalsIgnoreCase(defaultSchema)

  override def createSchema(name: String): Unit =
    if !hasSchema(name) then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(s"Cannot create schema ${name}: an L-Store database has no schemas")

  override def dropSchema(name: String): Unit =
    if hasSchema(name) && tables.nonEmpty then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Schema ${name} still has tables in ${root}")

  override def tables: Seq[WarehouseTable] =
    val view = catalog.at(synchronized(pinned))
    view.tables.map((id, row) => tableAt(view, id, row)).toSeq

  override def exists(key: String): Boolean = lookup(catalog.latest, key).isDefined

  override def table(key: String): WarehouseTable =
    val view      = catalog.latest
    val (id, row) = require(view, key)
    tableAt(view, id, row)

  // ---- Writes: each is one transaction ----

  private def columnDefs(schema: Schema): Seq[ColumnDef] = schema
    .fields
    .map(f => ColumnDef(f.name, f.ptype.name))

  // Writes the rows as one data file of the table `t` (a reference of `tx`), or none without rows
  private def writeFiles(
      tx: StagedChanges,
      t: LogId,
      schema: Schema,
      batches: Seq[Batch]
  ): Seq[DataFile] =
    val rows = batches.map(_.size.toLong).sum
    if rows == 0 then
      Nil
    else
      val folder =
        if t.isRelative then
          s"${tx.txId}.${t.ord}"
        else
          t.toString
      val rel = s"data/${folder}/${tx.txId}-${tx.operations.size}.parquet"
      val abs = absolute(rel)
      DataFileWriter.write(abs, schema, batches.filter(_.size > 0))
      Seq(DataFile(rel, rows, FileSystem.info(abs).size))

  /**
    * The staged columns of a table at `row` becoming `schema`: a column of the same name keeps its
    * id when its type widens, and the others are new
    */
  private def schemaColumns(
      view: CatalogView,
      id: LogId,
      row: TableRow,
      schema: Schema
  ): Option[Seq[SchemaColumn]] =
    val current = view.schema(id)
    val same    =
      current.size == schema.size &&
        current
          .zip(schema.fields)
          .forall((c, f) => c._2.name == f.name && c._2.dataType == f.ptype.name)
    Option.when(!same) {
      schema
        .fields
        .map { f =>
          val kept = current.find((i, c) =>
            c.name.equalsIgnoreCase(f.name) && CatalogSemantics.widens(c.dataType, f.ptype.name)
          )
          SchemaColumn(kept.map(_._1), f.name, f.ptype.name)
        }
    }

  /** Stages the changes `body` makes and commits them at one version */
  private def commit(key: String)(body: (StagedChanges, CatalogView) => Unit): Long =
    val tx = catalog.begin()
    try
      body(tx, catalog.at(tx.base))
    catch
      case e: Throwable =>
        tx.discard()
        throw e
    tx.commit() match
      case CommitResult.Committed(seq) =>
        synchronized {
          // Nothing else committed since the pinned version, so the registered tables stay current
          if seq == pinned + 1 then
            pinned = seq
        }
        seq
      case CommitResult.Conflict(reason) =>
        throw StatusCode
          .COMMIT_CONFLICT
          .newException(s"Cannot commit the change of table ${key}: ${reason}")
      case CommitResult.Unknown(txId) =>
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(
            s"The commit of table ${key} (transaction ${txId}) may not have landed; " +
              "read the table to see whether it did"
          )

  private def committed(key: String)(body: (StagedChanges, CatalogView) => Unit): WarehouseTable =
    val view      = catalog.at(commit(key)(body))
    val (id, row) = require(view, key)
    tableAt(view, id, row)

  override def create(
      key: String,
      schema: Schema,
      properties: Map[String, String],
      replace: Boolean
  ): WarehouseTable = write(key, schema, Nil, properties, mustBeNew = !replace)

  override def replace(
      key: String,
      schema: Schema,
      batches: Seq[Batch],
      properties: Map[String, String]
  ): WarehouseTable = write(key, schema, batches, properties, mustBeNew = false)

  // Checks for an existing table inside the transaction, so a concurrent create isn't overwritten
  private def write(
      key: String,
      schema: Schema,
      batches: Seq[Batch],
      properties: Map[String, String],
      mustBeNew: Boolean
  ): WarehouseTable =
    committed(key) { (tx, view) =>
      lookup(view, key) match
        case Some(_) if mustBeNew =>
          throw StatusCode.TABLE_ALREADY_EXISTS.newException(s"Table ${key} already exists")
        case None =>
          val t = LogId.created(tx.stage(Seq(CreateTable(nameOf(key), columnDefs(schema)))))
          if properties.nonEmpty then
            tx.stage(Seq(SetProperties(t, properties)))
          val files = writeFiles(tx, t, schema, batches)
          if files.nonEmpty then
            tx.append(t, 1, files)
        case Some((id, row)) =>
          val t       = tx.ref(id)
          val version =
            schemaColumns(view, id, row, schema) match
              case Some(cols) =>
                tx.stage(Seq(SetSchema(t, row.schemaVersion, cols)))
                row.schemaVersion + 1
              case None =>
                row.schemaVersion
          if properties.nonEmpty then
            tx.stage(Seq(SetProperties(t, properties)))
          tx.replace(t, version, writeFiles(tx, t, schema, batches))
    }

  override def append(key: String, schema: Schema, batches: Seq[Batch]): WarehouseTable =
    committed(key) { (tx, view) =>
      val (id, row) = require(view, key)
      val t         = tx.ref(id)
      val files     = writeFiles(tx, t, schema, batches)
      if files.nonEmpty then
        tx.append(t, row.schemaVersion, files)
    }

  override def replaceFiles(
      key: String,
      schema: Schema,
      files: Seq[String],
      batches: Seq[Batch]
  ): WarehouseTable =
    if files.isEmpty then
      table(key)
    else
      val base = synchronized(listedAt.getOrElse(key.toLowerCase, pinned))
      committed(key) { (tx, view) =>
        val (id, row) = require(view, key)
        val t         = tx.ref(id)
        val listed    = catalog.at(base).files(id).map((f, p) => absolute(p.file.path) -> f).toMap
        val retired   = files.map(f =>
          listed.getOrElse(
            f,
            throw StatusCode
              .COMMIT_CONFLICT
              .newException(s"Data file ${f} is no longer in table ${key}")
          )
        )
        // No statistics yet: any file added after the parts were listed conflicts
        tx.stage(
          Seq(
            RetireFiles(t, retired),
            AddFiles(t, row.schemaVersion, writeFiles(tx, t, schema, batches))
          ),
          Seq(NoMatchingFileSince(t, base, Nil))
        )
      }

  override def parts(key: String, schema: Schema): (Seq[WarehousePart], () => Unit) =
    val view    = catalog.latest
    val (id, _) = require(view, key)
    synchronized(listedAt(key.toLowerCase) = view.seq)
    (view.files(id).map((_, p) => LogPart(key, absolute(p.file.path))), () => ())

  /**
    * Applies schema changes by rewriting the table's files with `rows`, so that every file holds
    * the table's columns; property changes alone change only the catalog
    */
  override def alter(
      key: String,
      changes: Seq[TableAlteration],
      rows: () => Seq[Batch]
  ): WarehouseTable =
    val properties = changes.collect { case TableAlteration.SetProperty(k, v) =>
      k -> v
    }
    val columnChanges = changes.filterNot(_.isInstanceOf[TableAlteration.SetProperty])
    val base          = synchronized(pinned)
    committed(key) { (tx, view) =>
      val (id, row) = require(view, key)
      val t         = tx.ref(id)
      if columnChanges.nonEmpty then
        var cols = view.schema(id).map((i, c) => SchemaColumn(Some(i), c.name, c.dataType)).toVector
        columnChanges.foreach {
          case TableAlteration.AddColumn(f) =>
            cols :+= SchemaColumn(None, f.name, f.ptype.name)
          case TableAlteration.DropColumn(n) =>
            cols = cols.filterNot(_.name.equalsIgnoreCase(n))
          case TableAlteration.RenameColumn(from, to) =>
            cols = cols.map(c =>
              if c.name.equalsIgnoreCase(from) then
                c.copy(name = to)
              else
                c
            )
          case TableAlteration.WidenColumn(n, ptype) =>
            cols = cols.map(c =>
              if !c.name.equalsIgnoreCase(n) then
                c
              else if CatalogSemantics.widens(c.dataType, ptype.name) then
                c.copy(dataType = ptype.name)
              else
                SchemaColumn(None, c.name, ptype.name)
            )
          case TableAlteration.SetProperty(_, _) =>
        }
        tx.stage(Seq(SetSchema(t, row.schemaVersion, cols)))
        val schema = Schema(cols.map(c => Field(c.name, LogWarehouse.ptypeOf(c.dataType))))
        tx.stage(
          Seq(RetireAll(t), AddFiles(t, row.schemaVersion + 1, writeFiles(tx, t, schema, rows()))),
          Seq(NoFileChangeSince(t, base))
        )
      end if
      if properties.nonEmpty then
        tx.stage(Seq(SetProperties(t, properties.toMap)))
    }

  end alter

  override def rename(key: String, to: String): WarehouseTable =
    if lookup(catalog.latest, to).isDefined then
      throw StatusCode.TABLE_ALREADY_EXISTS.newException(s"Table ${to} already exists")
    val name = nameOf(to)
    val seq  =
      commit(key) { (tx, view) =>
        tx.stage(Seq(RenameTable(tx.ref(require(view, key)._1), name)))
      }
    val view      = catalog.at(seq)
    val (id, row) = require(view, to)
    tableAt(view, id, row)

  /** Drops the table from the catalog; its data files stay for older versions */
  override def drop(key: String): Unit =
    commit(key) { (tx, view) =>
      tx.stage(Seq(DropTable(tx.ref(require(view, key)._1))))
    }

  /** Pins the latest version: the tables changed since the last pinned one, and those dropped */
  override def refresh(): (Seq[WarehouseTable], Seq[String]) = synchronized {
    val head = catalog.head
    if head <= pinned then
      (Nil, Nil)
    else
      val before  = catalog.at(pinned)
      val now     = catalog.at(head)
      val changed =
        now
          .tables
          .filter((id, _) => now.change(id).exists(_.lastChangeSeq > pinned))
          .map((id, row) => tableAt(now, id, row))
          .toSeq
      val names   = now.tables.map(_._2.name.toLowerCase).toSet
      val dropped = before.tables.map(_._2.name).filterNot(n => names.contains(n.toLowerCase)).toSeq
      pinned = head
      (changed, dropped)
  }

end LogWarehouse

object LogWarehouse:
  /** The L-Store catalog in the local folder `root`, created when the folder holds none */
  def apply(root: String, defaultSchema: String = "main"): LogWarehouse =
    val storage = LocalLogStorage(root)
    val catalog =
      if LogCatalog.exists(storage) then
        LogCatalog.open(storage)
      else
        try
          LogCatalog.create(storage)
        catch
          // Another process created it first
          case NonFatal(_) if LogCatalog.exists(storage) =>
            LogCatalog.open(storage)
    new LogWarehouse(root, catalog, defaultSchema)

  private val DecimalType = """decimal\((\d+),(\d+)\)""".r

  /** The engine type of a catalog column type, as [[PType.name]] writes it */
  def ptypeOf(dataType: String): PType =
    dataType.toLowerCase match
      case "boolean" =>
        PType.Bool
      case "int" | "integer" =>
        PType.Int32
      case "long" | "bigint" =>
        PType.Int64
      case "double" | "float" | "real" =>
        PType.Float64
      case "string" | "varchar" =>
        PType.Str
      case "date" =>
        PType.Date
      case "timestamp" =>
        PType.Timestamp
      case "timestamptz" =>
        PType.TimestampTz
      case "null" =>
        PType.Null
      case "any" =>
        PType.AnyT
      case DecimalType(p, s) =>
        PType.Decimal(p.toInt, s.toInt)
      case other =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Unknown column type in the catalog: ${other}")

end LogWarehouse
