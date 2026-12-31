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

import wvlet.lang.lstore.index.IndexFiles
import wvlet.lang.lstore.index.IndexSettings
import wvlet.lang.lstore.index.TextIndexSettings
import wvlet.lang.lstore.index.VectorIndexSettings
import wvlet.lang.lstore.index.VectorMetric
import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.LogBatchCodec

import wvlet.lang.api.StatusCode
import wvlet.lang.api.search.TextAnalyzer
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.TableWriter
import wvlet.lang.compiler.udf.UdfPolicy
import wvlet.lang.engine.catalog.DataFileWriter
import wvlet.lang.engine.catalog.InsertedKeys
import wvlet.lang.engine.catalog.MemTable
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.catalog.TableAlteration
import wvlet.lang.engine.catalog.TableRead
import wvlet.lang.engine.catalog.Warehouse
import wvlet.lang.engine.catalog.WarehousePart
import wvlet.lang.engine.catalog.WarehouseTable
import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.engine.distributed.DatabaseSink
import wvlet.lang.engine.distributed.TableTarget
import wvlet.lang.engine.distributed.WriteSink
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.text.TextLines
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.TablePin
import wvlet.uni.log.LogSupport
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.json.JSON
import wvlet.uni.util.ULID

import scala.collection.mutable
import scala.util.control.NonFatal

/** A table of a [[LogWarehouse]] without data files at its catalog version */
class EmptyLogTable(
    name: String,
    val path: String,
    schema: Schema,
    keys: Seq[Seq[String]],
    val properties: Map[String, String],
    override val read: Option[TableRead] = None
) extends MemTable(name, schema, Nil, keys)
    with WarehouseTable:
  override def hasNoFiles: Boolean = true

  override def descriptor: Option[SourceDescriptor] = Some(
    SourceDescriptor.EmptyLStore(name, path, schema, keys)
  )

/**
  * Persistent tables in an L-Store catalog at the local folder `root`, behind the connector
  * property `lstore`. Each write is one transaction staged through [[StagedChanges]] and committed
  * at one catalog version; data files go under `data/<table_id>/<tx_id>-<n>.parquet`, or under
  * `data/<tx_id>.<op>/` for a table the same transaction creates, whose id isn't known yet.
  *
  * Tables read the catalog at the version pinned by [[refresh]] before each statement. The
  * catalog's implicit schema `main` shows as `defaultSchema`; a table of schema `s` is keyed
  * `s.<table>`.
  *
  * A database imported under `alias` keys its tables `<alias>.<schema>.<table>`. A database that
  * holds one schema of a connector (`schemaKeys`) keys them `<defaultSchema>.<table>` and shows
  * only its `main` tables, as does one opened without `nestedSchemas`.
  *
  * Between [[beginTransaction]] and [[endTransaction]] (a `transaction { … }` block or a build),
  * writes stage into one changeset instead of committing, and reads see the pinned version plus the
  * staged changes.
  *
  * The warehouse works on one branch of the database, `main` at first ([[useBranch]]).
  *
  * A statement whose inline rows for a table would take more than `maxInlineFileBytes` of the log
  * lists its data files in a partition set under `partition_sets/<table_id>/`, with one
  * `AttachPartitionSet` pointer.
  *
  * Once the inline `AddFiles` rows applied since the catalog's last root take more than
  * `compactionBytes` of the log, or more than `compactionBatches` log batches follow that root,
  * [[compactIfDue]] writes a root that moves their statistics into root partition sets
  * ([[LogCatalog.compact]]). Once writes retire more than `expiryBytes` of data files, or more than
  * `expiryFiles` files, since the last expiry, [[expireIfDue]] deletes the files no retained
  * version reads ([[LogCatalog.expire]]).
  *
  * A write starts another data file once one has `dataFileBytes`: by default
  * [[DatabaseSink.DefaultFileBytes]] on an object store, where a file is held in memory until it is
  * put, and no limit in a local folder, where it is streamed.
  */
class LogWarehouse(
    val root: String,
    opened: LogCatalog,
    val defaultSchema: String = "main",
    val alias: Option[String] = None,
    val schemaKeys: Boolean = false,
    nestedSchemas: Boolean = true,
    val maxInlineFileBytes: Int = LogWarehouse.DefaultMaxInlineFileBytes,
    val compactionBytes: Long = LogWarehouse.DefaultCompactionBytes,
    val expiryBytes: Long = LogWarehouse.DefaultExpiryBytes,
    val expiryFiles: Long = LogWarehouse.DefaultExpiryFiles,
    dataFileBytes: Option[Long] = None,
    rowGroupRows: Option[Int] = None,
    footerBytes: Option[Long] = None,
    val compactionBatches: Long = LogWarehouse.DefaultCompactionBatches
) extends Warehouse
    with LogSupport:
  private val maxDataFileBytes: Long = dataFileBytes.getOrElse(
    if LogDatabases.isObjectStore(root) then
      DatabaseSink.DefaultFileBytes
    else
      Long.MaxValue
  )

  private def fileRowGroupRows: Option[Int] = rowGroupRows.orElse(
    Some(DataFileWriter.defaultRowGroupRows(LogDatabases.isObjectStore(root)))
  )

  private def minFooterBytes: Option[Long] = footerBytes.orElse(
    FooterIndex.minBytes(onObjectStore = LogDatabases.isObjectStore(root))
  )

  private var onBranch: LogCatalog = opened

  /** The catalog of the branch this warehouse reads and writes */
  def catalog: LogCatalog = synchronized(onBranch)

  // The catalog version the registered tables read
  private var pinned: Long = opened.appliedSeq

  /** The catalog version that reads of this statement see */
  def pinnedSeq: Long = synchronized(pinned)

  /**
    * A warehouse with the same settings over this one's catalog, with its own transaction block and
    * pinned version, so another thread can commit through it while this one has a block open
    */
  def sibling(): LogWarehouse =
    val w =
      new LogWarehouse(
        root,
        catalog,
        defaultSchema,
        alias,
        schemaKeys,
        nestedSchemas,
        maxInlineFileBytes,
        compactionBytes,
        expiryBytes,
        expiryFiles,
        dataFileBytes,
        rowGroupRows,
        compactionBatches = compactionBatches
      )
    w.blockTables = blockTables
    w

  // The tables that the last transaction block of this warehouse and its siblings started with
  private var blockTables = LogWarehouse.BlockTables()

  private val withSchemas = nestedSchemas && !schemaKeys

  /** The engine table key of catalog table `name` of schema `schema` (None: `main`) */
  def keyOf(name: String, schema: Option[String] = None): String =
    val s = schema.getOrElse(defaultSchema)
    alias match
      case Some(a) =>
        s"${a}.${s}.${name}"
      case None if schemaKeys || schema.nonEmpty =>
        s"${s}.${name}"
      case None =>
        name

  /** The table key of a call's table argument: `<table>`, or `<schema>.<table>` */
  def keyOfArg(name: String): String =
    name.split("\\.", 2) match
      case Array(s, t) =>
        keyOf(t, Some(s))
      case _ =>
        keyOf(name)

  private def keyOf(view: CatalogReader, row: TableRow): String = keyOf(
    row.name,
    row.schema.flatMap(view.schemaName)
  )

  // The changeset of the open transaction block, and the keys (lower case) of the tables it changed
  private var staged: Option[StagedChanges] = None
  private var touched                       = Set.empty[String]
  // The keys (lower case) of the tables this warehouse committed past the pinned version. The next
  // refresh looks at them too: a table made and dropped since is in neither version it compares
  private var ahead = Set.empty[String]

  // The staged changes over their base, or the latest version
  private def current: CatalogReader = synchronized(staged).map(_.overlay).getOrElse(catalog.latest)

  // The version each table's parts were listed at, the base of a copy-on-write rewrite
  private val listedAt = mutable.HashMap.empty[String, Long]

  // A file outside the database has an absolute path already
  private def absolute(path: String): String =
    if ExternalFiles.isExternal(path) then
      path
    else
      s"${root.stripSuffix("/")}/${path}"

  private def location(id: LogId): String = absolute(s"data/${id}")

  /**
    * The schema (None: the default schema) and the catalog's table name of a table key
    */
  private def partsOf(key: String): (Option[String], String) =
    val (schema, name) =
      (alias, key.split("\\.", -1).toList) match
        case (None, t :: Nil) =>
          (None, t)
        case (None, s :: t :: Nil) =>
          (Some(s), t)
        case (Some(a), c :: s :: t :: Nil) if Warehouse.sameName(c, a) =>
          (Some(s), t)
        case _ =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"Table ${key} is outside the L-Store database at ${root}")
    schema.filterNot(Warehouse.sameName(_, defaultSchema)) match
      case Some(s) if !withSchemas =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"Table ${key} is in schema ${s}, which this L-Store database can't hold")
      case other =>
        (other, name)

  /** The catalog's table name of a table key */
  private def nameOf(key: String): String = partsOf(key)._2

  /** The table key of `key`'s table as [[keyOf]] spells it, for comparing keys */
  private[lstore] def canonical(key: String): String =
    val (s, n) = partsOf(key)
    keyOf(n, s).toLowerCase

  private def schemaIn(view: CatalogReader, name: Option[String]): Option[Option[LogId]] =
    name match
      case None =>
        Some(None)
      case Some(n) =>
        val folded = CatalogSemantics.foldCase(n)
        view
          .schemaRows
          .collectFirst {
            case (id, s) if CatalogSemantics.foldCase(s) == folded =>
              Some(id)
          }

  private def requireSchema(view: CatalogReader, key: String): Option[LogId] =
    val s = partsOf(key)._1
    schemaIn(view, s).getOrElse(
      throw StatusCode.SCHEMA_NOT_FOUND.newException(s"Schema not found: ${s.getOrElse("")}")
    )

  private def lookup(view: CatalogReader, key: String): Option[(LogId, TableRow)] =
    val (s, name) = partsOf(key)
    schemaIn(view, s).flatMap { schema =>
      view
        .tableNamed(name, schema)
        .orElse {
          rowsOf(view).collectFirst {
            case (id, row) if row.schema == schema && Warehouse.sameName(row.name, name) =>
              (id, row)
          }
        }
    }

  private def rowsOf(view: CatalogReader): Seq[(LogId, TableRow)] =
    view match
      case v: CatalogView =>
        v.tables.toSeq
      case o: Overlay =>
        o.visibleTables
      case _ =>
        Nil

  private def visibleTables(view: CatalogView): Iterator[(LogId, TableRow)] = view
    .tables
    .filter(withSchemas || _._2.schema.isEmpty)

  /** Table `id` as of `view`, under engine table key `key`, whatever its schema */
  private[lstore] def tableOf(view: CatalogView, id: LogId, key: String): Option[WarehouseTable] =
    view.table(id).map(row => tableAt(view, id, row, Some(key)))

  private def require(view: CatalogReader, key: String): (LogId, TableRow) = lookup(view, key)
    .getOrElse(throw StatusCode.TABLE_NOT_FOUND.newException(s"Table not found: ${key}"))

  private def tableAt(
      view: CatalogReader,
      id: LogId,
      row: TableRow,
      key: Option[String] = None,
      only: Option[Seq[(FileId, PartitionRow)]] = None
  ): WarehouseTable =
    val name    = key.getOrElse(keyOf(view, row))
    val columns = columnsOf(view, id)
    val schema  = LogTableFiles.schemaOf(columns)
    val keys    =
      try
        LogWarehouse
          .specOf(row.properties)
          .map(TableWriter.specFromJson(_, schema).uniqueKeys)
          .getOrElse(Nil)
      catch
        case NonFatal(_) =>
          Nil
    def withPaths(fs: Seq[(FileId, PartitionRow)]): IndexedSeq[DataFile] =
      fs.map((_, p) => p.file.copy(path = absolute(p.file.path))).toIndexedSeq
    val rows    = only.getOrElse(view.files(id))
    val files   = withPaths(rows)
    val deletes = deletesOf(view, id, name)
    // A table under another key is one at a version that the query names, or a part of one
    val read = Option.when(key.isEmpty && only.isEmpty)(readOf(view, id, row))
    if files.isEmpty then
      EmptyLogTable(name, location(id), schema, keys, row.properties, read)
    else if deletes.isDefined then
      val parts = partsOf(view, id, name, rows)
      DeletedLogTable(
        name,
        location(id),
        schema,
        keys,
        row.properties,
        rows.zip(parts).map((fp, part) => DeletedLogPart(part, deletes.get(fp))).toIndexedSeq,
        columns,
        read = read
      )
    else
      LogTable(
        LogTableVersion(
          name,
          location(id),
          files,
          columns,
          keys,
          row.properties,
          query = Option.when(only.isEmpty)(p => withPaths(view.files(id, p))),
          olderFiles = olderFiles(view, id, rows),
          written = writtenColumns(view, id, rows),
          read = read
        )
      )

  end tableAt

  // A table's name in the database, whatever its key in the engine is
  private def nameIn(view: CatalogReader, row: TableRow): String =
    row.schema.flatMap(view.schemaName).fold(row.name)(s => s"${s}.${row.name}")

  private def columnsOf(view: CatalogReader, id: LogId): Seq[LogColumn] = view
    .schema(id)
    .map((i, c) => LogColumn(i, c.name, c.dataType))

  /**
    * The absolute paths of the files of `rows` written at a schema version whose columns differ
    * from the table's current ones
    */
  private def olderFiles(
      view: CatalogReader,
      id: LogId,
      rows: Seq[(FileId, PartitionRow)]
  ): Set[String] =
    val current = view.schema(id)
    val older   = rows.map(_._2.schemaVersion).distinct.filter(view.columns(id, _) != current).toSet
    rows
      .collect {
        case (_, p) if older.contains(p.schemaVersion) =>
          absolute(p.file.path)
      }
      .toSet

  /** The columns of each file outside the database at its schema version, by its path */
  private def writtenColumns(
      view: CatalogReader,
      id: LogId,
      rows: Seq[(FileId, PartitionRow)]
  ): Map[String, Seq[LogColumn]] =
    val external = rows.map(_._2).filter(_.file.isExternal)
    val columns  =
      external
        .map(_.schemaVersion)
        .distinct
        .map(v => v -> view.columns(id, v).map((i, c) => LogColumn(i, c.name, c.dataType)))
        .toMap
    external.map(p => p.file.path -> columns(p.schemaVersion)).toMap

  // ---- Schemas ----

  /** The default schema, then the catalog's schemas by name, as the next statement reads them */
  override def schemas: Seq[String] =
    val created =
      if withSchemas then
        current.schemaRows.map(_._2).sortBy(CatalogSemantics.foldCase)
      else
        Nil
    defaultSchema +: created

  override def hasSchema(name: String): Boolean =
    Warehouse.sameName(name, defaultSchema) ||
      withSchemas && schemaIn(current, Some(name)).isDefined

  /**
    * Creates schema `name` unless it exists, staged inside a transaction block
    */
  override def createSchema(name: String): Unit =
    if !hasSchema(name) then
      if !withSchemas then
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"Cannot create schema ${name} in the L-Store database at ${root}")
      checkSchemaName(name)
      commit(s"schema ${name}", isTable = false) { (tx, _) =>
        tx.stage(Seq(CreateSchema(name)))
      }

  // A dot would split the schema's table keys
  private def checkSchemaName(name: String): Unit =
    if CatalogSemantics.reservedSchemaName(name) || Warehouse.sameName(name, defaultSchema) ||
      name.contains('.')
    then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Schema name ${name} is reserved in an L-Store database: pick another name")

  override def dropSchema(name: String): Unit = dropSchema(name, cascade = false)

  /**
    * Drops schema `name`, and with `cascade` its tables, in one commit (staged inside a transaction
    * block). Without `cascade`, a schema with tables is an error, and with workspaces always.
    * Returns the keys of the dropped tables
    */
  def dropSchema(name: String, cascade: Boolean): Seq[String] =
    var dropped = Seq.empty[String]
    commit(s"schema ${name}", isTable = false) { (tx, view) =>
      val (id, keys) = schemaTables(view, name)
      if keys.nonEmpty && !cascade then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Schema ${name} still has tables (${keys.mkString(", ")}); drop it with cascade: true"
          )
      val workspaces = workspacesOf(view).collect {
        case (_, w) if w.schema.contains(id) =>
          keyOf(w.name, Some(name))
      }
      if workspaces.nonEmpty then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Schema ${name} still has workspaces (${workspaces.sorted.mkString(", ")}); " +
              "drop them first with drop workspace"
          )
      keys.foreach(k => tx.stage(Seq(DropTable(tx.ref(require(view, k)._1)))))
      tx.stage(Seq(DropSchema(tx.ref(id))))
      dropped = keys
    }
    dropped.foreach(touch)
    dropped

  /**
    * Renames schema `from` to `to`, staged inside a transaction block; its tables move with it.
    * Returns the keys of its tables before and after
    */
  def renameSchema(from: String, to: String): (Seq[String], Seq[String]) =
    val (id, before) = schemaTables(current, from)
    if hasSchema(to) then
      throw StatusCode.SCHEMA_ALREADY_EXISTS.newException(s"Schema ${to} already exists")
    checkSchemaName(to)
    commit(s"schema ${from}", isTable = false) { (tx, _) =>
      tx.stage(Seq(RenameSchema(tx.ref(id), to)))
    }
    val after = before.map(k => keyOf(nameOf(k), Some(to)))
    (before ++ after).foreach(touch)
    (before, after)

  private def schemaTables(view: CatalogReader, name: String): (LogId, Seq[String]) =
    if Warehouse.sameName(name, defaultSchema) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"The default schema ${name} can't be dropped or renamed")
    val id = schemaIn(view, Some(name))
      .flatten
      .filter(_ => withSchemas)
      .getOrElse(throw StatusCode.SCHEMA_NOT_FOUND.newException(s"Schema not found: ${name}"))
    val keys = rowsOf(view).collect {
      case (_, row) if row.schema.contains(id) =>
        keyOf(row.name, Some(name))
    }
    (id, keys.sorted)

  override def tables: Seq[WarehouseTable] =
    val view = catalog.at(synchronized(pinned))
    visibleTables(view).map((id, row) => tableAt(view, id, row)).toSeq

  override def exists(key: String): Boolean = lookup(current, key).isDefined

  override def table(key: String): WarehouseTable =
    val view      = current
    val (id, row) = require(view, key)
    tableAt(view, id, row)

  // ---- Versions ----

  /** The version a pin names: a version number up to the latest, or a named snapshot */
  def seqOf(pin: TablePin): Long =
    pin match
      case TablePin.AtVersion(v) =>
        val head = catalog.head
        if v < 0 || v > head then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"Version ${v} of ${root} doesn't exist (the latest is ${head})")
        v
      case TablePin.AtSnapshot(name) =>
        catalog
          .latest
          .snapshot(name)
          .map(_.seq)
          .getOrElse(
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"Snapshot not found in ${root}: ${name}")
          )
      case TablePin.AtBranch(name) =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"at branch ${name} names a branch, not a version")
      case p @ (_: TablePin.Changes | _: TablePin.Files) =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"${p.wvlet} names a read, not a version")

  /** Table `key` as of version `seq`, named `as` in the engine catalog */
  def tableAtVersion(key: String, seq: Long, as: String): WarehouseTable =
    val view = catalog.at(seq)
    lookup(view, key).foreach((id, _) =>
      CatalogExpiry.checkRetained(catalog, Some(id), seq, nameOf(key))
    )
    tableIn(view, key, as, s"at version ${seq}")

  /**
    * The row changes of table `key` in versions `from` + 1 to `to` (`changes(t, from: a, to: b)`),
    * named `as`: each transaction's rows in commit order, or with `net` their sum. Deletes and
    * inserts of one key become updates, by `keyColumns` or else the table's only declared key
    */
  def changesTable(
      key: String,
      from: Long,
      to: Long,
      net: Boolean,
      keyColumns: Seq[String],
      as: String
  ): LogChangesTable =
    val head = catalog.head
    if from < 0 || from > to || to > head then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"changes() reads versions after from up to to, with 0 <= from <= to <= ${head}: " +
            s"from ${from}, to ${to}"
        )
    val name      = nameOf(key)
    val now       = catalog.at(to)
    val (id, row) = lookup(now, key).getOrElse(
      throw StatusCode.TABLE_NOT_FOUND.newException(s"Table not found at version ${to}: ${key}")
    )
    val old         = catalog.at(from)
    def checkFrom() = CatalogExpiry.checkRetained(catalog, Some(id), from, name)
    // The table by id, whatever its name then; one created after `from` starts empty, so its
    // first rows are inserts
    val oldRow             = old.table(id)
    val (start, startDels) =
      try
        if oldRow.isEmpty && lookup(old, key).nonEmpty then
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(s"changes() can't follow ${name}: it was replaced after version ${from}")
        if oldRow.isEmpty then
          (Nil, Nil)
        else
          (old.files(id), old.deleteFiles(id))
      catch
        case NonFatal(e) =>
          // An expired version may have lost its partition sets, or be unknown to this process
          checkFrom()
          throw e
    checkFrom()
    val table   = tableAt(now, id, row, Some(as))
    val columns = table.schema.names
    LogTableChanges
      .changeFields
      .find(f => columns.exists(_.equalsIgnoreCase(f.name)))
      .foreach { f =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"changes() can't read ${name}: its column ${f.name} is a change column")
      }
    val declared =
      table.uniqueKeys match
        case Seq(k) =>
          k
        case _ =>
          Nil
    val keyIdx =
      (
        if keyColumns.nonEmpty then
          keyColumns
        else
          declared
      ).map { c =>
        columns.indexWhere(_.equalsIgnoreCase(c)) match
          case -1 =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"changes() key column ${c} is not a column of ${name}")
          case i =>
            i
      }
    val pruning = OptimizerOptions.fromSystem().isEnabled(Optimization.LStoreDeletePruning)
    val txs     =
      if net then
        Seq(LogTableChanges.netFiles(start, startDels, now.files(id), now.deleteFiles(id), pruning))
      else
        val first = LogChangesets.firstKept(catalog, catalog.latest)
        if from + 1 < first then
          throw StatusCode
            .VERSION_EXPIRED
            .newException(
              s"The log entries of ${name} before version ${first} have expired; " +
                s"changes() needs a from of at least ${first - 1}, or net: true"
            )
        // A snapshot retains `from` alone, not the files that came and went after it
        val floor = catalog.floor.of(id)
        if from + 1 < floor then
          throw StatusCode
            .VERSION_EXPIRED
            .newException(
              s"Versions of ${name} before ${floor} have expired; changes() needs a from of at " +
                s"least ${floor}, or net: true"
            )
        LogTableChanges.txFiles(
          catalog,
          id,
          start,
          startDels,
          LogChangesets.read(catalog, from, to),
          name,
          pruning,
          exists = oldRow.isDefined
        )
    val parts = txs.map { t =>
      val (inserts, deletes) = changeSides(now, id, row, as, as, t, pruning)
      // Without a given or declared key, the key columns of the delete files the change added
      val deleteKey = Option
        .when(keyIdx.isEmpty)(t.deleteKeys)
        .collect { case Seq(ids) =>
          ids.map(i =>
            now
              .schema(id)
              .find(_._1 == i)
              .map(c => columns.indexWhere(_.equalsIgnoreCase(c._2.name)))
          )
        }
        .filter(ks => ks.forall(_.exists(_ >= 0)))
        .map(_.flatten)
      LogTableChanges.ChangePart(
        t.c.map(LogTableChanges.txValues).getOrElse(LogTableChanges.netValues),
        inserts,
        deletes,
        deleteKey
      )
    }
    LogChangesTable(as, table.schema, parts, keyIdx)

  end changesTable

  /**
    * The inserts and deletes of change `t` of table `id`: added data files under its delete files
    * after it and the rows they un-hide in its toggled files, and retired data files under its
    * delete files before it and the rows they newly hide in its toggled files
    */
  private def changeSides(
      view: CatalogReader,
      id: LogId,
      row: TableRow,
      insertsAs: String,
      deletesAs: String,
      t: LogTableChanges.TxFiles,
      pruning: Boolean
  ): (Option[WarehouseTable], Option[WarehouseTable]) =
    def applied(
        dels: Seq[(FileId, PartitionRow)]
    ): ((FileId, PartitionRow)) => () => AppliedDeletes = deletesWith(
      view,
      id,
      insertsAs,
      dels,
      pruning
    ).getOrElse(_ => () => AppliedDeletes.none)
    val (before, after)             = (applied(t.beforeDels), applied(t.afterDels))
    def toggled(hiddenNow: Boolean) = t
      .toggled
      .map(fp => fp -> (() => ToggledRows(before(fp)(), after(fp)(), hiddenNow): RowFilter))
    // Without delete files anywhere, a plain LogTable keeps statistics and file checks
    val plain = t.beforeDels.isEmpty && t.afterDels.isEmpty && view.deleteFiles(id).isEmpty
    def side(
        as: String,
        visible: Seq[(FileId, PartitionRow)],
        withDels: ((FileId, PartitionRow)) => () => AppliedDeletes,
        more: Seq[((FileId, PartitionRow), () => RowFilter)]
    ): Option[WarehouseTable] =
      if visible.isEmpty && more.isEmpty then
        None
      else if plain then
        Some(tableAt(view, id, row, Some(as), Some(visible)))
      else
        val entries = visible.map(fp => fp -> (withDels(fp): () => RowFilter)) ++ more
        val files   = entries.map(_._1)
        val columns = columnsOf(view, id)
        Some(
          DeletedLogTable(
            as,
            location(id),
            LogTableFiles.schemaOf(columns),
            Nil,
            row.properties,
            files
              .zip(partsOf(view, id, as, files))
              .zip(entries.map(_._2))
              .map { case ((_, part), filter) =>
                DeletedLogPart(part, filter)
              }
              .toIndexedSeq,
            columns
          )
        )
    (
      side(insertsAs, t.added, after, toggled(false)),
      side(deletesAs, t.retired, before, toggled(true))
    )

  end changeSides

  /**
    * The file diff of table `key` from version `from` to the version the next statement reads (with
    * the staged changes inside a transaction block): its retired files as table `retiredAs`, its
    * added files as table `addedAs`, and the table at version `from` as table `oldAs`. A
    * compaction's rewritten files are both retired and added, so their unchanged rows cancel. Left
    * gives why the diff can't follow the table: it was replaced by another table of the same name,
    * its schema changed, or version `from` has expired. With delete files, the added and retired
    * tables also hold the rows delete files newly hid or un-hid in kept files, as the net form of
    * `changes` reads them
    */
  def fileChanges(
      key: String,
      from: Long,
      addedAs: String,
      retiredAs: String,
      oldAs: String
  ): Either[String, LogWarehouse.FileChanges] =
    val now = current
    lookup(now, key) match
      case None =>
        Left(s"${key} was dropped")
      case Some((id, row)) =>
        val old = catalog.at(from)
        lookup(old, key) match
          case Some((oldId, oldRow)) if oldId == id =>
            if oldRow.schemaVersion != row.schemaVersion then
              Left(s"the schema of ${key} changed")
            else
              try
                CatalogExpiry.checkRetained(catalog, Some(id), from, nameOf(key))
                val pruning = OptimizerOptions
                  .fromSystem()
                  .isEnabled(Optimization.LStoreDeletePruning)
                val (live, liveDels) = (now.files(id), now.deleteFiles(id))
                val (was, wasDels)   = (old.files(id), old.deleteFiles(id))
                val t     = LogTableChanges.netFiles(was, wasDels, live, liveDels, pruning)
                val bytes = (fs: Seq[(FileId, PartitionRow)]) => fs.map(_._2.file.bytes).sum
                val rows  = (fs: Seq[(FileId, PartitionRow)]) => fs.map(_._2.file.rows).sum
                // Rows a delete file newly hides or un-hides may be on either side
                val toggledRows      = rows(t.toggled)
                val delBytes         = bytes((wasDels ++ liveDels).distinctBy(_._1))
                val empty            = (as: String) => tableAt(now, id, row, Some(as), Some(Nil))
                val (added, retired) = changeSides(now, id, row, addedAs, retiredAs, t, pruning)
                Right(
                  LogWarehouse.FileChanges(
                    added = added.getOrElse(empty(addedAs)),
                    retired = retired.getOrElse(empty(retiredAs)),
                    old = tableAt(old, id, oldRow, Some(oldAs)),
                    addedRows = rows(t.added) + toggledRows,
                    retiredRows = rows(t.retired) + toggledRows,
                    changedBytes = bytes(t.added) + bytes(t.retired) + bytes(t.toggled) + delBytes,
                    tableBytes = bytes(live),
                    oldBytes = bytes(was)
                  )
                )
              catch
                case e: WvletLangException if e.statusCode == StatusCode.VERSION_EXPIRED =>
                  Left(s"version ${from} of ${key} has expired")
          case _ =>
            Left(s"${key} was replaced")
        end match
    end match

  end fileChanges

  /** Table `key` at the latest version of branch `branch`, named `as` in the engine catalog */
  def tableOnBranch(key: String, branch: String, as: String): WarehouseTable = tableIn(
    branchView(branch),
    key,
    as,
    s"on branch ${branch}"
  )

  private def tableIn(view: CatalogView, key: String, as: String, where: String): WarehouseTable =
    val (id, row) = lookup(view, key).getOrElse(
      throw StatusCode.TABLE_NOT_FOUND.newException(s"Table not found ${where}: ${key}")
    )
    tableAt(view, id, row, Some(as))

  // ---- Branches ----

  /** The branch this warehouse reads and writes */
  def branch: String = catalog.branch

  /** The latest version of branch `name` of this database */
  def branchView(name: String): CatalogView = catalog.onBranch(name).latest

  /**
    * Reads and writes branch `name` from now on. Returns the keys of the tables of the previous
    * branch, which the caller unregisters before registering [[tables]]
    */
  def useBranch(name: String): Seq[String] = synchronized {
    if staged.isDefined then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Cannot switch to branch ${name} while changes are staged")
    val before = tables.map(_.name)
    onBranch = onBranch.onBranch(name)
    pinned = onBranch.appliedSeq
    retiredAtExpiry = None
    listedAt.clear()
    touched = Set.empty
    ahead = Set.empty
    before
  }

  /**
    * `create subscription`: a subscription of the current branch at its latest version, following
    * the tables `keys` name (every table when empty)
    */
  def createSubscription(
      name: String,
      keys: Seq[String],
      maxLagMillis: Long = LogSubscriptions.DefaultMaxLagMillis
  ): SubscriptionRecord =
    val c    = catalog
    val view = c.latest
    val ids  = keys.map(k =>
      followedId(view, k).getOrElse(
        throw StatusCode.TABLE_NOT_FOUND.newException(s"Table not found: ${k}")
      )
    )
    LogSubscriptions.create(c, name, ids, maxLagMillis)

  // A table or a workspace, which a subscription follows alike
  private def followedId(view: CatalogReader, key: String): Option[LogId] = lookup(view, key)
    .map(_._1)
    .orElse(workspaceIn(view, key))

  /** `drop subscription` of the current branch */
  def dropSubscription(name: String): Unit = LogSubscriptions.drop(catalog, name)

  /** `advance subscription <name> to version <v>` of the current branch */
  def advanceSubscription(name: String, version: Long): SubscriptionRecord = LogSubscriptions
    .advance(catalog, name, version)

  /**
    * [[advanceSubscription]] from the subscription's latest record `known`, returning the new one
    * and its number
    */
  def advanceSubscriptionFrom(
      name: String,
      version: Long,
      known: (Long, SubscriptionRecord)
  ): (Long, SubscriptionRecord) = LogSubscriptions.advanceFrom(catalog, name, version, Some(known))

  /**
    * The cursor of subscription `name` of the current branch, for `changes(<key>, since:
    * subscription '<name>')`: fails when it is stale or missing, or doesn't follow the table
    */
  def subscriptionCursor(name: String, key: String): Long =
    val c      = catalog
    val (_, s) = LogSubscriptions.live(c, name)
    lookup(c.at(pinnedSeq), key).foreach { (id, _) =>
      if !s.follows(id) then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Subscription ${name} doesn't follow ${nameOf(key)}")
    }
    s.version

  /**
    * For a consumer of subscription `name` that reads only the table `key`, as `wvlet changes
    * --subscription` does: the subscription's version and the latest version, when a version
    * between them changes the table, and the subscription's latest record and its number, to pass
    * back as `known` so the next call probes by name instead of listing. Fails unless the
    * subscription follows that table alone, since advancing it would skip the changes of the others
    */
  def subscriptionPending(
      name: String,
      key: String,
      known: Option[(Long, SubscriptionRecord)] = None
  ): (Option[(Long, Long)], (Long, SubscriptionRecord)) =
    val c      = catalog
    val head   = c.head
    val latest = LogSubscriptions.live(c, name, known)
    val s      = latest._2
    val id     = followedId(c.at(head), key).getOrElse(
      throw StatusCode.TABLE_NOT_FOUND.newException(s"Table not found: ${key}")
    )
    if s.tables != Seq(id) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Subscription ${name} follows ${
              if s.tables.isEmpty then
                "every table"
              else
                s"${s.tables.size} tables"
            }: a consumer of ${nameOf(key)} alone needs a subscription on ${nameOf(key)} only"
        )
    (LogSubscriptions.firstChangedVersion(c, s, head).map(_ => (s.version, head)), latest)

  /** Names the pinned version `name`, so `at snapshot <name>` reads it */
  def createSnapshot(name: String): Long =
    val seq = pinnedSeq
    if current.snapshot(name).isDefined then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Snapshot ${name} already exists in ${root}")
    commit(s"snapshot ${name}", isTable = false) { (tx, _) =>
      tx.stage(Seq(CreateSnapshot(name, None, seq)))
    }
    seq

  /**
    * A new table `key` whose rows are those of table `source` at version `seq` (the pinned one by
    * default), without copying data files
    */
  def cloneTable(key: String, source: String, seq: Option[Long]): WarehouseTable =
    val name = nameOf(key)
    val at   = seq.getOrElse(pinnedSeq)
    if lookup(current, key).isDefined then
      throw StatusCode.TABLE_ALREADY_EXISTS.newException(s"Table ${key} already exists")
    val (parent, _) = lookup(catalog.at(at), source).getOrElse(
      throw StatusCode.TABLE_NOT_FOUND.newException(s"Table not found at version ${at}: ${source}")
    )
    CatalogExpiry.checkRetained(catalog, Some(parent), at, nameOf(source))
    committed(key) { (tx, view) =>
      val in = requireSchema(view, key).map(tx.ref)
      tx.stage(Seq(CloneTable(name, tx.ref(parent), at, in)))
    }

  /**
    * Restores table `key` (`restore table`) as table `as` (`key` by default), in one commit that
    * keeps the table's id, so its versions continue: the latest dropped table named `key`, as of
    * the version before its drop, or with `seq` the table named `key` at version `seq`, dropped or
    * live. Files that differ from that version's are retired and re-added, those with deleted rows
    * as new files of the rows left. Returns the table and the key of the name it no longer has,
    * when it was live under another name
    */
  def restoreTable(
      key: String,
      seq: Option[Long],
      as: Option[String]
  ): (WarehouseTable, Option[String]) =
    if inTransaction then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException("restore table can't run inside a transaction block: run it after the block")
    val c      = catalog
    val head   = c.head
    val name   = nameOf(key)
    val target = as.getOrElse(key)
    // The table, the version to restore, and the last version it was readable at
    val (id, at, last) =
      seq match
        case Some(s) =>
          val (id, _) = lookup(c.at(s), key).getOrElse(
            throw StatusCode
              .TABLE_NOT_FOUND
              .newException(s"Table not found at version ${s}: ${key}")
          )
          val drop = CatalogExpiry.dropped(c, head).find(_.id == id).map(_.seq - 1)
          (id, s, drop.getOrElse(head))
        case None =>
          val d = droppedNamed(key)
            .filterNot(_.workspace)
            .lastOption
            .getOrElse(
              throw StatusCode.TABLE_NOT_FOUND.newException(s"No dropped table named ${key}")
            )
          (d.id, d.seq - 1, d.seq - 1)
    checkRestorable(id, at, last, name)
    lookup(current, target).foreach { (other, _) =>
      if other != id then
        throw StatusCode
          .TABLE_ALREADY_EXISTS
          .newException(
            s"Table ${target} already exists: restore it under another name with " +
              s"restore table ${name} as <name>"
          )
    }
    val latest = c.latest
    val freed  = latest
      .table(id)
      .map(keyOf(latest, _))
      .filterNot(_.equalsIgnoreCase(canonical(target)))
    // Whether the table was dropped at the commit's base and keeps the files of its drop
    var asDropped     = false
    val (view, table) =
      committedView(target) { (tx, view) =>
        // The schema named by the target wins over the table's schema at `at`
        val in = requireSchema(view, target).map(tx.ref)
        val t  = tx.ref(id)
        // Before reading the version's files, which expiry keeps only once it is staged
        tx.stage(Seq(RestoreTable(t, nameOf(target), at, in)))
        val old                = c.at(at)
        val now: CatalogReader =
          if view.table(id).isDefined then
            view
          else
            c.at(last)
        if !sameFiles(id, old, now) then
          tx.stage(Seq(RetireAll(t)))
          // A delete file hides only rows dated before it, and the files added here are dated from
          // this commit, so the rows a delete file leaves of a file go to new files
          val deletes        = old.deleteFiles(id)
          val (hidden, want) = old
            .files(id)
            .partition((f, p) => LogDeletes.applying(f, p, deletes, pruning = true).nonEmpty)
          if hidden.nonEmpty then
            val source = tableAt(old, id, old.table(id).get, only = Some(hidden))
            val files = writeChunks(tx, t, source.schema, source.scan(ScanSpec()), maxDataFileBytes)
            val version = tx.overlay.table(tx.overlayId(t)).get.schemaVersion
            if files.nonEmpty then
              tx.stage(Seq(filesOp(tx, t, version, files)))
          want
            .groupBy(_._2.schemaVersion)
            .toSeq
            .sortBy(_._1)
            .foreach((v, fs) => tx.stage(Seq(filesOp(tx, t, v, fs.map(_._2.file)))))
        else if view.table(id).isDefined then
          // Keeps the live files, which must still be those of version `at` when it commits
          tx.stage(Nil, Seq(CatalogCondition.NoFileChangeSince(t, tx.base)))
        else
          asDropped = true
      }
    // No condition can say that the table is still dropped: another restore may have committed
    // first, and changes after it. The table is live now, so restoring again replaces them. Changes
    // after this commit are of the restored table, and stay
    val changed = asDropped && seq.isDefined && !sameFiles(id, view, c.at(at))
    if changed then
      (restoreTable(key, seq, Some(target))._1, freed)
    else
      (table, freed)

  end restoreTable

  private def sameFiles(id: LogId, a: CatalogReader, b: CatalogReader): Boolean =
    a.liveFileIds(id) == b.liveFileIds(id)

  // The tables and workspaces of the current branch dropped under the name `key` names, by drop
  private def droppedNamed(key: String): Seq[CatalogExpiry.Dropped] =
    val c                                        = catalog
    val name                                     = nameOf(key)
    val schema                                   = partsOf(key)._1.map(CatalogSemantics.foldCase)
    def wasIn(d: CatalogExpiry.Dropped): Boolean =
      d.schema.map(id => c.at(d.seq - 1).schemaName(id).map(CatalogSemantics.foldCase)) ==
        schema.map(Some(_))
    CatalogExpiry.dropped(c, c.head).filter(d => Warehouse.sameName(d.name, name) && wasIn(d))

  // Fails with VERSION_EXPIRED when version `at` of relation `id`, last readable at `last`, is
  // below its floor and no snapshot pins it
  private def checkRestorable(id: LogId, at: Long, last: Long, name: String): Unit =
    val c      = catalog
    val floor  = c.floor.of(id)
    val pinned = c.latest.snapshots.exists((_, s) => s.seq == at && s.table.forall(_ == id))
    if at < floor && !pinned then
      val oldest =
        if floor <= last then
          s"the oldest restorable version is ${floor}"
        else
          "no version of it is restorable"
      throw StatusCode
        .VERSION_EXPIRED
        .newException(s"Version ${at} of ${name} has expired: ${oldest}")
    // A snapshot retains the version, but not the log of the drop
    if !c.latest.readable(last) then
      throw StatusCode
        .VERSION_EXPIRED
        .newException(s"${name} was dropped after version ${last}, whose log has expired")

  /**
    * Whether `restore table key` (at version `seq`) restores a workspace: `key` names a workspace
    * at `seq`, or without one, the latest drop of the name is a workspace's
    */
  def restoresWorkspace(key: String, seq: Option[Long]): Boolean =
    seq match
      case Some(s) =>
        isWorkspaceAt(key, s)
      case None =>
        droppedNamed(key).lastOption.exists(_.workspace)

  /**
    * Restores workspace `key` (`restore table` of a workspace) as workspace `as` (`key` by
    * default), keeping its id: the latest dropped workspace named `key`, or with `seq` the
    * workspace named `key` at version `seq`, whose files must be those it has now (or had at its
    * drop)
    */
  def restoreWorkspace(key: String, seq: Option[Long], as: Option[String]): Unit =
    if inTransaction then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException("restore table can't run inside a transaction block: run it after the block")
    val c              = catalog
    val name           = nameOf(key)
    val target         = as.getOrElse(key)
    val (id, at, last) =
      seq match
        case Some(s) =>
          val id   = requireWorkspace(c.at(s), key)
          val drop = droppedNamed(key).find(_.id == id).map(_.seq - 1)
          (id, s, drop.getOrElse(c.head))
        case None =>
          val d = droppedNamed(key)
            .filter(_.workspace)
            .lastOption
            .getOrElse(
              throw StatusCode.TABLE_NOT_FOUND.newException(s"No dropped workspace named ${key}")
            )
          (d.id, d.seq - 1, d.seq - 1)
    checkRestorable(id, at, last, name)
    if !c.at(at).entries(id).sameElements(c.at(last).entries(id)) then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"The files of ${name} changed after version ${at}, which restore table can't restore " +
            "for a workspace yet"
        )
    if lookup(current, target).nonEmpty || workspaceIn(current, target).exists(_ != id) then
      throw StatusCode
        .TABLE_ALREADY_EXISTS
        .newException(
          s"A table or workspace named ${target} already exists: restore it under another name " +
            s"with restore table ${name} as <name>"
        )
    commit(target) { (tx, view) =>
      val in = requireSchema(view, target).map(tx.ref)
      tx.stage(Seq(RestoreTable(tx.ref(id), nameOf(target), at, in)))
    }
    touch(target)

  end restoreWorkspace

  /** The relation `system.<name>` at version `seq`, named `as` in the engine catalog */
  def systemTable(name: String, seq: Long, as: String): Option[MemTable] =
    val c = catalog
    // `roots` shows the latest root, so its table names come from the latest version too
    val view =
      if name.equalsIgnoreCase("roots") then
        c.latest
      else
        CatalogExpiry.checkRetained(c, None, seq, s"${alias.getOrElse(root)}.system.${name}")
        c.at(seq)
    systemRelation(c, view, name, as)

  /** `show versions in <key>`: the versions that changed the table, as of this statement */
  def versionsTable(key: String, as: String): MemTable =
    val view    = catalog.at(pinnedSeq)
    val (id, _) = lookup(view, key).getOrElse(
      throw StatusCode.TABLE_NOT_FOUND.newException(s"Table not found: ${key}")
    )
    val pinned =
      view
        .snapshots
        .collect {
          case (_, s) if s.table.forall(_ == id) =>
            s.seq
        }
        .toSet
    def changesOf(seqs: Seq[Long]): Map[Long, Set[String]] =
      val first = LogChangesets.firstKept(catalog, view)
      catalog
        .keptBatchesAt(seqs.filter(_ >= first))
        .map { (seq, batch) =>
          seq ->
            batch
              .transactions
              .zipWithIndex
              .flatMap((tx, i) =>
                LogChangesets.relations(
                  view,
                  LogChangesets.Changeset(seq, i, batch, tx),
                  defaultSchema
                )
              )
              .collect {
                case Seq(relation, _, "table", change) if relation == id.toString =>
                  change.split(",").toSeq
              }
              .flatten
              .toSet
        }
        .toMap
    LogSystemTables.versions(view, id, as, catalog.floor.of(id), pinned, changesOf)

  end versionsTable

  private def systemRelation(
      c: LogCatalog,
      view: CatalogView,
      name: String,
      as: String
  ): Option[MemTable] =
    if name.equalsIgnoreCase("changesets") then
      Some(LogChangesets.table(c, view, as, defaultSchema))
    else if name.equalsIgnoreCase("workspace_log") then
      Some(LogWorkspaces.logTable(c, view, as, workspaceName(view, _)))
    else if name.equalsIgnoreCase("merge_conflicts") then
      Some(StagedMerges.conflictTable(c, as))
    else if name.equalsIgnoreCase("workspace_files") then
      val rows = view
        .workspaces
        .toSeq
        .sortBy(w => workspaceName(view, w._1))
        .flatMap { (id, _) =>
          LogWorkspaces
            .entries(view, id)
            .map((p, e, v) => workspaceName(view, id) +: LogWorkspaces.entryRow(p, e, v))
        }
      val schema = LogWorkspaces.filesSchema
      Some(MemTable(as, schema, Seq(LogSystemTables.batchOf(schema, rows)), Nil))
    else
      LogSystemTables.table(
        name,
        view,
        as,
        c.root,
        LogSystemTables.droppedRows(c, view.seq, defaultSchema),
        defaultSchema,
        LogSystemTables.subscriptionRows(c, defaultSchema = defaultSchema)
      )

  /** The relation `system.<name>` at the latest version of `branch` */
  def systemTableOnBranch(name: String, branch: String, as: String): Option[MemTable] =
    val c    = catalog.onBranch(branch)
    val view = c.latest
    systemRelation(c, view, name, as)

  // ---- Workspaces ----

  /** The name of workspace `id` as keys spell it: `<schema>.<name>` outside `main` */
  private def workspaceName(view: CatalogReader, id: LogId): String = view
    .workspace(id)
    .map(w => w.schema.flatMap(view.schemaName).fold(w.name)(s => s"${s}.${w.name}"))
    .getOrElse(id.toString)

  private def workspacesOf(view: CatalogReader): Seq[(LogId, WorkspaceRow)] =
    view match
      case v: CatalogView =>
        v.workspaces.toSeq
      case o: Overlay =>
        o.visibleWorkspaces
      case _ =>
        Nil

  // The id of workspace `key` in `view`
  private def workspaceIn(view: CatalogReader, key: String): Option[LogId] =
    val (s, name) = partsOf(key)
    schemaIn(view, s).flatMap { schema =>
      view
        .tableId(schema, name)
        .filter(view.workspace(_).isDefined)
        .orElse {
          workspacesOf(view).collectFirst {
            case (id, w) if w.schema == schema && Warehouse.sameName(w.name, name) =>
              id
          }
        }
    }

  private def requireWorkspace(view: CatalogReader, key: String): LogId = workspaceIn(view, key)
    .getOrElse(throw StatusCode.TABLE_NOT_FOUND.newException(s"Workspace not found: ${key}"))

  /** Whether `key` names a workspace at the version this statement reads */
  def isWorkspace(key: String): Boolean = workspaceIn(current, key).isDefined

  /** Whether `key` names a workspace at version `seq` */
  def isWorkspaceAt(key: String, seq: Long): Boolean = workspaceIn(catalog.at(seq), key).isDefined

  /** The keys of the workspaces at the version this statement reads */
  def workspaceKeys: Seq[String] =
    val view = catalog.at(pinnedSeq)
    view
      .workspaces
      .collect {
        case (_, w) if withSchemas || w.schema.isEmpty =>
          keyOf(w.name, w.schema.flatMap(view.schemaName))
      }
      .toSeq
      .sorted

  /**
    * `create workspace <key> [with k: v]`: a new workspace, sharing its schema's names with tables.
    * Property `template` expands to the properties of a kind of workspace
    * ([[LogWorkspaces.templateProperties]])
    */
  def createWorkspace(key: String, options: Map[String, String], ifNotExists: Boolean): Unit =
    val properties = LogWorkspaces.withTemplate(options)
    checkProperties(properties)
    if !(ifNotExists && workspaceIn(current, key).nonEmpty) then
      commit(key) { (tx, view) =>
        if lookup(view, key).nonEmpty || workspaceIn(view, key).nonEmpty then
          if !ifNotExists || workspaceIn(view, key).isEmpty then
            throw StatusCode
              .TABLE_ALREADY_EXISTS
              .newException(s"A table or workspace named ${key} already exists")
        else
          val in = requireSchema(view, key).map(tx.ref)
          tx.stage(Seq(CreateWorkspace(nameOf(key), properties, in)))
      }
      touch(key)

  /**
    * Sets which commits change the files of workspace `key` on `main`: `direct`, or `merges` only
    */
  def setMainCommits(key: String, mode: String): Unit =
    val props = Map(LogMerges.MainCommitsProperty -> mode)
    checkProperties(props)
    commit(key) { (tx, view) =>
      tx.stage(Seq(SetProperties(tx.ref(requireWorkspace(view, key)), props)))
    }
    touch(key)

  private def checkProperties(properties: Map[String, String]): Unit =
    LogMerges
      .checkProperties(properties)
      .foreach(why => throw StatusCode.INVALID_ARGUMENT.newException(why))
    def check(property: String, valid: String => Boolean, use: String): Unit = properties
      .get(property)
      .filterNot(valid)
      .foreach(v =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"Invalid ${property} '${v}': use ${use}")
      )
    check(
      RetentionPolicy.DaysProperty,
      RetentionPolicy.daysOf(_).isDefined,
      "a number of days, or inf"
    )
    check(
      RetentionPolicy.VersionsProperty,
      RetentionPolicy.versionsOf(_).isDefined,
      "a whole number of at least 1"
    )

  // Workspace `key`, whose files this branch may change without a merge. The committer checks the
  // same rule; this one fails before any upload, and isn't a conflict to retry
  private def requireDirectCommits(view: CatalogReader, key: String): LogId =
    val id = requireWorkspace(view, key)
    if catalog.branch == LogBranches.Main && !id.isRelative &&
      view.workspace(id).exists(w => LogMerges.mainTakesMergesOnly(w.properties))
    then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"main takes changes of workspace ${key} only by merges: commit to a branch, then merge it"
        )
    id

  /** `drop workspace <key>`: `restore table` brings it back while its retention keeps it */
  def dropWorkspace(key: String, ifExists: Boolean): Unit =
    if !(ifExists && workspaceIn(current, key).isEmpty) then
      commit(key) { (tx, view) =>
        tx.stage(Seq(DropTable(tx.ref(requireWorkspace(view, key)))))
      }
      touch(key)

  /**
    * The entries of workspace `key` at version `seq` whose paths match `glob` (all without one),
    * named `as`: the columns of [[LogWorkspaces.entrySchema]], and with `content` their bytes as
    * column `text` (`content` = `text`, UTF-8) or `base64` (`content` = `base64`). With `content` =
    * `blame`, the lines of the matching text files instead, as [[WorkspaceBlame.schema]]
    */
  def workspaceFiles(
      key: String,
      seq: Long,
      glob: Option[String],
      as: String,
      content: Option[String] = None
  ): MemTable =
    val view = catalog.at(seq)
    val id   = requireWorkspace(view, key)
    CatalogExpiry.checkRetained(catalog, Some(id), seq, nameOf(key))
    val matches = glob.map(LogWorkspaces.glob).getOrElse((_: String) => true)
    val folder  = glob.map(LogWorkspaces.globFolder).getOrElse("")
    if content.contains("blame") then
      val rows = WorkspaceBlame.rows(
        WorkspaceBlame.of(catalog, view, id, matches, readEntry, folder)
      )
      return MemTable(
        as,
        WorkspaceBlame.schema,
        Seq(LogSystemTables.batchOf(WorkspaceBlame.schema, rows)),
        Nil
      )
    val rows =
      LogWorkspaces
        .entries(view, id, matches, folder)
        .map { (p, e, v) =>
          val row = LogWorkspaces.entryRow(p, e, v)
          content match
            case None =>
              row
            case Some("text") =>
              row :+ String(readEntry(e), java.nio.charset.StandardCharsets.UTF_8)
            case Some(_) =>
              row :+ java.util.Base64.getEncoder.encodeToString(readEntry(e))
        }
        .toSeq
    val schema = LogWorkspaces.filesSchemaOf(content)
    MemTable(as, schema, Seq(LogSystemTables.batchOf(schema, rows)), Nil)

  end workspaceFiles

  /**
    * The commits that changed workspace `key`, newest first, named `as`: the columns of
    * [[LogWorkspaces.logSchema]] after `workspace`. With `path`, only those that changed that file
    * or a file under that folder
    */
  def workspaceLog(key: String, as: String, path: Option[String] = None): MemTable =
    val view = catalog.at(pinnedSeq)
    val id   = requireWorkspace(view, key)
    LogWorkspaces.logTable(catalog, view, as, workspaceName(view, _), Some(id), path)

  /**
    * The bytes of an entry, read from its object (a range of it when packed) and checked against
    * the entry's CRC32 and size
    */
  def readEntry(e: WorkspaceEntry): Array[Byte] = LogWorkspaces.readEntry(catalog.database, e)

  /** The bytes of each entry, reading each object once ([[LogWorkspaces.readEntries]]) */
  def readEntries(es: Seq[WorkspaceEntry]): Map[WorkspaceEntry, Array[Byte]] = LogWorkspaces
    .readEntries(catalog.database, es)

  /** The entry at `path` of workspace `key` at version `seq`, with its bytes */
  def readFile(key: String, path: String, seq: Long): (WorkspaceEntry, Array[Byte]) =
    val view = catalog.at(seq)
    val id   = requireWorkspace(view, key)
    CatalogExpiry.checkRetained(catalog, Some(id), seq, nameOf(key))
    val e = view
      .entry(id, path)
      .getOrElse(throw StatusCode.FILE_NOT_FOUND.newException(s"No file at ${key}/'${path}'"))
    (e, readEntry(e))

  /**
    * Puts files into workspace `key` as one transaction, with `message` as its commit message. A
    * file whose SHA-256, mode, and metadata equal the entry at its path is left out, and the
    * transaction carries `NoPathChangeSince` on such paths, so a concurrent change of one fails it
    * instead of winning silently; outside a transaction block, the put then runs once more from the
    * new head. Without a changed file, nothing commits, not even `message`
    */
  def putFiles(
      key: String,
      files: Seq[LogWorkspaces.Upload],
      message: Option[String] = None
  ): LogWorkspaces.PutResult =
    files.foreach(f => LogWorkspaces.checkNewPath(f.path))
    files
      .groupBy(_.path)
      .collectFirst {
        case (p, fs) if fs.size > 1 =>
          p
      }
      .foreach(p => throw StatusCode.INVALID_ARGUMENT.newException(s"Path ${p} is put twice"))
    val hashed = files.map(f => (f, wvlet.lang.engine.expr.Encoding.sha256(f.bytes)))
    def isSame(view: CatalogReader, id: Option[LogId], f: LogWorkspaces.Upload, sha: String) = id
      .flatMap(view.entry(_, f.path))
      .exists(e => LogWorkspaces.keyOf(e) == (sha, f.mode, f.metadata.sortBy(_._1)))
    def attempt(): LogWorkspaces.PutResult =
      var result = LogWorkspaces.PutResult(None, Nil, files.map(_.path))
      try
        val after =
          commit(key) { (tx, view) =>
            val id              = requireDirectCommits(view, key)
            val (same, toWrite) = hashed.partition((f, sha) => isSame(view, Some(id), f, sha))
            if toWrite.isEmpty then
              throw LogWarehouse.NothingToPut
            val w         = tx.ref(id)
            val entries   = uploadEntries(tx, w, toWrite)
            val unchanged = same.map(_._1.path)
            val conds     =
              Option
                .when(unchanged.nonEmpty)(CatalogCondition.NoPathChangeSince(w, tx.base, unchanged))
                .toSeq
            tx.stage(Seq(PutFiles(w, entries)) ++ message.map(CommitMessage(_)).toSeq, conds)
            result = LogWorkspaces.PutResult(None, toWrite.map(_._1.path), unchanged)
          }
        touch(key)
        result.copy(version = committedVersion(after))
      catch
        case LogWarehouse.NothingToPut =>
          result
      end try
    end attempt

    // Only the condition on unchanged paths can conflict; the retry reads them again
    try
      attempt()
    catch
      case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT && !inTransaction =>
        attempt()

  end putFiles

  /**
    * Deletes paths and folders (a path ending in `/`; `/` for all) of workspace `key` as one
    * transaction, with `message` as its commit message. Returns the version, None inside a
    * transaction block
    */
  def removeFiles(key: String, paths: Seq[String], message: Option[String] = None): Option[Long] =
    paths.foreach(p => LogWorkspaces.checkPath(p, folder = true))
    val after =
      commit(key) { (tx, view) =>
        val w = tx.ref(requireDirectCommits(view, key))
        tx.stage(Seq(DeleteFiles(w, paths)) ++ message.map(CommitMessage(_)).toSeq)
      }
    touch(key)
    committedVersion(after)

  // Uploads the files to fresh objects of workspace `w` (a reference of `tx`), giving their entries
  // in the order given: files under [[LogWorkspaces.PackThreshold]] share pack objects
  // ([[writePacks]]), and larger ones get one object each
  private def uploadEntries(
      tx: StagedChanges,
      w: LogId,
      files: Seq[(LogWorkspaces.Upload, String)]
  ): Seq[(String, WorkspaceEntry)] =
    tx.checkPutsFiles()
    val folder = tx.tableFolder(w)
    val n      = tx.operations.size
    def entryOf(f: LogWorkspaces.Upload, sha: String, rel: String, offset: Option[Long]) =
      f.path ->
        WorkspaceEntry(
          rel,
          f.bytes.length.toLong,
          LogFiles.checksum(f.bytes),
          sha,
          f.contentType.orElse(LogWorkspaces.contentTypeOf(f.path)),
          f.mode,
          f.metadata.sortBy(_._1),
          offset
        )
    val (small, large) = files
      .zipWithIndex
      .partition((f, _) => f._1.bytes.length < LogWorkspaces.PackThreshold)
    val packed = writePacks(tx, w, small.map((f, _) => (f._1.path, f._1.bytes)))
    val out    = Array.ofDim[(String, WorkspaceEntry)](files.size)
    small
      .zip(packed)
      .foreach { case (((f, sha), i), (rel, off)) =>
        out(i) = entryOf(f, sha, rel, off)
      }
    large.foreach { case ((f, sha), i) =>
      val ext = LogWorkspaces.extensionOf(f.path).fold("")(e => s".${e}")
      val rel = s"workspaces/${folder}/${tx.txId}-${n}-${i}${ext}"
      catalog.database.put(rel, f.bytes)
      out(i) = entryOf(f, sha, rel, None)
    }
    out.toSeq

  end uploadEntries

  // Writes `blobs` (each with its logical path) into pack objects of workspace `w` of up to
  // [[LogWorkspaces.PackMaxBytes]], in path order so a folder's files share a pack, and gives the
  // object and offset of each blob in the order given. A blob alone in its pack gets an object of
  // its own, with no offset
  private def writePacks(
      tx: StagedChanges,
      w: LogId,
      blobs: Seq[(String, Array[Byte])]
  ): Seq[(String, Option[Long])] =
    val folder = tx.tableFolder(w)
    val n      = tx.operations.size
    val packs  = mutable.ArrayBuffer.empty[mutable.ArrayBuffer[Int]]
    var bytes  = 0L
    blobs
      .indices
      .sortBy(blobs(_)._1)
      .foreach { i =>
        val size = blobs(i)._2.length.toLong
        if packs.isEmpty || bytes + size > LogWorkspaces.PackMaxBytes then
          packs += mutable.ArrayBuffer.empty
          bytes = 0L
        packs.last += i
        bytes += size
      }
    val out = Array.ofDim[(String, Option[Long])](blobs.size)
    packs
      .zipWithIndex
      .foreach { (pack, k) =>
        if pack.size == 1 then
          val (path, b) = blobs(pack.head)
          val ext       = LogWorkspaces.extensionOf(path).fold("")(e => s".${e}")
          val rel       = s"workspaces/${folder}/${tx.txId}-${n}-p${k}${ext}"
          catalog.database.put(rel, b)
          out(pack.head) = (rel, None)
        else
          val rel = s"workspaces/${folder}/${tx.txId}-${n}-pack-${k}"
          val buf = java.io.ByteArrayOutputStream()
          pack.foreach { i =>
            out(i) = (rel, Some(buf.size().toLong))
            buf.write(blobs(i)._2)
          }
          catalog.database.put(rel, buf.toByteArray)
      }
    out.toSeq

  end writePacks

  /**
    * Repacks workspace `key` (`call repack(<workspace>)`): the live entries of each pack whose live
    * bytes are under half its size, and of objects under [[LogWorkspaces.PackThreshold]] that hold
    * one entry each, move into new packs, as one commit under `NoPathChangeSince` on their paths.
    * Contents, SHA-256, modes, and metadata stay as they are; the old objects go once expiry no
    * longer keeps a version naming them. Nothing commits when no pack and fewer than two lone
    * objects qualify
    */
  def repack(key: String): LogWorkspaces.RepackResult =
    if inTransaction then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException("repack can't run inside a transaction block: call it after the block")
    // A writer that changed a moved path wins; the second attempt leaves that path out
    def once(): LogWorkspaces.RepackResult =
      try
        repackOnce(key)
      catch
        case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT =>
          repackOnce(key)
    // One commit per batch of at most RepackBatchBytes live bytes, so memory stays bounded
    var total = LogWorkspaces.RepackResult(None, 0, 0, 0L, 0L)
    var done  = false
    while !done do
      val r = once()
      if r.version.isEmpty then
        done = true
      else
        total = LogWorkspaces.RepackResult(
          r.version,
          total.objects + r.objects,
          total.entries + r.entries,
          total.bytesBefore + r.bytesBefore,
          total.bytesAfter + r.bytesAfter
        )
    total

  end repack

  private def repackOnce(key: String): LogWorkspaces.RepackResult =
    var result = LogWorkspaces.RepackResult(None, 0, 0, 0L, 0L)
    try
      val after =
        commit(key) { (tx, view) =>
          val id = requireDirectCommits(view, key)
          // Every version stays, so the old packs would never go: a repack only adds bytes
          if view
              .workspace(id)
              .flatMap(_.properties.get(RetentionPolicy.DaysProperty))
              .flatMap(RetentionPolicy.parseDays)
              .exists(_.isPosInfinity)
          then
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"Workspace ${key} keeps every version (retention.days = inf), so a repack " +
                  "would free nothing and only add bytes"
              )
          val entries                        = view.entries(id).toSeq
          val sizeOf                         = mutable.Map.empty[String, Long]
          def objectSize(path: String): Long = sizeOf.getOrElseUpdate(
            path,
            catalog
              .database
              .info(path)
              .map(_.size)
              .getOrElse(catalog.database.read(path).map(_.length.toLong).getOrElse(0L))
          )
          val byObject   = entries.groupBy(_._2.objectPath)
          val candidates = byObject
            .filter { (obj, es) =>
              val live = es.map(_._2).distinctBy(e => (e.offset, e.bytes)).map(_.bytes).sum
              if es.exists(_._2.offset.isDefined) then
                live * 2 < objectSize(obj)
              else
                es.forall(_._2.bytes < LogWorkspaces.PackThreshold) &&
                es.map(_._2).distinctBy(e => (e.offset, e.bytes)).size == 1
            }
            .toSeq
            .sortBy(_._1)
          // At most RepackBatchBytes of live bytes per commit; repack() commits the rest after
          var taken  = 0L
          val chosen = candidates.takeWhile { (_, es) =>
            val first = taken == 0L
            taken += es.map(_._2).distinctBy(e => (e.offset, e.bytes)).map(_.bytes).sum
            first || taken <= LogWorkspaces.RepackBatchBytes
          }
          // Lone objects gain from a repack only when two or more share a pack
          if !chosen.exists(_._2.exists(_._2.offset.isDefined)) && chosen.size < 2 then
            throw LogWarehouse.NothingToPut
          // Entries naming the same bytes (copies) keep sharing them
          def at(e: WorkspaceEntry) = (e.objectPath, e.offset, e.bytes)
          val blobs                 = chosen.flatMap(_._2).distinctBy((_, e) => at(e))
          val read                  = readEntries(blobs.map(_._2))
          val moved                 = writePacks(tx, tx.ref(id), blobs.map((p, e) => (p, read(e))))
          val where                 = blobs.zip(moved).map((b, m) => at(b._2) -> m).toMap
          val puts                  = chosen
            .flatMap(_._2)
            .map { (p, e) =>
              val (rel, off) = where(at(e))
              p -> e.copy(objectPath = rel, offset = off)
            }
            .sortBy(_._1)
          val w = tx.ref(id)
          tx.stage(
            Seq(PutFiles(w, puts)),
            Seq(CatalogCondition.NoPathChangeSince(w, tx.base, puts.map(_._1)))
          )
          result = LogWorkspaces.RepackResult(
            None,
            chosen.size,
            puts.size,
            chosen.map((obj, _) => objectSize(obj)).sum,
            blobs.map(_._2.bytes).sum
          )
        }
      touch(key)
      result.copy(version = committedVersion(after))
    catch
      case LogWarehouse.NothingToPut =>
        result
    end try

  end repackOnce

  /** The id of workspace `key` at version `seq` of this warehouse's branch, if it names one */
  def workspaceIdAt(key: String, seq: Long): Option[LogId] = workspaceIn(catalog.at(seq), key)

  /**
    * Commits a working copy's changes to workspace `key`, whose id must still be `id`: `puts` (each
    * with its SHA-256) and `deletes` with `message`, as one transaction under
    * `NoPathChangeSince(base)` on every path they change, so it fails with `COMMIT_CONFLICT` when
    * another writer changed one of them after `base`. A put whose SHA-256 an entry of the workspace
    * already has, such as a renamed or copied file, names that entry's object instead of uploading
    * the bytes again. Returns the version it committed
    */
  def commitPaths(
      key: String,
      id: LogId,
      base: Long,
      puts: Seq[(LogWorkspaces.Upload, String)],
      deletes: Seq[String],
      message: Option[String]
  ): Long =
    puts.foreach((f, _) => LogWorkspaces.checkNewPath(f.path))
    deletes.foreach(p => LogWorkspaces.checkPath(p))
    if inTransaction then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException("A working copy commits outside a transaction block")
    val after =
      commit(key) { (tx, view) =>
        if !workspaceIn(view, key).contains(id) then
          throw StatusCode
            .TABLE_NOT_FOUND
            .newException(s"Workspace ${key} was dropped or replaced; clone it again")
        requireDirectCommits(view, key)
        val w     = tx.ref(id)
        val known =
          // A rename or copy writes a path the workspace doesn't have
          if puts.forall((f, _) => view.entry(id, f.path).isDefined) then
            Map.empty[String, WorkspaceEntry]
          else
            view.entries(id).map((_, e) => e.sha256 -> e).toMap
        val readAt          = System.currentTimeMillis()
        val (reused, fresh) = puts.partition((_, sha) => known.contains(sha))
        val entries         =
          uploadEntries(tx, w, fresh) ++
            reused.map { (f, sha) =>
              f.path ->
                known(sha).copy(
                  contentType = f.contentType.orElse(LogWorkspaces.contentTypeOf(f.path)),
                  mode = f.mode,
                  metadata = f.metadata.sortBy(_._1)
                )
            }
        // A path already gone changed after `base`, so the condition below fails the commit with
        // COMMIT_CONFLICT; deleting it would fail staging first, with another error
        val present = deletes.filter(p => view.entry(id, p).isDefined)
        if puts.isEmpty && present.isEmpty then
          throw StatusCode
            .COMMIT_CONFLICT
            .newException(s"Workspace ${key} changed ${deletes.mkString(", ")} after ${base}")
        val ops =
          LogWorkspaces.fileOps(w, entries.sortBy(_._1), present) ++ message.map(CommitMessage(_))
        val paths   = puts.map(_._1.path) ++ deletes
        val objects = reused.map((_, sha) => known(sha).objectPath).distinct.sorted
        tx.stage(
          ops,
          Seq(CatalogCondition.NoPathChangeSince(w, base, paths)) ++
            Option.when(objects.nonEmpty)(
              CatalogCondition.ReusesObjects(catalog.branch, view.seq, readAt, objects)
            )
        )
      }
    touch(key)
    compactAfterWrite()
    committedVersion(after).get

  end commitPaths

  /**
    * Merges the workspaces of branch `source` (at its version `at`, or its head) into branch `into`
    * (the current one without): one commit, or a staged merge when paths conflict
    * ([[StagedMerges.merge]])
    */
  def mergeBranch(
      source: String,
      into: Option[String] = None,
      message: Option[String] = None,
      at: Option[Long] = None
  ): StagedMerges.Outcome = onMergeTarget(into)(StagedMerges.merge(_, source, message, at = at))

  /**
    * Merges version `at` of branch `source` into the current branch, keeping all files of the
    * current one ([[WorkspaceMerge.runKeepingOurs]])
    */
  private[lstore] def mergeKeepingOurs(source: String, at: Long, message: String): Unit =
    onMergeTarget(None) { c =>
      WorkspaceMerge.runKeepingOurs(
        WorkspaceMerge.Side(c.onBranch(source), at),
        c,
        ULID.newULIDString,
        message,
        "wvlet"
      )
    }
    ()

  /**
    * Reverts or cherry-picks (`op`) the changeset at `version` of branch `from` (the target without
    * one), or only its transaction `ordinal`, on branch `into` (the current one without): one
    * commit, or a staged pick when paths conflict ([[StagedMerges.pick]])
    */
  def pickChangeset(
      op: WorkspaceMerge.PickOp,
      version: Long,
      ordinal: Option[Int] = None,
      from: Option[String] = None,
      into: Option[String] = None,
      message: Option[String] = None
  ): StagedMerges.Outcome =
    onMergeTarget(into) { c =>
      val source = from.filter(_ != c.branch).fold(c)(c.onBranch)
      StagedMerges.pick(c, WorkspaceMerge.Pick(op, source, version, ordinal), message)
    }

  /**
    * Rebases branch `source` onto branch `onto` as branch `as`, or in place without it
    * ([[WorkspaceRebase.rebase]]). A session on a branch the rebase re-created reads the new one
    */
  def rebaseBranch(source: String, onto: String, as: Option[String]): WorkspaceRebase.Outcome =
    onMergeTarget(None) { c =>
      val out = WorkspaceRebase.rebase(c, source, onto, as)
      if as.isEmpty && c.branch == source then
        useBranch(source)
      out
    }

  /**
    * Settles the conflict at `path` of workspace `key` in a staged merge into branch `into`, and
    * commits the merge when no conflict is left
    */
  def resolveConflict(
      key: String,
      path: String,
      using: LogWarehouse.ResolveUsing,
      into: Option[String] = None,
      mergeId: Option[String] = None
  ): StagedMerges.Outcome =
    onMergeTarget(into) { c =>
      settle(c, requireWorkspace(c.latest, key), path, using, mergeId)
    }

  // Settles the conflict at `path` of workspace `id` in a staged merge into branch `c`
  private def settle(
      c: LogCatalog,
      id: LogId,
      path: String,
      using: LogWarehouse.ResolveUsing,
      mergeId: Option[String]
  ): StagedMerges.Outcome =
    StagedMerges.resolve(c, id, path, mergeId) { (merge, conflict) =>
      import WorkspaceMerge.Resolution
      using match
        case LogWarehouse.ResolveUsing.Ours =>
          Resolution.Ours
        case LogWarehouse.ResolveUsing.Theirs =>
          Resolution.Theirs
        case LogWarehouse.ResolveUsing.Base =>
          Resolution.Base
        case LogWarehouse.ResolveUsing.File(bytes) =>
          if conflict.reason == WorkspaceMerge.ConflictReason.Text &&
            TextLines.decode(bytes).exists(WorkingCopy.hasMarkers)
          then
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"The file for ${path} still has conflict markers: edit them out")
          Resolution.File(
            WorkspaceMerge.upload(c, id, merge, path, bytes, WorkspaceMerge.attributesOf(conflict))
          )
    }

  /**
    * Settles the open conflicts of staged merge `mergeId` into branch `into` (its only one with
    * open conflicts without) with resolver `command` ([[MergeResolver]]), each as `resolve` would;
    * the merge commits when none is left
    */
  def resolveWith(
      command: String,
      into: Option[String] = None,
      mergeId: Option[String] = None
  ): StagedMerges.Outcome =
    UdfPolicy.checkCommandsAllowed("A merge resolver")
    onMergeTarget(into) { c =>
      import WorkspaceMerge.ConflictReason
      val (id, input) = StagedMerges.resolverInput(c, mergeId)
      val settled     = MergeResolver.resolutions(
        MergeResolver.runCommand(command, input.map(_._2), MergeResolver.TimeoutMillis)
      )
      def invalid(why: String) = StatusCode
        .INVALID_ARGUMENT
        .newException(s"The merge resolver's answer can't be used, so nothing was settled: ${why}")
      // Every line is checked before the first is applied, so an error settles nothing
      val planned = settled.map { (ws, path, using) =>
        val x = input
          .map(_._1)
          .find(x => x.name == ws && x.path == path)
          .getOrElse(throw invalid(s"${ws}/'${path}' isn't in conflict"))
        using match
          case LogWarehouse.ResolveUsing.File(bytes)
              if x.reason == ConflictReason.Text &&
                TextLines.decode(bytes).exists(WorkingCopy.hasMarkers) =>
            throw invalid(s"the file for ${path} still has conflict markers")
          case LogWarehouse.ResolveUsing.Base if x.reason == ConflictReason.NoBase =>
            throw invalid(s"the merge base of '${path}' can't be read")
          case u if x.reason == ConflictReason.Folder && u != LogWarehouse.ResolveUsing.Ours =>
            throw invalid(s"'${path}' is in the way of a folder: only ours settles it")
          case _ =>
            ()
        (x, using)
      }
      val twice = planned
        .groupBy(p => (p._1.name, p._1.path))
        .collect {
          case (k, ps) if ps.size > 1 =>
            s"${k._1}/'${k._2}'"
        }
      if twice.nonEmpty then
        throw invalid(s"it settled ${twice.mkString(", ")} more than once")
      var out: StagedMerges.Outcome = StagedMerges.openOf(c, id)
      // The merge commits once only folder conflicts are open, so those are settled first
      planned
        .sortBy((x, _) => x.reason != ConflictReason.Folder)
        .foreach { (x, using) =>
          out = settle(c, x.workspace, x.path, using, Some(id))
        }
      out
    }

  end resolveWith

  /** Drops staged merge `mergeId` into branch `into`, or its only one. Returns its id */
  def abortMerge(mergeId: Option[String] = None, into: Option[String] = None): String =
    onMergeTarget(into)(StagedMerges.abort(_, mergeId))

  // Runs `body` on the branch a merge commits to, which the next refresh reads
  private def onMergeTarget[A](into: Option[String])(body: LogCatalog => A): A =
    if inTransaction then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException("Merges run outside a transaction block: call them after the block")
    val c = into.filter(_ != catalog.branch).fold(catalog)(catalog.onBranch)
    val a = body(c)
    compactAfterWrite(c)
    a

  // The version a write committed, None inside a transaction block (where `commit` gives the overlay)
  private def committedVersion(after: CatalogReader): Option[Long] =
    after match
      case v: CatalogView if !inTransaction =>
        Some(v.seq)
      case _ =>
        None

  /**
    * The path changes of workspace `key` in versions `from` + 1 to `to` (`changes(docs, from: a)`),
    * named `as`: each transaction's in commit order, or with `net` the direct diff of the two
    * versions
    */
  def workspaceChanges(key: String, from: Long, to: Long, net: Boolean, as: String): MemTable =
    val head = catalog.head
    if from < 0 || from > to || to > head then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"changes() reads versions after from up to to, with 0 <= from <= to <= ${head}: " +
            s"from ${from}, to ${to}"
        )
    val now = catalog.at(to)
    val id  = workspaceIn(now, key).getOrElse(
      throw StatusCode.TABLE_NOT_FOUND.newException(s"Workspace not found at version ${to}: ${key}")
    )
    CatalogExpiry.checkRetained(catalog, Some(id), from, nameOf(key))
    val old     = catalog.at(from)
    val changes =
      if net then
        LogWorkspaces.netChanges(catalog, id, from, to)
      else
        val first = LogChangesets.firstKept(catalog, catalog.latest)
        if from + 1 < first then
          throw StatusCode
            .VERSION_EXPIRED
            .newException(
              s"The log entries of ${nameOf(key)} before version ${first} have expired; " +
                s"changes() needs a from of at least ${first - 1}, or net: true"
            )
        LogWorkspaces.txChanges(old, id, LogChangesets.read(catalog, from, to))
    val schema = Schema(LogWorkspaces.changeSchema.fields ++ LogWorkspaces.changeFields)
    val rows   = changes.map(LogWorkspaces.changeRow(_, (from, to)))
    MemTable(as, schema, Seq(LogSystemTables.batchOf(schema, rows)), Nil)

  end workspaceChanges

  // ---- Writes: each is one transaction ----

  private def columnDefs(schema: Schema): Seq[ColumnDef] = schema
    .fields
    .map(f => ColumnDef(f.name, LogWarehouse.catalogName(f.ptype)))

  /**
    * Writes the rows as data files of the table `t` (a reference of `tx`), or none without rows.
    * The files go through the database's storage, which makes them durable (synced, with their
    * folder) before the commit that names them, and their entries record their size and CRC32
    */
  private def writeFiles(
      tx: StagedChanges,
      t: LogId,
      schema: Schema,
      batches: Seq[Batch]
  ): Seq[DataFile] = writeChunks(tx, t, schema, batches.iterator, maxDataFileBytes)

  /**
    * [[writeFiles]] of all the table's columns, which `schema` may have in another order than the
    * table. The files get the table's order, as reads without column maps need
    */
  private def writeInTableOrder(
      tx: StagedChanges,
      t: LogId,
      schema: Schema,
      batches: Seq[Batch]
  ): Seq[DataFile] =
    val order = LogWarehouse.tableOrder(columnIds(tx.overlay.schema(tx.overlayId(t)), schema))
    val at    = order.toArray
    // By the iterator, so that batches made as they are read don't gather in memory
    writeChunks(
      tx,
      t,
      Schema(order.map(schema.fields)),
      batches.iterator.map(_.select(at)),
      maxDataFileBytes
    )

  /**
    * [[writeFiles]] of the rows `chunks` yields, starting another file once one has `fileBytes`.
    * Each chunk is encoded as it comes, so only one chunk, the encoder's buffers, and on an object
    * store the file being written are in memory
    */
  private def writeChunks(
      tx: StagedChanges,
      t: LogId,
      schema: Schema,
      chunks: Iterator[Batch],
      fileBytes: Long
  ): Seq[DataFile] =
    val nonEmpty = chunks.filter(_.size > 0)
    // A file ends only between batches, and a query's result may be one large batch
    val rows =
      if fileBytes == Long.MaxValue then
        nonEmpty
      else
        nonEmpty.flatMap(LogWarehouse.sliced)
    if !rows.hasNext then
      Nil
    else
      // The file keeps each column's id, so reads follow later renames (design/lstore-format.md)
      val ids = columnIds(tx.overlay.schema(tx.overlayId(t)), schema)
        .zip(schema.fields)
        .map((id, f) =>
          id.getOrElse(
            throw StatusCode.UNEXPECTED_STATE.newException(s"Column ${f.name} isn't in the table")
          )
        )
      val storage = catalog.database
      val written =
        WriteSink.writeParts(
          s"data/${tx.tableFolder(t)}/${tx.attemptId}-${tx.operations.size}-",
          LogFileFormat.default.suffix,
          rows,
          storage.deleteAll
        )(
          DatabaseSink.writeFile(
            storage,
            _,
            schema,
            ids,
            rows,
            fileRowGroupRows,
            minFooterBytes.isDefined
          )(_ < fileBytes)
        )
      minFooterBytes.foreach(tx.keepFooters(written, _))
      written.map(f => DataFile(f.path, f.rows, f.bytes, f.stats, f.checksum))
    end if

  end writeChunks

  /**
    * The operation adding `files` to table `t` (a reference of `tx`) at schema version `version`:
    * inline rows, or when they would take more than [[maxInlineFileBytes]] of the log, a new
    * partition set and its pointer
    */
  private def filesOp(tx: StagedChanges, t: LogId, version: Int, files: Seq[DataFile]): CatalogOp =
    val inlined = AddFiles(t, version, files)
    if files.isEmpty ||
      LogBatchCodec.encodedSize(CatalogCodec.encode(inlined)) <= maxInlineFileBytes
    then
      inlined
    else
      val folder  = tx.tableFolder(t)
      val rel     = s"partition_sets/${folder}/${tx.attemptId}-${tx.operations.size}.parquet"
      val columns = tx
        .overlay
        .columns(tx.overlayId(t), version)
        .map((id, c) => id -> LogWarehouse.ptypeOf(c.dataType))
      val bytes = PartitionSets.encode(tx.tableFolder(t), version, columns, files)
      catalog.database.putNew(rel, bytes)
      AttachPartitionSet(t, version, PartitionSets.pointer(rel, bytes, columns.map(_._1), files))

  // The catalog column id of each field of `schema`, by name
  private def columnIds(columns: Seq[(Int, ColumnRow)], schema: Schema): IndexedSeq[Option[Int]] =
    schema.fields.map(f => columns.find(_._2.name.equalsIgnoreCase(f.name)).map(_._1))

  /** Whether table `key` has exactly the columns of `schema`: their names, order, and types */
  def hasColumns(key: String, schema: Schema): Boolean = lookup(current, key).exists((id, row) =>
    schemaColumns(current, id, row, schema).isEmpty
  )

  /**
    * The staged columns of a table at `row` becoming `schema`: a column of the same name keeps its
    * id when its type widens, and the others are new
    */
  private def schemaColumns(
      view: CatalogReader,
      id: LogId,
      row: TableRow,
      schema: Schema
  ): Option[Seq[SchemaColumn]] =
    val current = view.schema(id)
    val same    =
      current.size == schema.size &&
        current
          .zip(schema.fields)
          .forall((c, f) =>
            c._2.name == f.name && c._2.dataType == LogWarehouse.catalogName(f.ptype)
          )
    Option.when(!same) {
      schema
        .fields
        .map { f =>
          val kept = current.find((i, c) =>
            c.name.equalsIgnoreCase(f.name) &&
              CatalogSemantics.widens(c.dataType, LogWarehouse.catalogName(f.ptype))
          )
          SchemaColumn(kept.map(_._1), f.name, LogWarehouse.catalogName(f.ptype))
        }
    }

  /**
    * Stages the changes `body` makes and commits them at one version, returning the catalog with
    * them. Inside a transaction block they stay staged, and the overlay is returned. `key` is the
    * key of the table or workspace it changes, or without `isTable` only names the change in errors
    */
  private def commit(key: String, advancePin: Boolean = true, isTable: Boolean = true)(
      body: (StagedChanges, CatalogReader) => Unit
  ): CatalogReader =
    synchronized(staged) match
      case Some(tx) =>
        // An error discards the whole block, so a partly staged statement needs no undo
        body(tx, tx.overlay)
        tx.overlay
      case None =>
        val what =
          if isTable then
            s"table ${key}"
          else
            key
        LogWarehouse.checkMayCommitAlone(what)
        // Maintenance, which leaves the pin alone, isn't the work of a request
        val request = LogWarehouse.openRequest.filter(_ => advancePin)
        val tx      = catalog.begin(requestId = request)
        // Checked after the base is read: a base with the request's commit is never worked on
        val seq =
          request.flatMap(catalog.committedRequest) match
            case Some(committed) =>
              tx.discard()
              committed
            case None =>
              try
                body(tx, catalog.at(tx.base))
              catch
                case e: Throwable =>
                  tx.discard()
                  throw e
              committedSeq(tx, s"the change of ${what}")
        if request.isDefined then
          LogWarehouse.closeRequest()
        if advancePin then
          advancePinTo(seq, Option.when(isTable)(key))
        catalog.at(seq)

  end commit

  // When nothing else committed since the pinned version, the registered tables stay current
  private def advancePinTo(seq: Long, key: Option[String]): Unit = synchronized {
    if seq == pinned + 1 then
      pinned = seq
    else
      ahead ++= key.map(canonical)
  }

  // Commits `tx`, returning its version
  private def committedSeq(tx: StagedChanges, what: String): Long =
    tx.commit() match
      case CommitResult.Committed(seq) =>
        seq
      case CommitResult.Conflict(reason) =>
        throw StatusCode.COMMIT_CONFLICT.newException(s"Cannot commit ${what}: ${reason}")
      case CommitResult.Unknown(txId, cause) =>
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(
            s"The commit of ${what} (transaction ${txId}) may not have landed" +
              cause.fold("")(e => s" (${e.getMessage})") + "; " + (
                if tx.isRequest then
                  "run it again with the same request id"
                else
                  "read the tables to see whether it did"
              ),
            cause.orNull
          )

  // The next refresh returns table `key`, whose own commit already moved the pinned version
  private def declarationChanged(key: String): Unit =
    val k = canonical(key)
    synchronized(ahead += k)

  // Marks table `key` for re-registering when the transaction block ends
  private def touch(key: String): Unit =
    val k = canonical(key)
    synchronized {
      if staged.isDefined then
        touched += k
    }

  private def committed(key: String)(body: (StagedChanges, CatalogReader) => Unit): WarehouseTable =
    committedView(key)(body)._2

  // Commits as [[commit]] does, returning the catalog at the commit and the table in it
  private def committedView(key: String)(
      body: (StagedChanges, CatalogReader) => Unit
  ): (CatalogReader, WarehouseTable) =
    var before: Option[LogId] = None
    val view                  =
      commit(key) { (tx, view) =>
        before = lookup(view, key).map(_._1)
        body(tx, view)
      }
    touch(key)
    // By id: a concurrent rename may have committed first, and the name may be another table's
    val (id, row) = before.flatMap(id => view.table(id).map(id -> _)).getOrElse(require(view, key))
    val table     =
      try
        tableAt(view, id, row)
      catch
        case e: WvletLangException if !inTransaction =>
          // Committed, but the version has expired since: the table as of now
          val now = catalog.latest
          tableAt(now, id, now.table(id).getOrElse(throw e))
    // Another command may have renamed it since `key` was read
    synchronized {
      if ahead.contains(canonical(key)) then
        ahead += canonical(table.name)
    }
    (view, table)

  /**
    * Compacts the catalog when the inline rows since its last root take more than
    * [[compactionBytes]] of the log, or more than [[compactionBatches]] log batches follow it,
    * outside a transaction block. Returns the new root, if any
    */
  def compactIfDue(): Option[CatalogRoot] =
    if inTransaction || !isCompactionDue(catalog) then
      None
    else
      catalog.compact()

  // Several writers of small commits see the same batches: whoever comes after the first adopts its
  // root, or finds it adopted by another thread, instead of writing one more
  private def isCompactionDue(c: LogCatalog): Boolean =
    def tooManyBatches = c.tailBatches > compactionBatches
    c.inlineBytes > compactionBytes ||
    tooManyBatches && {
      c.followRoot()
      tooManyBatches
    }

  /**
    * Compacts branch catalog `c` as [[compactIfDue]] does, after a committed write by a client
    * without the engine's after-write maintenance (the CLI, working copies, merges, picks, and
    * rebases, whose target may be another branch). A failure only logs a warning, since the write
    * is committed
    */
  def compactAfterWrite(c: LogCatalog = catalog): Unit =
    try
      if !inTransaction && isCompactionDue(c) then
        c.compact()
    catch
      case NonFatal(e) =>
        warn(s"Compaction of ${alias.getOrElse(root)} failed: ${e.getMessage}")

  /**
    * Compacts the current branch at its latest version (`call compact_catalog()`), whatever the
    * `log_catalog_compaction` toggle, which decides only [[compactIfDue]] after writes
    */
  def compactNow(): LogWarehouse.Compaction =
    if inTransaction then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException("compact can't run inside a transaction block: call it after the block")
    val c      = catalog
    val before = c.root
    val head   = c.head
    c.compact(stateHash = true) match
      case r if r.forall(_.seq < head) && head > 0 =>
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(
            s"The catalog wasn't compacted at version ${head}: files of its latest root are gone, " +
              "or the compaction was suspended for long. Try again, or open the database again"
          )
      case None =>
        LogWarehouse.Compaction(None, Nil)
      case Some(r) =>
        val names     = c.at(r.seq).tables.map((id, t) => id -> t.name).toMap
        val rewritten = r
          .tables
          .toSeq
          .sortBy(_._1)
          .collect {
            case (id, tr) if !before.flatMap(_.tables.get(id)).contains(tr) =>
              names.getOrElse(id, id.toString)
          }
        LogWarehouse.Compaction(Some(r.seq), rewritten)

  // ---- Files outside the database ----

  /**
    * Adds the MPC1 files that `pattern` names ([[ExternalFiles.find]]) to table `key`, which reads
    * them where they are (`call add_files(...)`). Each new file is read once, for its rows,
    * statistics, and checksum. A file the table holds is skipped. One it held at an earlier version
    * is refused unless `addAgain`, as a rewrite or an update may have put its rows in other files
    */
  def addFiles(
      key: String,
      pattern: String,
      ignoreExtra: Boolean = false,
      addAgain: Boolean = false
  ): AddedFiles =
    outsideBlock("add_files")
    val at    = externalPattern(pattern)
    val view  = catalog.latest
    val id    = require(view, key)._1
    val found = externalFiles(at)
    if found.isEmpty then
      throw StatusCode.FILE_NOT_FOUND.newException(s"No files found at ${pattern}")
    found
      .flatMap(ExternalFiles.checkPath)
      .headOption
      .foreach(why => throw StatusCode.INVALID_ARGUMENT.newException(why))
    found.foreach(checkOutside)
    val (held, fresh) = notHeld(view, id, found, addAgain)
    val columns       = columnsOf(view, id)
    // Each scan holds a file and its values in memory
    val scanned =
      fresh
        .grouped(LogWarehouse.ParallelFileScans)
        .flatMap(fs =>
          TaskRunner.inParallel(TaskRunner.default, fs.size)(i =>
            Mpc1LogFiles.scan(fs(i), root, columns, ignoreExtra)
          )
        )
        .toIndexedSeq
    if fresh.isEmpty then
      AddedFiles(nameOf(key), None, 0, 0L, 0L, held)
    else
      val files = fresh
        .zip(scanned)
        .map((p, s) => DataFile(p, s.rows, s.bytes, s.stats, Some(s.checksum), Some(DataFile.Mpc1)))
      // Before a commit has such a file, also one that names it only in a partition set
      if !catalog.protocol.lists(Set(LogProtocol.DataFileMpc1)) then
        catalog.enableFeatures(Set(LogProtocol.DataFileMpc1))
      // Whether what was read of the files no longer fits, which another try can't change
      var stale                      = false
      def tryCommit(): CatalogReader =
        commit(key, advancePin = false) { (tx, now) =>
          val (nowId, row) = require(now, key)
          if nowId != id || columnsOf(now, id) != columns then
            stale = true
            throw columnsChanged(key)
          checkDeclarations(key, row, columns, fresh.zip(scanned))
          if notHeld(now, id, fresh, addAgain)._1 > 0 then
            stale = true
            throw StatusCode
              .COMMIT_CONFLICT
              .newException(s"Another commit added some of the files to ${key}: run it again")
          val t = tx.ref(id)
          tx.stage(
            Seq(filesOp(tx, t, row.schemaVersion, files)),
            // So that two adds of a file don't both commit
            Seq(CatalogCondition.NoFileChangeSince(t, tx.base))
          )
        }
      def commitWithin(tries: Int): CatalogReader =
        try
          tryCommit()
        catch
          case e: WvletLangException
              if e.statusCode == StatusCode.COMMIT_CONFLICT && !stale && tries > 1 =>
            commitWithin(tries - 1)
      val committed = commitWithin(LogWarehouse.AddFilesTries)
      AddedFiles(
        nameOf(key),
        committedVersion(committed),
        files.size,
        files.map(_.rows).sum,
        files.map(_.bytes).sum,
        held
      )
    end if

  end addFiles

  /**
    * Takes the files outside the database that `pattern` names out of table `key`, with their rows
    * (`call remove_files(...)`). It doesn't read them, so it also takes out files that are gone
    */
  def removeFiles(key: String, pattern: String): RemovedFiles =
    outsideBlock("remove_files")
    val at    = externalPattern(pattern)
    val links =
      try
        externalFiles(at).toSet
      catch
        // Gone, or not readable from here: the entries' own paths decide
        case NonFatal(_) =>
          Set.empty[String]
    var removed = Seq.empty[DataFile]
    val view    =
      commit(key, advancePin = false) { (tx, now) =>
        val (id, _) = require(now, key)
        val files   = now
          .files(id)
          .filter((_, p) =>
            p.file.isExternal &&
              (links.contains(p.file.path) || ExternalFiles.matches(at, p.file.path))
          )
        if files.isEmpty then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"Table ${key} has no file outside its database at ${pattern}")
        removed = files.map(_._2.file)
        tx.stage(Seq(RetireFiles(tx.ref(id), files.map(_._1))))
      }
    RemovedFiles(nameOf(key), committedVersion(view), removed.size, removed.map(_.rows).sum)

  end removeFiles

  // `pattern` as an absolute path that isn't in this database
  private def externalPattern(pattern: String): String =
    val at = ExternalFiles.canonical(pattern)
    if !ExternalFiles.isExternal(at) then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Not a path of files: ${pattern}")
    checkOutside(at)
    at

  private def checkOutside(path: String): Unit =
    if ExternalFiles.isIn(path, ExternalFiles.canonical(root)) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"${path} is in the folder of the database, which deletes files it doesn't know: " +
            "keep the files outside it"
        )

  // The files that `at` names, by their own names where it names links to them
  private def externalFiles(at: String): Seq[String] =
    ExternalFiles.find(at, root).map(ExternalFiles.canonical).distinct.sorted

  // How many of `paths` table `id` holds, and the others. Fails when a held one was replaced
  // since, or when an earlier version of the table held one of the others
  private def notHeld(
      view: CatalogReader,
      id: LogId,
      paths: Seq[String],
      addAgain: Boolean
  ): (Int, IndexedSeq[String]) =
    if !catalog.protocol.lists(Set(LogProtocol.DataFileMpc1)) then
      (0, paths.toIndexedSeq)
    else
      val live = view.files(id).map(_._2.file).filter(_.isExternal).map(f => f.path -> f).toMap
      val (held, fresh) = paths.toIndexedSeq.partition(live.contains)
      LogCatalog.parallelCalls(held.size)(i => ExternalFiles.reading(live(held(i)), root)(_ => ()))
      if !addAgain then
        val before = CatalogExpiry.externalPaths(catalog, id)
        fresh
          .find(before.contains)
          .foreach { p =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"The table held ${p} before, and its rows may be in other files now, after a " +
                  "rewrite or an update: pass add_again: true to add them once more"
              )
          }
      (held.size, fresh)

  // The rows of the files must keep what `create table` declared, which nothing checks later
  private def checkDeclarations(
      key: String,
      row: TableRow,
      columns: Seq[LogColumn],
      files: Seq[(String, Mpc1LogFiles.Scanned)]
  ): Unit = LogWarehouse
    .specOf(row.properties)
    .map(TableWriter.specFromJson(_, LogTableFiles.schemaOf(columns)))
    .foreach { spec =>
      if spec.uniqueKeys.nonEmpty then
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"Table ${key} declares a unique key, which add_files can't check: append the rows " +
              "instead"
          )
      for
        c         <- spec.columns.filter(_.notNull)
        column    <- columns.find(_.name.equalsIgnoreCase(c.name))
        (path, s) <- files.find(_._2.withNulls.contains(column.id))
      do
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Can't add ${path}: column ${c.name} is NOT NULL, but has a NULL there")
    }

  // ---- Data compaction ----

  /**
    * Merges the small files of table `key` into sorted ones (`call rewrite_files()`), as one commit
    * of `AddFiles` (or a partition set) plus `RewriteFiles` per merged file, with no condition: it
    * never conflicts with appends, and with a delete only on the files both retire. The pinned
    * version stays, so the next statement's [[refresh]] registers the rewritten table. Then builds
    * the merged files' indexes ([[buildIndexesOfNewFiles]])
    */
  def rewriteFiles(
      key: String,
      options: RewriteOptions = RewriteOptions(),
      optimizer: OptimizerOptions = OptimizerOptions.fromSystem()
  ): TableRewrite =
    val result = mergeFiles(key, options)
    if result.version.isDefined then
      buildIndexesOfNewFiles(key, optimizer)
    result

  private def mergeFiles(key: String, options: RewriteOptions): TableRewrite =
    if inTransaction then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException("rewrite_files can't run inside a transaction block: call it after the block")
    val latest    = catalog.latest
    val (id, row) = require(latest, key)
    val before    = latest.files(id)
    val stored    = row.properties.get(RewriteOptions.SortByProperty).map(FileRewrite.parseSortBy)
    val sortBy    = options.sortBy.orElse(stored).getOrElse(Nil)
    val newSortBy = options.sortBy.filter(s => !stored.contains(s))
    val deletes   = latest.deleteFiles(id)
    val groups    = FileRewrite.groups(before, options, deletes)
    // Delete files every data file is dated after already: retired without a rewrite
    val applied = FileRewrite.appliedDeletes(before, deletes, Set.empty, Nil)
    var merged  = 0
    def summary(view: CatalogReader, version: Option[Long]): TableRewrite =
      val after = view.files(id)
      TableRewrite(
        row.name,
        version,
        before.size,
        before.map(_._2.file.bytes).sum,
        after.size,
        after.map(_._2.file.bytes).sum,
        merged
      )
    if groups.isEmpty && newSortBy.isEmpty && applied.isEmpty then
      summary(latest, None)
    else
      val view =
        commit(key, advancePin = false) { (tx, view) =>
          val (id, row) = require(view, key)
          val t         = tx.ref(id)
          val schema    = Schema(
            view
              .schema(id)
              .map((_, c) => Field(c.name, LogWarehouse.ptypeOf(c.dataType)))
              .toIndexedSeq
          )
          // A stored sort key skips columns renamed or dropped since; a given one must exist
          val cols =
            if options.sortBy.isDefined then
              FileRewrite.sortColumns(schema, sortBy)
            else
              FileRewrite.sortColumns(
                schema,
                sortBy.filter(c => schema.names.exists(_.equalsIgnoreCase(c)))
              )
          newSortBy.foreach(s =>
            tx.stage(Seq(SetProperties(t, Map(RewriteOptions.SortByProperty -> s.mkString(",")))))
          )
          // Every group read at the transaction's base: files never change once written
          val live      = view.files(id)
          val listed    = live.map(_._1).toSet
          val deletes   = view.deleteFiles(id)
          val rewritten = Set.newBuilder[FileId]
          val dated     = Seq.newBuilder[Long]
          groups
            .filter(_.forall(f => listed.contains(f._1)))
            .foreach { group =>
              merged += group.size
              rewritten ++= group.map(_._1)
              dated ++= stageRewrite(tx, t, view, id, row, schema, group, deletes, cols)
            }
          val retired = FileRewrite.appliedDeletes(
            live,
            deletes,
            rewritten.result(),
            dated.result()
          )
          if retired.nonEmpty then
            tx.stage(Seq(RewriteFiles(t, retired.map(_._1), -1)))
        }
      summary(view, Some(view.seq))
    end if

  end mergeFiles

  /**
    * Stages the compaction of `group`, read at `view` with its delete files `deletes`: `AddFiles`
    * of the rows they leave plus `RewriteFiles`, dated from the newest of the group's dates and the
    * seqs of the delete files that apply to it (`Mirror.compactSince`), or a `RewriteFiles` alone
    * when they hide every row. Returns the merged file's date
    */
  private def stageRewrite(
      tx: StagedChanges,
      t: LogId,
      view: CatalogReader,
      id: LogId,
      row: TableRow,
      schema: Schema,
      group: Seq[(FileId, PartitionRow)],
      deletes: Seq[(FileId, PartitionRow)],
      sortBy: Seq[Int]
  ): Option[Long] =
    val source = tableAt(view, id, row, only = Some(group))
    // The scanned batches go once concatenated; sorted chunks are gathered as written
    val all   = Batch.concat(schema, source.scan(ScanSpec()).filter(_.size > 0).toSeq)
    val added = tx.operations.size
    val since =
      deletes.filter((d, _) => group.exists((f, p) => p.sinceOf(f) < d.seq)).map(_._1.seq).maxOption
    // One file, unless the group is too large to hold in memory for an object store
    val fileBytes = maxDataFileBytes.max(LogWarehouse.MaxRewrittenFileBytes)
    val files     = writeChunks(tx, t, schema, FileRewrite.ordered(all, sortBy), fileBytes)
    if files.isEmpty then
      tx.stage(Seq(RewriteFiles(t, group.map(_._1), -1)))
      None
    else
      tx.stage(
        Seq(
          filesOp(tx, t, row.schemaVersion, files),
          RewriteFiles(t, group.map(_._1), added, since)
        )
      )
      Some((group.map((f, p) => p.sinceOf(f)) ++ since).max)

  end stageRewrite

  /**
    * Compacts exactly the data files `files` of table `key` as read at version `base`, at or before
    * the latest, into one file (more than one on an object store, past
    * [[LogWarehouse.MaxRewrittenFileBytes]]) in a commit on the latest version, which also retires
    * the delete files `retire`: [[rewriteFiles]] for a caller that picks the files itself, or that
    * built the compaction from an older version. The merged file's rows are those the delete files
    * at `base` leave, dated as [[rewriteFiles]] dates them, so delete files committed after `base`
    * still hide them. Files not live at `base` are skipped. Fails with `COMMIT_CONFLICT` when a
    * file is no longer live, the table's schema changed after `base`, or a retired delete file
    * still hides a row a live file holds. Returns the commit's version, or None when there is
    * nothing to commit
    */
  def rewriteFilesAt(
      key: String,
      base: Long,
      files: Seq[FileId],
      retire: Seq[FileId]
  ): Option[Long] =
    if inTransaction then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException("rewrite_files can't run inside a transaction block: call it after the block")
    val at        = catalog.at(base)
    val (id, row) = require(at, key)
    val picked    = files.toSet
    val group     = at.files(id).filter(f => picked.contains(f._1))
    Option.when(group.nonEmpty || retire.nonEmpty) {
      commit(key, advancePin = false) { (tx, view) =>
        // Columns go by name: values of a dropped one would come back in a new one of its name
        if group.nonEmpty && view.table(id).exists(_.schemaVersion != row.schemaVersion) then
          throw columnsChanged(key)
        val t      = tx.ref(id)
        val schema = Schema(
          at.schema(id).map((_, c) => Field(c.name, LogWarehouse.ptypeOf(c.dataType))).toIndexedSeq
        )
        // Staging checks the operations against the latest version, which may have moved past base
        try
          if group.nonEmpty then
            stageRewrite(tx, t, at, id, row, schema, group, at.deleteFiles(id), Nil)
          if retire.nonEmpty then
            tx.stage(Seq(RewriteFiles(t, retire, -1)))
        catch
          case e: WvletLangException if e.statusCode == StatusCode.INVALID_ARGUMENT =>
            throw StatusCode
              .COMMIT_CONFLICT
              .newException(s"Cannot compact ${key} from version ${base}: ${e.getMessage}", e)
      }.seq
    }

  end rewriteFilesAt

  /**
    * Rewrites every table of the current branch (`call rewrite_files()` with no table), in name
    * order
    */
  def rewriteAllFiles(
      options: RewriteOptions = RewriteOptions(),
      optimizer: OptimizerOptions = OptimizerOptions.fromSystem()
  ): FileRewriteResult = FileRewriteResult({
    val view = catalog.latest
    visibleTables(view).map((_, row) => keyOf(view, row)).toSeq.sorted
  }.map(rewriteFiles(_, options, optimizer)))

  /**
    * Rewrites table `key` when it has more than [[RewriteOptions.DefaultTriggerFiles]] small inline
    * files, outside a transaction block (the `log_file_rewrite` toggle). The caller builds the
    * indexes, along with those of the files it wrote
    */
  def rewriteIfDue(key: String): Option[TableRewrite] =
    if inTransaction then
      None
    else
      val latest = catalog.latest
      lookup(latest, key) match
        case Some((id, _)) if latest.smallFiles(id) > RewriteOptions.DefaultTriggerFiles =>
          Some(mergeFiles(key, RewriteOptions().withTiered(true)))
        case _ =>
          None

  /** Checks the whole database, every branch (`call check()`); reads only */
  def checkNow(): CatalogCheck = LogCatalogCheck.run(catalog.database, root)

  // ---- Retention ----

  // The catalog's retired bytes and files at the last expiry pass: the one this warehouse ran, else
  // the one the retention record names (read at the first check), so short-lived processes add up
  private var retiredAtExpiry: Option[(Long, Long)] = None

  /**
    * Expires versions and deletes their files when writes retired more than [[expiryBytes]] of data
    * files, or more than [[expiryFiles]] files, since the last expiry, outside a transaction block
    */
  def expireIfDue(): Option[Expiry] =
    val c = catalog
    if inTransaction then
      None
    else
      val (bytes, files) = synchronized(retiredAtExpiry).getOrElse {
        val f        = c.floor
        val recorded = (f.retiredBytes, f.retiredFiles)
        synchronized {
          retiredAtExpiry = Some(recorded)
        }
        recorded
      }
      val due = c.retiredBytes - bytes > expiryBytes || c.retiredFiles - files > expiryFiles
      if !due then
        None
      else
        synchronized {
          retiredAtExpiry = Some((c.retiredBytes, c.retiredFiles))
        }
        Some(c.expire())

  /**
    * Expires the versions the retention policy no longer keeps and deletes their files (`call
    * expire()`), whatever the `log_catalog_expiry` toggle
    */
  def expireNow(): Expiry =
    if inTransaction then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException("expire can't run inside a transaction block: call it after the block")
    val c = catalog
    synchronized {
      retiredAtExpiry = Some((c.retiredBytes, c.retiredFiles))
    }
    c.expire()

  /**
    * Deletes the garbage of the database older than the grace period (`call remove_orphans()`):
    * files nothing names, stale staged changesets, and dropped branches' logs and roots
    */
  def removeOrphansNow(): Orphans =
    if inTransaction then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          "remove_orphans can't run inside a transaction block: call it after the block"
        )
    catalog.removeOrphans()

  // ---- Indexes ----

  private def outsideBlock(what: String): Unit =
    if inTransaction then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"${what} can't run inside a transaction block: call it after the block")

  /**
    * Declares a text index on string columns of table `key`, in place of the one it has, and builds
    * it for the table's files (`call create_text_index(...)`)
    */
  def createTextIndex(key: String, columns: Seq[String], analyzer: TextAnalyzer): IndexBuild =
    createIndex(TextIndexes, key)(declareTextIndex(key, columns, analyzer))

  /**
    * Declares a text index as [[createTextIndex]] does, without building it, so it can be staged in
    * a transaction block. Writes nothing when the table already declares it
    */
  def declareTextIndex(
      key: String,
      columns: Seq[String],
      analyzer: TextAnalyzer
  ): TextIndexSettings =
    declareIndex(TextIndexes, key, columns) { (table, column) =>
      if LogWarehouse.ptypeOf(column.dataType) != PType.Str then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"A text index needs string columns, but ${column.name} of ${table} is " +
              column.dataType
          )
    }(ids => TextIndexSettings.of(ids, analyzer))

  /**
    * Declares a vector index on a column of lists of numbers of table `key`, for searches by
    * `metric`, beside those it has, and builds it for the table's files (`call
    * create_vector_index(...)`)
    */
  def createVectorIndex(key: String, column: String, metric: VectorMetric): IndexBuild =
    createIndex(VectorIndexes, key)(declareVectorIndex(key, column, metric))

  /** Declares a vector index as [[createVectorIndex]] does, also in a transaction block */
  def declareVectorIndex(key: String, column: String, metric: VectorMetric): VectorIndexSettings =
    declareIndex(VectorIndexes, key, Seq(column))(checkVectorColumn)(ids =>
      VectorIndexSettings(ids.head, metric)
    )

  /**
    * Declares these vector indexes, each a column and a metric, in place of all that table `key`
    * has, without building them, also in a transaction block. Writes nothing when the table already
    * declares them and no other
    */
  def declareVectorIndexes(key: String, indexes: Seq[(String, VectorMetric)]): Unit =
    val kind = VectorIndexes
    commit(key) { (tx, view) =>
      val (id, row) = require(view, key)
      val settings  = indexes.map((column, metric) =>
        VectorIndexSettings(columnIds(view, id, row, Seq(column))(checkVectorColumn).head, metric)
      )
      val same =
        !kind.isUnknown(row.properties) && kind.declared(row.properties).toSet == settings.toSet
      if !same then
        stageDeclaration(tx, kind, id, row, kind.declareOnly(settings))
    }
    touch(key)

  private def checkVectorColumn(table: String, column: ColumnRow): Unit =
    LogWarehouse.ptypeOf(column.dataType) match
      case PType.ListT(e) if e.isNumeric =>
        ()
      case _ =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"A vector index needs a column of lists of numbers, but ${column.name} of " +
              s"${table} is ${column.dataType}"
          )

  // Declares the index with `declare`, and builds it
  private def createIndex(kind: TableIndex, key: String)(declare: => kind.Settings): IndexBuild =
    outsideBlock(s"create_${kind.kind}_index")
    val settings = declare
    declarationChanged(key)
    val view      = catalog.latest
    val (id, row) = require(view, key)
    buildIndexes(kind, view, id, row, rebuild = false)(Seq(settings))

  // The ids of the columns, each checked with `check`
  private def columnIds(view: CatalogReader, id: LogId, row: TableRow, columns: Seq[String])(
      check: (String, ColumnRow) => Unit
  ): Seq[Int] = columns.map { name =>
    val (columnId, c) = view
      .schema(id)
      .find(_._2.name.equalsIgnoreCase(name))
      .getOrElse(
        throw StatusCode.COLUMN_NOT_FOUND.newException(s"Table ${row.name} has no column ${name}")
      )
    check(row.name, c)
    columnId
  }

  // Declares the index with the settings of the columns' ids
  private def declareIndex(kind: TableIndex, key: String, columns: Seq[String])(
      checkColumn: (String, ColumnRow) => Unit
  )(settingsOf: Seq[Int] => kind.Settings): kind.Settings =
    var declared = Option.empty[kind.Settings]
    commit(key) { (tx, view) =>
      val (id, row) = require(view, key)
      val ids       = columnIds(view, id, row, columns)(checkColumn)
      if ids.isEmpty then
        throw StatusCode.INVALID_ARGUMENT.newException(s"A ${kind.kind} index needs a column")
      val settings = settingsOf(ids)
      declared = Some(settings)
      if !kind.declared(row.properties).contains(settings) then
        stageDeclaration(tx, kind, id, row, kind.declare(row.properties, settings))
    }
    touch(key)
    declared.get

  end declareIndex

  private def stageDeclaration(
      tx: StagedChanges,
      kind: TableIndex,
      id: LogId,
      row: TableRow,
      declaration: String
  ): Unit =
    // In a block, the commit rule of mirrors decides: a cut may declare an index
    if !inTransaction && isInMirrorConfig(row) then
      throw StatusCode
        .COMMIT_CONFLICT
        .newException(
          s"Table ${row
              .name} is mirrored from an OLTP source, and only its subscriber writes it: " +
            s"set its ${kind.kind} index in the mirror's configuration"
        )
    // The declaration holds the other indexes too, as this transaction read them
    if kind.allowsSeveral then
      tx.requireUnchanged(tx.ref(id), kind.property)(_.properties.get(kind.property))
    tx.stage(Seq(SetProperties(tx.ref(id), Map(kind.property -> declaration))))

  // Whether the configuration of the table's mirror is what declares its indexes
  private def isInMirrorConfig(row: TableRow): Boolean =
    OltpMirror.mirrorOf(row.properties).isDefined

  /**
    * Takes back the declarations of all indexes of `kind` of table `key` (`call
    * drop_<kind>_index(...)`); false when it has none. Garbage collection deletes their files
    */
  def dropIndex(kind: TableIndex, key: String): Boolean =
    dropping(kind, key)(undeclareIndex(kind, key))

  /**
    * Drops the vector indexes of table `key` on this column and by this metric, each of them any
    * when None, as [[dropIndex]] does
    */
  def dropVectorIndex(key: String, column: Option[String], metric: Option[VectorMetric]): Boolean =
    if column.isEmpty && metric.isEmpty then
      dropIndex(VectorIndexes, key)
    else
      dropping(VectorIndexes, key) {
        val (id, row) = require(current, key)
        val columnId  = column.map(c => columnIds(current, id, row, Seq(c))((_, _) => ()).head)
        def isGone(s: VectorIndexSettings): Boolean =
          columnId.forall(_ == s.columnId) && metric.forall(_ == s.metric)
        val has = VectorIndexes.declared(row.properties).exists(isGone)
        if has then
          commit(key) { (tx, view) =>
            val (id, row) = require(view, key)
            val left      = VectorIndexes.undeclare(row.properties)(isGone)
            stageDeclaration(tx, VectorIndexes, id, row, left)
          }
          touch(key)
        has
      }

  private def dropping(kind: TableIndex, key: String)(undeclare: => Boolean): Boolean =
    outsideBlock(s"drop_${kind.kind}_index")
    val dropped = undeclare
    if dropped then
      declarationChanged(key)
    dropped

  /** Takes back a declaration as [[dropIndex]] does, also in a transaction block */
  def undeclareIndex(kind: TableIndex, key: String): Boolean =
    val has = require(current, key)._2.properties.get(kind.property).exists(_.nonEmpty)
    if has then
      commit(key) { (tx, view) =>
        val (id, row) = require(view, key)
        stageDeclaration(tx, kind, id, row, "")
      }
      touch(key)
    has

  /**
    * Builds the indexes of `kind` of table `key` for the files of its latest version that lack
    * them, or with `rebuild` for all of them (`call build_<kind>_index(...)`)
    */
  def buildIndex(kind: TableIndex, key: String, rebuild: Boolean = false): IndexBuild =
    outsideBlock(s"build_${kind.kind}_index")
    val view      = catalog.latest
    val (id, row) = require(view, key)
    val settings  = kind.of(row.properties, view.schema(id))
    if settings.isEmpty then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Table ${row.name} has no ${kind.kind} index: " + (
            if isInMirrorConfig(row) then
              "its mirror's configuration declares one, with the next changes the mirror copies"
            else
              s"declare one with create_${kind.kind}_index"
          )
        )
    buildIndexes(kind, view, id, row, rebuild)(settings)

  end buildIndex

  private def buildIndexes(
      kind: TableIndex,
      view: CatalogReader,
      id: LogId,
      row: TableRow,
      rebuild: Boolean
  )(indexes: Seq[kind.Settings]): IndexBuild =
    if rebuild then
      OpenedSegments.clear()
    val files   = view.files(id).map(_._2.file)
    val columns = view.schema(id)
    IndexBuild(
      row.name,
      files.size,
      indexes.map { settings =>
        val todo =
          if rebuild then
            files.filter(f => !f.isExternal && IndexFiles.pathOf(f.path, settings).isDefined)
          else
            lacking(files, settings)
        val bytes = todo.map(f => kind.build(catalog.database, f, absolute(f.path), settings))
        BuiltIndex(
          columns.collect {
            case (c, column) if settings.columnIds.contains(c) =>
              column.name
          },
          kind.describe(settings),
          todo.size,
          bytes.sum
        )
      }
    )

  end buildIndexes

  // The files that can have a segment of `settings`, and don't
  private def lacking(files: Seq[DataFile], settings: IndexSettings): Seq[DataFile] =
    // A search scans the files outside the database
    val named =
      files
        .filterNot(_.isExternal)
        .flatMap(f => IndexFiles.pathOf(f.path, settings).map(f -> _))
        .toIndexedSeq
    LogCatalog
      .parallelCalls(named.size)(i => catalog.database.info(named(i)._2).isEmpty)
      .zip(named)
      .collect { case (true, (f, _)) =>
        f
      }

  /**
    * Builds the indexes of `kind` of table `key`, if it has any, for the files that a write just
    * added, outside a transaction block ([[TableIndex.buildToggle]]). It looks from the newest file
    * back, and stops once it finds [[LogWarehouse.IndexLookback]] files that have a segment, so a
    * write to a table of many files asks for few of them. It builds from the oldest of them on, and
    * goes on after a file that fails, so that a build that stops leaves no gap behind newer files,
    * where the next one wouldn't look. After [[LogWarehouse.MaxIndexBuildFailures]] failures in a
    * row it stops, as the cause isn't one file, and goes on with the next index. Fails at the end
    * if a file did. Returns the number of segments to build
    */
  def buildNewIndex(kind: TableIndex, key: String): Int =
    if inTransaction then
      0
    else
      val view   = catalog.latest
      var failed = Option.empty[Throwable]
      var count  = 0
      for (id, row) <- lookup(view, key) do
        val settings    = kind.of(row.properties, view.schema(id))
        lazy val recent = view.filesAfterRoot(id)
        // Reading what the root covers costs more, so only when the recent files don't settle it
        lazy val older =
          val ids = recent.map(_._1).toSet
          view.files(id).filterNot(f => ids.contains(f._1))
        for index <- settings do
          val todo =
            Iterator(() => recent, () => older)
              .flatMap(
                _()
                  .sortBy(_._1)
                  .reverseIterator
                  .map(_._2.file)
                  .filterNot(_.isExternal)
                  .grouped(LogWarehouse.IndexLookback)
              )
              .map(lacking(_, index))
              .takeWhile(_.nonEmpty)
              .toSeq
              .flatten
          count += todo.size
          var inRow = 0
          todo
            .reverseIterator
            .takeWhile(_ => inRow < LogWarehouse.MaxIndexBuildFailures)
            .foreach { f =>
              try
                kind.build(catalog.database, f, absolute(f.path), index)
                inRow = 0
              catch
                case NonFatal(e) =>
                  inRow += 1
                  failed match
                    case Some(first) =>
                      if first ne e then
                        first.addSuppressed(e)
                    case None =>
                      failed = Some(e)
            }
        end for
      end for
      failed.foreach(throw _)
      count

  /**
    * Builds the indexes of the files that a committed write or rewrite of table `key` added, each
    * kind with its toggle in `optimizer`. A failure only logs a warning: a file without a segment
    * is scanned
    */
  def buildIndexesOfNewFiles(key: String, optimizer: OptimizerOptions): Unit = TableIndex
    .all
    .filter(k => optimizer.isEnabled(k.buildToggle))
    .foreach { kind =>
      try
        buildNewIndex(kind, key)
      catch
        case NonFatal(e) =>
          warn(s"Building the ${kind.kind} index of ${key} failed: ${e.getMessage}")
    }

  // ---- Iceberg export ----

  /**
    * Writes a read-only Iceberg view of table `key` at `version` (the latest when None, and then
    * refreshed after writes with the `log_iceberg_export_refresh` toggle) under `iceberg/<table>/`,
    * or `iceberg/<schema>.<table>/` outside `main` (`call export_iceberg()`)
    */
  def exportIceberg(key: String, version: Option[Long] = None): IcebergExportResult =
    if inTransaction then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          "export_iceberg can't run inside a transaction block: call it after the block"
        )
    val c       = catalog
    val view    = c.at(version.getOrElse(c.head))
    val (id, _) = require(view, key)
    IcebergExport.write(c, root, id, version.map(_ => view.seq))

  /** The schemas of the latest version, `main` first, with the names of their tables */
  def schemasNow: Seq[(String, Seq[String])] =
    val view   = catalog.latest
    val tables =
      visibleTables(view)
        .toSeq
        .groupMap((_, row) => row.schema.flatMap(view.schemaName).getOrElse(defaultSchema))(
          (_, row) => row.name
        )
    (defaultSchema +: view.schemaRows.map(_._2))
      .distinct
      .map(s => s -> tables.getOrElse(s, Nil).sorted)

  /**
    * Table `key` at the latest version as Iceberg metadata, for a REST catalog ([[IcebergExport]])
    */
  def serveIceberg(key: String): ServedIcebergTable =
    val c       = catalog
    val view    = c.latest
    val (id, _) = require(view, key)
    // `serve` gives the metadata it has when only delete files were added since
    IcebergExport.checkNoDeletes(view, id, key)
    IcebergExport.serve(c, root, id, view.seq, key)

  /** The data files of this database, by the write that made them */
  def writePrefixes: WritePrefixes = WritePrefixes(root, catalog.database)

  /**
    * Removes the Iceberg export in the folder of table `key`'s name on this branch; false when it
    * has none
    */
  def dropIcebergExport(key: String): Boolean =
    val c      = catalog
    val (s, n) = partsOf(key)
    IcebergExport.drop(c.database, IcebergExport.scopeOf(c), IcebergExport.nameOf(s, n))

  /**
    * Re-exports table `key` at the latest version into each of its Iceberg exports on this branch
    * that follows the latest one, outside a transaction block. Exports are found by table id in the
    * branch's export index, with no listing, so a renamed table keeps its export
    */
  def refreshIcebergExport(key: String): Seq[IcebergExportResult] =
    if inTransaction then
      Nil
    else
      val c    = catalog
      val view = c.latest
      lookup(view, key)
        .toSeq
        .flatMap { (id, _) =>
          val exports = IcebergExport
            .ofTable(c.database, IcebergExport.scopeOf(c), id.toString)
            .filter(e => e.follow && e.version < view.seq)
          if exports.nonEmpty && view.deleteFiles(id).nonEmpty then
            // A write never fails for its export: the export stays at its version
            warn(
              s"Not refreshing the Iceberg export of ${key}: it has delete files at version " +
                s"${view.seq}, which an Iceberg export can't hold yet"
            )
            Nil
          else
            exports.map(e => IcebergExport.write(c, root, id, into = Some(e.name)))
        }

  /**
    * Sets the retention policy (`call set_retention(...)`): of the database, or of table or
    * workspace `key` as its properties, which is a commit. Unset fields keep their current value;
    * `droppedDays` is the database's only. Returns the policy
    */
  def setRetention(
      key: Option[String],
      days: Option[Double],
      versions: Option[Int],
      droppedDays: Option[Double] = None
  ): RetentionPolicy =
    if inTransaction then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException("set_retention can't run inside a transaction block: call it after the block")
    val base                                          = catalog.retention.policy
    def policyOf(p: RetentionPolicy): RetentionPolicy =
      try
        RetentionPolicy(
          days.getOrElse(p.days),
          versions.getOrElse(p.versions),
          droppedDays.getOrElse(p.droppedDays)
        )
      catch
        case e: IllegalArgumentException =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(e.getMessage.stripPrefix("requirement failed: "))
    if droppedDays.exists(_.isInfinite) || key.isEmpty && days.exists(_.isInfinite) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          "Infinite retention is for one table or workspace: call set_retention(table: 't', days: 'inf')"
        )
    key match
      case None =>
        val p = policyOf(base)
        RetentionRecord.update(catalog.database)(r => r.copy(policy = p))
        p
      case Some(k) =>
        def relationOf(view: CatalogReader): (LogId, Map[String, String]) = workspaceIn(view, k)
          .flatMap(id => view.workspace(id).map(w => (id, w.properties)))
          .getOrElse {
            val (id, row) = require(view, k)
            (id, row.properties)
          }
        val (_, props) = relationOf(current)
        val p          = policyOf(RetentionPolicy.ofTable(props, base).getOrElse(base))
        commit(k) { (tx, view) =>
          tx.stage(
            Seq(
              SetProperties(
                tx.ref(relationOf(view)._1),
                Map(
                  RetentionPolicy.DaysProperty     -> RetentionPolicy.daysText(p.days),
                  RetentionPolicy.VersionsProperty -> p.versions.toString
                )
              )
            )
          )
        }
        touch(k)
        p
    end match

  end setRetention

  // ---- Transaction blocks ----

  /** Whether a transaction block stages the writes */
  def inTransaction: Boolean = synchronized(staged.isDefined)

  /** The version the open transaction block reads, plus what it stages */
  def transactionBase: Option[Long] = synchronized(staged).map(_.base)

  /**
    * The catalog state of table `key` that the next statement reads: the staged changes inside a
    * transaction block, otherwise the latest version
    */
  def tableState(key: String): Option[LogWarehouse.TableState] =
    val view = current
    lookup(view, key).map { (id, row) =>
      LogWarehouse.TableState(
        id.toString,
        row.schemaVersion,
        view.change(id).map(_.lastFileChangeSeq).getOrElse(id.seq),
        row.properties
      )
    }

  /**
    * The version that last changed the rows of table `key`, and the latest version, which has the
    * same rows. It reads the log and leaves the version of this warehouse's statements alone
    */
  def latestRowChange(key: String): Option[(Long, Long)] =
    val view = catalog.latest
    lookup(view, key).map((id, _) =>
      (view.change(id).map(_.lastFileChangeSeq).getOrElse(id.seq), view.seq)
    )

  /**
    * When all rows of table `key` were last written anew, in epoch milliseconds: its creation, or
    * the latest `save to`. Appends, deletes, and compactions don't count. None when that commit
    * expired
    */
  def rowsReplacedAt(key: String): Option[Long] =
    val view = catalog.at(pinnedSeq)
    lookup(view, key).flatMap { (id, _) =>
      view
        .changeSeqs(id)
        .toSeq
        .sorted(using Ordering[Long].reverse)
        .iterator
        .flatMap(view.commitsAt)
        .collectFirst {
          case c if c.kind.split(",").exists(op => op == "create_table" || op == "retire_all") =>
            c.timeMillis
        }
    }

  /** The time of the oldest commit that expiry kept, in epoch milliseconds */
  def oldestCommitAt: Option[Long] = catalog.at(pinnedSeq).commits.map(_._2.timeMillis).minOption

  /** The properties of table `key` as of version `seq`, None when it didn't exist then */
  def propertiesAt(key: String, seq: Long): Option[Map[String, String]] =
    if seq < 0 || seq > catalog.head then
      None
    else
      lookup(catalog.at(seq), key).map(_._2.properties)

  /**
    * Whether the write that last changed the files of table `key` also set `property` to its
    * current value, and the table's columns are still those of that write. A restore, a clone, and
    * a merge bring files and properties of several writes, so they don't count. False when the log
    * no longer tells, as the version before that write has expired
    */
  def isSetWithLastFiles(key: String, property: String): Boolean =
    val now = catalog.latest
    lookup(now, key).exists { (id, row) =>
      val seq     = now.change(id).map(_.lastFileChangeSeq).getOrElse(id.seq)
      val value   = row.properties.get(property)
      def isWrite =
        now.commitsAt(seq) match
          case Seq(c) =>
            !c.kind.split(",").exists(LogWarehouse.CombiningOperations.contains)
          case _ =>
            false
      value.isDefined && seq > 0 && seq - 1 >= now.horizon && isWrite &&
      catalog
        .at(seq)
        .table(id)
        .exists(t => t.schemaVersion == row.schemaVersion && t.properties.get(property) == value) &&
      catalog.at(seq - 1).table(id).flatMap(_.properties.get(property)) != value
    }

  /** The bytes of the data files of table `key` that the next statement reads */
  def tableBytes(key: String): Long = bytesIn(current, key)

  /** The bytes of the data files of table `key` at version `seq` */
  def tableBytesAt(key: String, seq: Long): Long = bytesIn(catalog.at(seq), key)

  private def bytesIn(view: CatalogReader, key: String): Long = lookup(view, key)
    .map((id, _) => view.files(id).map(_._2.file.bytes).sum)
    .getOrElse(0L)

  /** Adds `properties` to table `key`, staged inside a transaction block */
  def setProperties(key: String, properties: Map[String, String]): WarehouseTable =
    committed(key) { (tx, view) =>
      tx.stage(Seq(SetProperties(tx.ref(require(view, key)._1), properties)))
    }

  /** Keys of the tables the open transaction block wrote, dropped, or renamed, sorted */
  def stagedTables: Seq[String] = synchronized(touched.toSeq.sorted)

  /**
    * Starts staging every write in one changeset on the latest version, until [[endTransaction]]
    */
  def beginTransaction(): Unit = synchronized {
    checkNoTransaction()
    start(catalog.begin())
  }

  /**
    * Starts a transaction block as [[beginTransaction]] does, and pins the version its changeset is
    * based on, so that statements read what their writes are checked against. Returns what
    * [[refresh]] does
    */
  def beginRefreshed(): (Seq[WarehouseTable], Seq[String]) = synchronized {
    checkNoTransaction()
    val tx      = catalog.begin()
    val changes = refreshTo(tx.base)
    start(tx)
    changes
  }

  /**
    * Starts a transaction block as [[beginTransaction]] does, whose changes commit under
    * `requestId`, a ULID or UUIDv7 that every attempt of the same work passes, with `metadata`
    * about them. At most one attempt commits while the request is remembered
    * ([[LogCatalog.committedRequest]]); [[endTransaction]] of the others adds nothing and returns
    * the version of the one that did. Returns that version, and starts nothing, when the request
    * has committed already
    */
  def beginRequest(requestId: String, metadata: Map[String, String] = Map.empty): Option[Long] =
    synchronized {
      checkNoTransaction()
      val tx = catalog.begin(requestId = Some(requestId), metadata = metadata)
      // Checked after the base is read: a base that holds the request's commit is never worked on
      val committed = catalog.committedRequest(requestId)
      if committed.isEmpty then
        start(tx)
      committed
    }

  private def start(tx: StagedChanges): Unit =
    staged = Some(tx)
    touched = Set.empty

  private def checkNoTransaction(): Unit =
    if staged.isDefined then
      throw StatusCode
        .UNEXPECTED_STATE
        .newException(s"A transaction of ${alias.getOrElse(root)} is open already")

  /**
    * Starts a transaction block as [[beginTransaction]] does, and returns every table at the
    * version its changeset is based on, which this warehouse then reads. For a new [[sibling]],
    * whose tables no one has registered yet
    */
  def beginTransactionWithTables(): Seq[WarehouseTable] = synchronized {
    beginTransaction()
    staged.foreach(tx => pinned = tx.base)
    val c    = catalog
    val view = c.at(pinned)
    // Listing a table's files is the cost of a block on a large database, so a table unchanged
    // since an earlier block is reused
    val before = blockTables.last
    val now    =
      visibleTables(view)
        .map { (id, row) =>
          val changedAt = view.change(id).map(_.lastChangeSeq)
          val key       = keyOf(view, row)
          id ->
            before
              .get(id)
              .filter(t =>
                (t.catalog eq c) && changedAt.contains(t.changedAt) && t.table.name == key
              )
              .getOrElse(
                LogWarehouse.BlockTable(c, changedAt.getOrElse(-1L), tableAt(view, id, row))
              )
        }
        .toMap
    blockTables.last = now
    now.values.map(_.table).toSeq
  }

  /**
    * Records `entries` in the `reads` of the open transaction block, such as `oltp:<id>` with the
    * OLTP version a mirror's batch applies ([[OltpMirror]])
    */
  def recordReads(entries: Map[String, Long]): Unit =
    val open = synchronized(staged).getOrElse(
      throw StatusCode.UNEXPECTED_STATE.newException("No transaction block is open")
    )
    open.recordReads(entries)

  /**
    * Ends the transaction block: commits the staged changes at one version when `publish`, or
    * discards them. Returns the committed version, which for a [[beginRequest]] may be that of
    * another attempt, or None when there was nothing to commit. A conflict discards the changes and
    * throws `COMMIT_CONFLICT`. The next [[refresh]] re-registers the tables the block changed
    * either way.
    */
  def endTransaction(publish: Boolean): Option[Long] =
    val tx = synchronized {
      val open = staged
      staged = None
      open
    }
    tx.flatMap { t =>
      if !publish || t.operations.isEmpty then
        t.discard()
        None
      else
        Some(committedSeq(t, s"the transaction of ${alias.getOrElse(root)}"))
    }

  override def create(
      key: String,
      schema: Schema,
      properties: Map[String, String],
      replace: Boolean
  ): WarehouseTable = write(key, schema, Nil, properties, mustBeNew = !replace)

  /**
    * Creates the git sync table `key` (a name ending in `$git`, which `create table` refuses) with
    * `schema`, unless it exists. Merges, rebases, reverts, and cherry-picks leave such tables out
    */
  def createSyncTable(key: String, schema: Schema): Unit =
    if lookup(current, key).isEmpty then
      try
        write(key, schema, Nil, Map.empty, mustBeNew = true, reserved = true)
      catch
        case e: WvletLangException if e.statusCode == StatusCode.TABLE_ALREADY_EXISTS =>
          ()

  /**
    * Commits one git commit imported into workspace `key` by `author`: `puts`, `deletes` (paths the
    * workspace doesn't hold are left out), `message`, and `row` appended to its sync table
    * `syncKey` (columns `schema`), as one transaction under `NoFileChangeSince(base)` on that
    * table, so of two importers that read it at `base`, one fails with `COMMIT_CONFLICT`. With
    * `pathsSince`, it fails too when any path of the workspace changed after that version. An empty
    * `row` appends nothing. Returns the version
    */
  def importChangeset(
      key: String,
      syncKey: String,
      puts: Seq[LogWorkspaces.Upload],
      deletes: Seq[String],
      message: String,
      author: String,
      schema: Schema,
      row: Seq[Any],
      base: Long,
      pathsSince: Option[Long] = None
  ): Long =
    puts.foreach(f => LogWorkspaces.checkPath(f.path))
    val tx = catalog.begin(author)
    try
      val view        = catalog.at(tx.base)
      val id          = requireDirectCommits(view, key)
      val w           = tx.ref(id)
      val (gid, grow) = require(view, syncKey)
      val g           = tx.ref(gid)
      val entries     = uploadEntries(
        tx,
        w,
        puts.map(f => (f, wvlet.lang.engine.expr.Encoding.sha256(f.bytes)))
      )
      val gone = deletes.filter(p => view.entry(id, p).isDefined)
      val ops  = LogWorkspaces.fileOps(w, entries.sortBy(_._1), gone) :+ CommitMessage(message)
      tx.stage(
        ops,
        Seq(CatalogCondition.NoFileChangeSince(g, base)) ++
          pathsSince.map(v => CatalogCondition.NoPathChangeSince(w, v, Seq("/")))
      )
      if row.nonEmpty then
        val files = writeFiles(tx, g, schema, Seq(LogSystemTables.batchOf(schema, Seq(row))))
        tx.append(filesOp(tx, g, grow.schemaVersion, files))
    catch
      case e: Throwable =>
        tx.discard()
        throw e
    committedSeq(tx, s"the import into ${key}")

  end importChangeset

  override def replace(
      key: String,
      schema: Schema,
      batches: Seq[Batch],
      properties: Map[String, String],
      reads: Seq[TableRead]
  ): WarehouseTable = write(key, schema, batches, properties, mustBeNew = false, reads = reads)

  override def rewrite(
      key: String,
      schema: Schema,
      batches: Seq[Batch],
      properties: Map[String, String],
      reads: Seq[TableRead]
  ): WarehouseTable = write(
    key,
    schema,
    batches,
    properties,
    mustBeNew = false,
    reads = reads,
    keepsSpec = true
  )

  /**
    * Replaces table `key` as [[replace]] does, but with new columns in the order of `schema`, where
    * [[replace]] keeps the column ids of columns it finds by name. Columns are in the order of
    * their ids, so a kept column would come before a new one
    */
  def replaceColumns(
      key: String,
      schema: Schema,
      batches: Seq[Batch],
      properties: Map[String, String]
  ): WarehouseTable = write(key, schema, batches, properties, mustBeNew = false, newColumns = true)

  override def createWith(
      key: String,
      schema: Schema,
      batches: Seq[Batch],
      properties: Map[String, String]
  ): WarehouseTable =
    try
      write(key, schema, batches, properties, mustBeNew = true)
    catch
      case e: WvletLangException if e.statusCode == StatusCode.TABLE_ALREADY_EXISTS =>
        throw madeMeanwhile(key)

  private def madeMeanwhile(key: String): WvletLangException = StatusCode
    .COMMIT_CONFLICT
    .newException(s"Another command made table ${key} meanwhile: run this one again")

  // Those of `reads` that are of table `key`, or of one that had its name
  private def readsOf(view: CatalogReader, key: String, reads: Seq[TableRead]): Seq[LogTableRead] =
    val now         = lookup(view, key)
    val (schema, t) = partsOf(key)
    val name        = (schema.toSeq :+ t).mkString(".")
    reads.collect {
      case r: LogTableRead
          if r.database == catalog.protocol.id && r.branch == catalog.branch &&
            (now.exists(_._1 == r.table) || r.name.equalsIgnoreCase(name)) =>
        r
    }

  /** Whether `reads` has one of table `key` */
  private[lstore] def isRead(key: String, reads: Seq[TableRead]): Boolean =
    reads.nonEmpty && readsOf(catalog.latest, key, reads).nonEmpty

  /**
    * The version since which table `key` must not have changed, for a write of rows made from the
    * table versions `reads`: the oldest one of this table, or None when there is none. Fails when
    * the rows were read from another table of this name, or with other columns than in `view`
    */
  private def readAt(view: CatalogReader, key: String, reads: Seq[TableRead]): Option[Long] =
    val now = lookup(view, key)
    val own = readsOf(view, key, reads)
    own.foreach { r =>
      now match
        case Some((id, row)) if id == r.table =>
          if row.schemaVersion != r.schemaVersion then
            throw columnsChanged(key)
        case _ =>
          throw StatusCode
            .COMMIT_CONFLICT
            .newException(
              s"Table ${key} was dropped, renamed, or replaced since this write read it: run it again"
            )
    }
    own.map(_.seq).minOption

  // Fails a write that sets the declared constraints and defaults of a table, all of them made from
  // the ones in `reads`, when another command changed them since
  private def checkSpecUnchanged(
      tx: StagedChanges,
      view: CatalogReader,
      key: String,
      properties: Iterable[String],
      reads: Seq[TableRead]
  ): Unit =
    if properties.exists(_ == TableWriter.SpecProperty) then
      for
        (id, row) <- lookup(view, key)
        r         <- readsOf(view, key, reads).find(_.table == id)
      do
        if r.spec.filter(TableWriter.declaresAny) != LogWarehouse.declaredIn(row.properties) then
          throw StatusCode
            .COMMIT_CONFLICT
            .newException(
              s"The constraints or defaults of table ${key} changed since this statement read " +
                "them: run it again"
            )
        // The new ones name the columns, too
        tx.requireUnchanged(tx.ref(id), "the columns, constraints, or defaults")(row =>
          (row.schemaVersion, LogWarehouse.declaredIn(row.properties))
        )

  // Checks for an existing table inside the transaction, so a concurrent create isn't overwritten
  private def write(
      key: String,
      schema: Schema,
      batches: Seq[Batch],
      properties: Map[String, String],
      mustBeNew: Boolean,
      reserved: Boolean = false,
      reads: Seq[TableRead] = Nil,
      newColumns: Boolean = false,
      keepsSpec: Boolean = false
  ): WarehouseTable =
    committed(key) { (tx, view) =>
      val since = readAt(view, key, reads)
      if keepsSpec then
        checkSpecUnchanged(tx, view, key, properties.keys, reads)
      val s = stageTable(tx, view, key, schema, properties, mustBeNew, reserved, newColumns)
      stageRows(tx, s, writeInTableOrder(tx, s.table, schema, batches), since)
    }

  // A table as a write stages it before its files: `created`, or else to be replaced
  private case class StagedTable(table: LogId, version: Int, created: Boolean)

  private def stageTable(
      tx: StagedChanges,
      view: CatalogReader,
      key: String,
      schema: Schema,
      properties: Map[String, String],
      mustBeNew: Boolean = false,
      reserved: Boolean = false,
      newColumns: Boolean = false
  ): StagedTable =
    val staged =
      lookup(view, key) match
        case Some(_) if mustBeNew =>
          throw StatusCode.TABLE_ALREADY_EXISTS.newException(s"Table ${key} already exists")
        case None =>
          if !reserved then
            LogWarehouse.checkTableName(nameOf(key))
          val in = requireSchema(view, key).map(tx.ref)
          val t  = LogId.created(tx.stage(Seq(CreateTable(nameOf(key), columnDefs(schema), in))))
          checkFieldIds(tx, t)
          StagedTable(t, 1, created = true)
        case Some((id, row)) =>
          val t       = tx.ref(id)
          val version =
            schemaColumns(view, id, row, schema) match
              case Some(kept) =>
                val cols =
                  if newColumns then
                    kept.map(c => SchemaColumn(None, c.name, c.dataType))
                  else
                    kept
                tx.stage(Seq(SetSchema(t, row.schemaVersion, cols)))
                checkFieldIds(tx, t)
                row.schemaVersion + 1
              case None =>
                row.schemaVersion
          StagedTable(t, version, created = false)
    if properties.nonEmpty then
      tx.stage(Seq(SetProperties(staged.table, properties)))
    staged

  end stageTable

  private def checkFieldIds(tx: StagedChanges, t: LogId): Unit = LogTable.checkFieldIds(
    tx.overlay.schema(tx.overlayId(t)).map((id, c) => id -> LogWarehouse.ptypeOf(c.dataType))
  )

  private def stageRows(
      tx: StagedChanges,
      s: StagedTable,
      files: Seq[DataFile],
      since: Option[Long]
  ): Unit =
    if !s.created then
      tx.replace(
        s.table,
        filesOp(tx, s.table, s.version, files),
        since = since.fold(tx.base)(_.min(tx.base))
      )
    else if files.nonEmpty then
      tx.append(filesOp(tx, s.table, s.version, files))

  /**
    * The write `w` of files that other processes put into the database, staged in `tx`: up to the
    * table's columns, which gives where the files go. `reads` are the table versions its rows were
    * made from
    */
  private[lstore] def stageWrite(
      tx: StagedChanges,
      w: LogTableWrite,
      reads: Seq[TableRead] = Nil
  ): (LogTableLayout, Seq[DataFile] => Unit) =
    val view         = catalog.at(tx.base)
    val (t, addRows) =
      if w.append then
        val (id, row) = require(view, w.key)
        checkColumns(view, id, w.key, w.schema)
        val t                            = tx.ref(id)
        def add(fs: Seq[DataFile]): Unit =
          if fs.nonEmpty then
            tx.append(filesOp(tx, t, row.schemaVersion, fs))
        (t, add)
      else
        if w.mustBeNew && lookup(view, w.key).nonEmpty then
          throw madeMeanwhile(w.key)
        val since                        = readAt(view, w.key, reads)
        val s                            = stageTable(tx, view, w.key, w.schema, w.properties)
        def add(fs: Seq[DataFile]): Unit = stageRows(tx, s, fs, since)
        (s.table, add)
    val columns = tx.overlay.schema(tx.overlayId(t))
    val layout  = LogTableLayout(
      s"data/${tx.tableFolder(t)}",
      columnIds(columns, w.schema)
        .zip(w.schema.fields)
        .map { (id, f) =>
          val i = id.getOrElse(
            throw StatusCode
              .COMMIT_CONFLICT
              .newException(s"Column ${f.name} isn't in table ${w.key} anymore")
          )
          i -> columns.find(_._1 == i).get._2.dataType
        }
    )
    (layout, addRows)

  end stageWrite

  override def whyNotOnWorkers(key: String, append: Boolean): Option[String] =
    Option.when(inTransaction)("a transaction block writes its tables here")

  override def writeTarget(
      key: String,
      writeId: String,
      append: Boolean,
      properties: Map[String, String],
      mustBeNew: Boolean,
      reads: () => Seq[TableRead]
  ): TableTarget = LogTableTarget(
    this,
    key,
    writeId,
    append,
    properties,
    mustBeNew,
    reads,
    LogWarehouse.openRequest
  )

  /** Table `key` after a write to it committed as version `seq` outside a transaction block */
  private[lstore] def tableAfter(key: String, seq: Long): WarehouseTable =
    advancePinTo(seq, Some(key))
    val view      = catalog.at(seq)
    val (id, row) = require(view, key)
    tableAt(view, id, row)

  override def append(key: String, schema: Schema, batches: Seq[Batch]): WarehouseTable =
    committed(key) { (tx, view) =>
      val (id, row) = require(view, key)
      checkColumns(view, id, key, schema)
      val t     = tx.ref(id)
      val files = writeFiles(tx, t, schema, batches)
      if files.nonEmpty then
        tx.append(filesOp(tx, t, row.schemaVersion, files))
    }

  // A file has the columns of the schema version it is added at. The command that made the rows may
  // have read the table before another commit changed its columns
  private def checkColumns(view: CatalogReader, id: LogId, key: String, schema: Schema): Unit =
    val columns           = view.schema(id)
    def widened(f: Field) = columns.exists { (_, c) =>
      val from = LogWarehouse.catalogName(f.ptype)
      c.name.equalsIgnoreCase(f.name) && c.dataType != from &&
      CatalogSemantics.widens(from, c.dataType)
    }
    if columns.map(_._2.name.toLowerCase) != schema.names.map(_.toLowerCase) ||
      schema.fields.exists(widened)
    then
      throw columnsChanged(key)

  private def columnsChanged(key: String): WvletLangException = StatusCode
    .COMMIT_CONFLICT
    .newException(s"The columns of table ${key} changed since this write read them: run it again")

  override def removeRows(key: String, schema: Schema): WarehouseTable =
    committed(key) { (tx, view) =>
      // Not a replace, which would create a table that was renamed or dropped since, or undo a
      // change of its columns
      val (id, row) = require(view, key)
      val t         = tx.ref(id)
      tx.replace(t, filesOp(tx, t, row.schemaVersion, Nil))
    }

  override def insertUnmatched(
      key: String,
      schema: Schema,
      batches: Seq[Batch],
      filter: Option[ParquetFilter],
      reads: Seq[TableRead],
      inserted: Option[InsertedKeys]
  ): WarehouseTable = appendUnique(key, schema, batches, Seq(filter), reads)

  override def appendUnique(
      key: String,
      schema: Schema,
      batches: Seq[Batch],
      filters: Seq[Option[ParquetFilter]],
      reads: Seq[TableRead]
  ): WarehouseTable =
    val listed = listedBase(key)
    committed(key) { (tx, view) =>
      val (id, row) = require(view, key)
      val base      = readAt(view, key, reads).fold(listed)(_.min(tx.base))
      checkColumns(view, id, key, schema)
      val t     = tx.ref(id)
      val files = writeFiles(tx, t, schema, batches)
      if files.nonEmpty then
        tx.stage(
          Seq(filesOp(tx, t, row.schemaVersion, files)),
          filters.map(f => CatalogCondition.NoMatchingFileSince(t, base, rangesOf(f, view, id)))
        )
    }

  override def changedNothing(key: String, filter: Option[ParquetFilter]): Unit =
    val open = synchronized(staged)
    open.foreach { tx =>
      val view    = tx.overlay
      val (id, _) = require(view, key)
      tx.stage(
        Nil,
        Seq(CatalogCondition.NoMatchingFileSince(tx.ref(id), tx.base, rangesOf(filter, view, id)))
      )
    }

  override def readNow(key: String): Option[TableRead] =
    val view: CatalogReader = synchronized(staged).fold(catalog.latest)(_.overlay)
    lookup(view, key).map((id, row) => readOf(view, id, row))

  private def readOf(view: CatalogReader, id: LogId, row: TableRow): LogTableRead = LogTableRead(
    catalog.protocol.id,
    catalog.branch,
    id,
    nameIn(view, row),
    view.seq,
    row.schemaVersion,
    LogWarehouse.specOf(row.properties)
  )

  // The version the parts of table `key` were last listed at, for a write that gives no `reads`:
  // the block's base inside a transaction
  private def listedBase(key: String): Long = synchronized(
    staged.fold(listedAt.getOrElse(key.toLowerCase, pinned))(_.base)
  )

  private def rangesOf(
      filter: Option[ParquetFilter],
      view: CatalogReader,
      id: LogId
  ): Seq[ColumnRange] = filter.toSeq.flatMap(ColumnStatistics.ranges(_, columnOf(view, id)))

  /**
    * Writes rows by key without reading the table's files (a merge-on-read upsert), in one commit:
    * a delete file of `deleted`, batches of the key columns `keyColumns` whose older rows go, then
    * a data file of `rows`. The delete file hides only rows dated before this commit, so `rows`
    * stay visible
    */
  def upsertByKey(
      key: String,
      schema: Schema,
      keyColumns: Seq[String],
      deleted: Seq[Batch],
      rows: Seq[Batch]
  ): WarehouseTable =
    val keySchema = Schema(
      keyColumns
        .map(c =>
          schema
            .fields
            .find(_.name.equalsIgnoreCase(c))
            .getOrElse(throw StatusCode.COLUMN_NOT_FOUND.newException(s"Key column ${c} not found"))
        )
        .toIndexedSeq
    )
    committed(key) { (tx, view) =>
      val (id, row) = require(view, key)
      checkColumns(view, id, key, schema)
      val t   = tx.ref(id)
      val ids = columnIds(view.schema(id), keySchema).map(
        _.getOrElse(
          throw StatusCode
            .COLUMN_NOT_FOUND
            .newException(s"A key column of ${keyColumns.mkString(", ")} is not in ${key}")
        )
      )
      writeFiles(tx, t, keySchema, deleted).foreach(f =>
        tx.append(AddDeletes(t, row.schemaVersion, ids, f))
      )
      val files = writeFiles(tx, t, schema, rows)
      if files.nonEmpty then
        tx.append(filesOp(tx, t, row.schemaVersion, files))
    }

  end upsertByKey

  override def replaceFiles(
      key: String,
      schema: Schema,
      files: Seq[String],
      batches: Seq[Batch],
      filter: Option[ParquetFilter],
      reads: Seq[TableRead],
      inserted: Option[InsertedKeys]
  ): WarehouseTable =
    if files.isEmpty then
      table(key)
    else
      val open      = synchronized(staged)
      val listedSeq = listedBase(key)
      committed(key) { (tx, view) =>
        val (id, row) = require(view, key)
        val base      = readAt(view, key, reads).fold(listedSeq)(_.min(tx.base))
        val t         = tx.ref(id)
        // Inside a transaction block, the parts were listed from the staged changes
        val listedView: CatalogReader = open.fold(catalog.at(base))(_ => view)
        checkColumns(view, id, key, schema)
        // The rows were read with the columns at the listing, by name
        if listedView.schema(id).map((i, c) => i -> c.name) !=
            view.schema(id).map((i, c) => i -> c.name)
        then
          throw columnsChanged(key)
        val listed  = listedView.files(id).map((f, p) => absolute(p.file.path) -> f).toMap
        val retired = files.map { f =>
          val fid = listed.getOrElse(
            f,
            throw StatusCode
              .COMMIT_CONFLICT
              .newException(s"Data file ${f} is no longer in table ${key}")
          )
          // A commit since the listing (a delete, or a rewrite of its files) retired it
          if view.liveFile(id, fid).isEmpty then
            throw StatusCode
              .COMMIT_CONFLICT
              .newException(s"Data file ${f} of table ${key} was retired by another commit")
          fid
        }
        tx.rewrite(
          t,
          retired,
          filesOp(tx, t, row.schemaVersion, writeFiles(tx, t, schema, batches)),
          rangesOf(filter, view, id),
          since = base
        )
      }

  // The catalog id and type of a column of the table's current schema, by name
  private def columnOf(view: CatalogReader, id: LogId): String => Option[(Int, PType)] =
    val columns = view.schema(id)
    name =>
      columns
        .find(_._2.name.equalsIgnoreCase(name))
        .map((i, c) => (i, LogWarehouse.ptypeOf(c.dataType)))

  override def parts(
      key: String,
      schema: Schema,
      filter: Option[ParquetFilter],
      reads: Seq[TableRead]
  ): (Seq[WarehousePart], () => Unit) =
    val open                = synchronized(staged)
    val base: CatalogView   = open.fold(catalog.latest)(tx => catalog.at(tx.base))
    val now: CatalogReader  = open.fold(base)(_.overlay)
    val view: CatalogReader =
      // The version read, when the table changed after it. The write looks its files up there. In a
      // block, it looks them up in the staged tables, so only a change of the rows matters
      readAt(now, key, reads).filter(seq =>
        base
          .change(require(now, key)._1)
          .exists(c =>
            if open.isEmpty then
              c.lastChangeSeq > seq
            else
              c.lastFileChangeSeq > seq
          )
      ) match
        case None =>
          now
        // Files of a version below the horizon may be gone
        case Some(seq) if open.isEmpty && seq >= base.horizon =>
          catalog.at(seq)
        case _ =>
          throw StatusCode
            .COMMIT_CONFLICT
            .newException(s"Table ${key} changed since this write read it: run it again")
    if open.isEmpty then
      synchronized(listedAt(key.toLowerCase) = view.seq)
    val (id, _) = require(view, key)
    checkColumns(view, id, key, schema)
    val files = view.files(id, rangesOf(filter, view, id))
    val parts = partsOf(view, id, key, files)
    deletesOf(view, id, key) match
      case None =>
        (parts, () => ())
      case Some(applied) =>
        (files.zip(parts).map((fp, part) => DeletedLogPart(part, applied(fp))), () => ())

  end parts

  // One part per data file of `files`, read with the table's columns
  private def partsOf(
      view: CatalogReader,
      id: LogId,
      key: String,
      files: Seq[(FileId, PartitionRow)]
  ): Seq[LogPart] =
    val older     = olderFiles(view, id, files)
    val written   = writtenColumns(view, id, files)
    lazy val cols = columnsOf(view, id)
    files.map { (_, p) =>
      val file = p.file.copy(path = absolute(p.file.path))
      LogTableFiles.part(
        key,
        location(id),
        file,
        older.contains(file.path),
        cols,
        written.getOrElse(file.path, Nil)
      )
    }

  private val deleteKeys = DeleteKeyCache()

  /**
    * For a table with delete files, the deletes that apply to each data file, read on first use;
    * None for a table without delete files
    */
  private def deletesOf(
      view: CatalogReader,
      id: LogId,
      table: String
  ): Option[((FileId, PartitionRow)) => () => AppliedDeletes] = deletesWith(
    view,
    id,
    table,
    view.deleteFiles(id),
    OptimizerOptions.fromSystem().isEnabled(Optimization.LStoreDeletePruning)
  )

  /** As [[deletesOf]], with the delete files `deletes` live */
  private def deletesWith(
      view: CatalogReader,
      id: LogId,
      table: String,
      deletes: Seq[(FileId, PartitionRow)],
      pruning: Boolean
  ): Option[((FileId, PartitionRow)) => () => AppliedDeletes] =
    Option.when(deletes.nonEmpty) {
      lazy val cols = columnsOf(view, id)
      (fp: (FileId, PartitionRow)) =>
        val ds = LogDeletes.applying(fp._1, fp._2, deletes, pruning)
        FileDeletes(
          location(id),
          deleteKeys,
          () =>
            ds.map((_, dp) =>
              LogDeleteFile(
                dp.file.copy(path = absolute(dp.file.path)),
                LogDeletes.keyNames(cols, dp.keys, table)
              )
            )
        )
    }

  /**
    * Applies schema changes. Without `rewriteFiles`, a table with files commits only the new schema
    * (`SetSchema`): files keep the columns of the schema version they were written at and are read
    * by column id ([[LogTable]]). Otherwise the table's files are rewritten with `rows`, so that
    * every file holds the table's columns. Property changes alone change only the catalog
    */
  override def alter(
      key: String,
      changes: Seq[TableAlteration],
      rows: () => Seq[Batch],
      rewriteFiles: Boolean,
      reads: Seq[TableRead]
  ): WarehouseTable =
    val properties = changes.collect { case TableAlteration.SetProperty(k, v) =>
      k -> v
    }
    val columnChanges = changes.filterNot(_.isInstanceOf[TableAlteration.SetProperty])
    committed(key) { (tx, view) =>
      val (id, row) = require(view, key)
      val since     = readAt(view, key, reads)
      val t         = tx.ref(id)
      checkSpecUnchanged(tx, view, key, properties.map(_._1), reads)
      if columnChanges.nonEmpty then
        var cols = view.schema(id).map((i, c) => SchemaColumn(Some(i), c.name, c.dataType)).toVector
        // A type change the catalog doesn't list as a widening makes a new column, whose values
        // only a rewrite carries over
        var newTyped = false
        columnChanges.foreach {
          case TableAlteration.AddColumn(f) =>
            cols :+= SchemaColumn(None, f.name, LogWarehouse.catalogName(f.ptype))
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
              else if CatalogSemantics.widens(c.dataType, LogWarehouse.catalogName(ptype)) then
                c.copy(dataType = LogWarehouse.catalogName(ptype))
              else
                newTyped = true
                SchemaColumn(None, c.name, LogWarehouse.catalogName(ptype))
            )
          case TableAlteration.SetProperty(_, _) =>
        }
        tx.stage(Seq(SetSchema(t, row.schemaVersion, cols)))
        checkFieldIds(tx, t)
        // A column whose type doesn't read back exactly (LogTable.typedColumns) has no schema
        // to read older files by, so those tables keep rewriting
        val untyped = cols.exists(c => !LogWarehouse.isTyped(c.dataType))
        if rewriteFiles || newTyped || untyped || view.files(id).isEmpty then
          val schema = Schema(cols.map(c => Field(c.name, LogWarehouse.ptypeOf(c.dataType))))
          val files  = writeInTableOrder(tx, t, schema, rows())
          tx.replace(
            t,
            filesOp(tx, t, row.schemaVersion + 1, files),
            since = since.fold(tx.base)(_.min(tx.base))
          )
      end if
      if properties.nonEmpty then
        tx.stage(Seq(SetProperties(t, properties.toMap)))
    }

  end alter

  override def rename(key: String, to: String): WarehouseTable =
    if lookup(current, to).isDefined then
      throw StatusCode.TABLE_ALREADY_EXISTS.newException(s"Table ${to} already exists")
    val name = nameOf(to)
    LogWarehouse.checkTableName(name)
    val view =
      commit(key) { (tx, view) =>
        val in = requireSchema(view, to).map(tx.ref)
        tx.stage(Seq(RenameTable(tx.ref(require(view, key)._1), name, in)))
      }
    touch(key)
    touch(to)
    synchronized {
      if ahead.contains(canonical(key)) then
        ahead += canonical(to)
    }
    val (id, row) = require(view, to)
    tableAt(view, id, row)

  /** Drops the table from the catalog; its data files stay for older versions */
  override def drop(key: String): Unit =
    commit(key) { (tx, view) =>
      tx.stage(Seq(DropTable(tx.ref(require(view, key)._1))))
    }
    touch(key)

  /**
    * Pins the latest version: the tables changed since the last pinned one or by the last
    * transaction block, and those dropped. Inside a block, the registered tables stay as staged.
    */
  override def refresh(): (Seq[WarehouseTable], Seq[String]) = synchronized {
    if staged.isEmpty then
      val head = catalog.head
      followRoot()
      refreshTo(head)
    else
      (Nil, Nil)
  }

  // Pins version `head`, returning the tables to register again and those to drop
  private def refreshTo(head: Long): (Seq[WarehouseTable], Seq[String]) =
    if head <= pinned && touched.isEmpty && ahead.isEmpty then
      (Nil, Nil)
    else
      val before = catalog.at(pinned)
      val now    = catalog.at(head)
      val also   = touched ++ ahead
      // A schema rename changes the keys of its tables, but not the tables
      val keysBefore = visibleTables(before).map((id, row) => id -> keyOf(before, row)).toMap
      val keysNow    = visibleTables(now).map((id, row) => id -> (row, keyOf(now, row))).toSeq
      val changed    = keysNow
        .filter { case (id, (row, key)) =>
          also.contains(key.toLowerCase) || now.change(id).exists(_.lastChangeSeq > pinned) ||
          !keysBefore.get(id).contains(key) ||
          !before.table(id).exists(_.properties == row.properties)
        }
        .map { case (id, (row, _)) =>
          tableAt(now, id, row)
        }
      val names   = keysNow.map(_._2._2.toLowerCase).toSet
      val dropped = (keysBefore.values.map(_.toLowerCase).toSet ++ also)
        .filterNot(names.contains)
        .toSeq
      pinned = head
      touched = Set.empty
      ahead = Set.empty
      (changed, dropped)

  end refreshTo

  // The root adopted stays when the newer one can't be read
  private def followRoot(): Unit =
    if OptimizerOptions.fromSystem().isEnabled(Optimization.LStoreFollowRoots) then
      // A process that writes compacts at `compactionBytes` itself
      try
        catalog.followRootIfDue(2 * compactionBytes)
      catch
        case NonFatal(e) =>
          warn(s"Can't move to the latest root of ${alias.getOrElse(root)}: ${e.getMessage}")

end LogWarehouse

object LogWarehouse:
  private val stagesOnly =
    new ThreadLocal[Boolean]:
      override def initialValue(): Boolean = false

  /**
    * Runs `body`, whose writes on this thread only stage in open transactions: a write that finds
    * none, as its transaction has ended meanwhile, fails instead of committing by itself
    */
  def stagingOnly[A](body: => A): A =
    val before = stagesOnly.get()
    stagesOnly.set(true)
    try body
    finally stagesOnly.set(before)

  // The request that the next commit of this thread outside a transaction block is for
  private val request =
    new ThreadLocal[Option[String]]:
      override def initialValue(): Option[String] = None

  /**
    * Runs `body`, a statement whose rows this thread writes in one commit outside a transaction
    * block, as an attempt of `requestId` ([[RequestId]]): when another attempt has committed, that
    * commit adds nothing. Later commits, as of maintenance, aren't part of the request. A statement
    * that writes rows in two commits must not run in here, since the first alone would count as all
    * of its work
    */
  def asRequest[A](requestId: String)(body: => A): A =
    val before = request.get()
    request.set(Some(requestId))
    try body
    finally request.set(before)

  private[lstore] def openRequest: Option[String] = request.get()

  private[lstore] def closeRequest(): Unit = request.set(None)

  // The declared constraints and defaults of a table with `properties`; empty text means none
  private def specOf(properties: Map[String, String]): Option[String] = properties
    .get(TableWriter.SpecProperty)
    .filter(_.nonEmpty)

  // `specOf` where it declares something: `create table` stores the columns also when none has a
  // constraint or default
  private def declaredIn(properties: Map[String, String]): Option[String] = specOf(properties)
    .filter(TableWriter.declaresAny)

  private def checkMayCommitAlone(what: String): Unit =
    if stagesOnly.get() then
      throw StatusCode
        .QUERY_CANCELLED
        .newException(s"Cannot change ${what}: the build that this write belongs to has ended")

  /** The positions of columns with the ids `ids`, in the order the table has them */
  private[lstore] def tableOrder(ids: IndexedSeq[Option[Int]]): IndexedSeq[Int] = ids
    .indices
    .sortBy(i => ids(i).getOrElse(Int.MaxValue))

  /** How many of a table's newest files a write asks at a time whether they have a segment */
  val IndexLookback: Int = 32

  /** How many files in a row may fail before a build of new files' segments stops */
  val MaxIndexBuildFailures: Int = 3

  /** A compaction on an object store starts another file once one has this many bytes */
  private val MaxRewrittenFileBytes: Long = 1L << 30

  private val SliceRows = 64 * 1024

  // The rows of `b` in batches of at most SliceRows rows, each made as the iterator reaches it
  private def sliced(b: Batch): Iterator[Batch] =
    if b.size <= SliceRows then
      Iterator.single(b)
    else
      (0 until b.size by SliceRows).iterator.map(from => b.slice(from, from + SliceRows))

  // A table as of the version of `catalog` that last changed it
  private case class BlockTable(catalog: LogCatalog, changedAt: Long, table: WarehouseTable)

  private class BlockTables:
    @volatile
    var last: Map[LogId, BlockTable] = Map.empty

  /** What `resolve ... using` takes for a path in conflict: one side's version, or a file */
  enum ResolveUsing:
    case Ours
    case Theirs
    case Base
    case File(bytes: Array[Byte])

  object ResolveUsing:
    /** The side named `ours`, `theirs`, or `base` */
    def of(side: String): ResolveUsing =
      side match
        case "ours" =>
          Ours
        case "theirs" =>
          Theirs
        case "base" =>
          Base
        case other =>
          throw StatusCode.INVALID_ARGUMENT.newException(s"Unknown side of a merge: ${other}")

  // The operations that give a table the files and properties of several earlier writes
  private val CombiningOperations = Set("restore_table", "clone_table", "merge_from")

  /**
    * The catalog state of a table
    *
    * @param tableId
    *   The table's catalog id, or its provisional id when the open transaction created it
    * @param schemaVersion
    *   The version of its schema
    * @param lastFileChange
    *   The version of its last file change, or the provisional version of the open transaction when
    *   it changed the table's files
    * @param properties
    *   The table's properties
    */
  case class TableState(
      tableId: String,
      schemaVersion: Int,
      lastFileChange: Long,
      properties: Map[String, String]
  )

  /**
    * The file diff of a table between two versions ([[LogWarehouse.fileChanges]])
    *
    * @param added
    *   The added files as a table: their rows are inserts
    * @param retired
    *   The retired files as a table at the older version: their rows are deletes
    * @param old
    *   The table at the older version, which the delta of a join reads
    * @param addedRows
    *   The rows of the added files
    * @param retiredRows
    *   The rows of the retired files
    * @param changedBytes
    *   The bytes of the retired and the added files, what reading the diff costs
    * @param tableBytes
    *   The bytes of the table's files at the newer version
    * @param oldBytes
    *   The bytes of the table's files at the older version, what reading [[old]] costs
    */
  case class FileChanges(
      added: WarehouseTable,
      retired: WarehouseTable,
      old: WarehouseTable,
      addedRows: Long,
      retiredRows: Long,
      changedBytes: Long,
      tableBytes: Long,
      oldBytes: Long
  )

  /**
    * The outcome of [[LogWarehouse.compactNow]]: the version of the latest root (None for an empty
    * database) and the tables whose root sets differ from the previous root's
    */
  case class Compaction(root: Option[Long], tables: Seq[String]):
    /** `{"root": 120, "tables": ["orders"]}`, the content of `call compact_catalog()` */
    def toJSON: String =
      val tableList = tables.map(t => JSON.JSONString(t)).toIndexedSeq
      JSON
        .JSONObject(
          Seq(
            "root"   -> root.map(JSON.JSONLong(_)).getOrElse(JSON.JSONNull()),
            "tables" -> JSON.JSONArray(tableList)
          )
        )
        .toJSON

  // Ends a put whose files all equal their entries: nothing is staged or committed
  private[lstore] case object NothingToPut extends Exception(null, null, false, false)

  /** Inline rows of one statement and table above this many log bytes go to a partition set */
  val DefaultMaxInlineFileBytes = 64 * 1024

  /** The suffix of the git sync tables' names (`<workspace>$git`), which only sync creates */
  val SyncTableSuffix = "$git"

  /** Whether `name` names a git sync table, which merges leave out */
  def isSyncTable(name: String): Boolean = name.toLowerCase.endsWith(SyncTableSuffix)

  /** Fails when a table may not take `name`: names ending in `$git` are reserved for git sync */
  def checkTableName(name: String): Unit =
    if isSyncTable(name) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Table names ending in ${SyncTableSuffix} are reserved for git sync: ${name}"
        )

  /** The data file bytes retired since the last expiry that make a write expire */
  val DefaultExpiryBytes: Long = 256L * 1024 * 1024

  /** The data files retired since the last expiry that make a write expire */
  val DefaultExpiryFiles: Long = 1000L

  /** The inline `AddFiles` log bytes since the last root that make a write compact */
  val DefaultCompactionBytes: Long = 4L * 1024 * 1024

  /** The log batches since the last root that make a write compact */
  val DefaultCompactionBatches: Long = 512L

  /** The L-Store catalog at `root`, created when it holds none */
  def apply(
      root: String,
      defaultSchema: String = "main",
      s3: S3Settings = S3Settings.default,
      expiryBytes: Long = DefaultExpiryBytes,
      expiryFiles: Long = DefaultExpiryFiles,
      nestedSchemas: Boolean = true
  ): LogWarehouse =
    new LogWarehouse(
      root,
      openOrCreate(root, s3 = s3),
      defaultSchema,
      nestedSchemas = nestedSchemas,
      expiryBytes = expiryBytes,
      expiryFiles = expiryFiles
    )

  // A local folder is created before the first write; an object store has no folders
  private def makeFolder(root: String): Unit =
    if !LogDatabases.isObjectStore(root) then
      FileSystem.createDirectoryIfNotExists(wvlet.uni.io.IOPath.parse(root))

  /**
    * The L-Store database at `root` (a local folder, or `s3://`, `gs://`, `az://`), created when it
    * holds none
    */
  def openOrCreate(
      root: String,
      options: DatabaseStoreOptions = DatabaseStoreOptions.default,
      s3: S3Settings = S3Settings.default
  ): LogCatalog =
    val storage = LogDatabases.storage(root, options, s3)
    if LogCatalog.exists(storage) then
      LogCatalog.open(storage)
    else
      makeFolder(root)
      try
        LogCatalog.create(storage)
      catch
        // Another process created it first
        case NonFatal(_) if LogCatalog.exists(storage) =>
          LogCatalog.open(storage)

  /** Whether `root` holds an L-Store database */
  def exists(
      root: String,
      options: DatabaseStoreOptions = DatabaseStoreOptions.default,
      s3: S3Settings = S3Settings.default
  ): Boolean = LogCatalog.exists(LogDatabases.storage(root, options, s3))

  /** The L-Store database at `root`; a location without one is an error */
  def open(
      root: String,
      options: DatabaseStoreOptions = DatabaseStoreOptions.default,
      s3: S3Settings = S3Settings.default
  ): LogCatalog =
    val storage = LogDatabases.storage(root, options, s3)
    if !LogCatalog.exists(storage) then
      throw StatusCode
        .CATALOG_NOT_FOUND
        .newException(
          s"No L-Store database at ${root}: create one with create database '<path>' as " +
            "<alias> [if not exists]"
        )
    LogCatalog.open(storage)

  /** A new L-Store database at `root`; a location that holds one is an error */
  def create(
      root: String,
      options: DatabaseStoreOptions = DatabaseStoreOptions.default,
      s3: S3Settings = S3Settings.default
  ): LogCatalog =
    val storage = LogDatabases.storage(root, options, s3)
    if LogCatalog.exists(storage) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"An L-Store database exists at ${root} already: import it with import '<path>' as " +
            "<alias>, or add if not exists to create database"
        )
    makeFolder(root)
    LogCatalog.create(storage)

  private val DecimalType = """decimal\((\d+),(\d+)\)""".r

  /**
    * A column type as the catalog stores it. A list, struct, or map that data files can't hold,
    * such as a list of `any`, is stored as `any`. A type the catalog has no name for is an error: a
    * reader would fail on the table
    */
  def catalogName(t: PType): String =
    t match
      case _: PType.ListT | _: PType.StructT | _: PType.MapT =>
        NestedTypeNames.nameOf(t).getOrElse(PType.AnyT.name)
      case PType.TimeT | PType.IntervalT =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"L-Store can't store a column of type ${t.name}: cast it to string")
      case PType.Decimal(_, s) if s > PType.MaxDecimalScale =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"L-Store can't store a column of type ${t.name}: its scale is over ${PType
                .MaxDecimalScale}"
          )
      case _ =>
        t.name

  // `add_files`: files read at a time, and commits tried while others change the table
  private val ParallelFileScans = 4
  private val AddFilesTries     = 5

  /** Whether the catalog type `dataType` is the name of the engine type it reads as, not `any` */
  private[lstore] def isTyped(dataType: String): Boolean =
    val t = ptypeOf(dataType)
    t != PType.AnyT && catalogName(t).equalsIgnoreCase(dataType)

  /** The engine type of a catalog column type, as [[catalogName]] writes it */
  def ptypeOf(dataType: String): PType =
    val t =
      if NestedTypeNames.isNested(dataType) then
        NestedTypeNames.parse(dataType)
      else
        scalarOf(dataType)
    t.getOrElse(
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Unknown column type in the catalog: ${dataType}")
    )

  /** The type of a catalog column type other than a list, struct, or map, if it is one */
  private[lstore] def scalarOf(dataType: String): Option[PType] =
    dataType.toLowerCase match
      case "boolean" =>
        Some(PType.Bool)
      case "int" | "integer" =>
        Some(PType.Int32)
      case "long" | "bigint" =>
        Some(PType.Int64)
      case "double" | "float" | "real" =>
        Some(PType.Float64)
      case "string" | "varchar" =>
        Some(PType.Str)
      case "date" =>
        Some(PType.Date)
      case "timestamp" =>
        Some(PType.Timestamp)
      case "timestamptz" =>
        Some(PType.TimestampTz)
      case "binary" =>
        Some(PType.BinaryT)
      case "null" =>
        Some(PType.Null)
      case "any" =>
        Some(PType.AnyT)
      case DecimalType(p, s) if s.toIntOption.exists(_ <= PType.MaxDecimalScale) =>
        Some(PType.Decimal(p.toInt, s.toInt))
      case _ =>
        None

end LogWarehouse
