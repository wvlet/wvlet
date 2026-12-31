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

import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.distributed.TableTarget
import wvlet.lang.engine.vector.*
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.ListOptions
import wvlet.uni.cloud.parquet.DatasetFile
import wvlet.uni.cloud.iceberg.Iceberg
import wvlet.uni.cloud.iceberg.IcebergTableChange
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetColumn
import wvlet.uni.cloud.parquet.format.Repetition
import wvlet.uni.cloud.parquet.ParquetDataset
import wvlet.uni.cloud.parquet.ParquetException
import wvlet.uni.cloud.parquet.ParquetWriteMode
import wvlet.uni.log.LogSupport

import scala.util.control.NonFatal

/**
  * A table of an [[IcebergWarehouse]]: an Apache Iceberg table at `path` that the engine writes.
  * Reads go through uni's Iceberg reader as for any [[ParquetSource]]
  *
  * @param openedAt
  *   for the target of a write, the table's state from before its columns were read
  */
class ManagedTable(name: String, path: String, openedAt: Option[IcebergState] = None)
    extends ParquetSource(name, path, folderFiles = false)
    with WarehouseTable:
  override def reopened: ManagedTable = ManagedTable(name, path)

  @volatile
  private var lastState: Option[IcebergState] = None

  // Each scan reads the table as it is then, so this must be taken before the first one. A changed
  // table is listed again, as a scan of an older listing would read less than this state has. When
  // the columns may be older than the table's, the state is theirs, so that the write conflicts
  override def read: Option[TableRead] =
    val now = IcebergRead.stateOf(path)
    if lastState != now then
      ParquetSource.folderAppends.incrementAndGet()
      lastState = now
    val outdated = openedAt.filterNot(o => now.exists(_.hasColumnsOf(o)))
    Some(IcebergRead(path, outdated.orElse(now)))

  /**
    * Its pinned source is a plain one, which another process can re-open
    * (`distributed_warehouse_tables`). A write still checks for conflicts from [[read]]
    */
  override private[engine] def isPinnable: Boolean = isUnpinnedLocal

  override private[catalog] def keysOf(snapshot: LocalSnapshot): Seq[Seq[String]] = ManagedTable
    .uniqueKeys(snapshot.tableProperties)

  /** The table properties */
  lazy val properties: Map[String, String] =
    val ds = ParquetSource.openDataset(path)
    try ds.tableProperties
    finally ds.close()

  /**
    * Whether the table's current snapshot has no data files, from metadata only. Such a table has
    * no [[estimatedRows]], as there are no files to take them from
    */
  override def hasNoFiles: Boolean =
    val ds = ParquetSource.openDataset(path)
    try ds.files.isEmpty
    finally ds.close()

  /** The unique keys `create table` declared, kept in the table's spec property */
  override lazy val uniqueKeys: Seq[Seq[String]] = ManagedTable.uniqueKeys(properties)

end ManagedTable

object ManagedTable:
  // Of a table with these properties. The keys don't depend on the columns' types
  private def uniqueKeys(properties: => Map[String, String]): Seq[Seq[String]] =
    try
      properties
        .get(wvlet.lang.engine.TableWriter.SpecProperty)
        .filter(_.nonEmpty)
        .map(wvlet.lang.engine.TableWriter.specFromJson(_, Schema(IndexedSeq.empty)).uniqueKeys)
        .getOrElse(Nil)
    catch
      case NonFatal(_) =>
        Nil

/** One data file of a managed table, read with the table's columns */
private[engine] class DataFilePart(
    val name: String,
    val schema: Schema,
    dataset: ParquetDataset,
    val file: DatasetFile
) extends WarehousePart:
  override def filePath: String = file.path

  // Iceberg has no unsigned integers, so statistics order every column as the engine does
  override def supportsFilter: Boolean = true

  // The scans that weren't read to their end yet
  private val opened = scala.collection.mutable.Set.empty[AutoCloseable]

  override def close(): Unit =
    val scans = synchronized {
      val o = opened.toList
      opened.clear()
      o
    }
    scans.foreach(_.close())

  def scan(spec: ScanSpec): Iterator[Batch] =
    val (cols, types, options) = ParquetSource.readOptions(schema, spec, binaryAsString = false)
    val one                    = dataset.withFiles(Seq(file))
    lazy val rows: ParquetSource.ClosingIterator[Batch] = ParquetSource.closing(
      one
        .readBatches(options)
        .map(b =>
          ParquetSource.toBatch(
            b,
            cols,
            types,
            spec.dictionaryCodes,
            flatLists = spec.flatFloatLists
          )
        ),
      () =>
        synchronized(opened -= rows)
        one.close()
    )
    synchronized(opened += rows)
    rows

  end scan

end DataFilePart

/**
  * A folder of persistent tables: each table is a Hadoop Apache Iceberg table at
  * `<root>/<schema>/<table>`, and each schema is a sub-folder. The folder listing is the catalog,
  * so a table copied in by another tool is a table too.
  *
  * Table keys follow the engine session's naming: `t` for a table of the default schema, and `s.t`
  * for table t of schema s.
  */
class IcebergWarehouse(
    val root: String,
    val defaultSchema: String = "main",
    /** When set, every commit expires the table's snapshots but the newest `keepSnapshots` */
    val keepSnapshots: Option[Int] = None
) extends Warehouse
    with LogSupport:
  private def dir(path: String): IOPath = IOPath.parse(path)

  // Hidden folders (`.name`) are skipped. Table folders may start with `_` (e.g. the run-scoped
  // `__wv_flow_*` stage tables); only Iceberg table folders count as tables
  private def subFolders(path: String): Seq[String] =
    if FileSystem.isDirectory(dir(path)) then
      FileSystem
        .list(dir(path), ListOptions.default)
        .filter(p => FileSystem.isDirectory(p))
        .map(_.fileName)
        .filterNot(_.startsWith("."))
        .sorted
    else
      Nil

  // Schema folders starting with `_` are skipped
  private def schemaFolders: Seq[String] = subFolders(root).filter(n =>
    !n.startsWith("_") && IcebergWarehouse.isKeyPart(n)
  )

  private def join(parent: String, child: String): String = s"${parent.stripSuffix("/")}/${child}"

  // An existing child folder whose name matches ignoring case, or the name as written
  private def childName(parent: String, name: String): String =
    if !IcebergWarehouse.isFolderName(name) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Invalid name in a warehouse: '${IcebergWarehouse.printable(name)}'")
    def existing = subFolders(parent).find(Warehouse.sameName(_, name))
    existing.getOrElse {
      // The file system may take another spelling for a folder that is there, such as another
      // Unicode form of its name. Listed again, as another writer may have just made the folder
      if FileSystem.exists(dir(join(parent, name))) then
        existing.getOrElse(
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"${name} is another spelling of a name that ${parent} already has")
        )
      else
        name
    }

  /** The schema and table names of a table key */
  def split(key: String): (String, String) =
    key.split("\\.", -1).toList match
      case t :: Nil =>
        (defaultSchema, t)
      case s :: t :: Nil =>
        (s, t)
      case _ =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"Table ${key} is outside this warehouse: tables are named <table> or <schema>.<table>"
          )

  private def keyOf(schema: String, table: String): String =
    if Warehouse.sameName(schema, defaultSchema) then
      table
    else
      s"${schema}.${table}"

  private def schemaPath(name: String): String = join(root, childName(root, name))

  /** The folder of a table key, whether or not the table exists */
  def pathOf(key: String): String =
    val (s, t) = split(key)
    val sp     = schemaPath(s)
    join(sp, childName(sp, t))

  /** The schemas (sub-folders), the default schema included */
  override def schemas: Seq[String] = (defaultSchema +: schemaFolders)
    .distinctBy(_.toLowerCase)
    .sortBy(_.toLowerCase)

  override def hasSchema(name: String): Boolean =
    Warehouse.sameName(name, defaultSchema) || schemaFolders.exists(Warehouse.sameName(_, name))

  override def createSchema(name: String): Unit =
    if name.contains('.') then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Invalid schema name: ${name}")
    if name.startsWith("_") && !hasSchema(name) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Invalid schema name: ${name}. A folder whose name starts with _ isn't a schema of an " +
            "Iceberg warehouse"
        )
    FileSystem.createDirectoryIfNotExists(dir(schemaPath(name)))

  /** Removes the folder of a schema that holds no tables */
  override def dropSchema(name: String): Unit =
    val p = schemaPath(name)
    if FileSystem.isDirectory(dir(p)) then
      // Also the tables that no name reaches, which `tablesOf` leaves out
      if subFolders(p).exists(t => IcebergWriter.isTable(join(p, t))) then
        throw StatusCode.INVALID_ARGUMENT.newException(s"Schema ${name} still has tables in ${p}")
      FileSystem.deleteRecursively(dir(p))

  /** The keys of a schema's tables */
  def tablesOf(schema: String): Seq[String] =
    val sp = schemaPath(schema)
    subFolders(sp)
      .filter(IcebergWarehouse.isKeyPart)
      .filter(t => IcebergWriter.isTable(join(sp, t)))
      .map(keyOf(schema, _))

  /** Every table of the warehouse, by key */
  override def tables: Seq[ManagedTable] = schemas.flatMap { s =>
    tablesOf(s).map(k => ManagedTable(k, pathOf(k)))
  }

  override def exists(key: String): Boolean = IcebergWriter.isTable(pathOf(key))

  override def table(key: String): ManagedTable = ManagedTable(key, pathOf(key))

  override def writeTo(key: String): Option[ManagedTable] =
    val path = pathOf(key)
    IcebergRead.stateOf(path).map(state => ManagedTable(key, path, Some(state)))

  // ---- Writes: each is one Iceberg commit ----

  /** Fail unless the schema of table `key` exists */
  private[catalog] def requireSchemaOf(key: String): Unit =
    val (s, _) = split(key)
    if !hasSchema(s) then
      throw StatusCode.SCHEMA_NOT_FOUND.newException(s"Schema not found: ${s}")

  override def whyNotOnWorkers(key: String, append: Boolean): Option[String] =
    def isPartitioned: Boolean =
      val ds = ParquetSource.openDataset(pathOf(key))
      try ds.partitionColumns.nonEmpty || ds.bucketCounts.nonEmpty
      finally ds.close()
    Option.when(exists(key) && isPartitioned)(s"${key} is partitioned")

  override def writeTarget(
      key: String,
      writeId: String,
      append: Boolean,
      properties: Map[String, String],
      mustBeNew: Boolean,
      reads: () => Seq[TableRead]
  ): TableTarget =
    if mustBeNew && exists(key) then
      throw madeMeanwhile(key)
    IcebergTableTarget(
      this,
      key,
      writeId,
      append,
      properties,
      () =>
        if append then
          Nil
        else
          readsOf(key, reads())
    )

  /** The reads of table `key` among `reads`, also of its folder */
  private[catalog] def readsOf(key: String, reads: Seq[TableRead]): Seq[IcebergRead] =
    val path = pathOf(key)
    // The table may have been made again under the name in another case
    val named = reads.collect {
      case r: IcebergRead if r.path.equalsIgnoreCase(path) =>
        r
    }
    (named ++ IcebergRead.of(path, reads)).distinct

  /** The newest metadata of table `key`, for the checks around its writes */
  private[catalog] def metadataOf(key: String): Option[IcebergRead.Metadata] = IcebergRead
    .metadataOf(pathOf(key))

  /** Fail unless table `key` is still as `reads`, its [[readsOf]], found it */
  private[catalog] def checkUnchanged(key: String, reads: Seq[IcebergRead]): Unit = checkedCommitOf(
    key,
    reads,
    Nil
  ).checkReads()

  /** The replace of files of table `key`, listed at `listings`, by rows made at `reads` */
  private[catalog] def checkedCommitOf(
      key: String,
      reads: Seq[IcebergRead],
      listings: Seq[IcebergListing],
      newKeys: Option[IcebergNewKeys] = None
  ): IcebergCheckedCommit =
    IcebergRead.checkedCommitOf(key, reads, listings, newKeys)(metadataOf(key))

  private def changedMeanwhile(key: String): WvletLangException = IcebergRead.changedMeanwhile(key)

  private def writeAfter[A](key: String, reads: Seq[IcebergRead])(write: => A): A =
    IcebergRead.writeAfter(checkUnchanged(key, reads))(write)

  /** The listing that a write of table `key` starts from, which only new deletes conflict with */
  override def readNow(key: String): Option[TableRead] = IcebergRead.listingOf(pathOf(key))

  /** The files that a replace of table `key`, made from its rows, removes */
  private[catalog] def replacedFiles(key: String, schema: Schema): Option[Seq[String]] =
    val ds = ParquetSource.openDataset(pathOf(key))
    try IcebergRead.replacedFiles(ds, schema)
    finally ds.close()

  private def madeMeanwhile(key: String): WvletLangException = StatusCode
    .COMMIT_CONFLICT
    .newException(s"Another command made table ${key} meanwhile: run this one again")

  /** A new table with no rows, or (with `replace`) a snapshot that empties an existing one */
  override def create(
      key: String,
      schema: Schema,
      properties: Map[String, String],
      replace: Boolean
  ): ManagedTable =
    requireSchemaOf(key)
    val mode =
      if replace then
        ParquetWriteMode.Overwrite
      else
        ParquetWriteMode.ErrorIfExists
    IcebergWriter.write(pathOf(key), schema, Nil, mode, properties = properties)
    committed(key)

  /** Replaces every row (creating the table when there is none) */
  override def replace(
      key: String,
      schema: Schema,
      batches: Seq[Batch],
      properties: Map[String, String],
      reads: Seq[TableRead]
  ): ManagedTable =
    requireSchemaOf(key)
    val own = readsOf(key, reads)
    writeAfter(key, own) {
      val replaced =
        if own.isEmpty || !exists(key) then
          None
        else
          replacedFiles(key, schema)
      IcebergWriter.replace(
        pathOf(key),
        schema,
        batches,
        replaced,
        properties,
        IcebergRead.snapshotOf(own),
        checkedCommitOf(key, own, Nil)
      )
    }
    committed(key)

  end replace

  override def createWith(
      key: String,
      schema: Schema,
      batches: Seq[Batch],
      properties: Map[String, String]
  ): ManagedTable =
    requireSchemaOf(key)
    if exists(key) then
      throw madeMeanwhile(key)
    IcebergWriter.write(
      pathOf(key),
      schema,
      batches,
      ParquetWriteMode.ErrorIfExists,
      properties = properties
    )
    committed(key)

  // `schema` may lack a column that another writer added since
  override def removeRows(key: String, schema: Schema): ManagedTable =
    IcebergWriter.writeExisting(pathOf(key), key, schema, Nil, ParquetWriteMode.Overwrite)(
      metadataOf(key)
    )
    committed(key)

  /** Adds rows already cast to the table schema */
  override def append(key: String, schema: Schema, batches: Seq[Batch]): ManagedTable =
    insertUnmatched(key, schema, batches, None, Nil, None)

  /**
    * Only the rows that the statement read, and rows with the same `inserted` or declared unique
    * keys, can conflict
    */
  override def insertUnmatched(
      key: String,
      schema: Schema,
      batches: Seq[Batch],
      filter: Option[ParquetFilter],
      reads: Seq[TableRead],
      inserted: Option[InsertedKeys]
  ): ManagedTable =
    val own   = readsOf(key, reads)
    val since = listingsOf(key, reads).map(_.state) ++ own.flatMap(_.state)
    since.headOption match
      case Some(state) =>
        appendNew(key, schema, batches, own, state, inserted)
      case None =>
        // Reads without a state found no table, so one that is there by now conflicts
        checkUnchanged(key, own)
        IcebergWriter.writeExisting(pathOf(key), key, schema, batches, ParquetWriteMode.Append)(
          metadataOf(key)
        )
        committed(key)

  end insertUnmatched

  /** Only rows with the same declared unique keys, added since `reads`, conflict */
  override def appendUnique(
      key: String,
      schema: Schema,
      batches: Seq[Batch],
      filters: Seq[Option[ParquetFilter]],
      reads: Seq[TableRead]
  ): ManagedTable =
    readsOf(key, reads).flatMap(_.state).headOption match
      case Some(state) =>
        appendNew(key, schema, batches, Nil, state, None)
      case None =>
        insertUnmatched(key, schema, batches, None, reads, None)

  // Adds rows whose `inserted` and declared unique keys aren't in the table at `since`
  private def appendNew(
      key: String,
      schema: Schema,
      batches: Seq[Batch],
      own: Seq[IcebergRead],
      since: IcebergState,
      inserted: Option[InsertedKeys]
  ): ManagedTable =
    IcebergWriter.appendNew(pathOf(key), key, schema, batches, own, since, inserted)(
      metadataOf(key)
    )
    committed(key)

  private def listingsOf(key: String, reads: Seq[TableRead]): Seq[IcebergListing] =
    val path = pathOf(key)
    reads.collect {
      case l: IcebergListing if l.path == path =>
        l
    }

  /**
    * Replaces only `files` (from [[parts]]) with `batches`, already cast to the table schema, in
    * one snapshot: a copy-on-write update or delete
    */
  override def replaceFiles(
      key: String,
      schema: Schema,
      files: Seq[String],
      batches: Seq[Batch],
      filter: Option[ParquetFilter],
      reads: Seq[TableRead],
      inserted: Option[InsertedKeys]
  ): ManagedTable =
    if files.nonEmpty then
      val own      = readsOf(key, reads)
      val path     = pathOf(key)
      val listings = listingsOf(key, reads)
      val newKeys  = listings
        .headOption
        .map(l => IcebergNewKeys(path, schema, batches, files, l.state, inserted))
      // A file that got deletes is still there to replace, and its new copy would lack them
      val replace = checkedCommitOf(key, own, listings, newKeys)
      IcebergRead.writeAfter(replace.check()) {
        try
          IcebergWriter.replaceFiles(path, schema, batches, files, replace)
        catch
          case e: WvletLangException if !IcebergWriter.mayHaveLanded(e) && !hasFiles(key, files) =>
            throw changedMeanwhile(key)
      }
      committed(key)
    else
      table(key)

  /**
    * The table's data files as parts that read with the table's schema, and a function that closes
    * them
    */
  override def parts(
      key: String,
      schema: Schema,
      filter: Option[ParquetFilter],
      reads: Seq[TableRead]
  ): (Seq[DataFilePart], () => Unit) =
    val own = readsOf(key, reads)
    writeAfter(key, own) {
      val ds = ParquetSource.openDataset(pathOf(key))
      try
        checkUnchanged(key, own)
        // Files rewritten without a column that another writer added would lose its values
        if !IcebergRead.hasColumns(ds, schema) then
          throw changedMeanwhile(key)
      catch
        case e: Throwable =>
          ds.close()
          throw e
      val parts = ds.files.map(f => DataFilePart(key, schema, ds, f))
      (
        parts,
        () =>
          try parts.foreach(_.close())
          finally ds.close()
      )
    }

  // Whether `files` are all in the table now
  private def hasFiles(key: String, files: Seq[String]): Boolean =
    exists(key) && {
      val ds = ParquetSource.openDataset(pathOf(key))
      try files.toSet.subsetOf(ds.files.map(_.path).toSet)
      finally ds.close()
    }

  /** Metadata-only changes: schema changes and table properties; Iceberg keeps the data files */
  override def alter(
      key: String,
      changes: Seq[TableAlteration],
      rows: () => Seq[Batch],
      rewriteFiles: Boolean,
      reads: Seq[TableRead]
  ): ManagedTable =
    if changes.nonEmpty then
      try
        Iceberg.alterTable(pathOf(key), changes.map(IcebergWarehouse.icebergChangeOf)*)
      catch
        case e: ParquetException =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"Cannot alter table ${key}: ${e.getMessage}", e)
    table(key)

  /**
    * The table after a commit. With `keepSnapshots`, its older snapshots are expired first,
    * deleting the files only they reference. The commit has landed either way, so a failed expiry
    * is logged and retried by the next commit
    */
  private[catalog] def committed(key: String): ManagedTable =
    keepSnapshots.foreach { n =>
      try
        Iceberg.expireSnapshots(pathOf(key), n)
      catch
        case NonFatal(e) =>
          // Failing here would report a landed commit as failed, and a retry would apply it twice
          warn(s"Failed to expire old snapshots of ${key}: ${e.getMessage}")
    }
    table(key)

  /**
    * Moves table `key` to `to` (both keys of this warehouse) and points its metadata at the new
    * folder. Only the current snapshot is kept, so time travel to older snapshots ends
    */
  override def rename(key: String, to: String): ManagedTable =
    requireSchemaOf(to)
    try
      Iceberg.renameTable(pathOf(key), pathOf(to))
    catch
      case e: ParquetException =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Cannot rename table ${key} to ${to}: ${e.getMessage}", e)
    table(to)

  /** Deletes the table's folder */
  override def drop(key: String): Unit =
    try
      Iceberg.dropTable(pathOf(key))
    catch
      case e: ParquetException =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Cannot drop table ${key}: ${e.getMessage}", e)

end IcebergWarehouse

object IcebergWarehouse:
  // Whether `name` is one folder right below its parent, and not a hidden one
  private def isFolderName(name: String): Boolean =
    name.nonEmpty && !name.startsWith(".") &&
      !name.exists(c => c == '/' || c == '\\' || Character.isISOControl(c))

  // Whether a table key can name the folder: a dot splits a key
  private def isKeyPart(folder: String): Boolean = isFolderName(folder) && !folder.contains('.')

  private def printable(name: String): String = name.map(c =>
    if Character.isISOControl(c) then
      '?'
    else
      c
  )

  /** The Iceberg column the engine writes for a field: optional, as every written column is */
  def columnOf(f: Field): ParquetColumn = ParquetColumn(
    f.name,
    DataFileWriter.parquetTypeOf(f),
    Repetition.OPTIONAL
  )

  private def icebergChangeOf(c: TableAlteration): IcebergTableChange =
    c match
      case TableAlteration.AddColumn(f) =>
        IcebergTableChange.AddColumn(columnOf(f))
      case TableAlteration.DropColumn(name) =>
        IcebergTableChange.DropColumn(name)
      case TableAlteration.RenameColumn(from, to) =>
        IcebergTableChange.RenameColumn(from, to)
      case TableAlteration.WidenColumn(name, ptype) =>
        IcebergTableChange.WidenColumn(
          name,
          columnOf(Field(name, ptype))
            .tpe
            .asInstanceOf[wvlet.uni.cloud.parquet.ParquetType.Primitive]
        )
      case TableAlteration.SetProperty(key, value) =>
        IcebergTableChange.SetProperty(key, value)

end IcebergWarehouse
