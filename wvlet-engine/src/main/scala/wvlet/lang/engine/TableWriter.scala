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
package wvlet.lang.engine

import wvlet.lang.api.Span.NoSpan
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.query.QueryResources
import wvlet.lang.compiler.query.ResumedWrite
import wvlet.lang.catalog.LayeredMap
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.engine.catalog.CsvSource
import wvlet.lang.engine.catalog.DataFileFormat
import wvlet.lang.engine.catalog.DataFileWriter
import wvlet.lang.engine.catalog.IcebergRead
import wvlet.lang.engine.catalog.IcebergWriter
import wvlet.lang.engine.catalog.InsertedKeys
import wvlet.lang.engine.catalog.JsonSource
import wvlet.lang.engine.catalog.ManagedTable
import wvlet.lang.engine.catalog.MemTable
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.RemoteFiles
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableAlteration
import wvlet.lang.engine.catalog.TableRead
import wvlet.lang.engine.catalog.hosted.HostedTable
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.catalog.ViewSource
import wvlet.lang.engine.catalog.Warehouse
import wvlet.lang.engine.catalog.WarehousePart
import wvlet.lang.engine.catalog.WarehouseTable
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.distributed.FolderTarget
import wvlet.lang.engine.distributed.SinkTarget
import wvlet.lang.engine.distributed.WriteCommit
import wvlet.lang.engine.distributed.WriteFiles
import wvlet.lang.engine.distributed.WriteFolderMissing
import wvlet.lang.engine.distributed.WriteSink
import wvlet.lang.engine.distributed.WriteTarget
import wvlet.lang.engine.distributed.WritingOperator
import wvlet.lang.engine.exec.MemoryContext
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.incremental.KeyedDeletes
import wvlet.lang.engine.incremental.RowDeletes
import wvlet.lang.engine.incremental.ZSet
import wvlet.lang.engine.plan.Binder
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.Planner
import wvlet.lang.engine.plan.ScanFilters
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*
import wvlet.lang.engine.vector.*
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID

import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * Writes query results into the in-memory tables of a [[WvletEngine]] catalog: `save to`,
  * `append to` (plain and keyed), `update`, and `delete`. Tables backed by files are read-only:
  * writes to them fail instead of silently replacing the files' rows with an in-memory copy
  */
class TableWriter private (
    engine: WvletEngine,
    warehouseOf: String => Option[Warehouse],
    // Declared shapes (defaults and constraints) of tables made by `create table`, by lower-case
    // name. A warehouse table keeps its shape in a table property, read when first needed
    specs: mutable.Map[String, Option[TableWriter.TableSpec]]
) extends LogSupport:

  def this(engine: WvletEngine, warehouseOf: String => Option[Warehouse]) = this(
    engine,
    warehouseOf,
    mutable.HashMap.empty
  )

  def this(engine: WvletEngine, warehouse: Option[Warehouse] = None) = this(engine, _ => warehouse)

  import TableWriter.*

  private def catalog = engine.catalog

  private val specsLock: AnyRef = LayeredMap.lockOf(specs)

  /**
    * A writer into the catalog of `engine` that shares the declared shapes of this one, except
    * those of the tables whose keys `isOwn` picks
    */
  def layered(
      engine: WvletEngine,
      warehouseOf: String => Option[Warehouse],
      isOwn: String => Boolean
  ): TableWriter = new TableWriter(engine, warehouseOf, LayeredMap(specs, isOwn))

  /** Forgets the shapes that this [[layered]] writer kept to itself and that `p` picks by key */
  def dropOwn(p: String => Boolean): Unit = specsLock.synchronized(LayeredMap.dropOwn(specs)(p))

  private def specOf(name: String): Option[TableSpec] = specsLock.synchronized(
    specs.getOrElseUpdate(
      name.toLowerCase,
      catalog.find(name) match
        case Some(m: WarehouseTable) =>
          declaredSpec(m)
        case _ =>
          None
    )
  )

  // The declared shape kept in a warehouse table's properties
  private def declaredSpec(m: WarehouseTable): Option[TableSpec] = m
    .properties
    .get(SpecProperty)
    .filter(_.nonEmpty)
    .map(specFromJson(_, m.schema))

  private def hasUniqueKeys(name: String): Boolean = specOf(name).exists(_.uniqueKeys.nonEmpty)

  // Whether rows that differ in the columns `on` may have the same declared key, so that the files
  // that can't hold given values of `on` have to be checked too
  private def hasOtherKeys(name: String, on: Seq[String]): Boolean = specOf(name).exists(
    _.uniqueKeys.exists(key => on.exists(c => indexOfColumn(key, c) < 0))
  )

  // For each declared unique key that `added` has values of, a filter that every row with one of
  // them passes. No row collides with a NULL. The bounds are in the order of a catalog's
  // statistics, which isn't Parquet's for strings, so no scan may take these filters
  private def declaredKeyFilters(
      name: String,
      schema: Schema,
      added: Seq[Batch]
  ): Seq[Option[ParquetFilter]] = specOf(name)
    .filter(_.columns.size == schema.size)
    .toSeq
    .flatMap(_.uniqueKeys)
    .flatMap { key =>
      val idx                                = key.map(indexOfColumn(schema.names, _))
      def values(column: Int): Iterator[Any] = added
        .iterator
        .flatMap { b =>
          val vec = b.column(column)
          Iterator.range(0, b.size).filterNot(r => idx.exists(b.column(_).isNull(r))).map(vec.get)
        }
      Option.when(values(idx.head).hasNext)(
        if catalogPruning then
          idx.flatMap(c => boundsOf(schema(c), values(c))).reduceOption(_ && _)
        else
          None
      )
    }

  private def boundsOf(f: Field, values: Iterator[Any]): Option[ParquetFilter] =
    def between[A](vs: Iterator[A])(using o: Ordering[A]): Option[ParquetFilter] = vs
      .map(v => (v, v))
      .reduceOption((a, b) => (o.min(a._1, b._1), o.max(a._2, b._2)))
      .map((lo, hi) =>
        ParquetFilter.Compare(f.name, ParquetFilter.Op.GtEq, lo) &&
          ParquetFilter.Compare(f.name, ParquetFilter.Op.LtEq, hi)
      )
    f.ptype match
      case PType.Int32 | PType.Int64 | PType.Date | PType.Timestamp | PType.TimestampTz =>
        between(values.map(ValueOps.toLong))
      case PType.Str =>
        between(values.map(_.toString))
      case PType.Float64 =>
        // NaN has no place in the order: its bound doesn't translate, so every file may match
        between(values.map(ValueOps.toDouble))(using Ordering.Double.IeeeOrdering)
      case _: PType.Decimal =>
        between(values.map(v => java.math.BigDecimal(v.toString)))
      case _ =>
        None

  /** Forgets the cached declared shape of a table that another writer may have changed */
  def forgetSpec(name: String): Unit = specsLock.synchronized(specs.remove(name.toLowerCase))

  private def setSpec(name: String, spec: Option[TableSpec]): Unit = specsLock.synchronized(
    specs(name.toLowerCase) = spec
  )

  // The property that stores a warehouse table's declared shape; empty when it has none
  private def specProperties(spec: Option[TableSpec]): Map[String, String] = Map(
    SpecProperty -> spec.map(specToJson).getOrElse("")
  )

  /**
    * Where a new table goes: the warehouse when there is one, so it outlives the session, or an
    * in-memory table
    */
  private def persistent(name: String): Boolean = warehouseOf(name).isDefined

  private def wh(name: String): Warehouse = warehouseOf(name).get

  private def defaultsOf(name: String, schema: Schema): IndexedSeq[Any] =
    specOf(name) match
      case Some(spec) if spec.columns.size == schema.size =>
        spec.columns.map(_.default).toIndexedSeq
      case _ =>
        IndexedSeq.fill(schema.size)(null)

  /**
    * `create table <name>`: create an empty in-memory table with the declared columns. With
    * `ifNotExists`, an existing table is kept (returns None); with `replace`, it is dropped first;
    * otherwise an existing table is an error
    */
  def createTable(
      name: String,
      spec: TableSpec,
      ifNotExists: Boolean = false,
      replace: Boolean = false
  ): Option[TableSource] =
    checkDefaults(spec.columns)
    catalog.find(name) match
      case Some(_) if ifNotExists =>
        None
      case Some(_) if !replace =>
        throw StatusCode.TABLE_ALREADY_EXISTS.newException(s"Table ${name} already exists")
      case existing =>
        existing.foreach(t => writable(t, "replace"))
        // The spec is kept only once the table exists, so a failed create leaves no stale spec
        val created =
          if persistent(name) then
            wh(name).create(
              name,
              spec.schema,
              specProperties(Some(spec)),
              replace = existing.isDefined
            )
          else
            MemTable(name, spec.schema, Nil)
        setSpec(name, Some(spec))
        Some(register(created))

  /** `drop table <name>`: remove the table; returns false when it doesn't exist and `ifExists` */
  def dropTable(name: String, ifExists: Boolean = false): Boolean =
    catalog.find(name) match
      case None if ifExists =>
        false
      case None =>
        throw StatusCode.TABLE_NOT_FOUND.newException(s"Table not found: ${name}")
      case Some(t) =>
        // A warehouse table is deleted; dropping a table registered from files unregisters it, and
        // the files are left as they are
        t match
          case w: WarehouseTable =>
            writable(w, "drop")
            wh(name).drop(name)
          case _ =>
        catalog.drop(name)
        specsLock.synchronized(specs.remove(name.toLowerCase))
        true

  /** `truncate <name>`: remove every row, keeping the table's columns and constraints */
  def truncate(name: String): TableSource =
    openTarget(name)
    writable(catalog.get(name), "truncate") match
      case m: WarehouseTable =>
        register(wh(name).removeRows(name, unqualified(m.schema)))
      case table =>
        register(MemTable(table.name, table.schema, Nil))

  /**
    * `save to '<path>' [with options]`: write the query result to a Parquet, CSV, TSV, or JSON
    * lines file chosen by the extension (or the `format` option), replacing the file. Returns the
    * tables registered again because the save may have replaced their folder, with new columns
    */
  def saveToFile(
      path: String,
      query: Relation,
      options: Map[String, Any] = Map.empty,
      folderEngine: WvletEngine = engine
  )(using Context): Seq[TableSource] =
    checkKeyNames(query)
    if TableWriter.isParquetFolder(path, options) then
      val opts = options.map((k, v) => k.toLowerCase -> v)
      opts
        .keys
        .filterNot(Set("format", "compression"))
        .foreach { k =>
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(s"Unsupported option for a folder of Parquet files: ${k}")
        }
      writeFolder(path, query, append = false, folderEngine) { (from, target) =>
        WriteSink.of(target.attempts, from, opts.get("compression").map(_.toString))
      }
      reopenFolders()
    else
      // Before the query runs
      val s3 =
        if RemoteAccess.isRemote(path) then
          DataFileWriter.checkRemoteTarget(
            path,
            DataFileFormat.of(
              path,
              options.collectFirst {
                case (k, v) if k.equalsIgnoreCase("format") =>
                  v.toString
              }
            )
          )
          Some(engine.s3ForWriting(path))
        else
          None
      // The query may read the table by a name that was registered before others changed it
      if IcebergWriter.isTable(path) then
        reopenFolders()
      // Workers run the query of a remote file, whose rows are sent from here
      val on =
        if RemoteAccess.isRemote(path) then
          folderEngine
        else
          engine
      val (result, reads) = executeWithReads(query, on)
      DataFileWriter.write(
        path,
        unqualified(result.schema),
        written(result.batches),
        options,
        reads,
        s3
      )
      if IcebergWriter.isTable(path) then
        reopenFolders()
      else
        Nil
    end if

  end saveToFile

  /**
    * Write the rows of `query`, run on `on`, to a folder of Parquet files in one commit. `sinkOf`
    * gives the sink of the query's columns for the target
    */
  private def writeFolder(path: String, query: Relation, append: Boolean, on: WvletEngine)(
      sinkOf: (Schema, FolderTarget) => WriteSink
  )(using ctx: Context): Unit =
    val writeId         = newWriteId
    var sink: WriteSink = null
    val target          = FolderTarget(
      path,
      writeId,
      append,
      writeEmpty = file => sink.writeFile(file, Iterator.empty),
      durableLocation = on.accelerator.flatMap(_.durableLocation)
    )
    if !isResumed || !target.landed() then
      target.check()
    target.whileAlive() {
      writeFiles(path, target, writeId, query, on) { from =>
        sink = sinkOf(from, target)
        sink
      }
    }
    FolderTarget.deleteAbandoned(target.root) { (location, query) =>
      on.accelerator.exists(a => a.durableLocation.contains(location) && a.isGone(query))
    }

  /**
    * Write the rows of `query`, run on `on`, to files of `target` in one commit. The tasks of a
    * query on a cluster write them, unless a worker doesn't see the target. `sinkOf` gives the sink
    * of the query's columns
    */
  private def writeFiles(
      name: String,
      target: WriteTarget,
      writeId: String,
      query: Relation,
      on: WvletEngine
  )(sinkOf: Schema => WriteSink)(using ctx: Context): Unit =
    ctx.queryProgressMonitor.resumedWrite match
      case Some(w) =>
        goOnWriting(name, target, w, on)(sinkOf)
      case None =>
        startWriting(name, target, writeId, query, on)(sinkOf)

  // Whether another process will go on with the write by its durable query
  private def startedDurable(target: WriteTarget, writeId: String)(query: String)(using
      ctx: Context
  ): Boolean =
    target.resumableAs(query)
    ctx.queryProgressMonitor.durableWriteStarted(query, writeId)

  // Of the write that this statement goes on with, or a new one
  private def newWriteId(using ctx: Context): String =
    ctx.queryProgressMonitor.resumedWrite.fold(ULID.newULIDString)(_.writeId)

  private def isResumed(using ctx: Context): Boolean =
    ctx.queryProgressMonitor.resumedWrite.isDefined

  // A write that ran on a cluster and may have landed must not run here from the start
  private def checkNotResumed()(using Context): Unit =
    if isResumed then
      throw StatusCode
        .QUERY_EXECUTION_FAILURE
        .newException(
          "The write can't go on after the restart, as the cluster's workers can't write its target now: look at the target before running it again"
        )

  // Finish write `w` of an earlier process: run the rest of its query, unless its commit landed
  private def goOnWriting(name: String, target: WriteTarget, w: ResumedWrite, on: WvletEngine)(
      sinkOf: Schema => WriteSink
  )(using ctx: Context): Unit =
    def goOn(): Unit =
      val op = on
        .accelerator
        .flatMap(_.resumed(w.query))
        .getOrElse(
          throw StatusCode
            .QUERY_EXECUTION_FAILURE
            .newException(s"The write to ${name} can't go on: this engine has no cluster")
        )
      op.onDurableStart(startedDurable(target, w.writeId))
      val commit = WriteCommit(w.writeId, target, tasks = 1, isResumed = true)
      try
        target.prepare()
        op.writeRows(sinkOf(op.schema), commit)
        commit.commit()
      finally
        op.close()
        commit.finish()
    // The rows are in the target, so nobody should run the write again
    def closeLanded(): Unit =
      try
        target.close()
      catch
        case NonFatal(e) =>
          warn(s"Failed to clean up after the write to ${name}: ${e.getMessage}")
    if !target.landed() then
      try
        goOn()
      catch
        // The process that started the write was only paused, and finished it meanwhile
        case NonFatal(e) if target.landed() =>
          debug(s"Another process finished the write to ${name}: ${e.getMessage}")
          closeLanded()
    else
      closeLanded()

  end goOnWriting

  private def startWriting(
      name: String,
      target: WriteTarget,
      writeId: String,
      query: Relation,
      on: WvletEngine
  )(sinkOf: Schema => WriteSink)(using ctx: Context): Unit =
    val commit = WriteCommit(writeId, target, tasks = 1)
    // Returns why the query's tasks can't write the rows, if they can't
    def run(tasksWrite: Boolean, placed: Option[String]): Option[WriteFolderMissing] =
      on.runQuery(query) { (op, memory) =>
        val writes =
          op match
            case w: WritingOperator if tasksWrite =>
              w.writePlacement
            case _ =>
              None
        placed.orElse(writes).foreach(ctx.queryProgressMonitor.engineQueryPlaced)
        lazy val planText = op.explain()
        ctx.queryProgressMonitor.engineQueryStarted(planText, memory)
        val sink = sinkOf(op.schema)
        op match
          case w: WritingOperator if tasksWrite =>
            if target.isResumable then
              w.onDurableStart(startedDurable(target, writeId))
            try
              w.writeRows(sink, commit)
              None
            catch
              case e: WriteFolderMissing =>
                Some(e)
          case _ =>
            commit.plan(1)
            commit
              .start(0)
              .foreach { attempt =>
                val rows = Iterator
                  .continually {
                    memory.checkKilled()
                    QueryToken.check()
                    op.next()
                  }
                  .takeWhile(_ != null)
                val files = sink.write(WriteFiles.prefix(writeId, 0, attempt), op.schema, rows)
                commit.complete(0, attempt, files)
              }
            None
      }
    try
      target.prepare()
      run(on.optimizer.isEnabled(Optimization.DistributedWrites), None).foreach { e =>
        warn(s"The coordinator writes ${name}: ${e.getMessage}")
        commit.rerun()
        run(
          tasksWrite = false,
          Option.unless(e.readsHere)(
            s"the cluster, and the coordinator writes the rows: ${e.getMessage}"
          )
        )
      }
      commit.commit()
    finally
      commit.finish()

  end startWriting

  // Every local table folder of the catalog, as a source that has read nothing yet. Paths aren't
  // compared: relative paths, symlinks, and letter case can name one folder in several ways
  private def reopenFolders(): Seq[TableSource] =
    catalog
      .tableNames
      .flatMap(catalog.find)
      .collect { case m: ManagedTable =>
        reopen(m)
      } ++ folderSources.map(p => register(p.reopened))

  // The local folders registered as tables outside the warehouses
  private def folderSources: Seq[ParquetSource] = catalog
    .registeredTables
    .collect {
      case p: ParquetSource
          if !p.isInstanceOf[WarehouseTable] && !p.isRemote && !p.isSingleFile && p.files.isEmpty =>
        p
    }

  // The table as it is now: a write by path may have replaced its columns and constraints
  private def reopen(m: ManagedTable): ManagedTable =
    forgetSpec(m.name)
    register(m.reopened)

  /**
    * `append to '<path>'`: add the query rows to a data file, creating it when it doesn't exist.
    * Rows map to the file's columns by position. CSV / TSV / JSON lines files get the new rows
    * appended as text, leaving the existing rows untouched; Parquet files are rewritten with the
    * new rows cast to the file's column types, through a temporary file. A folder holding an
    * Iceberg table gets the rows, cast to the table's column types, as a new snapshot, when they
    * satisfy the constraints that `create table` kept in the table's properties. A folder of
    * Parquet files gets them in new files, written by the tasks of `folderEngine`'s query
    */
  def appendToFile(path: String, query: Relation, folderEngine: WvletEngine = engine)(using
      Context
  ): Unit =
    if RemoteAccess.isRemote(path) then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"Cannot append to ${RemoteFiles.display(path)}: save the rows to a new file, which " +
            "queries read with the others by a glob"
        )
    if path.toLowerCase.endsWith(".metadata.json") then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Cannot append to the Iceberg metadata file ${path}: append to the table folder instead"
        )
    if TableWriter.isParquetFolder(path) then
      appendToFolder(path, query, folderEngine)
    else
      appendToDataFile(path, query)

  private def appendToFolder(path: String, query: Relation, on: WvletEngine)(using Context): Unit =
    writeFolder(path, query, append = true, on) { (from, target) =>
      if target.adds then
        val schema = unqualified(ParquetSource(path, target.root).schema)
        WriteSink(target.attempts, schema, positionalSources(path, schema, from, Nil).toIndexedSeq)
      else
        checkKeyNames(query)
        WriteSink.of(target.attempts, from, None)
    }
    reopenFolders()

  private def appendToDataFile(path: String, query: Relation)(using Context): Unit =
    checkNotResumed()
    if !IcebergWriter.isTable(path) && !SourceIO.existsFile(path) then
      checkKeyNames(query)
    val result = engine.execute(query)
    if IcebergWriter.isTable(path) then
      // Read from the folder, not the session: it may be no table of this warehouse
      val table    = ManagedTable(path, path)
      val schema   = unqualified(table.schema)
      val sourceOf = positionalSources(path, schema, result.schema, Nil)
      val added    = result
        .batches
        .map(b => castBatch(b, result.schema, schema, sourceOf, nulls(schema)))
      val spec = declaredSpec(table)
      // Before the scan, as it is the version whose rows are checked
      val checked = Option.when(spec.exists(_.uniqueKeys.nonEmpty))(table.read).flatten.toSeq
      checkConstraints(path, schema, added, Seq(table), spec)
      IcebergWriter.append(path, schema, written(added), checked)
    else if !SourceIO.existsFile(path) then
      DataFileWriter.write(path, unqualified(result.schema), written(result.batches))
    else
      DataFileFormat.of(path) match
        case DataFileFormat.Parquet =>
          counted(appendToParquetFile(path, result))
        case format =>
          // The file's column names (JSON keys, CSV header); values keep their query types
          val fileSchema =
            format match
              case DataFileFormat.JsonLines =>
                JsonSource(path, path).schema
              case _ =>
                CsvSource(path, path).schema
          positionalSources(path, fileSchema, result.schema, Nil)
          val names  = fileSchema.names
          val schema = Schema(
            result.schema.fields.zipWithIndex.map((f, i) => f.noQualifier.withName(names(i)))
          )
          DataFileWriter.appendText(path, schema, result.batches)
    end if

  end appendToDataFile

  private def appendToParquetFile(path: String, result: EngineResult): Unit =
    val existing = ParquetSource(path, path)
    val schema   = unqualified(existing.schema)
    val sourceOf = positionalSources(path, schema, result.schema, Nil)
    // Read the whole file before replacing it
    val oldBatches = batchesOf(existing).toIndexedSeq
    val newBatches = result
      .batches
      .map(b => castBatch(b, result.schema, schema, sourceOf, nulls(schema)))
    DataFileWriter.write(path, schema, oldBatches ++ written(newBatches))

  /**
    * `save to <name>`: create or replace the table with the query result. With `ifNotExists` (`save
    * to t if not exists`), an existing table is kept as is
    */
  def saveTo(
      name: String,
      query: Relation,
      ifNotExists: Boolean = false,
      writeEngine: WvletEngine = engine
  )(using Context): TableSource =
    catalog.find(name) match
      case Some(existing) if ifNotExists =>
        existing
      case None if ifNotExists =>
        try
          replaceWith(name, query, writeEngine, mustBeNew = true)
        catch
          // Another command made the table while the query ran
          case e: WvletLangException
              if e.statusCode == StatusCode.COMMIT_CONFLICT &&
                warehouseOf(name).exists(_.exists(name)) =>
            forgetSpec(name)
            register(wh(name).table(name))
      case _ =>
        replaceWith(name, query, writeEngine, mustBeNew = false)

  // Registers warehouse table `name` as it is now, before a write reads its columns and constraints.
  // An Iceberg table that another command dropped is forgotten, as its warehouse has no `refresh`
  private def openTarget(name: String): Unit =
    catalog.find(name) match
      case Some(_: ManagedTable) if warehouseOf(name).exists(!_.exists(name)) =>
        forgetSpec(name)
        catalog.drop(name)
      case _ =>

    for
      case _: WarehouseTable <- catalog.find(name)
      table <- warehouseOf(name).flatMap(_.writeTo(name))
    do
      forgetSpec(name)
      register(table)
      table match
        case m: ManagedTable =>
          // The write's query may read the folder by another name
          val folders = folderSources.filter(p => IcebergRead.isSameFolder(p.path, m.path))
          folders.foreach(p => register(p.reopened))
        case _ =>

  // The versions of warehouse and Iceberg tables that queries on `on` read, recorded as they are planned
  private class Reads(on: WvletEngine):
    private var seen = Vector.empty[TableRead]

    val engine: WvletEngine = on.withTableListener {
      case t: WarehouseTable =>
        synchronized(seen ++= t.read)
      case t: HostedTable =>
        synchronized(seen :+= t.read)
      // A folder read by its path, or one that the profile names
      case p: ParquetSource if !p.isRemote && !p.isSingleFile && p.files.isEmpty =>
        synchronized(seen ++= IcebergRead.ofFolder(p.path))
      case _ =>
    }

    def versions: Seq[TableRead] = synchronized(seen.distinct)

  /** The result of `query` on `on`, and the table versions that it read */
  def executeWithReads(query: Relation, on: WvletEngine)(using
      Context
  ): (EngineResult, Seq[TableRead]) =
    checkNotResumed()
    val reads  = Reads(on)
    val result = reads.engine.execute(query)
    (result, reads.versions)

  private def replaceWith(name: String, query: Relation, on: WvletEngine, mustBeNew: Boolean)(using
      Context
  ): TableSource =
    checkKeyNames(query)
    openTarget(name)
    val existing = catalog.find(name)
    existing.foreach(checkNotView(_, "save to"))
    // Only the warehouse's own tables are replaced there; a table registered from files stays
    // read-only rather than gaining a warehouse table of the same name
    existing.filter(_ => persistent(name)).foreach(t => writable(t, "save to"))
    // A replaced table takes the query's shape, without the declared defaults and constraints
    val props =
      if persistent(name) && specOf(name).isDefined then
        specProperties(None)
      else
        Map.empty[String, String]
    workersWriteTo(name, append = false, on) match
      case Some(w) =>
        val table =
          writeTable(w, name, query, append = false, props, on, mustBeNew)(from =>
            (unqualified(from), from.fields.indices)
          )
        setSpec(name, None)
        register(table)
      case None =>
        val (result, reads) = executeWithReads(query, engine)
        val schema          = unqualified(result.schema)
        val table           =
          if !persistent(name) then
            MemTable(name, schema, result.batches)
          else if mustBeNew then
            wh(name).createWith(name, schema, written(result.batches), props)
          else
            wh(name).replace(name, schema, written(result.batches), props, reads)
        setSpec(name, None)
        register(table)

  end replaceWith

  /**
    * Why the workers of a cluster can't write the rows that `save to`, or with `append`,
    * `append to` without keys, puts into table `name`
    */
  def whyNotOnWorkers(name: String, append: Boolean): Option[String] =
    warehouseOf(name) match
      case Some(w) =>
        w.whyNotOnWorkers(name, append)
          .orElse(
            Option.when(
              append &&
                specOf(name).exists(s =>
                  s.uniqueKeys.nonEmpty || s.columns.exists(c => c.notNull || c.default != null)
                )
            )(s"${name} has constraints or column defaults")
          )
      case None =>
        Some("workers write only L-Store and Iceberg tables, and folders of Parquet files")

  // The warehouse whose table `name` the tasks of `on`'s queries can write
  private def workersWriteTo(name: String, append: Boolean, on: WvletEngine): Option[Warehouse] =
    if (on eq engine) || whyNotOnWorkers(name, append).isDefined then
      None
    else
      warehouseOf(name)

  // Write the rows of `query`, run on `on`, to a warehouse table in one commit. `columnsOf` gives the
  // columns to write, and the query's column that each is read from
  private def writeTable(
      w: Warehouse,
      name: String,
      query: Relation,
      append: Boolean,
      properties: Map[String, String],
      on: WvletEngine,
      mustBeNew: Boolean = false
  )(columnsOf: Schema => (Schema, IndexedSeq[Int]))(using Context): WarehouseTable =
    val writeId = newWriteId
    val reads   = Reads(on)
    val target  = w.writeTarget(name, writeId, append, properties, mustBeNew, () => reads.versions)
    writeFiles(name, target, writeId, query, reads.engine) { from =>
      val (schema, sources) = columnsOf(from)
      target.sink(schema, sources)
    }
    target.table

  /**
    * Write the rows of `query`, run on `on`, in one commit to the table `name` of a catalog that
    * commits its tables itself. `targetOf` gives the target of a write id, and takes what gives,
    * once the query ran, the table versions it read. With `table`, the columns of the table, the
    * rows are arranged and cast as for `append to`
    */
  def writeToTarget(
      name: String,
      query: Relation,
      table: Option[Schema],
      columns: Seq[String],
      on: WvletEngine
  )(targetOf: (String, () => Seq[TableRead]) => SinkTarget)(using Context): Unit =
    val writeId = newWriteId
    val reads   = Reads(on)
    val target  = targetOf(writeId, () => reads.versions)
    writeFiles(name, target, writeId, query, reads.engine) { from =>
      table.map(unqualified) match
        case None =>
          target.sink(unqualified(from), from.fields.indices)
        case Some(schema) =>
          val mapped = appendColumns(name, schema, from, columns)
          target.sink(schema, positionalSources(name, schema, from, mapped).toIndexedSeq)
    }

  /**
    * `append to <name> [(columns)] [on keys]`: insert the query rows into the table, creating the
    * table when it doesn't exist. Rows map to the table columns by name, or to `columns` in order
    * when given (other columns get their declared default, or NULL), and are cast to the column
    * types. Rows violating the table's NOT NULL or unique constraints fail the append.
    *
    * With `keys`, the append is an insert-or-update (SQL MERGE): query columns map to table columns
    * by name, a row whose non-NULL key values match existing rows updates their mapped columns, and
    * the other rows insert
    */
  def appendTo(
      name: String,
      query: Relation,
      columns: Seq[String] = Nil,
      keys: Seq[String] = Nil,
      writeEngine: WvletEngine = engine
  )(using Context): TableSource =
    openTarget(name)
    if catalog.find(name).isEmpty then
      checkKeyNames(query)
    val warehouse =
      if keys.isEmpty then
        workersWriteTo(name, append = true, writeEngine)
      else
        None
    (warehouse, catalog.find(name)) match
      case (Some(w), None) =>
        register(
          writeTable(w, name, query, append = false, Map.empty, writeEngine, mustBeNew = true)(
            from => (unqualified(from), from.fields.indices)
          )
        )
      case (Some(w), Some(target)) =>
        val schema = unqualified(writable(target, "append to").schema)
        register(
          writeTable(w, name, query, append = true, Map.empty, writeEngine) { from =>
            val mapped = appendColumns(name, schema, from, columns)
            (schema, positionalSources(name, schema, from, mapped).toIndexedSeq)
          }
        )
      case _ =>
        val (result, reads) = executeWithReads(query, engine)
        appendResult(name, result, columns, keys, reads)

  end appendTo

  private def appendResult(
      name: String,
      result: EngineResult,
      columns: Seq[String],
      keys: Seq[String],
      reads: Seq[TableRead]
  ): TableSource =
    catalog.find(name) match
      case None if persistent(name) =>
        register(wh(name).createWith(name, unqualified(result.schema), written(result.batches)))
      case None =>
        register(MemTable(name, unqualified(result.schema), result.batches))
      case Some(target) =>
        writable(target, "append to") match
          case m: WarehouseTable =>
            counted(appendToWarehouse(name, m, result, columns, keys, reads))
          case table =>
            appendToMemory(name, table, result, columns, keys)

  /**
    * The rows of `result` for a table of a catalog that commits them itself. With `table`, the
    * columns of table `name`, they are arranged and cast as for `append to`
    */
  def rowsFor(
      name: String,
      result: EngineResult,
      table: Option[Schema] = None,
      columns: Seq[String] = Nil
  ): (Schema, Seq[Batch]) =
    table.map(unqualified) match
      case None =>
        (unqualified(result.schema), written(result.batches))
      case Some(schema) =>
        val sourceOf = positionalSources(
          name,
          schema,
          result.schema,
          appendColumns(name, schema, result.schema, columns)
        )
        val rows = result
          .batches
          .map(b => castBatch(b, result.schema, schema, sourceOf, nulls(schema)))
        (schema, written(rows))

  private def appendToMemory(
      name: String,
      table: TableSource,
      result: EngineResult,
      columns: Seq[String],
      keys: Seq[String]
  ): TableSource =
    val schema   = table.schema
    val defaults = defaultsOf(name, schema)
    if keys.isEmpty then
      val sourceOf = positionalSources(
        name,
        schema,
        result.schema,
        appendColumns(name, schema, result.schema, columns)
      )
      val added = result.batches.map(b => castBatch(b, result.schema, schema, sourceOf, defaults))
      checkConstraints(name, schema, added, Seq(table))
      register(MemTable(table.name, schema, batchesOf(table) ++ added))
    else
      val batches = Seq(
        toBatch(schema, upsert(name, schema, table, result, columns, keys, defaults))
      )
      checkConstraints(name, schema, batches)
      register(MemTable(table.name, schema, batches))

  /**
    * `delete`: remove the rows of the table that satisfy the filters of `input` (all rows when it
    * has none). `input` is the delete's input relation: filters over a single table scan
    */
  def delete(name: String, input: Relation)(using Context): TableSource =
    // The queries of one delete read one current time
    QueryClock.at(QueryClock.micros())(deleteRows(name, input))

  private def deleteRows(name: String, input: Relation)(using Context): TableSource =
    openTarget(name)
    val table         = writable(catalog.get(name), "delete")
    val (scan, conds) = deleteInput(input)
    table match
      case m: WarehouseTable if conds.isEmpty =>
        register(wh(name).removeRows(name, unqualified(m.schema)))
      case m: WarehouseTable =>
        counted(
          deleteFromWarehouse(name, m, scan, conds.reduce((a, b) => And(a, b, NoSpan))),
          summon[Context].queryProgressMonitor.resources
        )
      case _ =>
        val kept =
          conds match
            case Nil =>
              Nil
            case _ =>
              val cond = conds.reduce((a, b) => And(a, b, NoSpan))
              engine.execute(Filter(scan, keepRows(cond), NoSpan)).batches
        register(MemTable(table.name, table.schema, kept))

  /**
    * `update`: assigns `assignments` in the rows of an in-memory table that satisfy the filters of
    * `input` (every row when it has none), a chain of filters over the table as in [[delete]]. The
    * assigned expressions read the row as it was before the update
    */
  def update(name: String, input: Relation, assignments: Seq[UpdateAssignment])(using
      Context
  ): TableSource =
    val table =
      writable(catalog.get(name), "update") match
        case m: MemTable =>
          m
        case other =>
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"update of the stored table ${name} is not supported by the wvlet engine yet: use " +
                s"append to ${name} on <key> when matched then update ..."
            )
    val schema  = unqualified(table.schema)
    val targets = assignments.map(_.target.leafName)
    requireColumns(name, schema, targets)
    targets
      .groupBy(_.toLowerCase)
      .collectFirst {
        case (_, ts) if ts.size > 1 =>
          throw StatusCode
            .SYNTAX_ERROR
            .newException(s"Column ${ts.head} is assigned twice in an update of ${name}")
      }
    val (scan, conds) = deleteInput(input)
    val matched = matching(conds.reduceOption(And(_, _, NoSpan)).getOrElse(TrueLiteral(NoSpan)))
    val flagged = UnquotedIdentifier("__wv_matched", NoSpan)
    // The filter runs once per row, and values are computed only for the matching rows, so that
    // others can't fail the update
    val withFlag = AddColumnsToRelation(scan, List(SingleColumn(flagged, matched, NoSpan)), NoSpan)
    val values   = assignments
      .zipWithIndex
      .map { (a, i) =>
        val v = CaseExpr(None, List(WhenClause(flagged, a.expr, NoSpan)), None, NoSpan)
        SingleColumn(UnquotedIdentifier(s"__wv_set_${i}", NoSpan), v, NoSpan)
      }
    val result  = engine.execute(AddColumnsToRelation(withFlag, values.toList, NoSpan))
    val flag    = schema.size
    val sources = targets.map(indexOfColumn(schema.names, _))
    val rows    =
      result
        .rows
        .map { r =>
          val row = r.take(schema.size).toArray[Any]
          if r(flag) == true then
            sources
              .zipWithIndex
              .foreach { (c, i) =>
                val from = flag + 1 + i
                row(c) = stored(r(from), result.schema(from).ptype, schema(c).ptype)
              }
          row
        }
        .toIndexedSeq
    val batches = Seq(toBatch(schema, rows))
    checkConstraints(name, schema, batches)
    register(MemTable(table.name, schema, batches))

  end update

  /**
    * Applies the change of an incremental model to its warehouse table: each row of `deletes`
    * removes that many copies, matched by the whole row (NULL matches NULL), by rewriting only the
    * files that hold them, and `inserts` are added in the same commit. Both are in `from`, the
    * shape of the model's query, and are cast to the table's columns by position. A delete of more
    * copies than the table holds means the change is wrong: it fails before writing anything. With
    * `keys` (column names of the table), a delete removes the row of its key instead, reading only
    * the files whose statistics may hold a changed key ([[KeyedDeletes]])
    */
  def applyChanges(
      name: String,
      from: Schema,
      inserts: Seq[Batch],
      deletes: Seq[(ZSet.Row, Long)],
      keys: Seq[String] = Nil
  ): TableSource = counted(changed(name, from, inserts, deletes, keys))

  private def changed(
      name: String,
      from: Schema,
      inserts: Seq[Batch],
      deletes: Seq[(ZSet.Row, Long)],
      keys: Seq[String]
  ): TableSource =
    openTarget(name)
    val table =
      writable(catalog.get(name), "apply changes to") match
        case m: WarehouseTable =>
          m
        case other =>
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(s"Incremental changes apply only to L-Store tables, not ${other.name}")
    val schema                        = unqualified(table.schema)
    val sourceOf                      = positionalSources(name, schema, from, Nil)
    def cast(row: ZSet.Row): ZSet.Row =
      IndexedSeq.tabulate(schema.size) { i =>
        val src = sourceOf(i)
        if from(src).ptype == schema(i).ptype then
          row(src)
        else
          stored(row(src), from(src).ptype, schema(i).ptype)
      }
    if keys.nonEmpty then
      applyByKey(
        name,
        schema,
        inserts.map(b => castBatch(b, from, schema, sourceOf, nulls(schema))),
        deletes.flatMap((r, n) => Seq.fill(n.toInt)(cast(r))),
        keys
      )
    else
      val added = inserts
        .filter(_.size > 0)
        .map(b => castBatch(b, from, schema, sourceOf, nulls(schema)))
      // Replacing no files would add no rows
      val removed = deletes.filter(_._2 > 0)
      if removed.nonEmpty then
        val pending        = RowDeletes(removed.map((r, n) => cast(r) -> n))
        val listed         = wh(name).readNow(name).toSeq
        val (parts, close) = wh(name).parts(name, schema, reads = listed)
        try
          val touched =
            parts
              .iterator
              .takeWhile(_ => !pending.isDone)
              .flatMap { part =>
                rewritten(part) { rows =>
                  pending.deleteFrom(rows).map(kept => part.filePath -> kept.map(rows))
                }
              }
              .toList
          if !pending.isDone then
            val (row, n) = pending.remaining.head
            throw StatusCode
              .UNEXPECTED_STATE
              .newException(
                s"The incremental change of ${name} deletes ${n} more copies of row " +
                  s"(${row.mkString(", ")}) than the table holds: rebuild it with --full-refresh"
              )
          register(
            wh(name).replaceFiles(
              name,
              schema,
              touched.map(_._1),
              ZSet.batchOf(schema, touched.flatMap(_._2)) +: written(added),
              reads = listed
            )
          )
        finally
          close()
        end try
      else if added.isEmpty then
        catalog.get(name)
      else
        register(wh(name).append(name, schema, written(added)))
      end if
    end if

  end changed

  private def applyByKey(
      name: String,
      schema: Schema,
      inserts: Seq[Batch],
      deletes: Seq[ZSet.Row],
      keys: Seq[String]
  ): TableSource =
    val keyIdx =
      keys
        .map { k =>
          val i = schema.fields.indexWhere(_.name.equalsIgnoreCase(k))
          if i < 0 then
            throw StatusCode
              .COLUMN_NOT_FOUND
              .newException(s"Key column ${k} is not found in ${name}")
          i
        }
        .toIndexedSeq
    val added = inserts.filter(_.size > 0)
    val apply = KeyedDeletes(keyIdx, deletes, ZSet.rowsOf(added).toSeq)
    // Statistics skip the files whose key columns can't hold a changed key; a column with a NULL
    // key value can't be narrowed by a range
    val keyFilter = apply
      .keyValues
      .zip(keyIdx)
      .flatMap { (values, i) =>
        if values.exists(_ == null) then
          None
        else
          ScanFilters.valuesFilter(schema(i).name, schema(i).ptype, values)
      }
      .reduceOption(_ && _)
      .filter(_ => catalogPruning)
    def failed(msg: String): Nothing =
      throw StatusCode
        .UNEXPECTED_STATE
        .newException(s"The incremental change of ${name} ${msg}: rebuild it with --full-refresh")
    // A repeated key fails without reading the table
    apply.failure.filter(_ => apply.repeated).foreach(failed)
    if deletes.isEmpty && added.isEmpty then
      catalog.get(name)
    else
      val listed         = wh(name).readNow(name).toSeq
      val (parts, close) = wh(name).parts(name, schema, keyFilter, listed)
      try
        val touched = parts.flatMap { part =>
          rewritten(part) { rows =>
            apply.deleteFrom(rows).map(kept => part.filePath -> kept.map(rows))
          }
        }
        apply.failure.foreach(failed)
        val newKeys = InsertedKeys(keyIdx.map(schema(_).name), apply.newKeys)
        if touched.isEmpty then
          if added.isEmpty then
            catalog.get(name)
          else
            register(
              wh(name).insertUnmatched(
                name,
                schema,
                written(added),
                keyFilter,
                listed,
                Some(newKeys)
              )
            )
        else
          register(
            wh(name).replaceFiles(
              name,
              schema,
              touched.map(_._1),
              ZSet.batchOf(schema, touched.flatMap(_._2)) +: written(added),
              keyFilter,
              listed,
              Some(newKeys)
            )
          )
      finally
        close()
      end try
    end if

  end applyByKey

  /**
    * `alter table` / `reshape`: apply the operations in order. On a warehouse table, operations
    * Iceberg makes without rewriting data (adding a nullable column without a default, dropping,
    * renaming, widening a type, dropping NOT NULL, defaults) commit metadata only; others (a new
    * column with a default or NOT NULL, a narrowing type change) rewrite the table in one snapshot
    */
  def alterTable(name: String, ops: Seq[AlterOp]): TableSource = counted(alter(name, ops))

  private def alter(name: String, ops: Seq[AlterOp]): TableSource =
    openTarget(name)
    val table = writable(catalog.get(name), "alter")
    ops.collectFirst { case AlterOp.RenameTable(to) =>
      to
    } match
      case Some(to) =>
        if ops.size > 1 then
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException("Renaming a table can't be combined with other changes")
        renameTable(name, table, to)
      case None =>
        val before = unqualified(table.schema)
        val cached = specOf(name)
        // A spec that doesn't match the columns is ignored, as defaultsOf and checkConstraints do
        val spec0 = cached.filter(_.columns.size == before.size)
        // The new schema, spec, and how to compute each new column from the old row
        var columns: IndexedSeq[AlteredColumn] = before
          .fields
          .zipWithIndex
          .map((f, i) =>
            AlteredColumn(
              f.name,
              f.ptype,
              Some(i),
              spec0.map(_.columns(i).default).orNull,
              spec0.exists(_.columns(i).notNull)
            )
          )
        var uniqueKeys = spec0.map(_.uniqueKeys).getOrElse(Nil)
        // Whether the warehouse table needs its rows rewritten
        var rewrite                 = false
        def find(c: String): Int    = columns.indexWhere(_.name.equalsIgnoreCase(c))
        def require(c: String): Int =
          val i = find(c)
          if i < 0 then
            throw StatusCode.COLUMN_NOT_FOUND.newException(s"Column ${c} is not found in ${name}")
          i
        val changes = List.newBuilder[TableAlteration]
        ops.foreach {
          case AlterOp.AddColumn(c, ifNotExists) =>
            if find(c.name) >= 0 then
              if !ifNotExists then
                throw StatusCode
                  .INVALID_ARGUMENT
                  .newException(s"Column ${c.name} already exists in ${name}")
            else
              columns :+= AlteredColumn(c.name, c.ptype, None, c.default, c.notNull)
              if c.default != null || c.notNull then
                rewrite = true
              else
                changes += TableAlteration.AddColumn(Field(c.name, c.ptype))
          case AlterOp.DropColumn(c, ifExists) =>
            val i = find(c)
            if i < 0 then
              if !ifExists then
                require(c)
            else
              if columns.size == 1 then
                throw StatusCode
                  .INVALID_ARGUMENT
                  .newException(s"Cannot drop ${c}, the only column of ${name}")
              if uniqueKeys.exists(_.exists(_.equalsIgnoreCase(c))) then
                throw StatusCode
                  .INVALID_ARGUMENT
                  .newException(s"Cannot drop ${c}: it is in a primary key or unique constraint")
              changes += TableAlteration.DropColumn(columns(i).name)
              columns = columns.patch(i, Nil, 1)
          case AlterOp.RenameColumn(from, to, ifExists) =>
            val i = find(from)
            if i < 0 then
              if !ifExists then
                require(from)
            else
              if find(to) >= 0 && !to.equalsIgnoreCase(from) then
                throw StatusCode
                  .INVALID_ARGUMENT
                  .newException(s"Column ${to} already exists in ${name}")
              val old = columns(i).name
              columns = columns.updated(i, columns(i).copy(name = to))
              uniqueKeys = uniqueKeys.map(
                _.map(k =>
                  if k.equalsIgnoreCase(old) then
                    to
                  else
                    k
                )
              )
              changes += TableAlteration.RenameColumn(old, to)
          case AlterOp.SetType(c, ptype) =>
            val i    = require(c)
            val from = columns(i).ptype
            if from != ptype then
              // The default takes the new type too
              columns = columns.updated(
                i,
                columns(i).copy(ptype = ptype, default = stored(columns(i).default, from, ptype))
              )
              if canWiden(from, ptype) then
                changes += TableAlteration.WidenColumn(columns(i).name, ptype)
              else
                rewrite = true
          case AlterOp.SetNotNull(c) =>
            val i = require(c)
            columns = columns.updated(i, columns(i).copy(notNull = true))
          case AlterOp.DropNotNull(c) =>
            val i = require(c)
            columns = columns.updated(i, columns(i).copy(notNull = false))
          case AlterOp.SetDefault(c, v, vtype) =>
            val i = require(c)
            columns = columns.updated(
              i,
              columns(i).copy(default = stored(v, vtype, columns(i).ptype))
            )
          case AlterOp.DropDefault(c) =>
            val i = require(c)
            columns = columns.updated(i, columns(i).copy(default = null))
          case AlterOp.RenameTable(_) =>
        }
        checkDefaults(columns.map(c => ColumnSpec(c.name, c.ptype, c.default)))
        val schema  = Schema(columns.map(c => Field(c.name, c.ptype)))
        val hasSpec = columns.exists(c => c.notNull || c.default != null) || uniqueKeys.nonEmpty
        val spec    =
          Option.when(hasSpec)(
            TableSpec(
              columns.map(c => ColumnSpec(c.name, c.ptype, c.default, c.notNull)),
              uniqueKeys
            )
          )
        val reads =
          table match
            case m: WarehouseTable =>
              m.read.toSeq
            case _ =>
              Nil
        // The rows in the new shape, computed only when they are rewritten
        def rows(memory: MemoryContext = MemoryContext.current): Seq[Batch] = batchesOf(
          table,
          memory
        ).map { b =>
          val cols = columns.map { c =>
            c.from match
              case Some(i) if before(i).ptype == c.ptype =>
                b.column(i)
              case Some(i) =>
                val out = VecBuilder(c.ptype, b.size)
                var r   = 0
                while r < b.size do
                  out.add(stored(b.column(i).get(r), before(i).ptype, c.ptype))
                  r += 1
                out.result()
              case None if c.default == null =>
                Vec.nullVec(c.ptype, b.size)
              case None =>
                val out = VecBuilder(c.ptype, b.size)
                var r   = 0
                while r < b.size do
                  out.add(c.default)
                  r += 1
                out.result()
          }
          Batch(cols.toArray, b.size)
        }
        // checkConstraints reads the new spec; a failed check or commit restores the old one
        setSpec(name, spec)
        try
          table match
            case m: WarehouseTable =>
              if rewrite then
                val batches = rows()
                checkConstraints(name, schema, batches)
                register(wh(name).rewrite(name, schema, batches, specProperties(spec), reads))
              else
                if columns.exists(c =>
                    c.notNull && !c.from.exists(i => spec0.exists(_.columns(i).notNull))
                  )
                then
                  val memory = MemoryContext.current.child()
                  checkConstraints(name, schema, rows(memory))
                  memory.release()
                register(
                  wh(name).alter(
                    name,
                    changes.result() :+
                      TableAlteration.SetProperty(SpecProperty, spec.map(specToJson).getOrElse("")),
                    () => rows(),
                    rewriteFiles =
                      !engine.optimizer.isEnabled(Optimization.LogMetadataSchemaChanges),
                    reads = reads
                  )
                )
            case _ =>
              val batches = rows()
              checkConstraints(name, schema, batches)
              register(MemTable(table.name, schema, batches))
        catch
          case e: Throwable =>
            setSpec(name, cached)
            throw e
        end try
    end match

  end alter

  private def renameTable(name: String, table: TableSource, to: String): TableSource =
    table match
      case _ if catalog.find(to).isDefined =>
        throw StatusCode.TABLE_ALREADY_EXISTS.newException(s"Table ${to} already exists")
      case _: WarehouseTable =>
        // The spec property moves with the table's metadata
        val spec    = specOf(name)
        val renamed = wh(name).rename(name, to)
        catalog.drop(name)
        specsLock.synchronized(specs.remove(name.toLowerCase))
        setSpec(to, spec)
        register(renamed)
      case _ =>
        val spec = specOf(name)
        catalog.drop(name)
        specsLock.synchronized(specs.remove(name.toLowerCase))
        setSpec(to, spec)
        register(MemTable(to, table.schema, batchesOf(table)))

  // The rows whose condition is TRUE
  private def matching(cond: Expression): Expression = FunctionApply(
    UnquotedIdentifier("coalesce", NoSpan),
    List(
      FunctionArg(None, cond, span = NoSpan),
      FunctionArg(None, FalseLiteral(NoSpan), span = NoSpan)
    ),
    None,
    span = NoSpan
  )

  // Keep the rows whose condition is not TRUE: false and NULL rows survive, as in SQL
  private def keepRows(cond: Expression): Expression = Not(matching(cond), NoSpan)

  /**
    * A copy-on-write delete: only the data files holding deleted rows are rewritten (with their
    * other rows), in one snapshot that removes them
    */
  private def deleteFromWarehouse(
      name: String,
      table: WarehouseTable,
      scan: Relation,
      cond: Expression
  )(using Context): TableSource =
    val schema = unqualified(table.schema)
    // The files are chosen, probed, and rewritten by queries of their own, which would each draw
    // other values of random()
    val drawsOnce = Binder.callsVolatile(cond)
    val filter    =
      if drawsOnce then
        None
      else
        statisticsFilter(table.name, Filter(scan, cond, NoSpan))
    // A subquery reads the registered version of this table, so its files must be of that one
    val subquery       = Planner.hasSubquery(cond)
    val reads          = table.read.filter(_ => subquery).toSeq
    val listed         = reads ++ wh(name).readNow(name)
    val (parts, close) = wh(name).parts(name, schema, filter, listed)
    // The rows of one file go by a name of their own, so that a subquery still reads all of them
    val rows =
      if subquery || drawsOnce then
        val leaf =
          scan match
            case t: TableScan =>
              t.name.name
            case t: TableRef =>
              t.name.leafName
            case _ =>
              name.split("\\.").last
        val part = TableRef(UnquotedIdentifier(PartName, NoSpan), NoSpan)
        AliasedRelation(part, UnquotedIdentifier(leaf, NoSpan), None, NoSpan)
      else
        scan
    def catalogOf(part: TableSource) =
      if subquery then
        catalog.overlay(PartName, part)
      else
        catalog.overlay(part)
    def probedFiles = parts.flatMap { part =>
      val onPart = engine.withCatalog(catalogOf(part))
      // A probe for one matching row: the condition goes down to the file scan, so statistics
      // skip files and row groups without a match, and only touched files are read in full
      val probe = Limit(Filter(rows, cond, NoSpan), LongLiteral(1, "1", NoSpan), NoSpan)
      try
        if onPart.execute(probe).numRows == 0 then
          None
        else
          val kept = onPart.execute(Filter(rows, keepRows(cond), NoSpan)).batches
          Some(part.filePath -> held(kept))
      finally part.close()
    }
    try
      val touched =
        if drawsOnce then
          filesWithoutMatches(schema, parts, rows, cond)
        else
          probedFiles
      if touched.isEmpty then
        wh(name).changedNothing(name, filter)
        table
      else
        register(
          wh(name).replaceFiles(
            name,
            schema,
            touched.map(_._1),
            touched
              .flatMap(_._2)
              .map(b => castBatch(b, schema, schema, identityOf(schema), nulls(schema))),
            filter,
            listed
          )
        )
    finally
      close()
    end try

  end deleteFromWarehouse

  /**
    * The files of `parts` that hold a row for which `cond` is true, with their other rows. One
    * query over the rows of all files ([[PartName]]) evaluates `cond`, so once per row, and its
    * subqueries once
    */
  private def filesWithoutMatches(
      schema: Schema,
      parts: Seq[WarehousePart],
      rows: Relation,
      cond: Expression
  )(using Context): Seq[(String, Seq[Batch])] =
    val pos     = "__wv_delete_pos"
    val batches = parts.map(p =>
      try batchesOf(p)
      finally p.close()
    )
    val numbered = batches.flatten
    val starts   = numbered.scanLeft(0L)(_ + _.size)
    val all      = MemTable(
      PartName,
      Schema(schema.fields :+ Field(pos, PType.Int64)),
      numbered
        .zip(starts)
        .map((b, start) =>
          Batch(b.columns :+ LongVec(PType.Int64, Array.tabulate(b.size)(start + _), null), b.size)
        )
    )
    val matches = Project(
      Filter(rows, cond, NoSpan),
      List(SingleColumn(NameExpr.EmptyName, UnquotedIdentifier(pos, NoSpan), NoSpan)),
      NoSpan
    )
    val deleted = mutable.TreeSet.empty[Long]
    engine
      .withCatalog(catalog.overlay(PartName, all))
      .execute(matches)
      .rows
      .foreach(r => deleted += r(0).asInstanceOf[Long])
    val startOf = starts.iterator
    parts
      .zip(batches)
      .flatMap { (part, bs) =>
        val masks = bs.map { b =>
          val start = startOf.next()
          val keep  = Array.fill(b.size)(true)
          deleted.range(start, start + b.size).foreach(p => keep((p - start).toInt) = false)
          keep
        }
        Option.when(masks.exists(_.contains(false)))(
          part.filePath -> bs.zip(masks).map(_.filter(_))
        )
      }

  end filesWithoutMatches

  private def catalogPruning: Boolean = engine.optimizer.isEnabled(Optimization.LogCatalogPruning)

  /**
    * The row-group filter the engine gives the one scan of table `target` under `rel` (a filter
    * over the table's scan), for a warehouse to skip files and narrow a rewrite's conflict check by
    * its file statistics (`log_catalog_pruning`). None when the plan scans the table more than
    * once, as a filter of another scan isn't implied by the rows the statement changes
    */
  private def statisticsFilter(target: String, rel: Relation)(using
      Context
  ): Option[ParquetFilter] =
    def scans(p: RuntimePlan): Seq[RuntimePlan.Scan] =
      p match
        case s: RuntimePlan.Scan if s.source.name.equalsIgnoreCase(target) =>
          Seq(s)
        case other =>
          other.children.flatMap(scans)
    if !catalogPruning then
      None
    else
      try
        scans(engine.runtimePlan(rel)) match
          case Seq(s) =>
            s.filter
          case _ =>
            None
      catch
        case NonFatal(_) =>
          None

  private def identityOf(schema: Schema): Array[Int] = Array.tabulate(schema.size)(identity)

  private def nulls(schema: Schema): IndexedSeq[Any] = IndexedSeq.fill(schema.size)(null)

  /**
    * `append to` a warehouse table: a plain append adds a snapshot; a keyed append rewrites only
    * the data files with matching keys, and adds the other rows, in one snapshot
    */
  private def appendToWarehouse(
      name: String,
      table: WarehouseTable,
      result: EngineResult,
      columns: Seq[String],
      keys: Seq[String],
      reads: Seq[TableRead]
  ): TableSource =
    val schema   = unqualified(table.schema)
    val defaults = defaultsOf(name, schema)
    if keys.isEmpty then
      val sourceOf = positionalSources(
        name,
        schema,
        result.schema,
        appendColumns(name, schema, result.schema, columns)
      )
      val added = result.batches.map(b => castBatch(b, result.schema, schema, sourceOf, defaults))
      // Before the scan, as it is the version whose rows are checked
      val checked = Option.when(hasUniqueKeys(name))(table.read).flatten.toSeq
      checkConstraints(name, schema, added, Seq(table))
      declaredKeyFilters(name, schema, added) match
        case Nil =>
          register(wh(name).append(name, schema, written(added)))
        case filters =>
          register(wh(name).appendUnique(name, schema, written(added), filters, checked))
    else
      val m        = mergeInput(name, schema, result, columns, keys, defaults)
      val keyNames = m.keyIdx.map(schema(_).name)
      val keySet   = keyed(m.incoming.map(m.valuesOf))
      // Statistics skip the files whose key columns can't hold an incoming key
      val keyFilter = keyNames
        .indices
        .flatMap { k =>
          val f = schema(m.keyIdx(k))
          ScanFilters.valuesFilter(f.name, f.ptype, keySet.valuesIterator.map(_(k)).toSeq)
        }
        .reduceOption(_ && _)
      val catalogFilter  = keyFilter.filter(_ => catalogPruning && !hasOtherKeys(name, keys))
      val listed         = reads ++ wh(name).readNow(name)
      val (parts, close) = wh(name).parts(name, schema, catalogFilter, listed)
      try
        val matched = mutable.HashSet.empty[Seq[Any]]
        // Files with a matching key are read in full and rewritten with the updates
        val touched = parts.flatMap { part =>
          val partKeys =
            part
              .scan(ScanSpec(columns = Some(keyNames), filter = keyFilter))
              .flatMap(b =>
                Iterator
                  .range(0, b.size)
                  .map(i => keyNames.indices.map(k => Doubles.boxedKey(b.column(k).get(i))))
              )
              .filter(keySet.contains)
              .toSet
          if partKeys.isEmpty then
            None
          else
            matched ++= partKeys
            val rows = mutable.ArrayBuffer.empty[Array[Any]]
            batchesOf(part).foreach(b => Iterator.range(0, b.size).foreach(i => rows += b.row(i)))
            Some(part.filePath -> applyUpdates(rows, m))
        }
        val inserted = m.incoming.filter(r => m.keyOf(r).forall(k => !matched.contains(k)))
        val written  =
          touched.map(t => toBatch(schema, t._2.toIndexedSeq)) ++
            Option.when(inserted.nonEmpty)(toBatch(schema, inserted))
        val newKeys  = InsertedKeys(keyNames, keyed(inserted.map(m.valuesOf)).values.toSet)
        val replaced = touched.map(_._1).toSet
        checkConstraints(name, schema, written, parts.filterNot(p => replaced.contains(p.filePath)))
        if touched.isEmpty && inserted.isEmpty then
          table
        else if touched.isEmpty then
          register(
            wh(name).insertUnmatched(name, schema, written, catalogFilter, listed, Some(newKeys))
          )
        else
          register(
            wh(name).replaceFiles(
              name,
              schema,
              touched.map(_._1),
              written,
              catalogFilter,
              listed,
              Some(newKeys)
            )
          )
      finally
        close()
      end try
    end if

  end appendToWarehouse

  /**
    * `append to <name> on keys when ...`: a merge (SQL MERGE INTO). Each clause applies, in order,
    * to the first pair of a table row and an incoming row (`matched`), an incoming row with a new
    * key (`unmatched`), or a table row no incoming row has (`missing`) its condition holds for. A
    * warehouse table rewrites only the files holding a changed row, and reads only the files that
    * may hold an incoming key unless a `missing` clause needs them all. `alias` is the name the
    * clauses use for the table row
    */
  def mergeInto(
      name: String,
      alias: String,
      query: Relation,
      keys: Seq[String],
      clauses: Seq[MergeClause]
  )(using Context): TableSource =
    openTarget(name)
    val table = writable(
      catalog
        .find(name)
        .getOrElse(
          throw StatusCode
            .TABLE_NOT_FOUND
            .newException(s"Table ${name} is not found: a merge with when clauses needs the table")
        ),
      "append to"
    )
    val (result, reads) = executeWithReads(query, engine)
    counted(
      merge(name, alias, table, result, reads, keys, clauses),
      summon[Context].queryProgressMonitor.resources
    )

  end mergeInto

  private def merge(
      name: String,
      alias: String,
      table: TableSource,
      result: EngineResult,
      reads: Seq[TableRead],
      keys: Seq[String],
      clauses: Seq[MergeClause]
  )(using Context): TableSource =
    val schema   = unqualified(table.schema)
    val defaults = defaultsOf(name, schema)
    val keyIdx   = keys.map { k =>
      val i = indexOfColumn(schema.names, k)
      if i < 0 || indexOfColumn(result.schema.names, k) < 0 then
        throw StatusCode.SYNTAX_ERROR.newException(s"Key column(s) ${k} not found in table ${name}")
      i
    }
    val allRows = clauses.exists(_.kind == MergeKind.Missing)
    // The incoming keys in the table's key types; NULL keys never match
    val keySet =
      val src = keys.map(indexOfColumn(result.schema.names, _))
      keyed(
        result
          .rows
          .map(r =>
            keyIdx
              .indices
              .map(k =>
                ValueOps.cast(r(src(k)), result.schema(src(k)).ptype, schema(keyIdx(k)).ptype)
              )
          )
      )
    table match
      case m: WarehouseTable =>
        val keyNames  = keyIdx.map(schema(_).name)
        val keyFilter =
          if allRows then
            None
          else
            keyNames
              .indices
              .flatMap { k =>
                val f = schema(keyIdx(k))
                ScanFilters.valuesFilter(f.name, f.ptype, keySet.valuesIterator.map(_(k)).toSeq)
              }
              .reduceOption(_ && _)
        val movesKeys = clauses.exists(c =>
          c.kind != MergeKind.Unmatched &&
            c.action.assignments.exists(a => indexOfColumn(keyNames, a.target.leafName) >= 0)
        )
        val catalogFilter = keyFilter.filter(_ =>
          catalogPruning && !hasOtherKeys(name, keys) && !(movesKeys && hasUniqueKeys(name))
        )
        // A clause's subquery may read this table too
        val clauseReads    = m.read.filter(_ => clauses.exists(Planner.hasSubquery))
        val listed         = reads ++ clauseReads ++ wh(name).readNow(name)
        val (parts, close) = wh(name).parts(name, schema, catalogFilter, listed)
        try
          val candidates = parts.filter { part =>
            allRows ||
            part
              .scan(ScanSpec(columns = Some(keyNames), filter = keyFilter))
              .exists(b =>
                Iterator
                  .range(0, b.size)
                  .exists(i =>
                    keySet.contains(keyNames.indices.map(k => Doubles.boxedKey(b.column(k).get(i))))
                  )
              )
          }
          val groups = candidates.map { part =>
            val rows = mutable.ArrayBuffer.empty[Array[Any]]
            batchesOf(part).foreach(b => Iterator.range(0, b.size).foreach(i => rows += b.row(i)))
            rows
          }
          val (changed, inserted) = mergeRows(
            name,
            alias,
            schema,
            defaults,
            result,
            groups,
            keys,
            clauses
          )
          def keyOf(r: Array[Any]): IndexedSeq[Any] = keyIdx.map(r(_)).toIndexedSeq
          val newKeys                               =
            Option.when(inserted.nonEmpty) {
              val insertsByName = clauses.forall(c =>
                c.kind != MergeKind.Unmatched || c.action.assignments.isEmpty
              )
              val values =
                if insertsByName then
                  keyed(inserted.map(keyOf)).values
                else
                  // A row may get another key than the incoming one that the table didn't have
                  (keySet -- groups.iterator.flatten.map(r => comparable(keyOf(r)))).values
              InsertedKeys(keyNames, values.toSet)
            }
          val touched = changed.keys.toSeq.sorted
          val written =
            touched.map(g => toBatch(schema, changed(g))) ++
              Option.when(inserted.nonEmpty)(toBatch(schema, inserted))
          def check(all: Seq[WarehousePart]): Unit =
            val replaced = touched.map(candidates(_).filePath).toSet
            checkConstraints(
              name,
              schema,
              written,
              all.filterNot(p => replaced.contains(p.filePath))
            )
          // An insert may give a row another key than the incoming one, which `parts` may not hold
          val commitFilter = catalogFilter.filterNot(_ =>
            hasUniqueKeys(name) &&
              inserted.exists { r =>
                val key = keyOf(r)
                !key.contains(null) && !keySet.contains(comparable(key))
              }
          )
          if commitFilter == catalogFilter then
            check(parts)
          else
            val (all, closeAll) = wh(name).parts(name, schema, None, listed)
            try check(all)
            finally closeAll()
          if touched.isEmpty && inserted.isEmpty then
            if allRows || keySet.nonEmpty then
              wh(name).changedNothing(name, catalogFilter)
            table
          else if touched.isEmpty then
            register(wh(name).insertUnmatched(name, schema, written, commitFilter, listed, newKeys))
          else
            register(
              wh(name).replaceFiles(
                name,
                schema,
                touched.map(candidates(_).filePath),
                written,
                commitFilter,
                listed,
                newKeys
              )
            )
        finally
          close()
        end try
      case _ =>
        val rows = mutable.ArrayBuffer.empty[Array[Any]]
        batchesOf(table).foreach(b => Iterator.range(0, b.size).foreach(i => rows += b.row(i)))
        val (changed, inserted) = mergeRows(
          name,
          alias,
          schema,
          defaults,
          result,
          Seq(rows),
          keys,
          clauses
        )
        val batches = Seq(toBatch(schema, changed.getOrElse(0, rows.toIndexedSeq) ++ inserted))
        checkConstraints(name, schema, batches)
        register(MemTable(table.name, schema, batches))
    end match

  end merge

  /**
    * Runs the merge of the table rows `groups` (a warehouse table's files) with the incoming rows
    * `result`, and returns the new rows of each changed group and the inserted rows
    */
  private def mergeRows(
      name: String,
      alias: String,
      schema: Schema,
      defaults: IndexedSeq[Any],
      result: EngineResult,
      groups: Seq[mutable.ArrayBuffer[Array[Any]]],
      keys: Seq[String],
      clauses: Seq[MergeClause]
  )(using Context): (Map[Int, IndexedSeq[Array[Any]]], IndexedSeq[Array[Any]]) =
    val oldName = "__wv_merge_old"
    val newName = "__wv_merge_new"
    val pos     = "__wv_merge_pos"
    val oldRows =
      groups
        .zipWithIndex
        .flatMap((rows, g) => rows.indices.map(r => rows(r) :+ ((g.toLong << 32) | r)))
        .toIndexedSeq
    val oldSchema = Schema(schema.fields :+ Field(pos, PType.Int64))
    val overlay   = catalog
      .overlay(oldName, MemTable(oldName, oldSchema, Seq(toBatch(oldSchema, oldRows))))
      .overlay(newName, MemTable(newName, unqualified(result.schema), result.batches))
    val plan = wvlet
      .lang
      .compiler
      .transform
      .MergePlan
      .relation(
        TableRef(UnquotedIdentifier(oldName, NoSpan), NoSpan),
        alias,
        TableRef(UnquotedIdentifier(newName, NoSpan), NoSpan),
        keys,
        clauses,
        schema.names,
        result.schema.names,
        Seq(pos)
      )
    val out       = engine.withCatalog(overlay).execute(plan)
    val outNames  = out.schema.names
    val clauseIdx = indexOfColumn(outNames, wvlet.lang.compiler.transform.MergePlan.ClauseColumn)
    val idIdx = indexOfColumn(outNames, wvlet.lang.compiler.transform.MergePlan.identityColumn(0))
    val valueIdx = schema
      .names
      .indices
      .map(j => indexOfColumn(outNames, wvlet.lang.compiler.transform.MergePlan.valueColumn(j)))
    val sourceNames                                                   = result.schema.names
    def valuesOf(r: IndexedSeq[Any], clause: MergeClause): Array[Any] =
      Array.tabulate[Any](schema.size) { j =>
        if valueIdx(j) < 0 || (
            clause.kind == MergeKind.Unmatched &&
              !wvlet.lang.compiler.transform.MergePlan.writes(clause, schema(j).name, sourceNames)
          )
        then
          defaults(j)
        else
          stored(r(valueIdx(j)), out.schema(valueIdx(j)).ptype, schema(j).ptype)
      }
    val seen     = mutable.HashSet.empty[Long]
    val deleted  = mutable.HashSet.empty[Long]
    val updated  = mutable.HashMap.empty[Long, Array[Any]]
    val inserted = IndexedSeq.newBuilder[Array[Any]]
    out
      .rows
      .foreach { r =>
        val clause = clauses(r(clauseIdx).asInstanceOf[Number].intValue)
        r(idIdx) match
          case null =>
            inserted += valuesOf(r, clause)
          case p =>
            val at = p.asInstanceOf[Number].longValue
            if !seen.add(at) then
              throw StatusCode
                .INVALID_ARGUMENT
                .newException(
                  s"Several incoming rows match one row of ${name} on (${keys.mkString(", ")})"
                )
            clause.action match
              case MergeAction.Delete =>
                deleted += at
              case _ =>
                updated(at) = valuesOf(r, clause)
      }
    val changed = (deleted.iterator ++ updated.keysIterator).map(p => (p >>> 32).toInt).toSet
    val rows    =
      changed
        .iterator
        .map { g =>
          val base = g.toLong << 32
          g ->
            groups(g)
              .indices
              .flatMap { r =>
                val at = base | r
                if deleted.contains(at) then
                  None
                else
                  Some(updated.getOrElse(at, groups(g)(r)))
              }
        }
        .toMap
    (rows, inserted.result())

  end mergeRows

  private def register[T <: TableSource](t: T): T =
    catalog.register(t)
    t match
      case _: WarehouseTable =>
        warehouseOf(t.name).foreach {
          case l: LogWarehouse if !l.inTransaction =>
            maintain(l, Seq(t.name))
          case _ =>
        }
      case _ =>
    t

  end register

  /**
    * The after-write maintenance of L-Store database `l` once a write to `tables` committed:
    * rewrites their small files, builds their text indexes, refreshes their Iceberg exports, then
    * compacts the catalog and expires old versions when due, each behind its toggle. A write calls
    * it per statement; a transaction block or a build calls it once after its commit. A failure
    * only logs a warning, since the write is committed
    */
  def maintain(l: LogWarehouse, tables: Seq[String]): Unit =
    def attempt(what: String)(body: => Unit): Unit =
      try
        body
      catch
        case NonFatal(e) =>
          warn(s"${what} failed: ${e.getMessage}")
    val enabled = engine.optimizer.isEnabled
    tables.foreach { name =>
      if enabled(Optimization.LogFileRewrite) then
        // A failed or conflicting rewrite leaves the small files
        attempt(s"Rewriting the files of ${name}") {
          if l.rewriteIfDue(name).exists(_.version.isDefined) then
            catalog.register(l.table(name))
        }
      l.buildIndexesOfNewFiles(name, engine.optimizer)
      if enabled(Optimization.LogIcebergExportRefresh) then
        // A failed refresh leaves the export at its older version
        attempt(s"Refreshing the Iceberg export of ${name}")(l.refreshIcebergExport(name))
    }
    if enabled(Optimization.LogCatalogCompaction) then
      // A failed root only leaves the statistics inline
      attempt(s"Compaction of ${l.alias.getOrElse(l.root)}")(l.compactIfDue())
    if enabled(Optimization.LogCatalogExpiry) then
      // A failed pass leaves files for the next one
      attempt(s"Expiry of ${l.alias.getOrElse(l.root)}")(l.expireIfDue())

  end maintain

  private def unqualified(schema: Schema): Schema = schema.mapFields(_.noQualifier)

  private def checkNotView(source: TableSource, op: String): Unit =
    source match
      case v: ViewSource =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Cannot ${op} ${v.name}: it is a view, which holds no rows of its own")
      case _ =>

  private def writable(source: TableSource, op: String): TableSource =
    checkNotView(source, op)
    source match
      case m: MemTable =>
        m
      case m: WarehouseTable if persistent(m.name) =>
        m
      case m: WarehouseTable =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"Cannot ${op} table ${m.name}: it is stored in ${m
                .path}, which this session only reads"
          )
      case other =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"Cannot ${op} table ${other
                .name}: tables backed by files or generated data are read-only on the wvlet engine"
          )

  /**
    * The rows of a table, held in memory. Those read from files count in `memory`, while an
    * in-memory table shares its own
    */
  private def batchesOf(
      table: TableSource,
      memory: MemoryContext = MemoryContext.current
  ): Seq[Batch] =
    val batches = table.scan(ScanSpec())
    table match
      case _: MemTable =>
        batches.toSeq
      case _ =>
        held(batches, memory)

  private def held(
      batches: IterableOnce[Batch],
      memory: MemoryContext = MemoryContext.current
  ): Seq[Batch] =
    val dictionaries = MemoryContext.Dictionaries()
    batches
      .iterator
      .map { b =>
        // Gathered, as the writer does with the rows that a filter kept
        b.compact()
        memory.reserve(MemoryContext.estimatedBytes(b) + dictionaries.bytesOfNew(b))
        b
      }
      .toSeq

  /**
    * Runs the part of a write that holds rows of the table, which count against the memory limit of
    * a query, with the queries that it runs meanwhile. It starts after the query of the write,
    * whose own context has returned its memory by then. What it held is added to `resources`
    */
  private def counted[A](write: => A, resources: Option[QueryResources] = None): A =
    val memory = engine.newQueryMemory().forWrite
    try
      MemoryContext.withCurrent(memory)(write)
    catch
      case e: OutOfMemoryError =>
        throw MemoryContext.outOfHeap(memory, e)
    finally
      resources.foreach(memory.addTo)
      memory.close()

  /**
    * What `change` makes of the rows of a file, which count until the write ends unless it is None
    */
  private def rewritten[A](part: WarehousePart)(
      change: IndexedSeq[ZSet.Row] => Option[A]
  ): Option[A] =
    val memory = MemoryContext.current.child()
    val result = change(ZSet.rowsOf(batchesOf(part, memory)).toIndexedSeq)
    if result.isEmpty then
      memory.release()
    result

  // The batches a writer takes: without `string_write_bytes`, string columns held as bytes build
  // their Strings first, so the writer encodes the Strings as before
  private[engine] def written(batches: Seq[Batch]): Seq[Batch] =
    if engine.optimizer.isEnabled(Optimization.StringWriteBytes) then
      batches
    else
      batches.map { b =>
        b.columns
          .foreach {
            case s: StrVec if s.holdsBytes =>
              s.values
            case _ =>
          }
        b
      }

  private def indexOfColumn(names: Seq[String], name: String): Int = names.indexWhere(
    _.equalsIgnoreCase(name)
  )

  private def requireColumns(name: String, schema: Schema, columns: Seq[String]): Unit = columns
    .foreach { c =>
      if indexOfColumn(schema.names, c) < 0 then
        throw StatusCode.COLUMN_NOT_FOUND.newException(s"Column ${c} is not found in ${name}")
    }

  private def unknownColumns(
      name: String,
      schema: Schema,
      missing: Seq[String],
      fix: String
  ): WvletLangException = StatusCode
    .COLUMN_NOT_FOUND
    .newException(
      s"Table ${name} has no column ${missing.mkString(", ")} (columns: ${schema
          .names
          .mkString(", ")}). `append to` matches columns by name: ${fix}"
    )

  /**
    * The target columns of a table append: the listed `columns`, else the query's column names, so
    * rows match the table by name. Nil (by position) when the names are the table's in order, or
    * when none of them is a table column (rows without names). Some names matching and others not
    * fails the append
    */
  private def appendColumns(
      name: String,
      schema: Schema,
      from: Schema,
      columns: Seq[String]
  ): Seq[String] =
    if columns.nonEmpty then
      columns
    else
      val names   = unqualified(from).names
      val missing = names.filter(indexOfColumn(schema.names, _) < 0)
      if names.size == schema.size && names.zip(schema.names).forall(_.equalsIgnoreCase(_)) ||
        missing.size == names.size
      then
        Nil
      else
        if missing.nonEmpty then
          throw unknownColumns(
            name,
            schema,
            missing,
            s"rename the query's columns, or list the target columns as in append to ${name}(${schema
                .names
                .take(names.size)
                .mkString(", ")})"
          )
        if names.distinctBy(_.toLowerCase).size != names.size then
          throw StatusCode
            .SYNTAX_ERROR
            .newException(s"The appended rows have duplicate column names: ${names.mkString(", ")}")
        names

  // For each table column, the query column that fills it (-1: NULL), as in INSERT INTO
  private def positionalSources(
      name: String,
      schema: Schema,
      from: Schema,
      columns: Seq[String]
  ): Array[Int] =
    if columns.isEmpty then
      if from.size != schema.size then
        throw StatusCode
          .SYNTAX_ERROR
          .newException(
            s"Table ${name} has ${schema.size} columns but the appended rows have ${from.size}"
          )
      Array.tabulate(schema.size)(identity)
    else
      if columns.size != from.size then
        throw StatusCode
          .SYNTAX_ERROR
          .newException(
            s"${columns.size} target columns are given but the appended rows have ${from.size}"
          )
      requireColumns(name, schema, columns)
      Array.tabulate(schema.size)(i => indexOfColumn(columns, schema(i).name))

  // The rows of a keyed append, cast to the table schema, and how they match existing rows
  private case class MergeInput(
      sourceOf: Array[Int],
      keyIdx: Seq[Int],
      incoming: IndexedSeq[Array[Any]]
  ):
    def valuesOf(r: Array[Any]): Seq[Any] = keyIdx.map(r(_))

    // NULL never equals NULL in a MERGE condition, so rows with a NULL key never match
    def keyOf(r: Array[Any]): Option[Seq[Any]] =
      val k = valuesOf(r)
      Option.when(!k.contains(null))(comparable(k))

  /** A key whose `==` finds NaN equal to NaN, as joins and unique constraints do */
  private def comparable(key: Seq[Any]): Seq[Any] = key.map(Doubles.boxedKey)

  /** The keys without a NULL, by what they compare as */
  private def keyed(keys: IterableOnce[Seq[Any]]): Map[Seq[Any], Seq[Any]] =
    keys.iterator.filterNot(_.contains(null)).map(k => comparable(k) -> k).toMap

  private def mergeInput(
      name: String,
      schema: Schema,
      result: EngineResult,
      columns: Seq[String],
      keys: Seq[String],
      defaults: IndexedSeq[Any]
  ): MergeInput =
    // Query columns are matched to table columns by name, as MERGE reads `src.<column>`
    val sourceNames =
      if columns.nonEmpty then
        columns
      else
        val names   = result.schema.names
        val missing = names.filter(indexOfColumn(schema.names, _) < 0)
        if missing.nonEmpty then
          throw unknownColumns(name, schema, missing, "rename or exclude the query's columns")
        names
    if sourceNames.size != result.schema.size then
      throw StatusCode
        .SYNTAX_ERROR
        .newException(
          s"${columns.size} target columns are given but the appended rows have ${result
              .schema
              .size}"
        )
    requireColumns(name, schema, columns)
    val sourceOf = Array.tabulate(schema.size)(i => indexOfColumn(sourceNames, schema(i).name))
    val keyIdx   = keys.map { k =>
      val i = indexOfColumn(schema.names, k)
      if i < 0 || sourceOf(i) < 0 then
        throw StatusCode.SYNTAX_ERROR.newException(s"Key column(s) ${k} not found in table ${name}")
      i
    }
    val fromTypes = result.schema.types
    val incoming  =
      result
        .rows
        .map { r =>
          Array.tabulate[Any](schema.size) { i =>
            val src = sourceOf(i)
            if src < 0 then
              defaults(i)
            else
              stored(r(src), fromTypes(src), schema(i).ptype)
          }
        }
        .toIndexedSeq
    MergeInput(sourceOf, keyIdx, incoming)

  end mergeInput

  /** Update the mapped columns of every row whose key an incoming row has */
  private def applyUpdates(
      rows: mutable.ArrayBuffer[Array[Any]],
      m: MergeInput
  ): mutable.ArrayBuffer[Array[Any]] =
    val positions = mutable.HashMap.empty[Seq[Any], mutable.ArrayBuffer[Int]]
    rows
      .indices
      .foreach(i =>
        m.keyOf(rows(i)).foreach(k => positions.getOrElseUpdate(k, mutable.ArrayBuffer.empty) += i)
      )
    val applied = mutable.HashSet.empty[Seq[Any]]
    m.incoming
      .foreach { incoming =>
        m.keyOf(incoming)
          .flatMap(k => positions.get(k).map(k -> _))
          .foreach { (key, matched) =>
            if !applied.add(key) then
              throw StatusCode
                .INVALID_ARGUMENT
                .newException(s"Several incoming rows match one row on key (${key.mkString(", ")})")
            // Unmapped columns keep their values
            matched.foreach { p =>
              val updated = rows(p).clone()
              m.sourceOf
                .indices
                .foreach(i =>
                  if m.sourceOf(i) >= 0 then
                    updated(i) = incoming(i)
                )
              rows(p) = updated
            }
          }
      }
    rows

  end applyUpdates

  private def upsert(
      name: String,
      schema: Schema,
      table: TableSource,
      result: EngineResult,
      columns: Seq[String],
      keys: Seq[String],
      defaults: IndexedSeq[Any]
  ): IndexedSeq[Array[Any]] =
    val m    = mergeInput(name, schema, result, columns, keys, defaults)
    val rows = mutable.ArrayBuffer.empty[Array[Any]]
    batchesOf(table).foreach(b => Iterator.range(0, b.size).foreach(i => rows += b.row(i)))
    val existingKeys = rows.flatMap(m.keyOf).toSet
    applyUpdates(rows, m)
    // Rows inserted by this append are not matched again
    rows ++= m.incoming.filter(r => m.keyOf(r).forall(k => !existingKeys.contains(k)))
    rows.toIndexedSeq

  end upsert

  private def checkConstraints(
      name: String,
      schema: Schema,
      written: Seq[Batch],
      kept: Seq[TableSource] = Nil
  ): Unit = checkConstraints(name, schema, written, kept, specOf(name))

  /**
    * Checks the NOT NULL and unique (primary key) constraints of a table made by `create table` for
    * the rows of `written`, beside those that stay in `kept`. The kept rows were checked when they
    * were written, so only their keys are read, a batch at a time, for the keys of the written ones
    */
  private def checkConstraints(
      name: String,
      schema: Schema,
      written: Seq[Batch],
      kept: Seq[TableSource],
      declared: Option[TableSpec]
  ): Unit = declared
    .filter(_.columns.size == schema.size)
    .foreach { spec =>
      spec
        .columns
        .zipWithIndex
        .filter(_._1.notNull)
        .foreach { (c, i) =>
          if written.exists(b => Iterator.range(0, b.size).exists(b.column(i).isNull)) then
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"NULL value in column ${c.name} of ${name} violates its NOT NULL constraint"
              )
        }
      spec
        .uniqueKeys
        .foreach { key =>
          val idx  = key.map(indexOfColumn(schema.names, _))
          val seen = mutable.HashSet.empty[Seq[Any]]
          keysOf(written, idx).foreach { k =>
            if !seen.add(k) then
              throw duplicateKey(name, key, k)
          }
          if seen.nonEmpty && kept.nonEmpty then
            val spec = ScanSpec(
              columns = Some(idx.map(schema(_).name)),
              filter = idx
                .indices
                .flatMap { i =>
                  val f = schema(idx(i))
                  ScanFilters.valuesFilter(f.name, f.ptype, seen.iterator.map(_(i)).toSeq)
                }
                .reduceOption(_ && _)
            )
            kept.foreach { t =>
              // To the end of the scan, which closes its files there
              keysOf(t.scan(spec), idx.indices)
                .filter(seen.contains)
                .reduceOption((first, _) => first)
                .foreach(k => throw duplicateKey(name, key, k))
            }
        }
    }

  end checkConstraints

  // The keys of the rows, in the columns `key`. NULLs never collide in a unique constraint
  private def keysOf(batches: IterableOnce[Batch], key: Seq[Int]): Iterator[Seq[Any]] = batches
    .iterator
    .flatMap(b => Iterator.range(0, b.size).map(r => key.map(i => b.column(i).get(r))))
    .filterNot(_.contains(null))
    .map(comparable)

  private def duplicateKey(name: String, key: Seq[String], value: Seq[Any]): Exception = StatusCode
    .INVALID_ARGUMENT
    .newException(
      s"Duplicate value (${value.mkString(
          ", "
        )}) in ${name} violates its unique constraint on (${key.mkString(", ")})"
    )

  private def toBatch(schema: Schema, rows: IndexedSeq[Array[Any]]): Batch =
    val cols =
      Array.tabulate(schema.size) { c =>
        val b = VecBuilder(schema(c).ptype, rows.size)
        rows.foreach(r => b.add(r(c)))
        b.result()
      }
    Batch(cols, rows.size)

  // The table scan and filter conditions of a delete input (`from t where ... delete`)
  private def deleteInput(r: Relation): (Relation, List[Expression]) =
    r match
      case q: Query =>
        deleteInput(q.child)
      case f: Filter =>
        val (scan, conds) = deleteInput(f.child)
        (scan, f.filterExpr :: conds)
      case l: LeafPlan =>
        (l, Nil)
      case other =>
        throw StatusCode.SYNTAX_ERROR.newException(s"Unsupported delete input: ${other.nodeName}")

end TableWriter

object TableWriter:
  /**
    * Fails if several grouping keys of `query` have one name, such as `id` after `group by a.id,
    * b.id`: a table has one column of a name
    */
  def checkKeyNames(query: Relation): Unit = query
    .relationType
    .sharedKeys
    .headOption
    .foreach { k =>
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Can't save several columns named ${k.name}. " +
            s"Name the grouping keys: group by ${k.suggestion}"
        )
    }

  // The rows of one data file, in the queries of a delete whose condition has a subquery
  private val PartName = "__wv_delete_part"

  /**
    * `v` in the type of a table's column. A column saved with only nulls has type null, whose
    * values filters don't read
    */
  private[engine] def stored(v: Any, from: PType, to: PType): Any =
    val x = ValueOps.cast(v, from, to)
    if x != null && (to == PType.Null || to.isNested) then
      checkNullParts(x, to, to)
    x

  // Checks that the parts of type null in `v`, a value of type `t` in a column, are null
  private def checkNullParts(v: Any, t: PType, column: PType): Unit =
    (t, v) match
      case (_, null)       =>
      case (PType.Null, _) =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"A column of type ${column
                .name} can't hold the value ${v}. Give the column a type when creating the table, such as null::string"
          )
      case (PType.ListT(e), xs: Seq[?]) if hasNullPart(e) =>
        xs.foreach(checkNullParts(_, e, column))
      case (PType.StructT(fields), m: Map[?, ?]) =>
        val values = m.asInstanceOf[Map[Any, Any]]
        fields.foreach((n, f) =>
          if hasNullPart(f) then
            checkNullParts(values.getOrElse(n, null), f, column)
        )
      case (PType.MapT(k, x), m: Map[?, ?]) if hasNullPart(k) || hasNullPart(x) =>
        m.foreach { (key, value) =>
          checkNullParts(key, k, column)
          checkNullParts(value, x, column)
        }
      case _ =>

  private def hasNullPart(t: PType): Boolean =
    t match
      case PType.ListT(e) =>
        hasNullPart(e)
      case PType.StructT(fields) =>
        fields.exists(f => hasNullPart(f._2))
      case PType.MapT(k, v) =>
        hasNullPart(k) || hasNullPart(v)
      case other =>
        other == PType.Null

  /** Rejects a default of a list, struct, or map column: defaults are scalar literals */
  private def checkDefaults(columns: Seq[ColumnSpec]): Unit = columns
    .find(c => c.default != null && c.ptype != PType.AnyT && c.ptype.isNested)
    .foreach { c =>
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(s"Column ${c.name} of type ${c.ptype.name} can't have a default value")
    }

  /** Re-arrange and cast the columns of a query batch into the table schema */
  private[engine] def castBatch(
      b: Batch,
      from: Schema,
      to: Schema,
      sourceOf: Array[Int],
      defaults: IndexedSeq[Any]
  ): Batch =
    val cols =
      Array.tabulate(to.size) { i =>
        val src   = sourceOf(i)
        val ptype = to(i).ptype
        if src < 0 && defaults(i) == null then
          Vec.nullVec(ptype, b.size)
        else if src < 0 then
          val out = VecBuilder(ptype, b.size)
          var r   = 0
          while r < b.size do
            out.add(defaults(i))
            r += 1
          out.result()
        else if from(src).ptype == ptype then
          b.columns(src)
        else
          val v   = b.columns(src)
          val out = VecBuilder(ptype, b.size)
          var r   = 0
          while r < b.size do
            out.add(stored(v.get(r), from(src).ptype, ptype))
            r += 1
          out.result()
      }
    Batch(cols, b.size)

  end castBatch

  /**
    * Whether a save or an append to `path` writes a folder of Parquet files: a path that ends with
    * a slash, given as Parquet if it is saved with options, or an existing folder for an append
    */
  def isParquetFolder(path: String, options: Map[String, Any]): Boolean =
    path.endsWith("/") && !path.contains("://") &&
      options.exists((k, v) =>
        k.equalsIgnoreCase("format") && v.toString.equalsIgnoreCase("parquet")
      )

  /** Whether an append to `path` adds to a folder of Parquet files */
  def isParquetFolder(path: String): Boolean =
    !path.contains("://") &&
      (path.endsWith("/") || SourceIO.isDirectory(path)) && !IcebergWriter.isTable(path)

  /** The table property that keeps a warehouse table's declared defaults and constraints */
  val SpecProperty = "wvlet.table-spec"

  /** An `alter table` operation */
  enum AlterOp:
    case AddColumn(column: ColumnSpec, ifNotExists: Boolean = false)
    case DropColumn(name: String, ifExists: Boolean = false)
    case RenameColumn(from: String, to: String, ifExists: Boolean = false)
    case SetType(name: String, ptype: PType)
    case SetNotNull(name: String)
    case DropNotNull(name: String)

    /** A literal default of type `valueType`, cast to the column's type when the alter applies */
    case SetDefault(name: String, value: Any, valueType: PType)
    case DropDefault(name: String)
    case RenameTable(to: String)

  // A column of an altered table: `from` is its index in the old schema (None for a new column)
  private case class AlteredColumn(
      name: String,
      ptype: PType,
      from: Option[Int],
      default: Any,
      notNull: Boolean
  )

  // The type changes Iceberg makes without rewriting data
  private def canWiden(from: PType, to: PType): Boolean =
    (from, to) match
      case (PType.Int32, PType.Int64) =>
        true
      case (a: PType.Decimal, b: PType.Decimal) =>
        a.scale == b.scale && b.precision > a.precision
      case _ =>
        false

  /** A table spec as the JSON of [[SpecProperty]]; defaults are kept as strings */
  def specToJson(spec: TableSpec): String =
    JSONObject(
      Seq(
        "columns" ->
          JSONArray(
            spec
              .columns
              .map { c =>
                JSONObject(
                  Seq(
                    "name"    -> JSONString(c.name),
                    "notNull" -> JSONBoolean(c.notNull),
                    "default" -> (
                      if c.default == null then
                        JSONNull()
                      else
                        JSONString(ValueOps.cast(c.default, c.ptype, PType.Str).toString)
                    )
                  )
                )
              }
              .toIndexedSeq
          ),
        "uniqueKeys" ->
          JSONArray(
            spec.uniqueKeys.map(k => JSONArray(k.map(JSONString(_)).toIndexedSeq)).toIndexedSeq
          )
      )
    ).toJSON

  private def items(v: Option[JSONValue]): IndexedSeq[JSONValue] =
    v match
      case Some(JSONArray(vs)) =>
        vs
      case _ =>
        IndexedSeq.empty

  /** Whether the spec `json` of [[specToJson]] has a constraint or a default */
  private[engine] def declaresAny(json: String): Boolean =
    val o = JSON.parse(json).asInstanceOf[JSONObject]
    items(o.get("uniqueKeys")).nonEmpty ||
    items(o.get("columns")).exists {
      case c: JSONObject =>
        c.get("notNull").contains(JSONBoolean(true)) ||
        c.get("default").exists(_.isInstanceOf[JSONString])
      case _ =>
        false
    }

  /** The spec from [[specToJson]], typed by the table's columns */
  def specFromJson(json: String, schema: Schema): TableSpec =
    val o      = JSON.parse(json).asInstanceOf[JSONObject]
    val byName =
      items(o.get("columns"))
        .collect { case c: JSONObject =>
          c.get("name")
            .collect { case JSONString(n) =>
              n.toLowerCase
            }
            .getOrElse("") -> c
        }
        .toMap
    val columns = schema
      .fields
      .map { f =>
        val c       = byName.get(f.name.toLowerCase)
        val default = c
          .flatMap(_.get("default"))
          .collect { case JSONString(v) =>
            ValueOps.cast(v, PType.Str, f.ptype)
          }
        ColumnSpec(
          f.name,
          f.ptype,
          default.orNull,
          c.flatMap(_.get("notNull")).contains(JSONBoolean(true))
        )
      }
    val keys = items(o.get("uniqueKeys")).map(k =>
      items(Some(k)).collect { case JSONString(n) =>
        n
      }
    )
    TableSpec(columns, keys)

  end specFromJson

  /** A declared column of a table made by `create table` */
  case class ColumnSpec(name: String, ptype: PType, default: Any = null, notNull: Boolean = false)

  /** The declared shape of a table: its columns and unique keys (primary key included) */
  case class TableSpec(columns: Seq[ColumnSpec], uniqueKeys: Seq[Seq[String]] = Nil):
    def schema: Schema = Schema(columns.map(c => Field(c.name, c.ptype)).toIndexedSeq)

end TableWriter
