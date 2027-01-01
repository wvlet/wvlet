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
package wvlet.lang.runner.engine

import wvlet.lang.compiler.QueryPlacement
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.api.search.TextAnalyzer
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.InMemoryCatalog
import wvlet.lang.catalog.LayeredMap
import wvlet.lang.catalog.LazyCatalog
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.udf.UdfPolicy
import wvlet.lang.compiler.LocalFile
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.codegen.KeyFilterSQL
import java.util.concurrent.ConcurrentHashMap
import scala.collection.mutable
import wvlet.lang.engine.runtime.PlanAccelerator
import wvlet.lang.engine.QueryClock
import wvlet.lang.engine.vector.ValueOps
import wvlet.lang.engine.vector.PType
import wvlet.lang.compiler.transform.ExpressionEvaluator
import wvlet.lang.compiler.analyzer.AccessCheck
import wvlet.lang.compiler.analyzer.TableBindings
import wvlet.lang.engine.EngineResult
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.plan.ColumnNotFound
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.plan.UnsupportedCorrelation
import wvlet.lang.engine.catalog.BenchmarkCatalogs
import wvlet.lang.engine.catalog.CsvSource
import wvlet.lang.engine.catalog.EngineCatalog
import wvlet.lang.engine.catalog.JsonSource
import wvlet.lang.engine.catalog.IcebergWarehouse
import wvlet.lang.engine.catalog.MemTable
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.RemoteFiles
import wvlet.lang.engine.catalog.LocationCredentials
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.hosted.HostedCatalog
import wvlet.lang.engine.catalog.hosted.HostedCompileCatalog
import wvlet.lang.engine.catalog.hosted.HostedTableWriter
import wvlet.lang.engine.catalog.hosted.HostedTarget
import wvlet.lang.engine.catalog.lstore.DatabaseStoreOptions
import wvlet.lang.engine.catalog.lstore.DeletedLogTable
import wvlet.lang.engine.catalog.StringRows
import wvlet.lang.engine.catalog.TableRead
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.catalog.ViewSource
import wvlet.lang.engine.incremental.KeyedChange
import wvlet.lang.engine.incremental.ZSet
import wvlet.lang.engine.catalog.GeneratedSource
import wvlet.lang.engine.catalog.TpcdsGen
import wvlet.lang.engine.catalog.TpcdsSource
import wvlet.lang.engine.catalog.TpchGen
import wvlet.lang.engine.catalog.TpchSource
import wvlet.lang.engine.catalog.Warehouse
import wvlet.lang.engine.catalog.WarehouseTable
import wvlet.lang.engine.catalog.lstore.BranchUsage
import wvlet.lang.engine.catalog.lstore.FileRewrite
import wvlet.lang.engine.catalog.lstore.FileRewriteResult
import wvlet.lang.engine.catalog.lstore.LogCatalog
import wvlet.lang.engine.catalog.lstore.LogId
import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.index.VectorMetric
import wvlet.lang.engine.catalog.lstore.LogSubscriptions
import wvlet.lang.engine.catalog.lstore.LogSystemTables
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.RetentionPolicy
import wvlet.lang.engine.catalog.lstore.StagedMerges
import wvlet.lang.engine.catalog.lstore.TableIndex
import wvlet.lang.engine.catalog.lstore.WorkspaceMerge
import wvlet.lang.engine.catalog.lstore.WorkspaceRebase
import wvlet.lang.engine.catalog.lstore.LogMerges
import wvlet.lang.engine.catalog.lstore.LogWorkspaces
import wvlet.lang.compiler.pipeline.IncrementalBuild
import wvlet.lang.compiler.pipeline.ContextWindow
import wvlet.lang.compiler.pipeline.DeltaRead
import wvlet.lang.compiler.pipeline.IncrementalDelta
import wvlet.lang.compiler.pipeline.KeyedDelta
import wvlet.lang.compiler.pipeline.IncrementalModel
import wvlet.lang.compiler.pipeline.IncrementalQuery
import wvlet.lang.compiler.pipeline.IncrementalState
import wvlet.lang.compiler.pipeline.BuiltDefinition
import wvlet.lang.compiler.pipeline.RefreshAction
import wvlet.lang.compiler.pipeline.SnapshotModel
import wvlet.lang.compiler.pipeline.SnapshotSQL
import wvlet.lang.compiler.pipeline.SourceState
import wvlet.lang.engine.catalog.lstore.RewriteOptions
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Field
import wvlet.lang.engine.vector.Schema
import wvlet.lang.engine.catalog.RemoteText
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*
import wvlet.lang.runner.BuiltTable
import wvlet.lang.runner.CloseAll
import wvlet.lang.runner.ConsumedRows
import wvlet.lang.runner.ResultSink
import wvlet.lang.runner.SpooledRows
import wvlet.lang.runner.StatementClock
import wvlet.lang.runner.StreamedRows
import wvlet.lang.runner.TableRows
import wvlet.uni.json.JSON
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID

import scala.collection.immutable.ListMap
import scala.util.control.NonFatal

/**
  * A session of the in-process columnar engine ([[WvletEngine]]) behind a connector of type `wvlet`
  * with no host (a `wvlet` connector with a host is a remote wvlet server). Queries run directly on
  * typed Wvlet plans — no SQL generation and no DuckDB.
  *
  * Tables are registered from the connector properties:
  *   - `tables`: an object mapping table names to file paths (Parquet, JSON, CSV, or an Iceberg /
  *     partitioned Parquet directory)
  *   - `dataDir`: a folder whose data files and sub-folders are registered by name (file name
  *     without extension)
  *   - `s3Region`, `s3Endpoint`, `s3PathStyle`, `s3Anonymous`: how to reach S3 ([[S3Settings]]).
  *     Credentials come from the AWS default chain, never from the profile
  *   - `binaryAsString`: `true` reads the binary columns of Parquet files that have no string
  *     annotation as text
  *   - `prepareTPCH`: `true` registers the eight TPC-H tables at scale factor `tpchScaleFactor`
  *     (default 0.01), generated while they're scanned ([[TpchGen]]), as the DuckDB connector's
  *     properties of the same names do. `prepareTPCDS` registers the 24 TPC-DS tables at
  *     `tpcdsScaleFactor` ([[TpcdsGen]]) likewise
  *
  * Relative paths resolve against `baseDir` (the work folder). Local files referenced in queries
  * (`from 'x.parquet'`) need no registration.
  *
  * With a `warehouse` folder, tables persist as Apache Iceberg tables at
  * `<warehouse>/<schema>/<table>` (schemas are sub-folders), as in a DuckDB database file; the next
  * session reads them back. With `lstore`, they persist in one L-Store database, which has no
  * schemas. With `lstoreSchemas`, a folder of L-Store databases, one per schema
  * (`<lstoreSchemas>/<schema>`), they persist in the database of their schema: the connector's
  * schema and the existing ones open with the session, and a write to a new schema creates its
  * database. Without any of them, `create table` and `save to <table>` keep tables in memory for
  * this session only.
  *
  * Tables of the profile's hosted catalogs (`Profile.withHostedCatalogs`) are read as
  * `<catalog>.<schema>.<table>`.
  *
  * Clients of a server share a session, each through one of its own ([[forClient]]) over the
  * `shared` one: its tables, imported databases, and schemas are the shared ones, while the current
  * database, the branches, and the device are the client's.
  *
  * A `transaction { … }` block runs on a session of its own ([[transaction]]): a copy of its
  * `owner` with separate staged writes and table registrations.
  */
class WvletEngineSession private (
    config: ConnectorConfig,
    baseDir: String,
    owner: Option[WvletEngineSession],
    shared: Option[WvletEngineSession]
) extends AutoCloseable
    with LogSupport:
  def this(config: ConnectorConfig, baseDir: String) = this(config, baseDir, None, None)

  /** Held while changing the session, by all clients that share it */
  private[runner] val lock: AnyRef = shared.fold(this)(_.lock)

  // The databases of which this client chose another branch than the shared session has, by alias
  // (empty for the connector's own one). Their tables are registered for this client alone
  @volatile
  private var ownBranches = Map.empty[String, LogWarehouse]

  // Whether table `key` is in the database `alias`, by its name alone, as it's asked under the locks
  // of the catalogs
  private def isInDatabase(alias: String, key: String): Boolean =
    key.count(_ == '.') match
      case 0 =>
        alias.isEmpty
      case 1 =>
        // One of the `lstoreSchemas` folder's other databases
        alias.isEmpty && schemaDatabaseRoot.isEmpty
      case _ =>
        key.takeWhile(_ != '.').equalsIgnoreCase(alias)

  private def isOwnKey(key: String): Boolean = ownBranches.keysIterator.exists(isInDatabase(_, key))

  // The key of a table that the compile-time catalog has in schema `schema`
  private def compiledKey(schema: String, table: String): String =
    if schema == schemaName then
      table
    else
      s"${schema}.${table}"

  // Whether all tables of the compile-time catalog's schema `schema` are in the database `alias`. The
  // default schema has those of files too
  private def isSchemaOf(alias: String, schema: String): Boolean =
    schema != schemaName && isInDatabase(alias, compiledKey(schema, "t"))

  /**
    * A session for one client over this one. `use database`, `use branch`, `use gpu`, and `use cpu`
    * on it change nothing for the others, and everything else is shared
    */
  def forClient(): WvletEngineSession = new WvletEngineSession(config, baseDir, None, Some(this))

  // The clients of this session that are on a branch of their own
  private val branchClients = mutable.Set.empty[WvletEngineSession]

  private def sharedSession: WvletEngineSession = owner.orElse(shared).fold(this)(_.sharedSession)

  /** Ends the session of a client, whose branches others may drop then. Closes nothing shared */
  def endClient(): Unit = shared.foreach(s => lock.synchronized(s.branchClients -= this))

  private val s3Settings: S3Settings = S3Settings.of(config)

  // A client's own, never those of the session it shares
  @volatile
  private var locationCredentials: Option[LocationCredentials] = None

  /** Read the files of named locations with the credentials that `c` gives */
  def useLocationCredentials(c: LocationCredentials): Unit = locationCredentials = Some(c)

  // A transaction reads as the session it is in
  private def credentialsInUse: Option[LocationCredentials] = locationCredentials.orElse(
    owner.flatMap(_.credentialsInUse)
  )

  val engine: WvletEngine =
    (owner, shared) match
      case (Some(o), _) =>
        o.engine.withCatalog(o.engine.catalog.snapshot())
      case (_, Some(s)) =>
        s.engine
          .withCatalog(s.engine.catalog.layered(isOwnKey))
          .withLocationCredentials(() => credentialsInUse)
      case _ =>
        WvletEngine(
          baseDir = baseDir,
          s3 = s3Settings,
          binaryAsString = booleanProperty("binaryAsString"),
          locationCredentials = () => credentialsInUse
        )

  private val catalogName = config.catalog.getOrElse(WvletEngineSession.connectorType)
  private val schemaName  = config.schema.getOrElse("main")

  // As in the compiler, a connector's name is case-sensitive, and an imported database hides it
  private def isConnectorName(name: String): Boolean =
    name == config.name && !isAttached(name) && !hosted.contains(name.toLowerCase)

  private def isOwnCatalog(name: String): Boolean =
    Warehouse.sameName(name, catalogName) || isConnectorName(name)

  // L-Store databases attached by alias (`use '<path>' as x`, `create database '<path>' as x`),
  // whose tables are keyed `<alias>.main.<table>`
  private val attached: mutable.Map[String, LogWarehouse] =
    shared.fold(mutable.LinkedHashMap.empty[String, LogWarehouse])(s =>
      LayeredMap(s.attached, a => ownBranches.contains(a))
    )

  // In-memory databases of this session (`import ':memory:' as x`), whose tables are keyed as above
  private val memoryDatabases: mutable.Set[String] =
    shared.fold(mutable.LinkedHashSet.empty[String])(_.memoryDatabases)

  // The names of the server's shared databases, with why one can't be read now
  private val sharedNames: ConcurrentHashMap[String, Option[String]] =
    owner.orElse(shared).fold(ConcurrentHashMap[String, Option[String]]())(_.sharedNames)

  private def isAttached(alias: String): Boolean =
    StatementClock.locked(lock) {
      val a = alias.toLowerCase
      attached.contains(a) || memoryDatabases(a) || sharedNames.containsKey(a)
    }

  private val warnedNames = ConcurrentHashMap.newKeySet[String]()

  /** Whether `name` is a shared database here, or can become one */
  private[runner] def canShare(name: String): Boolean =
    sharedNames.containsKey(name) || sharedSession.canTakeDatabase(name)

  private def canTakeDatabase(name: String): Boolean =
    try
      checkAlias(name)
      true
    catch
      case e: WvletLangException =>
        warnHidden(name, e.getMessage)
        false

  /** Tell the operator, once, why the shared database `name` can't have its name here */
  private[runner] def warnHidden(name: String, why: String): Unit =
    if sharedSession.warnedNames.add(name) then
      warn(s"The shared database ${name} is not visible: ${why}")

  /** Whether the shared database `name` can be read here */
  private[runner] def hasShared(name: String): Boolean = Option(sharedNames.get(name)).exists(
    _.isEmpty
  )

  /** Held to share databases. Never taken by a thread that is in `lock` */
  private[runner] def sharingLock: AnyRef = sharedNames

  /** Let every client of this session read the shared database `db` by its name */
  private[runner] def share(db: SharedDatabase): Unit = sharedSession.shareHere(db)

  private def shareHere(db: SharedDatabase): Unit =
    if !hasShared(db.name) then
      // The name is taken before anyone can find the database
      sharedNames.put(db.name, Some(db.catalog.left.getOrElse("the server is opening it")))
      // Also when it can't be read yet: the name must not lead to a schema until then
      replaceSchema(db.name.toLowerCase)
      db.catalog
        .foreach { catalog =>
          try
            installAt(db.root, db.name, catalog)
            sharedNames.put(db.name, None)
          catch
            // It must not fail the statements that don't read it
            case NonFatal(e) =>
              warn(s"The shared database ${db.name} can't be read: ${e.getMessage}")
              sharedNames.put(db.name, Some(SharedDatabases.AskOperator))
        }

  // Why the shared database that table `key` is in can't be read
  private def checkReadable(key: String): Unit =
    if !sharedNames.isEmpty then
      key.split("\\.").toList match
        case db :: _ :: _ :: Nil =>
          Option(sharedNames.get(db.toLowerCase))
            .flatten
            .foreach { why =>
              throw StatusCode
                .CATALOG_NOT_FOUND
                .newException(s"Database ${db} can't be opened now: ${why}")
            }
        case _ =>

  // The profile's hosted catalogs, by lower-case name
  private val hosted: Map[String, HostedCatalog] =
    owner
      .orElse(shared)
      .fold(config.hostedCatalogs.map(c => c.name.toLowerCase -> HostedCatalog.of(c)).toMap)(
        _.hosted
      )

  // One open catalog per database id, shared by the aliases and paths of one database
  private val openCatalogs: mutable.Map[String, LogCatalog] =
    shared.fold(mutable.HashMap.empty[String, LogCatalog])(_.openCatalogs)

  // Table references resolve with the same naming as writes (see tableKey); versions and the
  // catalog relations resolve on demand
  engine.catalog.withNameKey(tableKey).withFallback(onDemand)

  /**
    * The compile-time catalog: carries the `wvlet` dialect and the schemas of registered tables, so
    * the typer resolves their columns
    */
  val catalog: InMemoryCatalog = EngineCatalog.compileCatalog(
    catalogName,
    DBType.Wvlet,
    engine.fileSchema,
    compileTables,
    engine.remoteFileSchema,
    shared.map(s =>
      InMemoryCatalog.Shared(
        s.catalog,
        schema => ownBranches.keysIterator.exists(isSchemaOf(_, schema)),
        (schema, table) => isOwnKey(compiledKey(schema, table))
      )
    )
  )

  catalog.createSchema(
    Catalog.TableSchema(Some(catalogName), schemaName),
    Catalog.CreateMode.CREATE_IF_NOT_EXISTS
  )

  engine.catalog.withOwnerCatalog(catalog, schemaName)

  /**
    * `keepSnapshots`: how many snapshots each warehouse table keeps; every commit expires older
    * ones and deletes the files only they reference. Unset keeps every snapshot
    */
  private def keepSnapshots: Option[Int] = config
    .properties
    .get("keepSnapshots")
    .map { v =>
      v.toString
        .toIntOption
        .filter(_ >= 1)
        .getOrElse(
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"keepSnapshots of connector '${config.name}' must be a positive integer: ${v}"
            )
        )
    }

  // The retired data that makes a write expire old versions of an L-Store database
  private def expiryBudget(key: String, default: Long): Long = property(key, "a positive integer")(
    _.toLongOption.filter(_ >= 1)
  ).getOrElse(default)

  private val expiryBytes = expiryBudget("lstoreExpiryBytes", LogWarehouse.DefaultExpiryBytes)
  private val expiryFiles = expiryBudget("lstoreExpiryFiles", LogWarehouse.DefaultExpiryFiles)

  // The folder of a storage property (`warehouse`, `lstore`, `lstoreSchemas`), created if missing
  private def storageFolder(key: String): Option[String] = config
    .properties
    .get(key)
    .map { dir =>
      val root = resolvePath(dir.toString)
      if key == "lstore" && RemoteAccess.isRemote(root) then
        root.stripSuffix("/")
      else if RemoteAccess.isRemote(root) then
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"${key} of connector '${config.name}' must be a local folder: " +
              RemoteFiles.display(root)
          )
      else
        if SourceIO.existsFile(root) && !SourceIO.isDirectory(root) then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"${key} of connector '${config.name}' is not a folder: ${root}")
        wvlet.uni.io.FileSystem.createDirectoryIfNotExists(wvlet.uni.io.IOPath.parse(root))
        root
    }

  // The folder of one L-Store database per schema (`lstoreSchemas`)
  private val schemaDatabaseRoot: Option[String] =
    owner.orElse(shared).fold(storageFolder("lstoreSchemas"))(_.schemaDatabaseRoot)

  // The L-Store databases of the schemas other than the connector's, by lower-case schema name
  private val schemaDatabases: mutable.Map[String, LogWarehouse] =
    shared.fold(mutable.LinkedHashMap.empty[String, LogWarehouse])(_.schemaDatabases)

  // Schemas of a folder that is only read whose name a statement gave to a database it imported
  private val replacedSchemas: mutable.Set[String] =
    shared.fold(mutable.Set.empty[String])(_.replacedSchemas)

  /**
    * The persistent tables: Iceberg tables in the folder of the connector's `warehouse` property,
    * an L-Store database in the folder of its `lstore` property, or the database of the connector's
    * schema in the folder of its `lstoreSchemas` property
    */
  def warehouse: Option[Warehouse] = ownBranches.get("").orElse(openedWarehouse)

  private val openedWarehouse: Option[Warehouse] =
    (owner, shared) match
      case (Some(o), _) =>
        o.warehouse
          .map {
            case l: LogWarehouse =>
              l.sibling()
            case w =>
              w
          }
      case (_, Some(s)) =>
        s.openedWarehouse
      case _ =>
        openWarehouse()

  // Whether the tables of the `lstoreSchemas` folder are only read, and what the session saves stays
  // in memory: queries of a project over what its `wvlet build` wrote
  private def readsSchemasOnly: Boolean = booleanProperty("lstoreSchemasReadOnly")

  private def openWarehouse(): Option[Warehouse] =
    val storages = Seq(
      "warehouse"     -> storageFolder("warehouse"),
      "lstore"        -> storageFolder("lstore"),
      "lstoreSchemas" -> schemaDatabaseRoot
    ).collect { case (key, Some(root)) =>
      key -> root
    }
    storages match
      case Nil =>
        None
      case ("warehouse", root) :: Nil =>
        Some(IcebergWarehouse(root, schemaName, keepSnapshots))
      case ("lstore", root) :: Nil =>
        val w = LogWarehouse(root, schemaName, s3Settings, expiryBytes, expiryFiles)
        openCatalogs(w.catalog.id) = w.catalog
        Some(w)
      case ("lstoreSchemas", root) :: Nil
          if readsSchemasOnly &&
            !schemaFolder(schemaName).exists(f =>
              LogWarehouse.exists(s"${root}/${f}", s3 = s3Settings)
            ) =>
        None
      case ("lstoreSchemas", root) :: Nil =>
        val w = LogWarehouse(
          schemaDatabasePath(root, schemaName),
          schemaName,
          s3Settings,
          expiryBytes,
          expiryFiles,
          nestedSchemas = false
        )
        openCatalogs(w.catalog.id) = w.catalog
        Some(w)
      case _ =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Connector '${config.name}' sets both ${storages.map(_._1).mkString(" and ")}; keep " +
              "only one of them"
          )
    end match

  end openWarehouse

  // The folder name of `schema`'s L-Store database, when the schema can name one
  private def schemaFolder(schema: String): Option[String] = Some(schema.toLowerCase).filter(n =>
    n.nonEmpty && !n.startsWith(".") && !n.exists(c => c == '/' || c == '\\')
  )

  // The L-Store database folder of `schema` under the `lstoreSchemas` folder
  private def schemaDatabasePath(root: String, schema: String): String =
    val folder = schemaFolder(schema).getOrElse(
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Schema ${schema} can't name an L-Store database folder in ${root}")
    )
    s"${root}/${folder}"

  /**
    * The L-Store database of `schema` under the `lstoreSchemas` folder, for a schema other than the
    * connector's. With `create`, a missing database is created. A database opened inside a build or
    * a transaction block stages its writes like the others
    */
  private def schemaDatabase(schema: String, create: Boolean): Option[LogWarehouse] =
    schemaDatabaseRoot
      .filter(_ => isOtherSchema(schema))
      .flatMap { root =>
        StatementClock.locked(lock) {
          val name = schema.toLowerCase
          schemaDatabases
            .get(name)
            .orElse {
              val path =
                if create then
                  Some(schemaDatabasePath(root, name))
                else
                  schemaFolder(name).map(f => s"${root}/${f}")
              path
                .filter(p => create || LogWarehouse.exists(p, s3 = s3Settings))
                .filter { p =>
                  // The file system may take another schema's folder for this name
                  val isOwn =
                    !SourceIO.existsFile(p) ||
                      SourceIO
                        .listFiles(root)
                        .exists(f =>
                          Warehouse.sameName(SourceIO.fileName(f.stripSuffix("/")), name)
                        )
                  if !isOwn && create then
                    throw StatusCode
                      .INVALID_ARGUMENT
                      .newException(s"${schema} is another spelling of a schema that exists")
                  isOwn
                }
                .map { path =>
                  val opened = LogWarehouse.openOrCreate(path, s3 = s3Settings)
                  val w      =
                    new LogWarehouse(
                      path,
                      openCatalogs.getOrElseUpdate(opened.id, opened),
                      name,
                      schemaKeys = true,
                      expiryBytes = expiryBytes,
                      expiryFiles = expiryFiles
                    )
                  if building || inTransaction then
                    w.beginRefreshed()
                  schemaDatabases(name) = w
                  catalog.createSchema(
                    Catalog.TableSchema(Some(catalogName), name),
                    Catalog.CreateMode.CREATE_IF_NOT_EXISTS
                  )
                  w.tables.foreach(register)
                  w
                }
            }
        }
      }

  // Whether `schema` names a database of the `lstoreSchemas` folder other than the connector's
  private def isOtherSchema(schema: String): Boolean =
    schemaDatabaseRoot.isDefined &&
      !StatementClock.locked(lock)(replacedSchemas(schema.toLowerCase)) &&
      !Warehouse.sameName(schema, schemaName) &&
      !Warehouse.sameName(schema, WvletEngineSession.SystemSchema) && !schema.startsWith("$")

  // Opens the databases of the schemas that the `lstoreSchemas` folder holds
  private def openSchemaDatabases(): Unit = schemaDatabaseRoot.foreach { root =>
    SourceIO
      .listFiles(root)
      .map(p => SourceIO.fileName(p.toString.stripSuffix("/")))
      .filter(n => schemaFolder(n).contains(n) && isOtherSchema(n))
      .foreach(schemaDatabase(_, create = false))
  }

  if owner.isEmpty && shared.isEmpty then
    registerConfiguredTables()
    registerBenchmarkTables()
    registerWarehouseTables()
    openSchemaDatabases()

  // A rejected s3Endpoint may hold keys, so it is not printed
  private def property[A](key: String, expected: String)(parse: String => Option[A]): Option[A] =
    config
      .properties
      .get(key)
      .map { v =>
        parse(v.toString).getOrElse(
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"${key} of connector '${config.name}' must be ${expected}: ${UrlRedaction.redact(
                  v.toString
                )}"
            )
        )
      }

  private def booleanProperty(key: String): Boolean = property(key, "true or false")(
    _.toBooleanOption
  ).getOrElse(false)

  // The TPC-H (prepareTPCH) and TPC-DS (prepareTPCDS) tables, generated while they're scanned. A
  // name that a dataDir / tables entry or the other benchmark also registers is an error
  private def registerBenchmarkTables(): Unit =
    def scaleFactor(key: String): Double = property(key, "a number")(_.toDoubleOption).getOrElse(
      WvletEngineSession.defaultScaleFactor
    )
    if booleanProperty("prepareTPCH") then
      TpchGen.sources(scaleFactor("tpchScaleFactor")).foreach(registerUnique(_))
    if booleanProperty("prepareTPCDS") then
      TpcdsGen.sources(scaleFactor("tpcdsScaleFactor")).foreach(registerUnique(_))

  end registerBenchmarkTables

  private def originOf(t: TableSource): String =
    t match
      case _: TpchSource =>
        "a TPC-H table (prepareTPCH)"
      case _: TpcdsSource =>
        "a TPC-DS table (prepareTPCDS)"
      case _ =>
        "registered from files"

  // Register a table that no other source may name, so a query never silently reads the other
  // table. `origin` says where `t` comes from
  private def registerUnique(t: TableSource, origin: Option[String] = None): Unit =
    engine
      .catalog
      .find(t.name)
      .foreach { other =>
        val thisOrigin  = origin.getOrElse(originOf(t))
        val otherOrigin = originOf(other)
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Table ${t.name} of connector '${config
                .name}' is both ${thisOrigin} and ${otherOrigin}; " + "rename one of them"
          )
      }
    register(t)

  // Tables of the warehouse; a name that a dataDir / tables entry, prepareTPCH, or prepareTPCDS
  // also registers is an error
  private def registerWarehouseTables(): Unit = warehouse.foreach { w =>
    w.schemas
      .foreach { s =>
        catalog.createSchema(
          Catalog.TableSchema(Some(catalogName), s),
          Catalog.CreateMode.CREATE_IF_NOT_EXISTS
        )
      }
    w.tables
      .foreach { t =>
        // A table that the profile names itself is the one to read
        if !readsSchemasOnly || engine.catalog.find(t.name).isEmpty then
          registerUnique(t, Some(s"in the warehouse (${t.path})"))
      }
  }

  // The hosted catalog that table `key` names, with the schema (a nested namespace has dots) and the
  // table
  private def hostedOf(key: String): Option[(HostedCatalog, String, String)] =
    if hosted.isEmpty then
      None
    else
      key.split("\\.").toList match
        case c :: rest if rest.nonEmpty =>
          hosted
            .get(c.toLowerCase)
            .map { h =>
              val schema =
                if rest.size == 1 then
                  h.defaultSchema
                else
                  rest.init.mkString(".")
              (h, schema, rest.last)
            }
        case _ =>
          None

  // Fails when `statement` changes `name` of a hosted catalog
  private def checkNotHosted(name: String, statement: String = "This statement"): Unit = hostedOf(
    name
  ).foreach { (h, _, _) =>
    h.writer
    throw HostedCompileCatalog.notSupported(h, statement)
  }

  // Runs `write` on the hosted catalog that table `name` belongs to; false when it is in none
  private def onHosted(
      name: String
  )(write: (HostedCatalog, HostedTableWriter, String, String) => Unit): Boolean =
    hostedOf(name) match
      case Some((h, schema, table)) =>
        val w = h.writer
        outsideTransaction(s"Writing to the ${h.kind} ${h.name}")
        if building then
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(s"A build can't write to the ${h.kind} ${h.name}")
        write(h, w, schema, table)
        true
      case None =>
        false

  private def saveToHosted(save: Save)(using Context): Boolean =
    onHosted(save.targetName) { (h, w, schema, table) =>
      val name                      = s"${h.name}.${schema}.${table}"
      def unsupported(what: String) = throw HostedCompileCatalog.notSupported(h, what)
      def rows(): (wvlet.lang.engine.EngineResult, Seq[TableRead]) = writer.executeWithReads(
        save.inputRelation,
        queryEngine
      )
      def writeFiles(
          columns: Option[Schema],
          names: Seq[String],
          append: Boolean,
          ifNotExists: Boolean = false
      ): Unit =
        var target: HostedTarget = null
        try
          writer.writeToTarget(name, save.inputRelation, columns, names, writeEngine) {
            (writeId, reads) =>
              target = w.fileTarget(schema, table, writeId, append, ifNotExists, reads)
              target
          }
        catch
          case _: WvletLangException if target != null && target.lostToCreator =>
            ()
      save match
        case s: SaveTo if s.saveOptions.nonEmpty =>
          unsupported(s"The option ${s.saveOptions.head.key.fullName} of save to")
        case s: SaveTo =>
          if !s.ifNotExists || h.find(schema, table, name).isEmpty then
            TableWriter.checkKeyNames(s.child)
            if w.whyNotInTasks(schema, table).isEmpty then
              writeFiles(None, Nil, append = false, ifNotExists = s.ifNotExists)
            else
              val (result, reads)    = rows()
              val (columns, batches) = writer.rowsFor(name, result)
              if s.ifNotExists then
                w.createWith(schema, table, columns, batches)
              else
                w.replace(schema, table, columns, batches, reads)
        case a: AppendTo if a.keyColumns.isEmpty && !a.isMerge =>
          val existing = h
            .columns(schema, table)
            // A missing table is created from its declaration
            .orElse(
              TableBindings
                .declarationAtRun(a.targetName)
                .map(d => unconstrained(h, tableSpecOf(a.targetName, d.columns)))
            )
          val names = a.columns.map(_.leafName)
          if w.whyNotInTasks(schema, table).isEmpty then
            writeFiles(existing, names, append = true)
          else
            val (columns, batches) = writer.rowsFor(name, rows()._1, existing, names)
            w.append(schema, table, columns, batches)
        case _: AppendTo =>
          unsupported("append to with keys")
        case other =>
          unsupported(other.nodeName)
      end match
    }

  private def createHosted(c: CreateTable, spec: TableWriter.TableSpec): Boolean =
    onHosted(c.table.fullName) { (h, w, schema, table) =>
      val exists = h.find(schema, table, table).isDefined
      if exists && !c.ifNotExists && !c.replace then
        throw StatusCode
          .TABLE_ALREADY_EXISTS
          .newException(s"Table ${h.name}.${schema}.${table} already exists")
      if !exists || c.replace then
        w.create(schema, table, unconstrained(h, spec), replace = exists)
    }

  // Other engines write a catalog's tables too, and wouldn't keep Wvlet's constraints and defaults
  private def unconstrained(h: HostedCatalog, spec: TableWriter.TableSpec): Schema =
    if spec.uniqueKeys.nonEmpty || spec.columns.exists(s => s.notNull || s.default != null) then
      throw HostedCompileCatalog.notSupported(h, "A constraint or default of a column")
    spec.schema

  private def dropHosted(d: DropTable): Boolean =
    onHosted(d.table.fullName) { (h, w, schema, table) =>
      if !w.drop(schema, table) && !d.ifExists then
        throw StatusCode
          .TABLE_NOT_FOUND
          .newException(s"Table ${h.name}.${schema}.${table} is not found")
    }

  /** The compile-time catalog of the hosted catalog `name` */
  def hostedCatalog(name: String): Catalog = HostedCompileCatalog(
    hosted.getOrElse(
      name.toLowerCase,
      throw StatusCode.CATALOG_NOT_FOUND.newException(s"Catalog ${name} is not found")
    )
  )

  /** Let `compiler` resolve the tables of the hosted catalogs */
  def registerHostedCatalogs(compiler: Compiler): Unit = WvletEngineSession.registerHosted(
    compiler,
    hosted.values
  )

  /** Close the clients of the hosted catalogs, and stop the processes of script functions */
  override def close(): Unit =
    try CloseAll(hosted.values.toSeq*)
    finally engine.catalog.scriptFunctions.close()

  /** Resolve a relative path against `baseDir` */
  def resolvePath(path: String): String =
    if SourceIO.isAbsolutePath(path) || path.contains("://") then
      path
    else
      s"${baseDir.stripSuffix("/")}/${path}"

  private def registerConfiguredTables(): Unit =
    config
      .properties
      .get("dataDir")
      .foreach { dir =>
        val folder = LocalFile(resolvePath(dir.toString))
        if !folder.isDirectory then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"dataDir of connector '${config.name}' is not a folder: ${folder.path}")
        folder
          .listFiles
          .filterNot(_.name.startsWith("."))
          .foreach { f =>
            WvletEngineSession
              .sourceOf(
                WvletEngineSession.tableNameOf(f.name),
                f.path,
                f.isDirectory,
                binaryAsString = engine.binaryAsString
              )
              .foreach(register)
          }
      }
    config
      .properties
      .get("tables")
      .foreach {
        case m: Map[?, ?] =>
          m.foreach { case (name, path) =>
            val resolved = resolvePath(path.toString)
            val src      = WvletEngineSession
              .sourceOf(
                name.toString,
                resolved,
                SourceIO.isDirectory(resolved),
                s3Settings,
                engine.binaryAsString
              )
              .getOrElse(
                throw StatusCode
                  .INVALID_ARGUMENT
                  .newException(
                    s"Unsupported data file for table ${name}: ${RemoteFiles.display(resolved)}"
                  )
              )
            register(src)
          }
        case other =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"'tables' of connector '${config.name}' must be an object of table name -> path"
            )
      }

  end registerConfiguredTables

  /**
    * Register a table to the engine, and its schema to the compile-time catalog when reading it is
    * cheap: Parquet footers, in-memory and generated tables. JSON / CSV schemas need a full parse,
    * so those tables stay untyped at compile time and are read only when a query scans them
    */
  def register(source: TableSource): Unit =
    engine.catalog.register(source)
    source match
      case _: ParquetSource | _: MemTable | _: GeneratedSource | _: ViewSource =>
        registerSchema(source)
      case _ =>

  /**
    * Register a query-scoped table, e.g. a source connector's table read when a query scans it,
    * without adding it to the compile-time catalog. Drop it with [[dropTemporary]] when the query
    * finishes, which also closes a source that is `AutoCloseable`. Holds the session lock, so
    * stages staging in parallel can register their tables
    */
  def registerTemporary(table: TableSource): Unit =
    StatementClock.locked(lock) {
      temporaries += table.name.toLowerCase
      engine.catalog.register(table)
    }

  /** Drop a table registered with [[registerTemporary]]; a missing table is ignored */
  def dropTemporary(name: String): Unit =
    lock.synchronized(temporaries -= name.toLowerCase)
    dropAndClose(name)

  // Closes a source holding connections (remote fragments), e.g. scans a LIMIT stopped early
  private def dropAndClose(key: String): Unit =
    val source = engine.catalog.find(key)
    writer.dropTable(key, ifExists = true)
    source.foreach {
      case c: AutoCloseable =>
        c.close()
      case _ =>
    }

  // Session tables (tool summaries, staged sources) keep their names under `use <alias>`
  private val temporaries: mutable.Set[String] =
    shared.fold(mutable.Set.empty[String])(_.temporaries)

  // A table whose schema can't be read stays queryable (the engine reports the error at scan
  // time) but untyped at compile time
  private def registerSchema(source: TableSource): Unit =
    try
      val columns = source.schema.fields.map(f => Catalog.TableColumn(f.name, f.ptype.toDataType))
      // Tables keyed `s.t` (see tableKey) belong to schema s
      val (schema, table) =
        source.name.lastIndexOf('.') match
          case -1 =>
            (schemaName, source.name)
          case i =>
            (source.name.substring(0, i), source.name.substring(i + 1))
      catalog.createSchema(
        Catalog.TableSchema(Some(catalogName), schema),
        Catalog.CreateMode.CREATE_IF_NOT_EXISTS
      )
      if catalog.tableExists(schema, table) then
        catalog.updateColumns(schema, table, columns)
      else
        catalog.createTable(
          Catalog.TableDef(Catalog.TableName(Some(catalogName), Some(schema), table), columns),
          Catalog.CreateMode.FAIL_IF_EXISTS
        )
    catch
      case NonFatal(e) =>
        warn(s"Failed to read the schema of table ${source.name}: ${e.getMessage}")

  private val writer: TableWriter =
    shared.fold(TableWriter(engine, writerWarehouse))(
      _.writer.layered(engine, writerWarehouse, isOwnKey)
    )

  // Registers the warehouse tables that other writers changed since the last statement
  private def refreshWarehouse(): Unit = (warehouse.toSeq ++ schemaDatabaseList ++ attached.values)
    .foreach(w => refreshed(w.refresh()))

  // Whether a table that this session saved in memory hides the stored one of its name
  private def isHidden(name: String): Boolean =
    readsSchemasOnly &&
      engine
        .catalog
        .find(name)
        .exists {
          case _: WarehouseTable =>
            false
          case _ =>
            true
        }

  // Registers the tables that a refresh found changed, and unregisters the dropped ones
  private def refreshed(changes: (Seq[TableSource], Seq[String])): Unit =
    val changed = changes._1.filterNot(t => isHidden(t.name))
    val dropped = changes._2.filterNot(isHidden)
    dropped.foreach { name =>
      engine.catalog.drop(name)
      writer.forgetSpec(name)
    }
    changed.foreach { t =>
      writer.forgetSpec(t.name)
      register(t)
    }

  // Report engine-internal binding errors as user errors with a status code
  private def guarded[A](body: => A): A =
    refreshWarehouse()
    try
      body
    catch
      case e: UnsupportedCorrelation =>
        throw StatusCode.NOT_IMPLEMENTED.newException(e.getMessage, e)
      case e: ColumnNotFound =>
        throw StatusCode.COLUMN_NOT_FOUND.newException(e.getMessage, e)

  private def run(r: Relation)(using ctx: Context): EngineResult = guarded(
    queryEngine.execute(pinReads(r))
  )

  /** The engine's physical plan of a query with the rows it expects, without running it */
  def explain(r: Relation)(using ctx: Context): String = guarded(
    queryEngine.explainWithEstimates(pinReads(r))
  )

  /** Runs `body` while SQL can read the rows of query `r` as table `name`, without storing them */
  def withQueryAs[A](name: String, r: Relation)(body: => A)(using ctx: Context): A =
    guarded(registerTemporary(engine.viewOf(name, pinReads(r))(fullTableName)))
    try body
    finally dropTemporary(name)

  /** The columns of a query, from its plan: no row is read */
  def schemaOf(r: Relation)(using ctx: Context): DataType.SchemaType = guarded(
    EngineTableRows.schemaOf(queryEngine.schemaOf(pinReads(r)))
  )

  /** Run a query, and return its physical plan with the rows and the time of each operator */
  def explainAnalyze(r: Relation)(using ctx: Context): String = guarded(
    queryEngine.explainAnalyze(pinReads(r))
  )

  // ---- Transaction blocks ----

  // Whether this session runs a transaction block, and the L-Store database it writes to once a
  // write picks one
  private def inTransaction: Boolean              = owner.isDefined
  private var transactionDb: Option[LogWarehouse] = None

  /** The L-Store database (alias, else folder) the running transaction block has written to */
  def writesDatabase: Option[String] = transactionDb.map(w => w.alias.getOrElse(w.root))

  private def logWarehouses: Seq[LogWarehouse] =
    warehouse
      .toSeq
      .collect { case l: LogWarehouse =>
        l
      } ++ schemaDatabaseList ++ attached.values

  private def schemaDatabaseList: Seq[LogWarehouse] = lock.synchronized(
    schemaDatabases.values.toSeq
  )

  // Database `w`, which a write to `key` in the open transaction block stages into
  private def staging(w: LogWarehouse, key: String): LogWarehouse =
    transactionDb match
      case Some(db) if !(db eq w) =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"A transaction block writes to one database, but ${key} is in another one than " +
              "the block's earlier writes"
          )
      case _ =>
        transactionDb = Some(w)
        w

  /**
    * Run `body` as a transaction block, on a session of its own that `body` receives and whose
    * statements it runs: its writes to one L-Store database are staged, reads in it see them, and
    * other users of this session don't. When `body` returns true (no test failed) and `rollback` is
    * false, they commit at one version; otherwise, or on an error, they are discarded. A conflict
    * with a concurrent commit re-runs the block against the new version, up to
    * [[WvletEngineSession.TransactionRetries]] times.
    */
  def transaction(rollback: Boolean)(body: WvletEngineSession => Boolean): Unit =
    if inTransaction then
      throw StatusCode.SYNTAX_ERROR.newException("transaction blocks don't nest")
    def attempt(retries: Int): Unit =
      val block   = openBlock()
      val publish =
        try
          body(block) && !rollback
        catch
          case e: Throwable =>
            try
              endBlock(block, publish = false)
            catch
              case cleanup: Throwable =>
                e.addSuppressed(cleanup)
            throw e
      try
        endBlock(block, publish)
      catch
        case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT && retries > 0 =>
          debug(s"Re-running the transaction block after a conflict: ${e.getMessage}")
          attempt(retries - 1)
    attempt(WvletEngineSession.TransactionRetries)

  // A session for one transaction block, reading every L-Store database at the version its staged
  // changes are based on
  private def openBlock(): WvletEngineSession =
    refreshWarehouse()
    val block = lock.synchronized {
      if building && logWarehouses.nonEmpty then
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException("A transaction block can't run while a build is open on its session")
      val b = new WvletEngineSession(config, baseDir, Some(this), None)
      b.openCatalogs ++= openCatalogs
      b.attached ++= attached.map((alias, w) => alias -> w.sibling())
      b.memoryDatabases ++= memoryDatabases
      b.schemaDatabases ++= schemaDatabases.map((schema, w) => schema -> w.sibling())
      b.replacedSchemas ++= replacedSchemas
      b.temporaries ++= temporaries
      b.schemas ++= schemas
      b
    }
    block.catalog.addAll(catalog)
    try
      block.beginBlock()
      block
    catch
      case e: Throwable =>
        block.logWarehouses.filter(_.inTransaction).foreach(_.endTransaction(publish = false))
        throw e

  // The tables outside L-Store and the schemas that a block started with
  private var inheritedTables  = Map.empty[String, TableSource]
  private var inheritedSchemas = Set.empty[String]

  private def beginBlock(): Unit =
    // The owner's registrations may be behind the version the block starts on
    engine.catalog.registeredTables.filter(isLogTable).foreach(t => engine.catalog.drop(t.name))
    logWarehouses.foreach(
      _.beginTransactionWithTables().filterNot(t => isHidden(t.name)).foreach(register)
    )
    inheritedTables = sessionTables
    inheritedSchemas = schemas.toSet

  private def isLogTable(t: TableSource): Boolean =
    t.isInstanceOf[WarehouseTable] && !lock.synchronized(temporaries(t.name.toLowerCase)) &&
      logOf(t.name).isDefined

  // The registered tables that no L-Store database holds, by lower-case name
  private def sessionTables: Map[String, TableSource] =
    engine.catalog.registeredTables.filterNot(isLogTable).map(t => t.name.toLowerCase -> t).toMap

  // Commits or discards what `block` staged, registers the tables as committed, then runs the
  // after-write maintenance of a committed block once
  private def endBlock(block: WvletEngineSession, publish: Boolean): Unit =
    val db        = block.transactionDb
    val tables    = db.map(_.stagedTables).getOrElse(Nil)
    var committed = false
    try
      try
        try block
            .logWarehouses
            .filter(w => w.inTransaction && !db.exists(_ eq w))
            .foreach(_.endTransaction(publish = false))
        finally db.foreach(w => committed = w.endTransaction(publish).isDefined)
      finally
        block.stopScriptFunctions()
        adoptSessionTables(block)
        if committed then
          // Schemas created without a table, which registering tables doesn't add
          block.catalog.listSchemaNames.foreach(addCompileSchema)
        refreshWarehouse()
    finally
      if committed then
        // This session's own warehouse keeps count of what expiry is due, unless it switched branch
        db.map(w => logWarehouses.find(_.catalog eq w.catalog).getOrElse(w))
          .foreach(writer.maintain(_, tables))

  private def addCompileSchema(name: String): Unit = catalog.createSchema(
    Catalog.TableSchema(Some(catalogName), name),
    Catalog.CreateMode.CREATE_IF_NOT_EXISTS
  )

  // Takes over what `block` made that isn't part of its transaction: tables in memory, such as the
  // summary of a flow run, and the databases of new schemas
  private def adoptSessionTables(block: WvletEngineSession): Unit = lock.synchronized {
    block
      .schemaDatabases
      .foreach { (schema, w) =>
        if !schemaDatabases.contains(schema) then
          openCatalogs.getOrElseUpdate(w.catalog.id, w.catalog)
          schemaDatabase(schema, create = false)
      }
    val created = block.schemas.toSet -- block.inheritedSchemas
    schemas ++= created
    created.foreach(addCompileSchema)
    schemas --= block.inheritedSchemas -- block.schemas
    val tables = block.sessionTables
    tables.foreach { (name, t) =>
      if !block.inheritedTables.get(name).exists(_ eq t) then
        writer.forgetSpec(name)
        if block.temporaries(name) then
          registerTemporary(t)
        else
          register(t)
    }
    (block.inheritedTables.keySet -- tables.keySet).foreach { name =>
      temporaries -= name
      unregisterTable(name)
    }
  }

  // Statements that attach or pin databases, or name a committed version, run outside blocks
  private def outsideTransaction(what: String): Unit =
    if inTransaction then
      throw StatusCode.NOT_IMPLEMENTED.newException(s"${what} can't run inside a transaction block")

  // ---- GPU offload: the `gpu` connector property, `use gpu`, and `use cpu` ----

  @volatile
  private var gpuOn: Boolean = owner.orElse(shared).fold(gpuRequested)(_.gpuOn)

  private def gpuRequested: Boolean =
    val requested = property("gpu", "true or false")(_.toBooleanOption)
    if requested.contains(true) && !Accelerators.isGpuInstalled && !Accelerators.isGpuDisabled then
      warn(
        "The connector sets gpu: true, but the GPU plugin is not installed: run `wvlet install gpu`"
      )
    requested.getOrElse(Accelerators.enabledByDefault) && Accelerators.isGpuInstalled &&
    !Accelerators.isGpuDisabled

  @volatile
  private var gpuEngine: Option[WvletEngine] = None

  // The engine running queries on the CPU: `engine`, or a copy with other planner optimizations
  @volatile
  private var cpuEngine: WvletEngine =
    owner
      .orElse(shared)
      .fold(engine)(
        _.cpuEngine.withCatalog(engine.catalog).withLocationCredentials(() => credentialsInUse)
      )

  /**
    * Run the following queries with only the planner optimizations `o` enables, e.g. to compare a
    * query with an optimization off
    */
  def setOptimizer(o: OptimizerOptions): Unit = lock.synchronized {
    cpuEngine = engine.withOptimizer(o)
    gpuEngine = None
  }

  /** The planner optimizations that the queries of this session run with */
  def optimizer: OptimizerOptions = cpuEngine.optimizer

  @volatile
  private var cluster: Option[PlanAccelerator] = owner.orElse(shared).flatMap(_.cluster)

  /** Offer the queries of this session that don't use the GPU to the cluster behind `a` */
  def useCluster(a: PlanAccelerator): Unit = cluster = Some(a)

  /** Whether queries may run on a cluster */
  def hasCluster: Boolean = cluster.isDefined

  /** Whether queries of this session offload to the GPU */
  def usesGpu: Boolean = gpuOn

  private def queryEngine(using ctx: Context): WvletEngine =
    val placement = ctx.requiredPlacement.orElse(ctx.global.queryPlacement)
    // A session that asked for the cluster gets it, also when the connector uses the GPU
    if !gpuOn || (cluster.isDefined && placement.contains(QueryPlacement.Cluster)) then
      cluster.fold(cpuEngine)(a => cpuEngine.withAccelerator(placement.fold(a)(a.withPlacement)))
    else
      gpuEngine.getOrElse {
        lock.synchronized {
          gpuEngine.getOrElse {
            Accelerators.gpu() match
              case Right(a) =>
                val e = cpuEngine.withAccelerator(a)
                gpuEngine = Some(e)
                e
              case Left(why) =>
                Accelerators.warnUnavailable(why, msg => warn(msg))
                gpuOn = false
                cpuEngine
          }
        }
      }

  /**
    * `use gpu` or `use cpu`: run the following queries of this session with or without the GPU
    * accelerator. Fails with the reason when the GPU can't run here. Returns a message for the user
    */
  def useDevice(device: String): String =
    // The choice outlives the block
    owner.foreach(_.useDevice(device))
    device match
      case WvletEngineSession.CpuDevice =>
        gpuOn = false
        "Switched to the CPU"
      case _ =>
        if Accelerators.isGpuDisabled then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException("Can't use the GPU: WVLET_GPU is off for this process")
        Accelerators.gpu() match
          case Right(a) =>
            useGpu(a)
            "Switched to the GPU"
          case Left(why) =>
            throw StatusCode.INVALID_ARGUMENT.newException(s"Can't use the GPU: ${why}")

  /** Run the following queries of this session on the GPU accelerator `a` */
  private[runner] def useGpu(a: PlanAccelerator): Unit = lock.synchronized {
    if gpuEngine.isEmpty then
      gpuEngine = Some(cpuEngine.withAccelerator(a))
    gpuOn = true
  }

  // ---- L-Store databases: attach, versions, snapshots, clones ----

  // The warehouse a write to table `key` goes to: `<alias>.<schema>.<table>` names an attached
  // database, and an unknown alias is an error rather than a new in-memory table. Inside a
  // transaction block, it must be the block's L-Store database
  private def writerWarehouse(key: String): Option[Warehouse] =
    val w = targetWarehouse(key)
    if inTransaction then
      w match
        case _ if scratchWrites.get() =>
          w
        case Some(l: LogWarehouse) =>
          Some(staging(l, key))
        case _ =>
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"A transaction block writes only to L-Store tables, and ${key} isn't one: set " +
                "the connector's lstore property, or attach a database with use '<path>' as <alias>"
            )
    else
      w

  private val scratchWrites =
    new ThreadLocal[Boolean]:
      override def initialValue(): Boolean = false

  /**
    * Run `body`, whose writes are a flow run's own stage tables rather than published tables:
    * inside a transaction block they don't pick the block's database, and they commit only if they
    * land in it
    */
  def scratch[A](body: => A): A =
    val before = scratchWrites.get()
    scratchWrites.set(true)
    try body
    finally scratchWrites.set(before)

  private def targetWarehouse(key: String): Option[Warehouse] =
    checkNotHosted(key)
    checkReadable(key)
    key.split("\\.").toList match
      case a :: s :: _ :: Nil if lock.synchronized(memoryDatabases(a.toLowerCase)) =>
        if !Warehouse.sameName(s, "main") then
          throw StatusCode
            .SCHEMA_NOT_FOUND
            .newException(s"Schema ${s} not found: the in-memory database ${a} has only main")
        None
      case a :: _ :: _ :: Nil =>
        Some(
          attached.getOrElse(
            a.toLowerCase,
            throw StatusCode
              .CATALOG_NOT_FOUND
              .newException(s"Unknown database ${a} in ${key}: attach it with use '<path>' as ${a}")
          )
        )
      case _ if readsSchemasOnly =>
        None
      case s :: _ :: Nil if isOtherSchema(s) =>
        schemaDatabase(s, create = true)
      case _ =>
        warehouse

  // The L-Store database that table `key` belongs to
  private def logOf(key: String): Option[LogWarehouse] =
    key.split("\\.").toList match
      case a :: _ :: _ :: Nil =>
        attached.get(a.toLowerCase)
      case s :: _ :: Nil if isOtherSchema(s) =>
        schemaDatabase(s, create = false)
      case _ =>
        warehouse.collect { case l: LogWarehouse =>
          l
        }

  // A committed workspace write runs the after-write maintenance a table write does; a block runs
  // it once when it ends
  private def afterWorkspaceWrite(w: LogWarehouse): Unit =
    if !inTransaction then
      writer.maintain(w, Nil)

  // The database a workspace write to `key` goes to, the open transaction block's if any
  private def writeLog(key: String, what: String): LogWarehouse =
    val w = requireLog(key, what)
    if inTransaction then
      staging(w, key)
    else
      w

  private def requireLog(key: String, what: String, writes: Boolean = true): LogWarehouse =
    val w = logOf(key).getOrElse(
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"${what} needs an L-Store database" +
            hostedOf(key).fold(
              ": set the connector's lstore property, or import one with " +
                "import database '<path>' [as <alias>]"
            )((h, _, _) => s", not the ${h.kind} ${h.name}")
        )
    )
    if writes then
      checkMayChange(w, what)
    w

  private def checkMayChange(w: LogWarehouse, what: String): Unit =
    if readsSchemasOnly && isSchemaDatabase(w) then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"${what} would change ${w
              .root}, which holds the tables of wvlet build and is only read " +
            s"here. To change it, import it with import database '${w.root}' as <alias>"
        )

  // The relation name of `system.<name>` or `<alias>.system.<name>`
  private def systemRelation(key: String): Option[String] =
    key.toLowerCase.split("\\.").toList match
      case "system" :: rel :: Nil =>
        Some(rel)
      case a :: "system" :: rel :: Nil if attached.contains(a) =>
        Some(rel)
      case _ =>
        None

  private val catalogsSchema = Schema(
    IndexedSeq(
      Field("alias", PType.Str),
      Field("id", PType.Str),
      Field("path", PType.Str),
      Field("version", PType.Int64),
      Field("current", PType.Bool)
    )
  )

  // `system.catalogs`: the session's L-Store databases, the connector's own first
  private def catalogsTable(name: String): MemTable =
    def row(alias: String, w: LogWarehouse): Seq[Any] = Seq(
      alias,
      w.catalog.id,
      w.root,
      w.pinnedSeq,
      currentDb.getOrElse(catalogName) == alias
    )
    val own = warehouse.collect { case l: LogWarehouse =>
      row(catalogName, l)
    }
    val rows = own.toSeq ++ attached.map((a, w) => row(a, w))
    MemTable(name, catalogsSchema, Seq(LogSystemTables.batchOf(catalogsSchema, rows)), Nil)

  // `show catalogs`, `databases`, `schemas`, and `tables` list the connector's catalog, the
  // imported databases, and the built-in tpch and tpcds catalogs. A Show becomes a table key
  // `$show/<kind>/<catalog>/<schema>/<like>`, read when the statement runs (see showTable)
  import WvletEngineSession.{ShowKeyPrefix, SystemSchema}

  private def showKey(s: Show): Option[String] =
    val like = s
      .likePattern
      .collect { case l: StringLiteral =>
        l.unquotedValue
      }
      .getOrElse("")
    def ours(c: String): Boolean =
      isOwnCatalog(c) || isAttached(c) || hosted.contains(c.toLowerCase)
    def catalogOf(c: String): String =
      if isConnectorName(c) then
        catalogName
      else
        c
    // The catalog and schema whose tables `show tables [in ...]` lists
    def tablesIn(parts: List[String]): Option[(String, String)] =
      parts match
        case Nil =>
          Some(currentDb.fold((catalogName, schemaName))(db => (db, "main")))
        case a :: Nil if isAttached(a) =>
          Some((a.toLowerCase, "main"))
        case a :: Nil if hosted.contains(a.toLowerCase) =>
          Some((a, hosted(a.toLowerCase).defaultSchema))
        // A nested namespace has dots
        case c :: sc if sc.nonEmpty && hosted.contains(c.toLowerCase) =>
          Some((c, sc.mkString(".")))
        case c :: Nil if isConnectorName(c) =>
          Some((catalogName, schemaName))
        case sc :: Nil
            if currentDb.exists(db =>
              sc.equalsIgnoreCase("main") || attached.get(db).exists(_.hasSchema(sc))
            ) =>
          Some((currentDb.get, sc))
        case sc :: Nil if sc.equalsIgnoreCase(SystemSchema) =>
          Some(("", SystemSchema))
        case sc :: Nil =>
          Some((catalogName, sc))
        case c :: sc :: Nil if ours(c) =>
          Some((catalogOf(c), sc))
        case _ =>
          None
    val parts =
      if s.inExpr.isEmpty then
        Nil
      else
        s.inExpr.nameParts
    val target: Option[(String, String, String)] =
      s.showType match
        case ShowType.catalogs | ShowType.databases =>
          Some(("catalogs", "", ""))
        case ShowType.schemas =>
          parts match
            case Nil =>
              Some(("schemas", "", ""))
            case c :: Nil if ours(c) || BenchmarkCatalogs.isBenchmark(c) =>
              Some(("schemas", catalogOf(c), ""))
            case _ =>
              None
        case ShowType.tables =>
          tablesIn(parts).map((c, sc) => ("tables", c, sc))
        case ShowType.versions =>
          Some(("versions", tableKey(parts.mkString(".")), ""))
        case ShowType.log =>
          Some(("log", tableKey(parts.mkString(".")), ""))
        case _ =>
          None
    target.map((kind, c, sc) => s"${ShowKeyPrefix}${kind}/${c}/${sc}/${like}")

  end showKey

  // The schemas of the connector's catalog: the default one, created ones, and those of tables
  private def connectorSchemas: Seq[String] =
    val ofTables = engine
      .catalog
      .tableNames
      .map(_.split("\\.").toList)
      .collect {
        case sc :: _ :: Nil if !sc.startsWith("$") =>
          sc
      }
    val created = lock.synchronized(schemas.toSeq)
    (
      schemaName +: (
        created ++ warehouse.toSeq.flatMap(_.schemas) ++ schemaDatabaseList.map(_.defaultSchema) ++
          ofTables
      )
    ).map(_.toLowerCase).distinct.sorted

  // `show tables in [c.]system`: the relations of database `db`, the tables of a user schema
  // named `system`, and, when unqualified, the session's own
  private def systemTablesOf(db: String, unqualified: Boolean): Seq[String] =
    val hasLog = attached.get(db.toLowerCase).orElse(logOf("t")).isDefined
    val rels   =
      if hasLog then
        LogSystemTables.schemas.keys.toSeq
      else
        Nil
    val session =
      if !unqualified then
        Nil
      else if hasLog then
        Seq("catalogs", "branches")
      else
        Seq("catalogs")
    (session ++ rels ++ tablesOf(db, SystemSchema)).distinct.sorted

  // The tables of schema `sc` of catalog `c`, as `show tables` lists them
  private def tablesOf(c: String, sc: String): Seq[String] = hosted
    .get(c.toLowerCase)
    .map(_.tables(sc).sorted)
    .getOrElse(ownTablesOf(c, sc))

  private def ownTablesOf(c: String, sc: String): Seq[String] =
    val names = engine.catalog.tableNames.filterNot(n => n.contains('@') || n.startsWith("$"))
    val alias = c.toLowerCase
    names
      .map(_.split("\\.").toList)
      .collect {
        case a :: s :: t :: Nil
            if isAttached(alias) && a.equalsIgnoreCase(alias) && s.equalsIgnoreCase(sc) =>
          t
        case t :: Nil if !isAttached(alias) && sc.equalsIgnoreCase(schemaName) =>
          t
        case s :: t :: Nil if !isAttached(alias) && s.equalsIgnoreCase(sc) =>
          t
      }
      .distinct
      .sorted

  private def showTable(key: String): MemTable =
    val kind :: c :: sc :: rest = key.stripPrefix(ShowKeyPrefix).split("/", -1).toList: @unchecked
    val like                    = rest.mkString("/")
    val pattern                 = java
      .util
      .regex
      .Pattern
      .compile(
        like.flatMap {
          case '%' =>
            ".*"
          case '_' =>
            "."
          case ch =>
            java.util.regex.Pattern.quote(ch.toString)
        },
        java.util.regex.Pattern.CASE_INSENSITIVE
      )
    def matches(name: String): Boolean = like.isEmpty || pattern.matcher(name).matches()
    def str(cols: String*): Schema     = Schema(cols.map(n => Field(n, PType.Str)).toIndexedSeq)
    if kind == "versions" then
      return requireLog(c, s"show versions in ${c}", writes = false).versionsTable(c, key)
    if kind == "log" then
      return requireLog(c, s"show log in ${c}", writes = false).workspaceLog(c, key)
    val (schema, rows) =
      kind match
        case "catalogs" =>
          val names =
            (catalogName +: (attached.keys ++ memoryDatabases).toSeq.sorted) ++
              hosted.values.map(_.name).toSeq.sorted ++ BenchmarkCatalogs.catalogNames
          (str("name"), names.filter(matches).map(Seq(_)))
        // `show schemas` alone asks no service: it lists the schemas of the session's own databases
        case "schemas" if hosted.contains(c.toLowerCase) =>
          val h = hosted(c.toLowerCase)
          (str("catalog", "name"), h.schemas.filter(matches).sorted.map(Seq(h.name, _)))
        case "schemas" =>
          val benchmark = BenchmarkCatalogs
            .schemaNames(c)
            .getOrElse(Nil)
            .map(s => Seq(c.toLowerCase, s))
          val own = connectorSchemas ++ logOf("t").map(_ => SystemSchema)
          val all =
            own.distinct.map(s => Seq(catalogName, s)) ++
              attached
                .toSeq
                .sortBy(_._1)
                .flatMap((a, w) => (w.schemas :+ SystemSchema).map(s => Seq(a, s))) ++
              memoryDatabases.toSeq.sorted.map(a => Seq(a, "main")) ++ benchmark
          (
            str("catalog", "name"),
            all.filter(r => (c.isEmpty || r.head.equalsIgnoreCase(c)) && matches(r(1)))
          )
        case _ if sc.equalsIgnoreCase(SystemSchema) =>
          val names = systemTablesOf(
            if c.isEmpty then
              currentDb.getOrElse(catalogName)
            else
              c
            ,
            c.isEmpty
          )
          (str("name"), names.filter(matches).map(Seq(_)))
        case _ =>
          (str("name"), tablesOf(c, sc).filter(matches).map(Seq(_)))
    MemTable(key, schema, Seq(LogSystemTables.batchOf(schema, rows)), Nil)

  end showTable

  private val branchesSchema = Schema(
    IndexedSeq(
      Field("name", PType.Str),
      Field("parent", PType.Str),
      Field("fork_version", PType.Int64),
      Field("version", PType.Int64),
      Field("current", PType.Bool),
      Field("last_commit_millis", PType.Int64),
      Field("own_files", PType.Int64),
      Field("own_bytes", PType.Int64)
    )
  )

  // `show branches` / `system.branches`: the branches of the connector's database, main first
  private def branchesTable(name: String): MemTable =
    val w                               = currentLog("show branches", writes = false)
    val main                            = w.catalog.onBranch(LogBranches.Main)
    val usage                           = BranchUsage.of(main)
    def usageOf(name: String): Seq[Any] =
      // A branch created after the usage pass lists no usage
      val u = usage.getOrElse(name, BranchUsage(None, 0, 0L))
      Seq(u.lastCommitMillis.orNull, u.ownFiles.toLong, u.ownBytes)
    val rows = (
      Seq[Any](LogBranches.Main, null, null, main.head, w.branch == LogBranches.Main) ++
        usageOf(LogBranches.Main)
    ) +:
      main
        .branches
        .sortBy(_.name)
        .map(b =>
          Seq[Any](
            b.name,
            b.parent,
            b.forkSeq,
            main.headOf(b).map(Long.box).orNull,
            w.branch == b.name
          ) ++ usageOf(b.name)
        )
    MemTable(name, branchesSchema, Seq(LogSystemTables.batchOf(branchesSchema, rows)), Nil)

  /**
    * The suffix of a pinned read's table key: the version a pin names, the name of a branch, which
    * never starts with a digit, or `changes:<from>:<to>:<net>:<key columns>:<subscription>` for
    * `changes(t, ...)`, its `to` empty when the call names none and its subscription empty unless
    * `since` names one
    */
  private def pinKey(w: LogWarehouse, pin: TablePin): String =
    pin match
      case TablePin.AtBranch(b) =>
        val name = b.toLowerCase
        LogBranches.checkName(name)
        name
      case c: TablePin.Changes =>
        val net =
          if c.net then
            1
          else
            0
        c.since.foreach(LogSubscriptions.checkName)
        s"${ChangesPin}${c.from}:${c.to.fold("")(_.toString)}:${net}:${c.key.mkString(",")}:" +
          c.since.getOrElse("")
      case f: TablePin.Files =>
        val glob =
          f.glob
            .fold("")(g =>
              java.util.Base64.getUrlEncoder.withoutPadding.encodeToString(g.getBytes("UTF-8"))
            )
        s"${FilesPin}${f.content.getOrElse("")}:${glob}"
      case other =>
        w.seqOf(other).toString

  private val ChangesPin = "changes:"
  private val FilesPin   = "files:"

  // The table of `files(docs, ...)`, `read_text`, or `read_bytes` from the pin suffix pinKey made
  private def filesOf(w: LogWarehouse, base: String, pin: String, as: String): TableSource =
    pin.stripPrefix(FilesPin).split(":", -1) match
      case Array(content, glob) =>
        w.workspaceFiles(
          base,
          w.pinnedSeq,
          Option.when(glob.nonEmpty)(String(java.util.Base64.getUrlDecoder.decode(glob), "UTF-8")),
          as,
          Option.when(content.nonEmpty)(content)
        )
      case _ =>
        throw StatusCode.UNEXPECTED_STATE.newException(s"Invalid files key: ${as}")

  // The table of `changes(t, ...)` from the pin suffix pinKey made
  private def changesOf(w: LogWarehouse, base: String, pin: String, as: String): TableSource =
    pin.stripPrefix(ChangesPin).split(":", -1) match
      case Array(from, to, net, key, since) if w.isWorkspace(base) =>
        if key.nonEmpty || since.nonEmpty then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException("changes() of a workspace pairs paths and takes no key or subscription")
        w.workspaceChanges(
          base,
          from.toLong,
          to.toLongOption.getOrElse(w.pinnedSeq),
          net == "1",
          as
        )
      case Array(from, to, net, key, since) =>
        // Without `to`, the version this statement reads, decided when it runs
        val end = to.toLongOption.getOrElse(w.pinnedSeq)
        w.changesTable(
          base,
          // A subscription's cursor when the statement runs: past `end` (another consumer advanced
          // it since), there is nothing to read
          if since.isEmpty then
            from.toLong
          else
            w.subscriptionCursor(since, base).min(end)
          ,
          end,
          net == "1",
          key.split(",").toSeq.filter(_.nonEmpty),
          as
        )
      case _ =>
        throw StatusCode.UNEXPECTED_STATE.newException(s"Invalid changes key: ${as}")

  /**
    * Tables made on demand, never registered: `<key>@<version>` or `<key>@<branch>` (a table at a
    * catalog version or a branch's latest, as the compile-time catalog names `from t at version
    * 120`) and the catalog relations `system.<name>`, at the statement's pinned version
    */
  private def onDemand(key: String): Option[TableSource] =
    val (base, pin) =
      key.lastIndexOf('@') match
        case -1 =>
          (key, None)
        case i =>
          (key.substring(0, i), Some(key.substring(i + 1)))
    if !key.startsWith(ShowKeyPrefix) then
      checkReadable(base)
    if key.startsWith(ShowKeyPrefix) then
      Some(showTable(key))
    else if base.equalsIgnoreCase("system.catalogs") then
      Some(catalogsTable(key))
    else if base.equalsIgnoreCase("system.branches") then
      Some(branchesTable(key))
    else if pin.isEmpty && hostedOf(key).isDefined then
      hostedOf(key).flatMap((h, schema, table) => h.find(schema, table, key))
    else
      logOf(base).flatMap { w =>
        (systemRelation(base), pin.map(p => p.toLongOption.toLeft(p))) match
          case (None, Some(Right(p))) if p.startsWith(ChangesPin) =>
            Some(changesOf(w, base, p, key))
          case (None, Some(Right(p))) if p.startsWith(FilesPin) =>
            Some(filesOf(w, base, p, key))
          case (None, Some(Left(seq))) if w.isWorkspaceAt(base, seq) =>
            Some(w.workspaceFiles(base, seq, None, key))
          case (None, None) if w.isWorkspace(base) =>
            Some(w.workspaceFiles(base, w.pinnedSeq, None, key))
          case (Some(rel), Some(Right(branch))) =>
            w.systemTableOnBranch(rel, branch, key)
          case (Some(rel), version) =>
            w.systemTable(rel, version.flatMap(_.left.toOption).getOrElse(w.pinnedSeq), key)
          case (None, Some(Left(seq))) =>
            Some(w.tableAtVersion(base, seq, key))
          case (None, Some(Right(branch))) =>
            Some(w.tableOnBranch(base, branch, key))
          case (None, None) =>
            None
      }
    end if

  end onDemand

  // Types `from t at version 120` (as table `t@120`) and the catalog relations at compile time
  private object compileTables extends EngineCatalog.CompileTables:
    override def isAttached(name: String): Boolean =
      WvletEngineSession.this.isAttached(name) || hosted.contains(name.toLowerCase)

    override def current: Option[String] = currentDb

    override def database(name: String): Option[Catalog] =
      Option.when(WvletEngineSession.this.isAttached(name))(databaseCatalog(name.toLowerCase))

    override def find(
        name: Catalog.TableName,
        defaultSchema: String,
        pin: Option[TablePin]
    ): Option[Catalog.TableDef] =
      val key = tableKey(name.fullName)
      if pin.isEmpty then
        hostedOf(key) match
          case Some((h, schema, table)) =>
            return HostedCompileCatalog(h).findTable(schema, table)
          case None =>
      val source: Option[TableSource] =
        pin match
          // A workspace's are typed by their columns alone; they are read when the statement runs
          case Some(f: TablePin.Files) =>
            logOf(key)
              .filter(_.isWorkspace(key))
              .map(_ => MemTable(key, LogWorkspaces.filesSchemaOf(f.content), Nil, Nil))
          case Some(c: TablePin.Changes) if logOf(key).exists(_.isWorkspace(key)) =>
            Some(MemTable(key, LogWorkspaces.changeSchema, Nil, Nil))
          // Typed by the table's columns at `to`; the changes are read when the statement runs
          case Some(c: TablePin.Changes) =>
            try
              logOf(key).map(w =>
                w.tableAtVersion(key, c.to.getOrElse(w.pinnedSeq), s"${key}@${pinKey(w, c)}")
              )
            catch
              case e: WvletLangException if e.statusCode == StatusCode.TABLE_NOT_FOUND =>
                None
          // Databases and `use` of a script take effect when it runs, after it compiles; reads
          // they decide are left to pinReads
          case Some(p) =>
            try
              logOf(key).flatMap(w => onDemand(s"${key}@${pinKey(w, p)}"))
            catch
              case e: WvletLangException if e.statusCode == StatusCode.TABLE_NOT_FOUND =>
                None
          case None if key.equalsIgnoreCase("system.catalogs") =>
            Some(catalogsTable(key))
          case None if key.equalsIgnoreCase("system.branches") =>
            Some(MemTable(key, branchesSchema, Nil, Nil))
          case None if systemRelation(key).isEmpty =>
            logOf(key)
              .filter(_.isWorkspace(key))
              .map(_ => MemTable(key, LogWorkspaces.entrySchema, Nil, Nil))
          case None =>
            systemRelation(key).flatMap(rel =>
              logOf(key)
                .flatMap(_ => LogSystemTables.schemas.get(rel))
                .map(schema => MemTable(key, schema, Nil, Nil))
            )
      source.map { t =>
        Catalog.TableDef(
          Catalog.TableName(None, None, t.name.split("\\.").last),
          t.schema.fields.map(f => Catalog.TableColumn(f.name, f.ptype.toDataType))
        )
      }

    end find

  end compileTables

  /**
    * Point the pinned reads that the typer left unresolved (`from t at version 120`, compiled
    * without this session's catalog) at the table of that version, `t@120`, keeping `t` as the name
    * its columns are qualified with. `show branches` reads `system.branches`
    */
  private def pinReads[P <: LogicalPlan](plan: P): P =
    def atVersion(fullName: String, leaf: String, pin: TablePin, span: Span): Relation =
      val key  = tableKey(fullName)
      val what =
        pin match
          case c: TablePin.Changes =>
            s"changes(${fullName}, ${c.args})"
          case f: TablePin.Files =>
            s"${f.function}(${fullName})"
          case p =>
            s"${fullName} ${p.wvlet}"
      val w = requireLog(key, what, writes = false)
      AliasedRelation(
        TableRef(DoubleQuotedIdentifier(s"${key}@${pinKey(w, pin)}", span), span),
        NameExpr.fromString(leaf, span),
        None,
        span
      )
    plan
      .transformUp {
        case t: TableRef if t.pin.nonEmpty =>
          atVersion(t.name.fullName, t.name.leafName, t.pin.get, t.span)
        // Typed by a catalog that has no versions: its latest shape, still named `t`
        case t: TableScan if t.pin.nonEmpty && !t.name.name.contains('@') =>
          atVersion(t.name.fullName, t.name.name, t.pin.get, t.span)
        case s: Show if s.showType == ShowType.branches && s.inExpr.isEmpty =>
          TableRef(DoubleQuotedIdentifier("system.branches", s.span), s.span)
        case s: Show if s.showType == ShowType.subscriptions =>
          TableRef(DoubleQuotedIdentifier(tableKey("system.subscriptions"), s.span), s.span)
        case s: Show =>
          showKey(s).map(k => TableRef(DoubleQuotedIdentifier(k, s.span), s.span)).getOrElse(s)
      }
      .asInstanceOf[P]

  end pinReads

  private def databaseRoot(path: StringLiteral): String =
    val p = path.unquotedValue
    if RemoteAccess.isRemote(p) then
      p.stripSuffix("/")
    else
      resolvePath(p).replace("/./", "/").stripSuffix("/")

  // Registers database `w` under `alias`
  private def install(alias: String, w: LogWarehouse): Unit =
    lock.synchronized {
      attached(alias) = w
    }
    w.tables.foreach(register)

  /** Whether `alias` can name a database that this session opens */
  def canBeDatabaseAlias(alias: String): Boolean =
    try
      checkAlias(alias)
      true
    catch
      case _: WvletLangException =>
        false

  // An alias must name no other catalog and no attached database
  private val anotherAlias = "Choose another alias with as <alias>"

  private def checkAlias(alias: String): Unit =
    val name = alias.toLowerCase
    if name == catalogName.toLowerCase || name == "system" || name == "tpch" || name == "tpcds" then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"${alias} can't be a database alias: it names another catalog. ${anotherAlias}"
        )
    // `use gpu` / `use cpu` switch the device, so a database can't take those names
    if WvletEngineSession.isDevice(name) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"${alias} can't be a database alias: use ${alias} switches the device. ${anotherAlias}"
        )
    if isAttached(name) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Database ${alias} is imported already: read a table of it at a version with " +
            s"from ${alias}.main.<table> at version <n>, or import another one with as <alias>"
        )
    if hosted.contains(name) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"${alias} can't be a database alias: it names a catalog of the profile. ${anotherAlias}"
        )
    val replaced = replaceableSchema(name).toSeq.flatMap(_.tables).map(_.name.toLowerCase).toSet
    if name == schemaName.toLowerCase || hasOwnSchema(name) ||
      (hasSchema(name) && replaceableSchema(name).isEmpty) ||
      engine
        .catalog
        .tableNames
        .map(_.toLowerCase)
        .exists(t => t.startsWith(s"${name}.") && !replaced(t))
    then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"${alias} can't be a database alias: it names a schema of connector ${config.name}. " +
            anotherAlias
        )

  end checkAlias

  // The database of a schema that is only read here, which gives its name to an attached database
  private def replaceableSchema(name: String): Option[LogWarehouse] =
    if readsSchemasOnly then
      schemaDatabase(name, create = false)
    else
      None

  private def replaceSchema(name: String): Unit = replaceableSchema(name).foreach { w =>
    w.tables.foreach(t => engine.catalog.drop(t.name))
    lock.synchronized {
      schemaDatabases.remove(name)
      replacedSchemas += name
    }
  }

  private def attachAt(root: String, alias: String, catalog: LogCatalog): Unit =
    checkAlias(alias)
    installAt(root, alias, catalog)

  private def installAt(root: String, alias: String, catalog: LogCatalog): Unit =
    val name   = alias.toLowerCase
    val shared = lock.synchronized(openCatalogs.getOrElseUpdate(catalog.id, catalog))
    replaceSchema(name)
    install(
      name,
      new LogWarehouse(
        root,
        shared,
        "main",
        Some(name),
        expiryBytes = expiryBytes,
        expiryFiles = expiryFiles
      )
    )

  // The database that names without a catalog part resolve in: one imported, after `use <alias>`
  @volatile
  private var currentDb: Option[String] = owner.orElse(shared).flatMap(_.currentDb)

  /**
    * The compile-time catalog of database `alias`, imported on this session:
    * `<alias>.<schema>.<table>` names resolve and type through it while another connector is active
    */
  def databaseCatalog(alias: String): Catalog =
    val name = alias.toLowerCase
    new LazyCatalog(alias, DBType.Wvlet, () => catalog):
      // Its names are its own, whichever database is the current one
      override def currentDatabase: Option[String]         = None
      override def database(name: String): Option[Catalog] = None

      // The compile-time catalog has the schemas of all databases, as `<alias>.<schema>`
      override def listSchemas: Seq[Catalog.TableSchema] = catalog
        .listSchemas
        .filter(_.name.startsWith(s"${name}."))
        .map(s => s.copy(catalog = Some(alias), name = s.name.stripPrefix(s"${name}.")))

      override def listSchemaNames: Seq[String] = listSchemas.map(_.name)

      override def schemaExists(schemaName: String): Boolean = catalog.schemaExists(
        s"${name}.${schemaName}"
      )

      override def listCurrentTableNames(schemaName: String): Seq[String] = listTableNames(
        schemaName
      )

      override def findTable(schemaName: String, tableName: String): Option[Catalog.TableDef] =
        catalog.findTable(Catalog.TableName(Some(name), Some(schemaName), tableName), schemaName)

      override def findTable(
          tableName: Catalog.TableName,
          defaultSchema: String
      ): Option[Catalog.TableDef] = findTable(
        tableName.schema.getOrElse(defaultSchema),
        tableName.name
      )

      override def findTableAt(
          tableName: Catalog.TableName,
          defaultSchema: String,
          pin: TablePin
      ): Option[Catalog.TableDef] =
        val schema = tableName.schema.getOrElse(defaultSchema)
        catalog.findTableAt(
          Catalog.TableName(Some(name), Some(schema), tableName.name),
          schema,
          pin
        )

      override def listTables(schemaName: String): Seq[Catalog.TableDef] =
        val schema = s"${name}.${schemaName}"
        if catalog.schemaExists(schema) then
          catalog.listTables(schema)
        else
          Nil

      override def listTableNames(schemaName: String): Seq[String] = listTables(schemaName).map(
        _.name
      )

      override def tableExists(schemaName: String, tableName: String): Boolean =
        findTable(schemaName, tableName).isDefined
    end new

  end databaseCatalog

  /** Whether `name` is a database imported with `import database '<path>' as name` */
  def isImported(name: String): Boolean = isAttached(name)

  /**
    * `use [database] <name>`: makes imported database `name` the current one, so `t` and `main.t`
    * name its tables, or with the connector's own catalog name, returns to the connector's database
    * (for the shorthand `use <name>`, only when another database is current). False when `name` is
    * neither, leaving it to the connector and schema forms of `use`
    */
  def useDatabase(name: String, explicit: Boolean = false): Boolean = lock.synchronized {
    val n = name.toLowerCase
    if isAttached(n) then
      outsideTransaction(s"use ${name}")
      currentDb = Some(n)
      true
    else if (explicit || currentDb.nonEmpty) && isOwnCatalog(name) then
      outsideTransaction(s"use ${name}")
      currentDb = None
      true
    else
      false
  }

  /** Whether `name` is a database imported on this session */
  def isDatabase(name: String): Boolean = isAttached(name)

  /**
    * Runs procedure `call [<database>.]<name>(...)` of a database's catalog: of database
    * `qualifier`, or the current database. Returns the result row's (connector, tool, status,
    * content), the shape of [[CallTool.resultType]]. L-Store implements
    * [[WvletEngineSession.procedures]]
    */
  def callProcedure(c: CallTool)(using ctx: Context): List[String] =
    val name = c.toolName.fullName
    val loc  = c.sourceLocation
    val w    = c
      .qualifier
      .map(q =>
        lock
          .synchronized(attached.get(q.fullName.toLowerCase))
          .getOrElse(
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"Database ${q.fullName} is not imported", loc)
          )
      )
      .getOrElse(
        logOf(currentDb.fold("t")(d => s"${d}.main.t")).getOrElse(
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"${name} is not supported by catalog ${currentDb.getOrElse(catalogName)}: " +
                "only an L-Store database has it. Import one with " +
                "import database '<path>' [as <alias>]",
              loc
            )
        )
      )
    if !name.equalsIgnoreCase("check") then
      checkMayChange(w, s"call ${name}")
    if !WvletEngineSession.procedures.contains(name.toLowerCase) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"The L-Store catalog has no procedure ${name} (available: ${WvletEngineSession
              .procedures
              .mkString(", ")})",
          loc
        )
    val db = w.alias.getOrElse(catalogName)
    name.toLowerCase match
      case "set_retention" =>
        List(db, name, "ok", setRetention(w, c))
      case "set_workspace" =>
        outsideTransaction("call set_workspace")
        val args = tableArgs(c, Set("main_commits"))
        val mode = args.getOrElse(
          "main_commits",
          throw StatusCode
            .INVALID_ARGUMENT
            .newException("set_workspace needs main_commits: 'direct' or 'merges'", loc)
        )
        w.setMainCommits(w.keyOfArg(args("table")), mode)
        List(
          db,
          name,
          "ok",
          JSON
            .JSONObject(
              Seq(
                "workspace"    -> JSON.JSONString(args("table")),
                "main_commits" -> JSON.JSONString(mode)
              )
            )
            .toJSON
        )
      case "rewrite_files" =>
        List(db, name, "ok", rewriteFiles(w, c))
      case "add_files" =>
        val args = tableArgs(c, Set("files", "ignore_extra_columns", "add_again"))
        List(
          db,
          name,
          "ok",
          w.addFiles(
              w.keyOfArg(args("table")),
              filesArg(c, args),
              flagArg(c, args, "ignore_extra_columns"),
              flagArg(c, args, "add_again")
            )
            .toJSON
        )
      case "remove_files" =>
        val args = tableArgs(c, Set("files"))
        List(db, name, "ok", w.removeFiles(w.keyOfArg(args("table")), filesArg(c, args)).toJSON)
      case "repack" =>
        outsideTransaction("call repack")
        val ws = tableArgs(c, Set.empty)("table")
        List(db, name, "ok", w.repack(w.keyOfArg(ws)).toJSON)
      case "create_text_index" =>
        val args    = tableArgs(c, Set("columns", "tokenizer"))
        val columns = args
          .get("columns")
          .map(_.split(',').map(_.trim).filter(_.nonEmpty).toSeq)
          .filter(_.nonEmpty)
          .getOrElse(
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                "create_text_index needs columns: 'c1, c2', the string columns to index",
                loc
              )
          )
        val tokenizer = args.get("tokenizer").map(TextAnalyzer.of).getOrElse(TextAnalyzer.default)
        val built     = w.createTextIndex(w.keyOfArg(args("table")), columns, tokenizer)
        List(db, name, "ok", built.toJSON)
      case "create_vector_index" =>
        val args   = tableArgs(c, Set("column", "metric"))
        val column = args
          .get("column")
          .filter(_.nonEmpty)
          .getOrElse(
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                "create_vector_index needs column: 'c', the column of vectors to index",
                loc
              )
          )
        val metric = metricArg(c, args).getOrElse(VectorMetric.Cosine)
        val built  = w.createVectorIndex(w.keyOfArg(args("table")), column, metric)
        List(db, name, "ok", built.toJSON)
      case "build_text_index" | "build_vector_index" =>
        val args    = tableArgs(c, Set("rebuild"))
        val rebuild = flagArg(c, args, "rebuild")
        List(
          db,
          name,
          "ok",
          w.buildIndex(indexKind(name.toLowerCase), w.keyOfArg(args("table")), rebuild).toJSON
        )
      case "drop_text_index" | "drop_vector_index" =>
        val isVector = name.equalsIgnoreCase("drop_vector_index")
        val args     = tableArgs(
          c,
          if isVector then
            Set("column", "metric")
          else
            Set.empty
        )
        val table   = args("table")
        val key     = w.keyOfArg(table)
        val dropped =
          if isVector then
            w.dropVectorIndex(key, args.get("column"), metricArg(c, args))
          else
            w.dropIndex(indexKind(name.toLowerCase), key)
        List(
          db,
          name,
          "ok",
          JSON
            .JSONObject(
              Seq("table" -> JSON.JSONString(table), "dropped" -> JSON.JSONBoolean(dropped))
            )
            .toJSON
        )
      case "export_iceberg" =>
        val args    = tableArgs(c, Set("version"))
        val version = args
          .get("version")
          .map(v =>
            v.toLongOption
              .filter(_ > 0)
              .getOrElse(
                throw StatusCode
                  .INVALID_ARGUMENT
                  .newException(s"Argument version of export_iceberg must be a version: ${v}", loc)
              )
          )
        List(db, name, "ok", w.exportIceberg(w.keyOfArg(args("table")), version).toJSON)
      case "drop_iceberg_export" =>
        val table   = tableArgs(c, Set.empty)("table")
        val dropped = w.dropIcebergExport(w.keyOfArg(table))
        List(
          db,
          name,
          "ok",
          JSON
            .JSONObject(
              Seq("table" -> JSON.JSONString(table), "dropped" -> JSON.JSONBoolean(dropped))
            )
            .toJSON
        )
      case other =>
        if c.args.nonEmpty then
          throw StatusCode.INVALID_ARGUMENT.newException(s"${name} takes no arguments", loc)
        other match
          case "check" =>
            val result = w.checkNow()
            List(
              db,
              name,
              if result.ok then
                "ok"
              else
                "failed"
              ,
              result.toJSON
            )
          case "expire" =>
            List(db, name, "ok", w.expireNow().toJSON)
          case "remove_orphans" =>
            List(db, name, "ok", w.removeOrphansNow().toJSON)
          case "compact_catalog" =>
            List(db, name, "ok", w.compactNow().toJSON)
    end match

  end callProcedure

  // `call set_retention(days: 30, versions: 3, dropped_days: 7[, table: 't'])`: returns the
  // policy as JSON
  private def setRetention(w: LogWarehouse, c: CallTool)(using Context): String =
    val loc  = c.sourceLocation
    val args =
      c.args
        .map { a =>
          val key = a
            .name
            .map(_.name.toLowerCase)
            .getOrElse(
              throw StatusCode
                .INVALID_ARGUMENT
                .newException(
                  "set_retention takes named arguments: days, versions, dropped_days, table",
                  loc
                )
            )
          val value =
            a.value match
              case l: Literal =>
                l.unquotedValue
              case other =>
                throw StatusCode
                  .INVALID_ARGUMENT
                  .newException(s"Argument ${key} of set_retention must be a literal value", loc)
          key -> value
        }
        .toMap
    args
      .keys
      .find(k => !Set("days", "versions", "dropped_days", "table").contains(k))
      .foreach(k =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"set_retention has no argument ${k}", loc)
      )
    def number[A](key: String, f: String => Option[A]): Option[A] = args
      .get(key)
      .map(v =>
        f(v).getOrElse(
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"Argument ${key} of set_retention must be a number: ${v}", loc)
        )
      )
    val days     = number("days", RetentionPolicy.parseDays)
    val versions = number("versions", _.toIntOption)
    val dropped  = number("dropped_days", RetentionPolicy.parseDays)
    if days.isEmpty && versions.isEmpty && dropped.isEmpty then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException("set_retention needs days, versions, or dropped_days", loc)
    if dropped.nonEmpty && args.contains("table") then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          "dropped_days is a policy of the database: call set_retention(dropped_days: N) " +
            "without table",
          loc
        )
    val table = args.get("table").map(t => w.keyOfArg(t))
    val p     = w.setRetention(table, days, versions, dropped)
    val obj   =
      Seq(
        "days" -> (
          if p.days.isInfinite then
            JSON.JSONString(RetentionPolicy.Forever)
          else
            JSON.JSONDouble(p.days)
        ),
        "versions" -> JSON.JSONLong(p.versions)
      ) ++ Option.when(table.isEmpty)("dropped_days" -> JSON.JSONDouble(p.droppedDays)) ++
        args.get("table").map(t => "table" -> JSON.JSONString(t))
    JSON.JSONObject(obj).toJSON

  end setRetention

  // The metric of a vector index, if the call names one
  private def metricArg(c: CallTool, args: Map[String, String])(using
      Context
  ): Option[VectorMetric] = args
    .get("metric")
    .map(name =>
      VectorMetric
        .of(name)
        .getOrElse(
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"Unknown metric ${name}: use one of ${VectorMetric
                  .values
                  .map(_.name)
                  .mkString(", ")}",
              c.sourceLocation
            )
        )
    )

  // The kind of index in the name of a procedure, such as `build_text_index`
  private def indexKind(procedure: String): TableIndex =
    TableIndex.all.find(k => procedure.endsWith(s"_${k.kind}_index")).get

  // The path that argument `files` of a procedure names, from the session's folder when relative
  private def filesArg(c: CallTool, args: Map[String, String])(using Context): String = resolvePath(
    args
      .get("files")
      .filter(_.nonEmpty)
      .getOrElse(
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"${c.toolName.fullName} needs files: '<path of a file, folder, or folder/*.mpc1>'",
            c.sourceLocation
          )
      )
  )

  // An argument that is true or false, false when left out
  private def flagArg(c: CallTool, args: Map[String, String], name: String)(using
      Context
  ): Boolean =
    args.get(name).map(_.toLowerCase) match
      case None | Some("false") =>
        false
      case Some("true") =>
        true
      case Some(other) =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Argument ${name} of ${c.toolName.fullName} must be true or false: ${other}",
            c.sourceLocation
          )

  // The arguments of `call <procedure>('<table>'[, name: value...])`, keyed by name, with the
  // table under "table"
  private def tableArgs(c: CallTool, named: Set[String])(using Context): Map[String, String] =
    val loc   = c.sourceLocation
    val proc  = c.toolName.fullName
    val usage =
      s"${proc} takes a table" +
        Option
          .when(named.nonEmpty)(s", then named arguments: ${named.toSeq.sorted.mkString(", ")}")
          .getOrElse("")
    val args =
      c.args
        .zipWithIndex
        .map { (a, i) =>
          val key =
            a.name match
              case Some(n) =>
                n.name.toLowerCase
              case None if i == 0 =>
                "table"
              case None =>
                throw StatusCode.INVALID_ARGUMENT.newException(usage, loc)
          if key != "table" && !named.contains(key) then
            throw StatusCode.INVALID_ARGUMENT.newException(s"${proc} has no argument ${key}", loc)
          a.value match
            case l: Literal =>
              key -> l.unquotedValue
            case _ =>
              throw StatusCode
                .INVALID_ARGUMENT
                .newException(s"Argument ${key} of ${proc} must be a literal value", loc)
        }
        .toMap
    if !args.contains("table") then
      throw StatusCode.INVALID_ARGUMENT.newException(usage, loc)
    args

  end tableArgs

  // `call rewrite_files(['<table>'][, sort_by: 'c1,c2', small_bytes: n, target_bytes: n])`: one
  // table, or every table of the current branch, as JSON
  private def rewriteFiles(w: LogWarehouse, c: CallTool)(using Context): String =
    val loc     = c.sourceLocation
    val allowed = Set("table", "sort_by", "small_bytes", "target_bytes")
    val args    =
      c.args
        .zipWithIndex
        .map { (a, i) =>
          val key =
            a.name match
              case Some(n) =>
                n.name.toLowerCase
              case None if i == 0 =>
                "table"
              case None =>
                throw StatusCode
                  .INVALID_ARGUMENT
                  .newException(
                    "rewrite_files takes a table, then named arguments: sort_by, small_bytes, " +
                      "target_bytes",
                    loc
                  )
          val value =
            a.value match
              case l: Literal =>
                l.unquotedValue
              case other =>
                throw StatusCode
                  .INVALID_ARGUMENT
                  .newException(s"Argument ${key} of rewrite_files must be a literal value", loc)
          key -> value
        }
        .toMap
    args
      .keys
      .find(k => !allowed.contains(k))
      .foreach(k =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"rewrite_files has no argument ${k}", loc)
      )
    def bytes(key: String): Option[Long] = args
      .get(key)
      .map(v =>
        v.toLongOption
          .filter(_ > 0)
          .getOrElse(
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"Argument ${key} of rewrite_files must be a positive number of bytes: ${v}",
                loc
              )
          )
      )
    var options = RewriteOptions()
    bytes("small_bytes").foreach(b => options = options.withSmallBytes(b))
    bytes("target_bytes").foreach(b => options = options.withTargetBytes(b))
    args.get("sort_by").map(FileRewrite.parseSortBy).foreach(s => options = options.withSortBy(s))
    args.get("table") match
      case Some(t) =>
        FileRewriteResult(Seq(w.rewriteFiles(w.keyOfArg(t), options, engine.optimizer))).toJSON
      case None =>
        if options.sortBy.isDefined then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException("sort_by needs a table: call rewrite_files('<table>', sort_by: ...)", loc)
        w.rewriteAllFiles(options, engine.optimizer).toJSON

  end rewriteFiles

  /**
    * Runs the catalog procedures a query calls (`call compact_catalog()`,
    * `call <database>.compact_catalog()`), and `body` with each replaced by its one-row result,
    * which is dropped after `body`. Calls of a connector's tools stay
    */
  def withProcedureResults[A](q: Relation)(body: Relation => A)(using Context): A =
    val results = List.newBuilder[String]
    try body(runProcedures(q, results += _))
    finally results.result().foreach(dropTemporary)

  private def runProcedures(q: Relation, created: String => Unit)(using Context): Relation = q
    .transformUp {
      case c: CallTool if c.qualifier.forall(q => isDatabase(q.fullName)) =>
        val schema = StringRows.schemaOf(
          CallTool.resultType.fields.map(f => f.name.name -> f.dataType)
        )
        val row  = callProcedure(c).map(Some(_))
        val name =
          s"${AccessCheck.CallResultPrefix}${wvlet.uni.util.ULID.newULIDString.toLowerCase}"
        created(name)
        registerTemporary(MemTable(name, schema, Seq(StringRows.toBatch(schema, List(row)))))
        AccessCheck.allowOwnTable(name)
        TableRef(DoubleQuotedIdentifier(name, c.span), c.span)
    }
    .asInstanceOf[Relation]

  private def optionText(o: SaveOption): String =
    o.value match
      case l: StringLiteral =>
        l.unquotedValue
      case l: Literal =>
        l.stringValue
      case other =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"${o.key.leafName} takes a literal, not ${other.nodeName}")

  // `with message: '...'`, the only option of put and remove
  private def messageOf(options: List[SaveOption]): Option[String] = optionOf(
    options,
    "message",
    "put and remove"
  )

  // The value of `key`, the only option that `what` takes
  private def optionOf(options: List[SaveOption], key: String, what: String): Option[String] =
    options.foreach { o =>
      if !o.key.leafName.equalsIgnoreCase(key) then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Unknown option ${o.key.leafName}: ${what} takes only ${key}")
    }
    options.headOption.map(optionText)

  /**
    * The local files of `put`, each with its workspace path: a file goes to the target path, or
    * under the target folder by its name; a folder's files and a glob's matches keep their paths
    * below the folder (the glob's part before its first wildcard)
    */
  private def localUploads(p: PutWorkspaceFiles)(using Context): Seq[LogWorkspaces.Upload] =
    try
      LogWorkspaces.localUploads(
        p.source.unquotedValue,
        p.path.map(_.unquotedValue).getOrElse(""),
        resolvePath
      )
    catch
      case e: WvletLangException
          if e.sourceLocation == wvlet.lang.api.SourceLocation.NoSourceLocation =>
        throw e.statusCode.newException(e.getMessage, p.sourceLocation)

  // The L-Store database of the current database, for statements that name no table
  private def currentLog(what: String, writes: Boolean = true): LogWarehouse = requireLog(
    currentDb.fold("t")(d => s"${d}.main.t"),
    what,
    writes
  )

  /**
    * How to reach a database on an object store: `with profile: 'p', region: 'r', endpoint: 'u',
    * path_style: true`. Credentials themselves are never options, so they stay out of query text
    */
  private def storeOptions(options: List[SaveOption])(using Context): DatabaseStoreOptions =
    options.foldLeft(DatabaseStoreOptions.default) { (o, opt) =>
      val key                           = opt.key.fullName.toLowerCase
      def invalid(why: String): Nothing =
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Database option ${key} ${why}", opt.sourceLocation)
      def text: String =
        opt.value match
          case l: StringLiteral =>
            l.unquotedValue
          case _ =>
            invalid("takes a string literal")
      key match
        case "profile" =>
          o.withProfile(text)
        case "region" =>
          if !text.matches("[A-Za-z0-9-]+") then
            invalid("must be a region name")
          o.withRegion(text)
        case "endpoint" =>
          if !S3Settings.isEndpoint(text) then
            invalid("must be an http(s) URL without user info or a query")
          o.withEndpoint(text)
        case "path_style" =>
          opt.value match
            case b: BooleanLiteral =>
              o.withPathStyle(b.booleanValue)
            case _ =>
              invalid("takes true or false")
        case _ =>
          invalid(
            s"is unknown: an L-Store database takes ${DatabaseStoreOptions.names.mkString(", ")}" +
              " (credentials come from the named AWS profile, never from the query)"
          )
    }

  private def attach(a: AttachDatabase)(using Context): Unit =
    if a.path.unquotedValue == WvletEngineSession.MemoryPath then
      attachInMemory(a.alias.leafName, a.options)
    else
      val root = folderRoot(a.path)
      attachAt(root, a.alias.leafName, LogWarehouse.open(root, storeOptions(a.options), s3Settings))

  private def attachInMemory(alias: String, options: List[SaveOption])(using Context): Unit =
    options
      .headOption
      .foreach { o =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"An in-memory database takes no options: ${o.key.fullName}",
            o.sourceLocation
          )
      }
    checkAlias(alias)
    replaceSchema(alias.toLowerCase)
    lock.synchronized(memoryDatabases += alias.toLowerCase)
    addCompileSchema(s"${alias.toLowerCase}.main")

  // In-memory databases have only schema `main`
  private def checkNotInMemory(schema: NameExpr): Unit =
    val db =
      schemaKey(schema.fullName).split("\\.").toList match
        case a :: _ :: Nil =>
          Some(a.toLowerCase)
        case _ =>
          databaseOfSchema(schema.fullName)
    db.filter(d => lock.synchronized(memoryDatabases(d)))
      .foreach { d =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"The in-memory database ${d} has only the schema main")
      }

  /** The folder that `create database` or `import database` names, which options don't change */
  private[runner] def databaseFolderOf(c: CreateDatabase)(using Context): String =
    outsideTransaction("create database")
    c.options
      .headOption
      .foreach { o =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"A server opens databases with its own settings, so ${o.key.fullName} can't be set",
            o.sourceLocation
          )
      }
    folderRoot(c.path)

  private def createDatabase(c: CreateDatabase)(using Context): Unit =
    val alias   = c.alias.leafName
    val options = storeOptions(c.options)
    if !c.ifNotExists then
      val root = databaseRoot(c.path)
      checkAlias(alias)
      attachAt(root, alias, LogWarehouse.create(root, options, s3Settings))
    else
      val root = folderRoot(c.path)
      val same = lock.synchronized(attached.get(alias.toLowerCase).exists(_.root == root))
      if !same then
        checkAlias(alias)
        attachAt(root, alias, LogWarehouse.openOrCreate(root, options, s3Settings))

  private def folderRoot(path: StringLiteral)(using Context): String =
    val root = databaseRoot(path)
    if !RemoteAccess.isRemote(root) && SourceIO.existsFile(root) && !SourceIO.isDirectory(root) then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"The wvlet engine attaches L-Store database folders, not files: ${root}",
          path.sourceLocation
        )
    root

  // A view lives as long as the session: where tables are stored, one that vanished with it would
  // surprise
  private def storesTables(key: String): Boolean =
    hostedOf(key).isDefined || (
      key.split("\\.").toList match
        case s :: _ :: Nil if isOtherSchema(s) && !readsSchemasOnly =>
          true
        case _ =>
          targetWarehouse(key).isDefined
    )

  private def createView(v: CreateView)(using ctx: Context): Unit =
    outsideTransaction("save as view")
    val name = v.targetName
    val key  = tableKey(name)
    if storesTables(key) then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"The wvlet engine keeps views only in memory, and ${name} is in a stored database: use " + (
            if ctx.global.compilerOptions.hasOtherEngines then
              "materialized: 'table', or run on a SQL engine (e.g. -t duckdb)"
            else
              s"save to ${name} to keep the rows as a table"
          ),
          v.sourceLocation
        )
    engine.catalog.find(key) match
      case Some(existing) if !existing.isInstanceOf[ViewSource] || !v.replace =>
        throw StatusCode
          .TABLE_ALREADY_EXISTS
          .newException(s"${name} already exists: drop it first", v.sourceLocation)
      case _ =>
        register(engine.viewOf(key, v.child)(fullTableName))

  // A name of the table `name` means now that `use <alias>` doesn't change
  private def fullTableName(name: String): String =
    val key = tableKey(name)
    key.split("\\.").toList match
      case _ if key.startsWith(ShowKeyPrefix) =>
        key
      case t :: Nil =>
        s"${catalogName}.${schemaName}.${t}"
      case s :: t :: Nil =>
        s"${catalogName}.${s}.${t}"
      case _ =>
        key

  private def dropView(v: DropView)(using Context): Unit =
    outsideTransaction("drop view")
    val name = v.viewName.fullName
    val key  = tableKey(name)
    engine.catalog.find(key) match
      case Some(_: ViewSource) =>
        unregisterTable(key)
      case Some(_) =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"${name} is a table, not a view: use drop table", v.sourceLocation)
      case None if v.ifExists =>
      case None               =>
        throw StatusCode.TABLE_NOT_FOUND.newException(s"View not found: ${name}", v.sourceLocation)

  private def cloneTable(c: CloneTable)(using Context): Unit =
    val key    = tableKey(c.table.fullName)
    val source = tableKey(c.source.fullName)
    val w      = requireLog(key, "create table ... clone")
    if inTransaction then
      staging(w, key)
    if !logOf(source).exists(_ eq w) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"${c.source.fullName} and ${c.table.fullName} must be in one database: a clone shares " +
            "its source's files",
          c.sourceLocation
        )
    if engine.catalog.find(key).isDefined then
      throw StatusCode.TABLE_ALREADY_EXISTS.newException(s"Table ${key} already exists")
    writer.forgetSpec(key)
    register(w.cloneTable(key, source, c.pin.map(w.seqOf)))

  private def restoreTable(r: RestoreTable)(using Context): Unit =
    val key    = tableKey(r.table.fullName)
    val target = r.as.map(a => tableKey(a.fullName))
    val w      = requireLog(key, "restore table")
    target.foreach { t =>
      if !logOf(t).exists(_ eq w) then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"${r.table.fullName} and ${t} must be in one database: a restore keeps the table's " +
              "files",
            r.sourceLocation
          )
    }
    val seq = r.pin.map(w.seqOf)
    if w.restoresWorkspace(key, seq) then
      w.restoreWorkspace(key, seq, target)
    else
      val (restored, freed) = w.restoreTable(key, seq, target)
      freed.foreach { k =>
        engine.catalog.drop(k)
        writer.forgetSpec(k)
      }
      writer.forgetSpec(restored.name)
      register(restored)

  // ---- Branches of the connector's database ----

  private def branchName(name: NameExpr): String =
    val b = name.leafName.toLowerCase
    LogBranches.checkName(b)
    b

  // `use branch b`: registers the tables of branch b in place of the current branch's
  private def useBranch(u: UseBranch): Unit =
    val w    = currentLog("use branch")
    val name = branchName(u.name)
    shared match
      case Some(s) =>
        useOwnBranch(s, currentDb.getOrElse(""), name)
      case None =>
        w.useBranch(name).foreach(unregisterTable)
        w.tables.foreach(register)

  // Switches this client to branch `name` of database `alias`, whose tables it then has to itself. On
  // the branch of the shared session, it shares them again
  private def useOwnBranch(session: WvletEngineSession, alias: String, name: String): Unit =
    val base =
      session
        .logOf(
          if alias.isEmpty then
            "t"
          else
            s"${alias}.main.t"
        )
        .get
    def inDatabase(key: String): Boolean = isInDatabase(alias, key)
    val branch                           =
      Option.when(name != base.branch) {
        val w = base.sibling()
        w.useBranch(name)
        w
      }
    // Before taking the session lock, which a table's lookup under the writer's lock may take
    writer.dropOwn(inDatabase)
    lock.synchronized {
      ownBranches = ownBranches.removed(alias)
      LayeredMap.dropOwn(attached)(_ == alias)
      engine.catalog.dropOwn(inDatabase)
      catalog.dropOwn(
        isSchemaOf(alias, _),
        (schema, table) => inDatabase(compiledKey(schema, table))
      )
      branch.foreach { w =>
        // Files and tables in memory are on no branch. Those of running statements (`__wv_…`,
        // `__wvlet_…`) go away with them
        val unbranched = engine
          .catalog
          .sharedTables(inDatabase)
          .filterNot(t => session.isLogTable(t) || t.name.startsWith("__wv"))
        ownBranches = ownBranches.updated(alias, w)
        if alias.nonEmpty then
          attached(alias) = w
        unbranched.foreach(register)
        w.tables.foreach(register)
      }
      if ownBranches.isEmpty then
        session.branchClients -= this
      else
        session.branchClients += this
    }

  end useOwnBranch

  // `merge branch b [into main]`: an error when paths conflict, so a script stops there
  private def mergeBranch(m: MergeBranch)(using Context): Unit =
    outsideTransaction("merge branch")
    val w    = currentLog("merge branch")
    val into = m.into.map(branchName)
    m.options
      .foreach { o =>
        if !Seq("message", "resolver").exists(o.key.leafName.equalsIgnoreCase) then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"Unknown option ${o.key.leafName}: merge branch takes message and resolver"
            )
      }
    def option(k: String) = m.options.find(_.key.leafName.equalsIgnoreCase(k)).map(optionText)
    val resolver          = option("resolver")
    resolver.foreach(_ => UdfPolicy.checkCommandsAllowed("A merge resolver"))
    val out =
      w.mergeBranch(branchName(m.source), into, option("message")) match
        case c: StagedMerges.Outcome.Conflicts if resolver.isDefined =>
          w.resolveWith(resolver.get, into, Some(c.id))
        case o =>
          o
    reportConflicts(out, into.filter(_ != w.catalog.branch), m)

  // `rebase branch dev onto main [as dev2]`: a conflict stops it, and running it again goes on
  private def rebaseBranch(r: RebaseBranch)(using Context): Unit =
    outsideTransaction("rebase branch")
    val w      = currentLog("rebase branch")
    val source = branchName(r.source)
    val as     = r.as.map(branchName)
    // An in-place rebase of the session's branch re-creates it: read the new one's tables
    val before = Option.when(as.isEmpty && w.catalog.branch == source)(w.tables.map(_.name))
    val out    = w.rebaseBranch(source, branchName(r.onto), as)
    before.foreach { names =>
      names.foreach { t =>
        engine.catalog.drop(t)
        writer.forgetSpec(t)
      }
      w.tables.foreach(register)
    }
    out match
      case x: WorkspaceRebase.Outcome.Conflicts =>
        val c    = x.conflicts.conflicts.head
        val next =
          s"Rebasing stopped at version ${x.version} of ${source}, staged on branch ${x
              .branch}: `use branch ${x.branch}`, run `resolve ${c.name}/'${c
              .path}' using ours` (or theirs, base, or '<local file>') for each conflict in " +
            s"`from system.merge_conflicts`, then run the rebase again to go on"
        val e = StagedMerges.conflictError(x.conflicts, next)
        throw e.statusCode.newException(e.getMessage, r.sourceLocation)
      case _ =>
        ()

  // `revert changeset 12` or `cherry-pick changeset 12.1 from branch dev`, on the current branch
  private def pickChangeset(p: PickChangeset)(using Context): Unit =
    outsideTransaction(s"${p.operation} changeset")
    val w  = currentLog(s"${p.operation} changeset")
    val op = WorkspaceMerge.PickOp.values.find(_.label == p.operation).get
    reportConflicts(
      w.pickChangeset(
        op,
        p.version,
        p.ordinal,
        p.from.map(branchName),
        message = optionOf(p.options, "message", s"${p.operation} changeset")
      ),
      None,
      p,
      p.operation
    )

  // `resolve docs/'a.md' using ours`: an error only when the merge it finished found new conflicts
  private def resolveConflict(r: ResolveConflict)(using Context): Unit =
    outsideTransaction("resolve")
    val key   = tableKey(r.workspace.fullName)
    val using =
      r.using match
        case l: StringLiteral =>
          val path = l.unquotedValue
          LogWarehouse.ResolveUsing.File(LogWorkspaces.localFile(path, resolvePath))
        case side =>
          LogWarehouse.ResolveUsing.of(side.asInstanceOf[NameExpr].leafName)
    val merge = optionOf(r.options, "merge_id", "resolve")
    requireLog(key, "resolve").resolveConflict(
      key,
      r.path.unquotedValue,
      using,
      mergeId = merge
    ) match
      case c: StagedMerges.Outcome.Conflicts if !c.changed =>
        ()
      case o =>
        reportConflicts(o, None, r)

  private def reportConflicts(
      o: StagedMerges.Outcome,
      on: Option[String],
      at: DDL,
      what: String = "merge"
  )(using Context): Unit =
    o match
      case c: StagedMerges.Outcome.Conflicts =>
        val x    = c.conflicts.head
        val use  = on.fold("")(b => s"`use branch ${b}`, then ")
        val next =
          s"To settle them, ${use}list them with `from system.merge_conflicts` and run " +
            s"`resolve ${x.name}/'${x
                .path}' using ours` (or theirs, base, or '<local file>') for " +
            s"each; the last one commits the ${what}. `abort merge` drops it"
        val e = StagedMerges.conflictError(c, next)
        throw e.statusCode.newException(e.getMessage, at.sourceLocation)
      case _ =>
        ()

  // `create subscription <name> [on t1, t2] [with max_lag: '3 days']`
  private def createSubscription(c: CreateSubscription)(using Context): Unit =
    val w      = currentLog("create subscription")
    val maxLag = c
      .options
      .map { o =>
        (o.key.leafName.toLowerCase, o.value) match
          case ("max_lag", s: StringLiteral) =>
            LogSubscriptions.parseMaxLag(s.unquotedValue)
          case ("max_lag", other) =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException("max_lag takes a string such as '3 days'", other.sourceLocation)
          case (k, _) =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"create subscription has no option ${k}", o.sourceLocation)
      }
      .lastOption
      .getOrElse(LogSubscriptions.DefaultMaxLagMillis)
    val keys = c
      .tables
      .map { t =>
        val key = tableKey(t.fullName)
        if !logOf(key).contains(w) then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"A subscription follows tables of the current database, not ${t.fullName}",
              t.sourceLocation
            )
        key
      }
    w.createSubscription(c.name.leafName, keys, maxLag)

  end createSubscription

  // Whether the shared session or another client of it is on `branch` of the database at `root`
  private def isUsedByOthers(root: String, branch: String): Boolean = lock.synchronized {
    val session = sharedSession
    val opened  =
      session.openedWarehouse.iterator ++ session.attached.valuesIterator ++
        session.branchClients.iterator.filterNot(_ eq this).flatMap(_.ownBranches.valuesIterator)
    opened.exists {
      case w: LogWarehouse =>
        w.root == root && w.branch == branch
      case _ =>
        false
    }
  }

  private def dropBranch(d: DropBranch)(using Context): Unit =
    val w    = currentLog("drop branch")
    val name = branchName(d.name)
    if name == w.branch then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Branch ${name} is in use: switch to another one with use branch <name> first",
          d.sourceLocation
        )
    if isUsedByOthers(w.root, name) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Branch ${name} is in use by another session of the server: drop it once that one has " +
            "switched to another branch or ended",
          d.sourceLocation
        )
    w.catalog.dropBranch(name)

  // ---- Builds: all models at one version per database ----

  /**
    * Stages the writes to every writable L-Store database of the session, as a transaction block
    * does but over any number of databases, until [[finishBuild]]. Reads see the staged writes.
    * Other databases write as they go
    */
  def beginBuild(incremental: IncrementalBuild = IncrementalBuild.empty): Unit = lock.synchronized {
    building = true
    buildStartedAt = System.currentTimeMillis()
    incrementalBuild = incremental
    refreshActions.clear()
    buildChanges.clear()
    val logs = logWarehouses
    try
      logs.foreach(w => refreshed(w.beginRefreshed()))
    catch
      case e: Throwable =>
        building = false
        logs.filter(_.inTransaction).foreach(_.endTransaction(publish = false))
        throw e
  }

  // Whether a build is open, so a schema database opened during it stages its writes too
  private var building = false

  // The refresh time every incremental model of the open build records, which identifies the
  // build's commit of a source in another database ([[committedByBuild]])
  private var buildStartedAt = 0L

  // The incremental models of the open build, and the action each took
  private var incrementalBuild = IncrementalBuild.empty
  private val refreshActions   = mutable.LinkedHashMap.empty[String, RefreshAction]

  // What the open build wrote to each table (lower-case table key): the change an incremental
  // model passes to the models reading it, or a rebuild
  private val buildChanges = mutable.HashMap.empty[String, WvletEngineSession.BuildChange]

  /** The action of each incremental model the last build saved, by target name */
  def buildActions: Map[String, RefreshAction] = lock.synchronized(refreshActions.toMap)

  /**
    * Commits the staged writes at one version per database when `publish`, otherwise discards them,
    * and registers the tables as committed. A database that fails to commit discards the ones after
    * it. Each committed database then runs its after-write maintenance once
    */
  def finishBuild(publish: Boolean): Unit =
    val maintenance = mutable.ArrayBuffer.empty[() => Unit]
    try commitBuild(publish, maintenance)
    finally maintenance.foreach(_())

  // Ends the build's transactions and adds the maintenance of each database that committed to
  // `maintenance`, which the caller runs once every session committed
  private def commitBuild(publish: Boolean, maintenance: mutable.Buffer[() => Unit]): Unit = lock
    .synchronized {
      building = false
      // The change sets downstream models read are only for this build
      buildChanges.clear()
      val logs   = logWarehouses.filter(_.inTransaction)
      val tables = logs.map(w => w -> w.stagedTables).toMap
      val models = incrementalBuild.models.keys.map(tableKey).toSeq
      try
        try logs.foreach { w =>
            if w.endTransaction(publish).isDefined then
              maintenance += (() => writer.maintain(w, tables(w)))
              // Before any database's expiry, which may drop the versions the models read
              maintenance.prepend(() => followModelSources(w, models))
          }
        finally logs.filter(_.inTransaction).foreach(_.endTransaction(publish = false))
      finally refreshWarehouse()
    }

  /**
    * Keeps the sources each incremental model of `w` among `models` reads in other L-Store
    * databases readable from the version its build read, with a subscription in each source's
    * database ([[LogSubscriptions.modelName]]), and drops those of sources it no longer reads. A
    * failure leaves the sources to their retention: the model's next build may rebuild it
    */
  private def followModelSources(w: LogWarehouse, models: Seq[String]): Unit =
    val db       = w.catalog.protocol.id
    val followed = models
      .filter(k => logOf(k).exists(_ eq w))
      .flatMap { key =>
        try
          modelOf(w, key).map { (model, prefix) =>
            val sources =
              for
                st <-
                  w.tableState(key)
                    .flatMap(t => IncrementalState.fromProperties(t.properties))
                    .toSeq
                src  <- st.sources
                base <- src.base
                l    <- logOf(src.name)
                id   <- LogId.parse(src.tableId)
                if !id.isRelative && !(l eq w)
              yield (l, LogSubscriptions.modelName(db, model, id), id, base)
            sources.foreach { (l, name, id, base) =>
              try
                LogSubscriptions.follow(l.catalog, name, id, base)
              catch
                case NonFatal(e) =>
                  warn(s"Couldn't keep source ${name} of ${key} readable: ${e.getMessage}")
            }
            (prefix, sources.map((l, name, _, _) => (l, name)))
          }
        catch
          case NonFatal(e) =>
            warn(s"Couldn't keep the sources of ${key} in other databases: ${e.getMessage}")
            None
      }
    if followed.nonEmpty then
      dropModelSubscriptions(w, followed.map(_._1), followed.flatMap(_._2))

  end followModelSources

  // Model `key` of `w` and the prefix of its subscriptions, when it is an incremental model
  private def modelOf(w: LogWarehouse, key: String): Option[(LogId, String)] =
    for
      t     <- w.tableState(key)
      _     <- IncrementalState.fromProperties(t.properties)
      model <- LogId.parse(t.tableId)
    yield (model, LogSubscriptions.modelPrefix(w.catalog.protocol.id, model))

  // Runs `drop` of table `key`, then drops the subscriptions of the incremental model it was. A
  // transaction block may still discard the drop, so its subscriptions turn stale instead
  private def droppingModel(key: String)(drop: => Unit): Unit =
    val model = logOf(key).flatMap(w => modelOf(w, key).map((_, prefix) => (w, prefix)))
    drop
    if !inTransaction && !building then
      model.foreach { (w, prefix) =>
        try
          dropModelSubscriptions(w, Seq(prefix), Nil)
        catch
          case NonFatal(e) =>
            warn(s"Couldn't drop the subscriptions of ${key}: ${e.getMessage}")
      }

  // Drops the subscriptions named with one of `prefixes` in the databases other than `w`, but
  // `keep`, listing each database's subscriptions once
  private def dropModelSubscriptions(
      w: LogWarehouse,
      prefixes: Seq[String],
      keep: Seq[(LogWarehouse, String)]
  ): Unit = logWarehouses
    .filterNot(_ eq w)
    .foreach { l =>
      LogSubscriptions
        .of(l.catalog)
        .map(_.name)
        .filter(n => prefixes.exists(n.startsWith) && !keep.exists((k, kn) => (k eq l) && kn == n))
        .foreach(n => LogSubscriptions.drop(l.catalog, n))
    }

  /** Stop the processes of script functions, except those that another statement is using */
  def stopScriptFunctions(): Unit = engine.catalog.scriptFunctions.stopIdle()

  /** Names of the registered tables */
  def tableNames: Seq[String] = engine.catalog.tableNames

  /**
    * Execute a query relation, returning at most `rowLimit` rows and holding no others. Without
    * `exactTotal`, a query of many rows stops early ([[WvletEngineSession.MaxCountedRows]])
    */
  def execute(r: Relation, rowLimit: Int, exactTotal: Boolean = true)(using
      ctx: Context
  ): TableRows =
    val result =
      if rowLimit == Int.MaxValue then
        run(r)
      else
        val cap = Option.when(!exactTotal)(WvletEngineSession.MaxCountedRows)
        guarded(queryEngine.executeHead(pinReads(r), rowLimit, cap))
    EngineTableRows.of(result, rowLimit)

  /**
    * Execute a query relation, keeping all its rows for one reader: up to `memoryBudgetBytes` in
    * memory and the rest on disk, under `directory` when given. The caller closes the result
    */
  def executeSpooled(r: Relation, memoryBudgetBytes: Long, directory: Option[String])(using
      ctx: Context
  ): SpooledRows =
    val result = guarded(queryEngine.executeSpooled(pinReads(r), memoryBudgetBytes, directory))
    SpooledRows(EngineTableRows.schemaOf(result.schema), result)

  /** Execute a query relation, handing its batches to `sink` as the engine produces them */
  def executeInto(r: Relation, sink: ResultSink)(using ctx: Context): ConsumedRows =
    var schema: Schema | Null = null
    guarded(
      queryEngine.executeInto(pinReads(r)) { (s, next) =>
        schema = s
        sink.consume(s, next)
      }
    )
    ConsumedRows(EngineTableRows.schemaOf(schema.nn))

  /**
    * Start a query relation for one reader that pulls its rows as the engine produces them,
    * returning once the first batch is ready. The caller closes the result
    */
  def openStream(r: Relation)(using ctx: Context): StreamedRows =
    val stream = guarded(queryEngine.openStream(pinReads(r)))
    StreamedRows(EngineTableRows.schemaOf(stream.schema), stream, () => stopScriptFunctions())

  /**
    * The first `keep` rows of a query as engine values; its `rowCount` counts rows up to `keep`, so
    * a larger count means the query has more
    */
  def head(r: Relation, keep: Int)(using ctx: Context): wvlet.lang.engine.EngineResult = guarded(
    queryEngine.executeHead(pinReads(r), keep, Some(keep.toLong))
  )

  /**
    * Run a write statement: `save to <table>`, `append to <table>` (plain and keyed), and `delete`
    * on the session's in-memory tables, which later queries read, and `save to` / `append to` a
    * data file path. Attempts of one write to an L-Store table that pass the same `request` add its
    * rows once ([[RequestId]])
    */
  def save(save: Save, request: Option[String] = None)(using ctx: Context): Unit =
    save match
      case s: SaveTo
          if building && lock.synchronized(incrementalBuild).modelOf(s.targetName).nonEmpty =>
        saveIncremental(s, lock.synchronized(incrementalBuild))
      case s: SaveSnapshot =>
        saveSnapshot(GenSQL.bindSaveTarget(s).asInstanceOf[SaveSnapshot])
        recordDefinition(s.targetName)
      case s: SaveTo if building && s.isForTable =>
        saveStatement(save)
        lock.synchronized(buildChanges(tableKey(s.targetName).toLowerCase) =
          WvletEngineSession.BuildChange.Rebuilt
        )
        recordDefinition(s.targetName)
      case _ =>
        saveStatement(save, request)

  /** Whether this session writes some tables to an L-Store database */
  def hasLogStore: Boolean = schemaDatabaseRoot.isDefined || logWarehouses.nonEmpty

  /** The version at which a write of `request` to table `name` committed, if it did */
  def committedRequest(name: String, request: String): Option[Long] =
    // Unlocked, as a lookup of the log that leaves this session's tables alone
    logOf(tableKey(name)).flatMap(_.catalog.committedRequest(request))

  // Runs `write`, whose rows go to table `key` in one commit, as an attempt of `request`
  private def asRequest(key: String, request: Option[String])(write: => Unit): Unit =
    request.filter(_ => !inTransaction && !building) match
      case None =>
        write
      case Some(id) =>
        // None too while the database of the key's schema doesn't exist: the write creates it
        def committed = logOf(key).flatMap(_.catalog.committedRequest(id))
        if committed.isDefined then
          refreshWarehouse()
        else
          try
            LogWarehouse.asRequest(id)(write)
          catch
            // Another attempt may have won meanwhile, and its rows fail the checks of this one
            case NonFatal(e) =>
              val version =
                try
                  committed
                catch
                  case NonFatal(_) =>
                    None
              if version.isEmpty then
                throw e
              debug(s"Another attempt wrote ${key} at version ${version.get}: ${e.getMessage}")
              refreshWarehouse()

  // Stages the definition of a model with the files that the open build wrote to its L-Store table.
  // Without new files, as for a snapshot whose source is unchanged, it stays as recorded
  private def recordDefinition(targetName: String): Unit =
    val key = tableKey(targetName)
    for
      fingerprint <- lock
        .synchronized(Option.when(building)(incrementalBuild))
        .flatMap(_.definitions.get(targetName))
      w <- logOf(key)
      t <- w.tableState(key)
      if w.transactionBase.exists(t.lastFileChange > _)
    do
      w.setProperties(
        key,
        BuiltDefinition(fingerprint, buildStartedAt, tableVersionOf(t)).properties
      )

  // The engine whose query writes a table or folder: with a cluster, its tasks write the files
  private def writeEngine(using Context): WvletEngine =
    if cluster.isDefined && cpuEngine.optimizer.isEnabled(Optimization.DistributedWrites) then
      queryEngine
    else
      engine

  // The engine whose query writes a table. A transaction block stages its tables here
  private def tableWriteEngine(using Context): WvletEngine =
    if inTransaction then
      engine
    else
      writeEngine

  // Why the cluster's workers can't write the rows of `save`
  private def whyNotOnWorkers(save: Save)(using ctx: Context): Option[String] =
    val hosted =
      if save.isForTable then
        hostedOf(save.targetName)
      else
        None
    val why =
      save match
        case s if hosted.isDefined =>
          hosted.flatMap((h, schema, table) => h.writer.whyNotInTasks(schema, table))
        // Asking the writer for its table's database would pick the block's
        case s if s.isForTable && inTransaction =>
          Some("a transaction block writes its tables here")
        case s: SaveTo if s.isForTable =>
          writer.whyNotOnWorkers(tableKey(s.targetName), append = false)
        case a: AppendTo if a.isForTable && !a.isMerge && a.keyColumns.isEmpty =>
          writer.whyNotOnWorkers(tableKey(a.targetName), append = true)
        case s: SaveTo
            if s.isForFile && (
              RemoteAccess.isRemote(s.targetName) ||
                TableWriter.isParquetFolder(s.targetName, saveOptionsOf(s))
            ) =>
          None
        case a: AppendTo
            if a.isForFile && TableWriter.isParquetFolder(ctx.dataFilePath(a.targetName)) =>
          None
        case _: Delete =>
          Some("workers don't delete or update rows")
        case a: AppendTo if a.isForTable =>
          Some("workers don't delete or update rows")
        case _ =>
          Some("workers write only L-Store and Iceberg tables, and folders of Parquet files")
    why.orElse(
      Option.when(!cpuEngine.optimizer.isEnabled(Optimization.DistributedWrites))(
        "distributed_writes is off"
      )
    )

  end whyNotOnWorkers

  // Runs a save statement
  private def saveStatement(save: Save, request: Option[String] = None)(using ctx: Context): Unit =
    def tableName(s: Save): String = tableKey(s.targetName)
    guarded {
      val bound = GenSQL.bindSaveTarget(pinReads(save))
      bound match
        // Appending to a declared table that doesn't exist yet creates it from the declaration
        case a: AppendTo
            if a.isForTable && !a.isMerge && hostedOf(a.targetName).isEmpty &&
              engine.catalog.find(tableName(a)).isEmpty =>
          TableBindings
            .declarationAtRun(a.targetName)
            .foreach(d => writer.createTable(tableName(a), tableSpecOf(a.targetName, d.columns)))
        case _ =>
      if cluster.isDefined then
        whyNotOnWorkers(bound).foreach(why =>
          ctx.queryProgressMonitor.engineQueryPlaced(s"the local engine: ${why}")
        )
      if bound.isForTable then
        // Creating a declared table above is a commit of its own, which an attempt may repeat
        asRequest(tableName(bound), request)(writeRows(bound))
      else
        // The dots of a path separate no table names
        writeRows(bound)
    }

  end saveStatement

  private def writeRows(bound: Save)(using ctx: Context): Unit =
    def tableName(s: Save): String = tableKey(s.targetName)
    bound match
      case s if s.isForTable && saveToHosted(s) =>
      case s: SaveTo if s.isForFile             =>
        writer
          .saveToFile(ctx.dataFilePath(s.targetName), s.child, saveOptionsOf(s), writeEngine)
          .foreach(registerSchema)
      case a: AppendTo if a.isForFile && a.columns.isEmpty && a.keyColumns.isEmpty =>
        writer.appendToFile(ctx.dataFilePath(a.targetName), a.child, writeEngine)
      case s: SaveTo if s.isForTable =>
        registerSchema(writer.saveTo(tableName(s), s.child, s.ifNotExists, tableWriteEngine))
      case a: AppendTo if a.isForTable && a.isMerge =>
        registerSchema(
          writer.mergeInto(
            tableName(a),
            a.mergeAlias,
            a.child,
            a.keyColumns.map(_.leafName),
            a.mergeClauses
          )
        )
      case a: AppendTo if a.isForTable =>
        registerSchema(
          writer.appendTo(
            tableName(a),
            a.child,
            columns = a.columns.map(_.leafName),
            keys = a.keyColumns.map(_.leafName),
            writeEngine = tableWriteEngine
          )
        )
      case d: Delete if d.isForTable =>
        registerSchema(writer.delete(tableName(d), d.child))
      case u: UpdateColumns if u.isForTable =>
        // Fails for an in-memory table in a transaction block, which couldn't roll it back
        writerWarehouse(tableName(u))
        registerSchema(writer.update(tableName(u), u.child, u.assignments))
      case v: CreateView =>
        createView(v)
      case other =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"${other.nodeName} is not supported by the wvlet engine yet " +
              "(supported: save to, append to, update, and delete on tables, save as view, and " +
              "save to / append to a file)"
          )
    end match

  end writeRows

  // Adds a build of a snapshot model to its history, by a keyed append of the versions the build
  // ends and starts. The first build creates the table
  private def saveSnapshot(s: SaveSnapshot)(using ctx: Context): Unit =
    def invalid(msg: String) = StatusCode
      .INVALID_MODEL_CONFIG
      .newException(s"model ${s.model}: ${msg}")
    hostedOf(s.targetName).foreach((h, _, _) =>
      throw HostedCompileCatalog.notSupported(h, "A snapshot model")
    )
    TableWriter.checkKeyNames(s.child)
    val micros = contextMicros(lock.synchronized(incrementalBuild))
    val key    = tableKey(s.targetName)
    // The rows are read once, so the checks and the history see the same ones
    val rows    = QueryClock.at(micros)(run(s.child))
    val schema  = rows.schema.mapFields(_.noQualifier)
    val columns = schema.names.toList
    SnapshotModel.checkColumns(s.model, columns, s.key, s.config).foreach(e => throw invalid(e))
    val now = s"cast('${ValueOps.formatTimestamp(micros)}' as timestamp)"
    val sql = SnapshotSQL.engine(columns, s.key, s.config, now)
    // Rows of an SQL query, whose text doubles the quotes in a table's name as in a column's
    def query(text: String): Relation = RawSQL(SingleQuoteString(text, s.span), s.span)
    def quoted(name: String): String  = KeyFilterSQL.quoted(name)
    val name                          = s"__wv_snapshot_${ULID.newULIDString.toLowerCase}"
    registerTemporary(MemTable(name, schema, rows.batches))
    try
      ZSet
        .rowsOf(run(query(sql.invalidRows(quoted(name)))).batches)
        .toSeq
        .headOption
        .foreach(row => throw invalid(s"${row(0)} (key: ${row(1)})"))
      guarded {
        engine.catalog.find(key) match
          case None =>
            // Fails when another build has created the table, where saveTo would replace it
            registerSchema(writer.appendTo(key, query(sql.firstVersions(quoted(name)))))
            lock.synchronized {
              if building then
                buildChanges(key.toLowerCase) = WvletEngineSession.BuildChange.Rebuilt
            }
          case Some(table) =>
            val stored = table.schema.mapFields(_.noQualifier)
            SnapshotSQL
              .columnMismatch(s.targetName, columns, stored.names)
              .foreach(e => throw invalid(e))
            // A cast to the stored type could differ from the source's value at every build
            schema
              .fields
              .foreach { f =>
                val t = stored.fields.find(_.name.equalsIgnoreCase(f.name)).get.ptype
                if t != f.ptype then
                  throw invalid(
                    s"column ${f.name} is now ${f
                        .ptype}, but the history has ${t}. Cast it in the model"
                  )
              }
            registerSchema(
              writer.appendTo(
                key,
                query(sql.changes(quoted(name), quoted(key))),
                keys = s.key :+ SnapshotModel.ValidFrom
              )
            )
      }
    finally
      dropTemporary(name)
    end try

  end saveSnapshot

  // Builds an incremental model: skips it when its sources are unchanged, applies its change when
  // its query has a delta rule, otherwise rebuilds it, and stages its refresh state in the build's
  // transaction
  private def saveIncremental(s: SaveTo, build: IncrementalBuild)(using Context): Unit =
    // The model's context functions read the build's time, which its state records
    val at = build.withContextMicros(contextMicros(build))
    QueryClock.at(at.contextMicros.get)(refreshIncremental(s, at))

  // The time the context functions of a build's incremental models read
  private def contextMicros(build: IncrementalBuild): Long = build
    .contextMicros
    .getOrElse(
      (
        if building then
          buildStartedAt
        else
          System.currentTimeMillis()
      ) * 1000L
    )

  // The value of context function `e` at `micros`, and its type
  private def contextValue(e: Expression, micros: Long)(using Context): (Any, PType) =
    val r =
      QueryClock.at(micros)(
        run(
          Project(
            EmptyRelation(Span.NoSpan),
            List(SingleColumn(NameExpr.fromString("v", Span.NoSpan), e, Span.NoSpan)),
            Span.NoSpan
          )
        )
      )
    (ZSet.rowsOf(r.batches).toSeq.headOption.map(_.head).orNull, r.schema(0).ptype)

  /** The value of context function `e` at `micros`, as a literal */
  private def contextLiteral(micros: Long)(e: Expression)(using Context): Expression =
    def lit(t: DataType, v: String) = GenericLiteral(
      t,
      SingleQuoteString(v, Span.NoSpan),
      Span.NoSpan
    )
    contextValue(e, micros) match
      case (d: Int, PType.Date) =>
        lit(DataType.DateType, ValueOps.formatDate(d))
      case (t: Long, PType.TimestampTz) =>
        lit(
          DataType.TimestampType(DataType.TimestampField.TIMESTAMP, withTimeZone = true),
          ValueOps.formatTimestampTz(t)
        )
      case (t: Long, PType.Timestamp) =>
        TimestampLiteral(ValueOps.formatTimestamp(t), Span.NoSpan)
      case (v, t) =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"A time window can't bind ${ContextWindow.nameOf(e)} of type ${t}")

  // Whether a context function of `f` reads another value at `now` than at `before`
  private def windowMoved(f: Filter, before: Long, now: Long)(using Context): Boolean =
    ContextWindow
      .calls(f.filterExpr)
      .exists(c => contextValue(c, before)._1 != contextValue(c, now)._1)

  private def refreshIncremental(s: SaveTo, build: IncrementalBuild)(using Context): Unit =
    val model   = build.modelOf(s.targetName).get
    val key     = tableKey(s.targetName)
    val query   = IncrementalQuery.of(s.child)
    val refresh = guarded(decide(query, model, build, Map.empty, create = true))
    val action  =
      refresh.delta match
        case Some(delta) =>
          applyDelta(query.body, key, delta, model.key)
        case None if refresh.action != RefreshAction.NoData =>
          val diffed =
            refresh.action match
              case RefreshAction.Full(_, true) =>
                applyDifference(s.child, key)
              case _ =>
                false
          if !diffed then
            saveStatement(s)
            lock.synchronized(buildChanges(key.toLowerCase) =
              WvletEngineSession.BuildChange.Rebuilt
            )
          checkUniqueKey(query.body, key, model)
          refresh.action
        case None =>
          refresh.action
    if action != RefreshAction.NoData then
      for
        st <- refresh.state
        w  <- logOf(key)
        t  <- w.tableState(key)
      do
        w.setProperties(key, st.withTable(tableVersionOf(t)).properties)
    lock.synchronized {
      // A retried stage finds the state its failed attempt staged: keep that attempt's action
      if !(action == RefreshAction.NoData && refreshActions.contains(model.targetName)) then
        refreshActions(model.targetName) = action
    }

  end refreshIncremental

  // Fails the build when the rebuilt table of a model with `primary key` columns holds a key twice,
  // which no later apply by key could match. An aggregation or `distinct` is applied by its own
  // rows, not by that key
  private def checkUniqueKey(body: Relation, key: String, model: IncrementalModel)(using
      Context
  ): Unit =
    if model.key.nonEmpty && KeyedDelta.usesDeclaredKey(body) then
      ZSet
        .rowsOf(run(KeyedDelta.repeatedKey(model.key, key, body.span)).batches)
        .toSeq
        .headOption
        .foreach { row =>
          throw StatusCode
            .UNEXPECTED_STATE
            .newException(
              s"${model.name} has more than one row of key (${row.mkString(", ")}) in " +
                s"${model.key.mkString(", ")}, which its primary key requires to be unique"
            )
        }

  // Rebuilds a model whose table is as its last build left it by running its full query and applying
  // the rows that differ from the table's. False, writing nothing, when the columns differ or the
  // query returns many more rows than the table holds, as the comparison holds both in memory
  private def applyDifference(body: Relation, key: String)(using Context): Boolean =
    val stored  = run(KeyedDelta.scanOf(key, body.span))
    val maxRows = math.max(stored.rowCount * 4, 1000000L).min(Int.MaxValue - 1).toInt
    val result  = head(body, maxRows)
    def columnsOf(schema: Schema) = schema.fields.map(f => (f.name.toLowerCase, f.ptype))
    def rowsOf(r: EngineResult)   = ZSet.rowsOf(r.batches)
    val comparable                =
      result.rowCount <= maxRows && columnsOf(result.schema) == columnsOf(stored.schema)
    if comparable then
      applyRows(key, result.schema, ZSet.consolidate(rowsOf(result), rowsOf(stored)), Nil)
    comparable

  // Applies the changed rows of a model (in `schema`, deletes with negative weights) to its table
  // `key`, and records them for the models of this build that read it
  private def applyRows(
      key: String,
      schema: Schema,
      changes: Seq[(ZSet.Row, Long)],
      keyColumns: List[String]
  )(using Context): Unit =
    val (inserted, deleted) = changes.partition(_._2 > 0)
    val insert              = ZSet.batchOf(schema, ZSet.copiesOf(inserted))
    val before = logOf(key).flatMap(_.tableState(key)).map(_.lastFileChange).getOrElse(-1L)
    guarded(
      registerSchema(
        writer.applyChanges(
          key,
          schema,
          Seq(insert),
          deleted.map((r, w) => r -> -w),
          keys = keyColumns
        )
      )
    )
    lock.synchronized(buildChanges(key.toLowerCase) =
      WvletEngineSession
        .BuildChange
        .Applied(before, schema, insert, ZSet.batchOf(schema, ZSet.copiesOf(deleted)))
    )

  // Runs the delta plan of a model, the terms adding rows and those removing them, cancels the rows
  // both share, and applies the rest to table `key`. A model ending in an aggregation, `distinct`,
  // or window functions changes the rows of the keys whose input rows changed
  private def applyDelta(
      body: Relation,
      key: String,
      delta: WvletEngineSession.Delta,
      keyColumns: List[String]
  )(using Context): RefreshAction =
    val tables  = delta.sources.flatMap(c => Seq(c.plus, c.minus, c.empty) ++ c.old)
    val sources = delta.sources.map(c => c.key -> c).toMap
    def sourceOf(name: String): Option[WvletEngineSession.SourceDelta] = sources.get(
      tableKey(name).toLowerCase
    )
    // A term over a change without rows has none either
    def changed(name: String, inserted: Boolean): Boolean = sourceOf(name).exists(c =>
      if inserted then
        c.plusRows > 0
      else
        c.minusRows > 0
    )
    def sourceTerms(query: Relation, plus: Boolean): Seq[EngineResult] =
      def replace(name: String, read: DeltaRead): Option[String] = sourceOf(name).flatMap { c =>
        read match
          case DeltaRead.Inserted =>
            Some(c.plus.name)
          case DeltaRead.Deleted =>
            Some(c.minus.name)
          case DeltaRead.Old =>
            c.old.map(_.name)
          case DeltaRead.New =>
            None
          case DeltaRead.Empty =>
            Some(c.empty.name)
      }
      val terms = IncrementalDelta.terms(query, changed, replace, plus)
      // Without a term the change is empty: the query over no rows gives its schema
      val queries =
        if terms.isEmpty then
          List(IncrementalDelta.noRows(query, sourceOf(_).map(_.empty.name)))
        else
          terms
      queries.map(run)
    // The rows entering (plus) and leaving (minus) the moved time window, through the rest of the
    // query over the sources' old versions
    def windowTerms(query: Relation, plus: Boolean): Seq[EngineResult] = delta
      .window
      .toSeq
      .flatMap { w =>
        ContextWindow.terms(
          query,
          contextLiteral(w.oldMicros),
          plus,
          name => sourceOf(name).flatMap(_.old.map(_.name)),
          name => sourceOf(name).map(_.empty.name)
        )
      }
      .map(run)
    def over(query: Relation, plus: Boolean): Seq[EngineResult] =
      sourceTerms(query, plus) ++ windowTerms(query, plus)
    try
      tables.foreach(registerTemporary)
      val keyed             = KeyedDelta.of(body)
      val (schema, changes) =
        keyed match
          case Some(Right(k)) =>
            // Not only when no source lost rows: rows added to the right side of a left join remove
            // the unmatched rows they match
            val insertsOnly =
              delta.window.isEmpty &&
                IncrementalDelta.terms(body, changed, (_, _) => None, plus = false).isEmpty
            keyedChanges(body, key, k, insertsOnly, over)
          case _ =>
            val plus  = over(body, plus = true)
            val minus = over(body, plus = false)
            (
              plus.head.schema,
              ZSet.consolidate(
                ZSet.rowsOf(plus.flatMap(_.batches)),
                ZSet.rowsOf(minus.flatMap(_.batches))
              )
            )
      // An aggregation's deletes are its stored rows, applied by whole row
      val byKey =
        if KeyedDelta.usesDeclaredKey(body) then
          keyColumns
        else
          Nil
      applyRows(key, schema, changes, byKey)
      RefreshAction.Incremental(Some(changes.map(_._2.abs).sum))
    finally
      // Unregister only: the file diffs and old versions are views of warehouse tables, which must
      // stay
      lock.synchronized(tables.foreach(t => temporaries -= t.name.toLowerCase))
      tables.foreach(t => engine.catalog.drop(t.name))
    end try

  end applyDelta

  // The change of a model ending in a key-local operator (`k`), in the schema of its rows: the rows
  // of the keys its input changed, merged from its table's rows and the aggregates of the inserted
  // rows when the change only inserts and every aggregate merges, otherwise recomputed from the
  // sources, minus the table's rows of those keys
  private def keyedChanges(
      body: Relation,
      key: String,
      k: KeyedDelta,
      insertsOnly: Boolean,
      over: (Relation, Boolean) => Seq[EngineResult]
  )(using Context): (Schema, Seq[(ZSet.Row, Long)]) =
    def rowsOf(results: Seq[EngineResult]): Seq[ZSet.Row] =
      ZSet.rowsOf(results.flatMap(_.batches)).toSeq
    def positionsIn(schema: Schema): Seq[Int] = k
      .keyNames
      .map(n => schema.fields.indexWhere(_.name.equalsIgnoreCase(n)))
    // Runs `f` with the filter of the rows of `keys` (rows of the key columns, in `keySchema`)
    def withKeys[A](keys: Seq[ZSet.Row], keySchema: Schema)(f: Option[Expression] => A): A =
      val name  = s"__wvlet_keys_${WvletEngineSession.nextDeltaId()}"
      val table = MemTable(name, keySchema, Seq(ZSet.batchOf(keySchema, keys)))
      registerTemporary(table)
      try
        val filter =
          if keys.isEmpty then
            Some(FalseLiteral(body.span))
          else
            KeyedDelta.keyFilter(
              k.keyNames,
              name,
              (0 until k.keyCount).filter(i => keys.exists(_(i) == null)).toSet,
              (0 until k.keyCount).filter(i => keys.exists(_(i) != null)).toSet,
              body.span
            )
        f(filter)
      finally
        dropTemporary(name)
    def stored(filter: Option[Expression]): EngineResult = run(
      KeyedDelta.filtered(KeyedDelta.scanOf(key, body.span), filter)
    )
    def keySchemaOf(schema: Schema, positions: Seq[Int]): Schema = Schema(
      positions
        .zipWithIndex
        .map((p, i) => Field(KeyedDelta.keyColumnName(i), schema(p).ptype))
        .toIndexedSeq
    )
    val keyPositions = 0 until k.keyCount
    // An insert-only change merges into the stored rows
    val merged = k
      .merges
      .filter(_ => insertsOnly)
      .flatMap { kinds =>
        val partials  = over(body, true)
        val schema    = partials.head.schema
        val positions = positionsIn(schema)
        Option
          .when(KeyedChange.merges(schema, kinds) && !positions.contains(-1)) {
            val rows = rowsOf(partials)
            val keys = rows
              .map(r => positions.map(r(_)).toIndexedSeq)
              .distinctBy(KeyedChange.keyOf(_, keyPositions))
            withKeys(keys, keySchemaOf(schema, positions)) { filter =>
              val s = stored(filter)
              Option.when(s.schema.fields.map(_.ptype) == schema.fields.map(_.ptype)) {
                val old = KeyedChange.ofKeys(
                  rowsOf(Seq(s)),
                  positions,
                  keys.map(KeyedChange.keyOf(_, keyPositions)).toSet
                )
                val merged = KeyedChange.merge(kinds, old, rows)
                (schema, ZSet.consolidate(merged.iterator, old.iterator))
              }
            }
          }
          .flatten
      }
    merged.getOrElse {
      // The keys of the input rows whose weight changed: a compaction's rows cancel
      val plus  = over(k.keyed, true)
      val minus = over(k.keyed, false)
      val keys  = ZSet
        .consolidate(rowsOf(plus).iterator, rowsOf(minus).iterator)
        .map((r, _) => keyPositions.map(r(_)))
        .distinctBy(KeyedChange.keyOf(_, keyPositions))
      val keySet = keys.map(KeyedChange.keyOf(_, keyPositions)).toSet
      withKeys(keys, keySchemaOf(plus.head.schema, keyPositions)) { filter =>
        val result    = run(KeyedDelta.filtered(body, filter))
        val schema    = result.schema
        val positions = positionsIn(schema)
        val s         = stored(filter)
        val storedAt  = positionsIn(s.schema)
        if (positions ++ storedAt).contains(-1) then
          // A key the output doesn't hold under its name: diff the whole table instead
          val all = run(body)
          (
            all.schema,
            ZSet.consolidate(rowsOf(Seq(all)).iterator, rowsOf(Seq(stored(None))).iterator)
          )
        else
          val fresh = KeyedChange.ofKeys(rowsOf(Seq(result)), positions, keySet)
          val old   = KeyedChange.ofKeys(rowsOf(Seq(s)), storedAt, keySet)
          (schema, ZSet.consolidate(fresh.iterator, old.iterator))
      }
    }

  end keyedChanges

  private def tableVersionOf(t: LogWarehouse.TableState): String = IncrementalState.tableVersion(
    t.tableId,
    t.schemaVersion,
    t.lastFileChange
  )

  /**
    * The action a build takes for incremental `model`, whose query is `body`, and the state it
    * records (None when the model's table isn't in an L-Store database). `upstream` gives the
    * action of each table key that the build writes before this model, so a dry run can account for
    * the models built before this one. With `create`, a missing schema database of the model is
    * created, as its write would
    */
  def refreshOf(
      body: Relation,
      model: IncrementalModel,
      build: IncrementalBuild,
      upstream: Map[String, RefreshAction] = Map.empty,
      create: Boolean = false
  )(using Context): (RefreshAction, Option[IncrementalState]) =
    val r = decide(IncrementalQuery.of(body), model, build, upstream, create)
    (r.action, r.state)

  // The action, state, and (for an incremental refresh) the source changes of an incremental model
  private def decide(
      query: IncrementalQuery,
      model: IncrementalModel,
      build: IncrementalBuild,
      upstream: Map[String, RefreshAction],
      create: Boolean
  )(using Context): WvletEngineSession.Refresh =
    val key = tableKey(model.targetName)
    incrementalTarget(key, create) match
      case Left(reason) =>
        WvletEngineSession.Refresh(RefreshAction.Full(reason), None, None)
      case Right(db) =>
        val body = query.body
        val read = query
          .sources
          .flatMap { names =>
            names.foldLeft[Either[String, List[(String, SourceState)]]](Right(Nil)) { (acc, name) =>
              acc.flatMap(states => sourceStateOf(name, db).map(states :+ (name, _)))
            }
          }
          // One table read under two names is one source
          .map(_.distinctBy(_._2.name))
        // The filter of the model's time window, when it reads the build's time
        val window   = ContextWindow.of(body).toOption.flatten
        val now      = contextMicros(build)
        val table    = db.flatMap(_.tableState(key))
        val recorded = table.flatMap(t => IncrementalState.fromProperties(t.properties))
        val written  =
          upstream.map((k, a) => k.toLowerCase -> a) ++
            lock.synchronized(buildChanges.toMap).map((k, c) => k -> c.action)
        // The table still holds the rows of its last build, so a rebuild can write the difference
        val diffable =
          !build.fullRefresh && model.hasReaders &&
            recorded.exists(r =>
              r.rules == IncrementalState.RulesVersion && r.fingerprint == model.fingerprint &&
                table.map(tableVersionOf).contains(r.table)
            ) && db.exists(_.tableBytes(key) <= build.rebuildDiffMaxBytes)
        def full(reason: String) = (RefreshAction.Full(reason, diffable), None)
        val (action, delta)      =
          recorded match
            case _ if build.fullRefresh =>
              full("--full-refresh")
            case None =>
              full("first build")
            case Some(r) if r.rules != IncrementalState.RulesVersion =>
              full("new refresh rules")
            case Some(r) if r.fingerprint != model.fingerprint =>
              full("definition changed")
            case Some(r) if !table.map(tableVersionOf).contains(r.table) =>
              full("table changed since its build")
            case Some(r) =>
              read match
                case Left(reason) =>
                  full(reason)
                case Right(_) if window.nonEmpty && r.contextMicros.isEmpty =>
                  full("no recorded build time")
                case Right(states) =>
                  val moved   = window.filter(f => windowMoved(f, r.contextMicros.get, now))
                  val before  = r.sources.map(s => s.name -> s).toMap
                  val changed = states.filter((_, s) =>
                    written.contains(s.name) || !before.get(s.name).exists(_.sameVersion(s))
                  )
                  // A source in another database that the last build wrote counts only once that
                  // database's commit is known to be the build's: the model's commit doesn't tell
                  val uncommitted = states.collectFirst {
                    case (name, s)
                        if before
                          .get(s.name)
                          .exists(b => b.base.nonEmpty && !committedByBuild(b, r)) =>
                      name
                  }
                  // A source must stay in the same database, or its diff would mix two databases
                  if states.size != before.size ||
                    !states.forall((_, s) =>
                      before.get(s.name).exists(_.base.isDefined == s.base.isDefined)
                    )
                  then
                    full("sources changed")
                  else if uncommitted.nonEmpty then
                    full(s"the last build's write to ${uncommitted.get} is unconfirmed")
                  else if changed.isEmpty && moved.isEmpty then
                    (RefreshAction.NoData, None)
                  else
                    val names = (changed.map(_._1) ++ moved.map(_ => "the time window")).mkString(
                      ", "
                    )
                    query.noDeltaRule match
                      case Some(op) =>
                        full(s"${names} changed, ${op} has no delta rule")
                      case None =>
                        deltaOf(
                          key,
                          body,
                          r,
                          states,
                          changed.map(_._2.name).toSet,
                          written,
                          build,
                          db.get,
                          readAllOld = moved.nonEmpty
                        ) match
                          case Left(reason) =>
                            full(reason)
                          case Right(d) =>
                            val w = moved.map(_ =>
                              WvletEngineSession.WindowMove(r.contextMicros.get)
                            )
                            (RefreshAction.Incremental(None), d.map(_.copy(window = w)))
                  end if
        val state = db.map { w =>
          IncrementalState(
            model.fingerprint,
            IncrementalState.RulesVersion,
            readBase(w),
            read.map(_.map(_._2)).getOrElse(Nil),
            if building then
              buildStartedAt
            else
              System.currentTimeMillis()
            ,
            contextMicros = window.map(_ => now)
          )
        }
        WvletEngineSession.Refresh(action, state, delta)
    end match

  end decide

  // The change of each source of a model since its recorded build, and the old version of the
  // changed sources that the delta of a join reads, or why the model is rebuilt fully: a source
  // rebuilt by this build, a file diff that can't follow its table, or more changed and old bytes to
  // read than a fraction of the bytes a rebuild reads. A dry run (no open build) passes no rows of
  // models it would refresh before this one, so it gives no delta to run
  private def deltaOf(
      model: String,
      body: Relation,
      r: IncrementalState,
      states: List[(String, SourceState)],
      changed: Set[String],
      written: Map[String, RefreshAction],
      build: IncrementalBuild,
      db: LogWarehouse,
      readAllOld: Boolean = false
  ): Either[String, Option[WvletEngineSession.Delta]] =
    val id       = WvletEngineSession.nextDeltaId()
    val before   = r.sources.map(s => s.name -> s).toMap
    val readsOld = IncrementalDelta
      .oldReads(body, name => changed.contains(tableKey(name).toLowerCase))
      .map(tableKey(_).toLowerCase)
    def empty(name: String, key: String): TableSource = MemTable(
      name,
      engine.catalog.find(key).map(_.schema).getOrElse(Schema(IndexedSeq.empty)),
      Nil
    )
    // A source's change: its inserts, deletes, and old version (when a term reads it), and the
    // bytes reading them costs
    val sources = states
      .zipWithIndex
      .map { case ((name, s), i) =>
        val prefix                         = s"__wvlet_delta_${id}_${i}"
        val (plusName, minusName, oldName) =
          (s"${prefix}_plus", s"${prefix}_minus", s"${prefix}_old")
        val none      = empty(s"${prefix}_none", s.name)
        def unchanged = WvletEngineSession.SourceDelta(
          s.name,
          empty(plusName, s.name),
          empty(minusName, s.name),
          none,
          None,
          0L,
          0L
        )
        val recorded = before(s.name)
        val passed   = lock.synchronized(buildChanges.get(s.name))
        // A moved time window reads every source at its old version
        val readOld = readAllOld || readsOld.contains(s.name)
        if !changed.contains(s.name) then
          Right((unchanged, 0L))
        else
          (written.get(s.name), passed) match
            case (Some(RefreshAction.Full(_, false)), _) =>
              Left(s"${name} was rebuilt")
            case (_, Some(WvletEngineSession.BuildChange.Applied(was, schema, ins, del)))
                if was == recorded.lastFileChange =>
              // The upstream before this build's write: the committed version the build reads
              val sdb  = databaseOf(s, db)
              val base = readBase(sdb)
              if readOld && was > base then
                Left(s"${name} was written more than once in this build")
              else
                val old = Option.when(readOld)(sdb.tableAtVersion(s.name, base, oldName))
                Right(
                  (
                    WvletEngineSession.SourceDelta(
                      s.name,
                      MemTable(plusName, schema, Seq(ins)),
                      MemTable(minusName, schema, Seq(del)),
                      none,
                      old,
                      ins.size,
                      del.size
                    ),
                    old.fold(0L)(_ => sdb.tableBytesAt(s.name, base))
                  )
                )
            case (Some(_), None) =>
              // A dry run: the upstream's change isn't computed
              Right((unchanged, 0L))
            case _ =>
              // A source the same build wrote was read as that build committed it, at base + 1
              // only when no other commit landed first. In the model's database, the model's state
              // committed with it tells; in another, decide checked the source's own state
              val base    = recorded.base.getOrElse(r.base)
              val inBuild = recorded.lastFileChange > base
              if inBuild && recorded.base.isEmpty &&
                !db.propertiesAt(model, r.base + 1).exists(committedWith(r))
              then
                Left(s"${name} changed during the last build")
              else
                databaseOf(s, db)
                  .fileChanges(
                    s.name,
                    if inBuild then
                      base + 1
                    else
                      base
                    ,
                    plusName,
                    minusName,
                    oldName
                  )
                  .map { fc =>
                    val old = Option.when(readOld)(fc.old)
                    (
                      WvletEngineSession.SourceDelta(
                        s.name,
                        fc.added,
                        fc.retired,
                        none,
                        old,
                        fc.addedRows,
                        fc.retiredRows
                      ),
                      fc.changedBytes + old.fold(0L)(_ => fc.oldBytes)
                    )
                  }
              end if
        end if
      }
    sources.collectFirst { case Left(reason) =>
      reason
    } match
      case Some(reason) =>
        Left(reason)
      case None =>
        val deltas = sources.collect { case Right(d) =>
          d
        }
        val readBytes   = deltas.map(_._2).sum
        val sourceBytes = states.map((_, s) => databaseOf(s, db).tableBytes(s.name)).sum
        if build.isTooMuchChange(readBytes, sourceBytes) then
          Left(s"too many changes: ${readBytes} of ${sourceBytes} source bytes to read")
        else if !building then
          Right(None)
        else
          Right(Some(WvletEngineSession.Delta(deltas.map(_._1))))

  end deltaOf

  // Whether table properties hold the refresh state `r` was recorded as
  private def committedWith(r: IncrementalState)(properties: Map[String, String]): Boolean =
    IncrementalState
      .fromProperties(properties)
      .exists(p => p.base == r.base && p.refreshedAtMillis == r.refreshedAtMillis)

  // Whether recorded source `s` in another database than the model's is that database's committed
  // table: one the build of state `r` didn't write, or one whose write committed right after the
  // version the build read, as the upstream's refresh state from that build at that version shows.
  // A `table` model's write, which records no state, never passes
  private def committedByBuild(s: SourceState, r: IncrementalState): Boolean =
    !s.writtenByBuild(r.base) ||
      s.base
        .flatMap(b => logOf(s.name).map(_ -> b))
        .exists { (w, b) =>
          try
            w.propertiesAt(s.name, b + 1)
              .flatMap(IncrementalState.fromProperties)
              .exists(p => p.base == b && p.refreshedAtMillis == r.refreshedAtMillis)
          catch
            // An expired version can't show it
            case _: WvletLangException =>
              false
        }

  // The L-Store database of recorded source `s` of a model in database `db`
  private def databaseOf(s: SourceState, db: LogWarehouse): LogWarehouse = s
    .base
    .flatMap(_ => logOf(s.name))
    .getOrElse(db)

  // The version of database `w` that the open build (or the next statement) reads
  private def readBase(w: LogWarehouse): Long = w.transactionBase.getOrElse(w.pinnedSeq)

  // Whether `l` is an L-Store database under the build's storage root (`lstoreSchemas`): one per
  // schema, read at its own build base
  private def isSchemaDatabase(l: LogWarehouse): Boolean =
    schemaDatabaseRoot.isDefined && (warehouse.exists(_ eq l) || schemaDatabaseList.exists(_ eq l))

  // The L-Store database an incremental model's table is in (None when the schema database doesn't
  // exist yet), or why the model can only be rebuilt fully
  private def incrementalTarget(
      key: String,
      create: Boolean
  ): Either[String, Option[LogWarehouse]] =
    key.split("\\.").toList match
      case a :: _ :: _ :: Nil =>
        attached.get(a.toLowerCase).map(Some(_)).toRight(s"no change feed on ${a}")
      case s :: _ :: Nil if isOtherSchema(s) =>
        Right(schemaDatabase(s, create))
      case _ =>
        warehouse match
          case Some(l: LogWarehouse) =>
            Right(Some(l))
          case Some(_) =>
            Left("no change feed on Iceberg tables")
          case None =>
            Left("no change feed on in-memory tables")

  // The state of source table `name` in database `db`, or why the model can't follow its changes
  private def sourceStateOf(name: String, db: Option[LogWarehouse]): Either[String, SourceState] =
    val key = tableKey(name)
    logOf(key) match
      case Some(l) if db.exists(_ eq l) || db.exists(isSchemaDatabase) && isSchemaDatabase(l) =>
        val base = Option.when(!db.exists(_ eq l))(readBase(l))
        l.tableState(key)
          .map(t =>
            SourceState(key.toLowerCase, t.tableId, t.schemaVersion, t.lastFileChange, base)
          )
          .toRight(s"${name} isn't an L-Store table")
      case Some(_) =>
        Left(s"${name} is in another database")
      case None =>
        Left(s"${name} isn't an L-Store table")

  /**
    * Write every row of a table to a local data file. `options` are the file writer options
    * (`format`, `header`, ...), as for `save to '<path>'`
    */
  def exportToFile(name: String, path: String, options: Map[String, Any])(using Context): Unit =
    guarded {
      writer
        .saveToFile(path, TableRef(DoubleQuotedIdentifier(name, Span.NoSpan), Span.NoSpan), options)
        .foreach(registerSchema)
    }

  /** The properties of L-Store table `name`, empty for other tables */
  def tableProperties(name: String): Map[String, String] =
    val key = tableKey(name)
    logOf(key).flatMap(_.tableState(key)).map(_.properties).getOrElse(Map.empty)

  /**
    * What the last incremental build of table `name` recorded, None when something else has written
    * the table since, or when it isn't an L-Store table
    */
  def recordedState(name: String): Option[IncrementalState] =
    val key = tableKey(name)
    for
      t <- logOf(key).flatMap(_.tableState(key))
      r <- IncrementalState.fromProperties(t.properties)
      if r.table == tableVersionOf(t)
    yield r

  /**
    * The definition that the last build of L-Store table `name` recorded. None when something else
    * has written the table since, or without a record of this version
    */
  def recordedDefinition(name: String): Option[BuiltDefinition] = recordedState(name)
    .filter(_.rules == IncrementalState.RulesVersion)
    .map(s => BuiltDefinition(s.fingerprint, s.refreshedAtMillis, s.table))
    .orElse {
      val key = tableKey(name)
      for
        w <- logOf(key)
        t <- w.tableState(key)
        d <- BuiltDefinition.fromProperties(t.properties)
        // A commit of something else during the build moved the version that the build recorded, and
        // then the log tells, while it keeps the version before the build's
        if d.table == tableVersionOf(t) || w.isSetWithLastFiles(key, BuiltDefinition.BuiltAtKey)
      yield d
    }

  /** The columns of a registered table */
  def tableSchema(name: String): Option[SchemaType] = engine
    .catalog
    .find(tableKey(name))
    .map(t => EngineTableRows.schemaOf(t.schema.mapFields(_.noQualifier)))

  /**
    * The L-Store table `name` as `wvlet build` may have written it. None for another table of that
    * name, such as one that this session saved in memory
    */
  def builtTable(name: String): Option[BuiltTable] =
    refreshWarehouse()
    val key = tableKey(name)
    for
      case _: WarehouseTable <- engine.catalog.find(key)
      w      <- logOf(key)
      schema <- tableSchema(name)
    yield
      val recorded = recordedDefinition(name)
      val at       = recorded.map(_.builtAtMillis).orElse(w.rowsReplacedAt(key))
      // The commit that wrote it may have expired: it is older than those kept
      BuiltTable(
        schema,
        at,
        recorded,
        builtBeforeMillis =
          if at.isEmpty then
            w.oldestCommitAt
          else
            None
      )

  /** Whether a table of this name is registered (in memory, in the warehouse, or from files) */
  def hasTable(name: String): Boolean = engine.catalog.find(tableKey(name)).isDefined

  /** [[hasTable]] after reading what others committed, and with the tables of hosted catalogs */
  def hasTableNow(name: String): Boolean =
    val key = tableKey(name)
    hostedOf(key) match
      case Some((h, schema, table)) =>
        hostedCatalog(h.name).tableExists(schema, table)
      case None =>
        // Opens the database of the key's schema, which another process may have created
        logOf(key)
        refreshWarehouse()
        engine.catalog.find(key).isDefined

  /**
    * The database version of the last change of table `name`'s rows, from which it reads as it is
    * now. None when it isn't an L-Store table
    */
  def storedVersion(name: String): Option[Long] = latestRowChange(name).map(_._1)

  /**
    * A version to read the rows at that table `name` had at version `written`. It is the latest one
    * while they are unchanged, since `written` expires
    */
  def readableVersion(name: String, written: Long): Long = latestRowChange(name)
    .collect {
      case (changed, latest) if changed <= written =>
        latest
    }
    .getOrElse(written)

  // Safe while another thread runs a statement: it doesn't refresh the session
  private def latestRowChange(name: String): Option[(Long, Long)] =
    val key = tableKey(name)
    logOf(key).flatMap(_.latestRowChange(key))

  /** The rows of the table from its metadata, or None when the table doesn't know them */
  def rowCount(name: String): Option[Long] = engine
    .catalog
    .find(tableKey(name))
    // Its metadata counts the rows that delete files hide
    .filterNot(_.isInstanceOf[DeletedLogTable])
    .flatMap { t =>
      t.estimatedRows
        .orElse {
          t match
            // An empty table has no files to count
            case m: WarehouseTable if m.hasNoFiles =>
              Some(0L)
            case _ =>
              None
        }
    }

  /** Create or replace the table with the rows of the query (`create or replace table t as q`) */
  def createTableAs(name: String, query: Relation, request: Option[String] = None)(using
      ctx: Context
  ): Unit = guarded {
    // The stages of a flow stay on this process unless the run's queue targets the cluster
    val on =
      if ctx.requiredPlacement.contains(QueryPlacement.Cluster) then
        tableWriteEngine
      else
        engine
    val inner = ctx.withQueryProgressMonitor(
      QueryProgressMonitor.ofInnerWrite(ctx.queryProgressMonitor)
    )
    asRequest(tableKey(name), request)(
      registerSchema(writer.saveTo(tableKey(name), pinReads(query), writeEngine = on)(using inner))
    )
  }

  /** Drop the table if it exists */
  def dropTable(name: String): Unit =
    val key = tableKey(name)
    droppingModel(key)(dropAndClose(key))

  /**
    * Create or replace the table with the given columns and rows. Each row has one value (a String,
    * an Int, a Long, or null) per column, cast to the column type
    */
  def replaceTableWithRows(name: String, columns: Seq[(String, DataType)], rows: Seq[Seq[Any]])(
      using Context
  ): Unit = guarded {
    val key  = tableKey(name)
    val spec = TableWriter.TableSpec(
      columns.map((n, t) => TableWriter.ColumnSpec(n, PType.fromDataType(t)))
    )
    writer.createTable(key, spec, replace = true).foreach(registerSchema)
    if rows.nonEmpty then
      def literal(v: Any): Expression =
        v match
          case null =>
            NullLiteral(Span.NoSpan)
          case s: String =>
            SingleQuoteString(s, Span.NoSpan)
          case n: Int =>
            LongLiteral(n.toLong, n.toString, Span.NoSpan)
          case n: Long =>
            LongLiteral(n, n.toString, Span.NoSpan)
          case other =>
            SingleQuoteString(other.toString, Span.NoSpan)
      val values = Values(
        rows.map(r => RowConstructor(r.map(literal).toList, Span.NoSpan)).toList,
        span = Span.NoSpan
      )
      registerSchema(writer.appendTo(key, values))
  }

  /**
    * The engine catalog key of a table name: the name relative to this session's catalog and
    * default schema, so `t`, `main.t`, and `wvlet.main.t` are the same table, and `s.t` names table
    * t of schema s
    */
  def tableKey(name: String): String =
    if name.startsWith(ShowKeyPrefix) then
      return name
    val parts = name.split("\\.", -1).toList
    if parts.exists(_.isEmpty) then
      throw StatusCode.INVALID_ARGUMENT.newException(s"A table name has an empty part: '${name}'")
    // The access check takes such a name for one table of the default schema. Only a hosted catalog
    // has more parts, for its nested namespaces
    if parts.size > 3 && !isConnectorName(parts.head) && hostedOf(name).isEmpty then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"A table name has at most a catalog, a schema, and a table: '${name}'")
    val relative =
      parts match
        // information_schema reports the in-memory catalog name, `memory`, that tools qualify by,
        // unless a database is attached under that alias
        case c :: s :: rest
            if rest.nonEmpty && (
              isOwnCatalog(c) || (
                c.equalsIgnoreCase(EngineCatalog.CatalogName) &&
                  !isAttached(EngineCatalog.CatalogName)
              )
            ) =>
          s :: rest
        case other =>
          other
    (relative, currentDb) match
      // The access check also takes the connector before a schema of that name
      case (c :: t :: Nil, _) if parts.size == 2 && isConnectorName(c) =>
        t
      // Names without a catalog part resolve in the current database (`use <alias>`)
      case (t :: Nil, Some(db))
          if parts.size == 1 && !StatementClock.locked(lock)(temporaries(t.toLowerCase)) =>
        s"${db}.main.${t}"
      case (s :: t :: Nil, Some(db))
          if parts.size == 2 && (
            Warehouse.sameName(s, "main") ||
              attached.get(db).exists(w => !s.equalsIgnoreCase(SystemSchema) && w.hasSchema(s))
          ) =>
        s"${db}.${s}.${t}"
      // An imported database has only schema `main`, so `<alias>.t` is `<alias>.main.t`
      case (a :: t :: Nil, _) if parts.size == 2 && isAttached(a) =>
        s"${a}.main.${t}"
      // The current database's own relations; catalogs and branches are the session's
      case (s :: rel :: Nil, Some(db))
          if parts.size == 2 && s.equalsIgnoreCase("system") &&
            !Set("catalogs", "branches")(rel.toLowerCase) =>
        s"${db}.system.${rel}"
      case (s :: t :: Nil, _) if Warehouse.sameName(s, schemaName) =>
        t
      case (other, _) =>
        other.mkString(".")

  end tableKey

  // A schema name relative to this session's catalog: `wvlet.s` and `s` are the same schema
  private def schemaKey(name: String): String =
    name.split("\\.").toList match
      case c :: s :: Nil if isOwnCatalog(c) =>
        s
      case other =>
        other.mkString(".")

  // The current database, unless the schema name starts with the connector's own catalog
  private def databaseOfSchema(name: String): Option[String] = currentDb.filterNot(_ =>
    name.split("\\.").toList match
      case c :: _ :: Nil =>
        isOwnCatalog(c)
      case _ =>
        false
  )

  /**
    * Run a catalog statement: `create table` (from declared columns, with defaults and NOT NULL /
    * primary key / unique constraints), `drop table`, `truncate`, and `create` / `drop schema`
    */
  def ddl(statement: TopLevelStatement)(using ctx: Context): Unit = guarded {
    statement match
      case c: CreateSchema =>
        checkNotInMemory(c.schema)
      case d: DropSchema =>
        checkNotInMemory(d.schema)
      case _ =>
    statement match
      case v: DropView =>
        dropView(v)
      case c: CreateSchema if hostedOf(c.schema.fullName).isDefined =>
        checkNotHosted(c.schema.fullName, "create schema")
      case d: DropSchema if hostedOf(d.schema.fullName).isDefined =>
        checkNotHosted(d.schema.fullName, "drop schema")
      case a: AttachDatabase =>
        outsideTransaction("import database '<path>' as <alias>")
        attach(a)
      case c: CreateDatabase =>
        outsideTransaction("create database")
        createDatabase(c)
      case c: CreateSnapshot =>
        // A snapshot names a committed version, which a block doesn't have until it ends
        outsideTransaction("create snapshot")
        currentLog("create snapshot").createSnapshot(c.name.leafName)
      case c: CloneTable =>
        cloneTable(c)
      case r: RestoreTable =>
        outsideTransaction("restore table")
        restoreTable(r)
      case c: CreateBranch =>
        // A branch would stay when the block rolls back, without what the block wrote
        outsideTransaction("create branch")
        val w = currentLog("create branch")
        w.catalog.createBranch(branchName(c.name), c.pin.map(w.seqOf))
      case u: UseBranch =>
        useBranch(u)
      case c: CreateWorkspace =>
        val key = tableKey(c.name.fullName)
        writeLog(key, "create workspace").createWorkspace(
          key,
          c.options
            .map { o =>
              val name = o.key.leafName
              (
                if name.equalsIgnoreCase("main_commits") then
                  LogMerges.MainCommitsProperty
                else if name.equalsIgnoreCase("retention_days") then
                  RetentionPolicy.DaysProperty
                else if name.equalsIgnoreCase(LogWorkspaces.TemplateOption) then
                  LogWorkspaces.TemplateOption
                else
                  name
              )
              -> optionText(o)
            }
            .toMap,
          ifNotExists = c.ifNotExists
        )
      case d: DropWorkspace =>
        val key = tableKey(d.name.fullName)
        writeLog(key, "drop workspace").dropWorkspace(key, ifExists = d.ifExists)
      case p: PutWorkspaceFiles =>
        val key = tableKey(p.workspace.fullName)
        val w   = writeLog(key, "put")
        w.putFiles(key, localUploads(p), messageOf(p.options))
        afterWorkspaceWrite(w)
      case r: RemoveWorkspaceFiles =>
        val key = tableKey(r.workspace.fullName)
        val w   = writeLog(key, "remove")
        w.removeFiles(key, r.paths.map(_.unquotedValue), messageOf(r.options))
        afterWorkspaceWrite(w)
      case p: PickChangeset =>
        pickChangeset(p)
      case r: RebaseBranch =>
        rebaseBranch(r)
      case m: MergeBranch =>
        mergeBranch(m)
      case r: ResolveConflict =>
        resolveConflict(r)
      case a: AbortMerge =>
        outsideTransaction("abort merge")
        currentLog("abort merge").abortMerge(a.mergeId.map(_.unquotedValue))
      case d: DropBranch =>
        outsideTransaction("drop branch")
        dropBranch(d)
      case c: CreateSubscription =>
        outsideTransaction("create subscription")
        createSubscription(c)
      case d: DropSubscription =>
        outsideTransaction("drop subscription")
        currentLog("drop subscription").dropSubscription(d.name.leafName)
      case a: AdvanceSubscription =>
        outsideTransaction("advance subscription")
        currentLog("advance subscription").advanceSubscription(a.name.leafName, a.version)
      case c: CreateTable =>
        c.tableElems
          .collectFirst {
            case e if !e.isInstanceOf[ColumnDef] =>
              e
          }
          .foreach { e =>
            throw StatusCode
              .NOT_IMPLEMENTED
              .newException(
                s"${e.nodeName} in create table is not supported by the wvlet engine yet",
                c.sourceLocation
              )
          }
        if c.properties.nonEmpty then
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              "Table properties are not supported by the wvlet engine",
              c.sourceLocation
            )
        val key  = tableKey(c.table.fullName)
        val spec = tableSpecOf(
          c.table.fullName,
          c.tableElems
            .collect { case d: ColumnDef =>
              d
            }
        )
        if !createHosted(c, spec) then
          writer
            .createTable(key, spec, ifNotExists = c.ifNotExists, replace = c.replace)
            .foreach(registerSchema)
      case d: DropTable if dropHosted(d) =>
      case d: DropTable                  =>
        val key = tableKey(d.table.fullName)
        if engine.catalog.findView(key, d.table.fullName).isDefined then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"${d.table.fullName} is a view: use drop view", d.sourceLocation)
        droppingModel(key)(writer.dropTable(key, ifExists = d.ifExists))
      case t: Truncate if t.isForTable =>
        checkNotHosted(t.targetName, "truncate")
        registerSchema(writer.truncate(tableKey(t.targetName)))
      case c: CreateSchema
          if c.location.isEmpty && c.options.isEmpty && c.properties.isEmpty &&
            logSchema(c.schema.fullName).isDefined =>
        val (w, name, prefix) = logSchema(c.schema.fullName).get
        if w.hasSchema(name) then
          if !c.ifNotExists then
            throw StatusCode
              .SCHEMA_ALREADY_EXISTS
              .newException(s"Schema ${prefix}${name} already exists")
        else
          checkNotAlias(name)
          schemaWriter(w, s"${prefix}${name}").createSchema(name)
        catalog.createSchema(
          Catalog.TableSchema(Some(catalogName), s"${prefix}${name}"),
          Catalog.CreateMode.CREATE_IF_NOT_EXISTS
        )
      case d: DropSchema if logSchema(d.schema.fullName).isDefined =>
        val (w, name, prefix) = logSchema(d.schema.fullName).get
        if name.equalsIgnoreCase(w.defaultSchema) then
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(s"The default schema ${prefix}${name} can't be dropped")
        if !w.hasSchema(name) then
          if !d.ifExists then
            throw StatusCode.SCHEMA_NOT_FOUND.newException(s"Schema not found: ${prefix}${name}")
        else
          schemaWriter(w, s"${prefix}${name}").dropSchema(name, d.cascade).foreach(unregisterTable)
      case r: RenameDatabase =>
        renameSchema(r)
      case c: CreateSchema if c.location.isEmpty && c.options.isEmpty && c.properties.isEmpty =>
        val name = schemaKey(c.schema.fullName)
        checkNotAlias(name)
        if hasSchema(name) && !c.ifNotExists then
          throw StatusCode.SCHEMA_ALREADY_EXISTS.newException(s"Schema ${name} already exists")
        if !readsSchemasOnly then
          if isOtherSchema(name) then
            schemaDatabase(name, create = true)
          else
            warehouse.foreach(_.createSchema(name))
        lock.synchronized(schemas += name.toLowerCase)
        catalog.createSchema(
          Catalog.TableSchema(Some(catalogName), name),
          Catalog.CreateMode.CREATE_IF_NOT_EXISTS
        )
      case d: DropSchema if Warehouse.sameName(schemaKey(d.schema.fullName), schemaName) =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"The default schema ${schemaName} can't be dropped on the wvlet engine")
      case d: DropSchema =>
        val name   = schemaKey(d.schema.fullName)
        val prefix = s"${name.toLowerCase}."
        // Opened first, as that adds the tables of a database that another process created
        val database = schemaDatabase(name, create = false)
        val tables   = engine.catalog.tableNames.filter(_.toLowerCase.startsWith(prefix))
        // What else is in the schema's own database, whose folder is deleted. Not read with
        // cascade, which also drops a database whose branches can't be read
        lazy val others = database
          .toList
          .flatMap { w =>
            w.workspaceKeys.map(k => s"workspace ${k}") ++
              w.catalog.branches.map(b => s"branch ${b.name}")
          }
        if !hasSchema(name) && tables.isEmpty then
          if !d.ifExists then
            throw StatusCode.SCHEMA_NOT_FOUND.newException(s"Schema not found: ${name}")
        else if tables.nonEmpty && !d.cascade then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"Schema ${name} still has tables (${tables.mkString(
                  ", "
                )}); drop it with cascade: true"
            )
        else if !d.cascade && others.nonEmpty then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"Schema ${name} still has: ${others.mkString(", ")}; drop it with cascade: true"
            )
        else
          database.foreach(checkMayChange(_, s"drop schema ${name}"))
          tables.foreach(t => writer.dropTable(t))
          if isOtherSchema(name) then
            dropSchemaDatabase(name)
          else
            warehouse.foreach(_.dropSchema(name))
          lock.synchronized(schemas -= name.toLowerCase)
      case a: AlterTable =>
        checkNotHosted(a.table.fullName, "alter table")
        val key = tableKey(a.table.fullName)
        engine.catalog.find(key) match
          case None if a.ifExists =>
          case None               =>
            throw StatusCode.TABLE_NOT_FOUND.newException(s"Table not found: ${key}")
          case Some(_) =>
            registerSchema(writer.alterTable(key, a.operations.map(alterOpOf(key, _))))
      case other =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"${other
                .nodeName} is not supported by the wvlet engine yet (supported: create / drop " +
              "table, alter table, truncate, create / drop schema, and rename schema of an " +
              "L-Store database)"
          )
    end match
  }

  /**
    * The L-Store database whose schema a schema statement names, the schema, and the prefix of the
    * schema's table keys: `<alias>.<schema>` (or `<schema>` after `use <alias>`) names a schema of
    * an imported database, and `<schema>` one of the connector's `lstore` database
    */
  private def logSchema(name: String): Option[(LogWarehouse, String, String)] =
    schemaKey(name).split("\\.").toList match
      case a :: s :: Nil if attached.contains(a.toLowerCase) =>
        Some((attached(a.toLowerCase), s, s"${a.toLowerCase}."))
      case s :: Nil =>
        databaseOfSchema(name).flatMap(db => attached.get(db).map(w => (w, s, s"${db}."))) match
          case Some(found) =>
            Some(found)
          case None if schemaDatabaseRoot.isEmpty =>
            warehouse.collect { case l: LogWarehouse =>
              (l, s, "")
            }
          case None =>
            None
      case _ =>
        None

  // A schema named as an imported database or a hosted catalog would make `<name>.<table>` ambiguous
  private def checkNotAlias(name: String): Unit =
    if isAttached(name) || hosted.contains(name.toLowerCase) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Schema ${name} would hide database ${name}: name tables of the database " +
            s"${name}.<table>, or pick another schema name"
        )

  private def schemaWriter(w: LogWarehouse, schema: String): LogWarehouse =
    if inTransaction then
      staging(w, s"schema ${schema}")
    else
      w

  private def unregisterTable(key: String): Unit =
    engine.catalog.drop(key)
    writer.forgetSpec(key)

  /**
    * `rename schema s to t` of an L-Store database: the schema's tables move with it. `prod.s`
    * names a schema of imported database `prod`, and the new name may repeat the database
    * (`prod.t`)
    */
  private def renameSchema(r: RenameDatabase)(using Context): Unit =
    val (w, name, prefix) = logSchema(r.database.fullName).getOrElse(
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"rename schema ${r.database.fullName} needs a schema of an L-Store database: set the " +
            "connector's lstore property, or import one with import database '<path>' as <alias>",
          r.sourceLocation
        )
    )
    val to =
      r.renameTo.nameParts match
        case t :: Nil =>
          t
        case a :: t :: Nil if s"${a.toLowerCase}." == prefix || prefix.isEmpty && isOwnCatalog(a) =>
          t
        case _ =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"rename schema can't move schema ${prefix}${name} to another database: " +
                s"rename it to a schema name, as in rename schema ${prefix}${name} to <name>",
              r.sourceLocation
            )
    checkNotAlias(to)
    val (before, after) = schemaWriter(w, s"${prefix}${name}").renameSchema(name, to)
    catalog.createSchema(
      Catalog.TableSchema(Some(catalogName), s"${prefix}${to}"),
      Catalog.CreateMode.CREATE_IF_NOT_EXISTS
    )
    before.foreach(unregisterTable)
    after.foreach(k => register(w.table(k)))

  end renameSchema

  // Deletes the L-Store database of a schema under the `lstoreSchemas` folder, as dropping an
  // Iceberg warehouse's schema deletes its folder
  private def dropSchemaDatabase(name: String): Unit =
    if building || inTransaction then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(s"Schema ${name} can't be dropped inside a build or a transaction block")
    lock
      .synchronized(schemaDatabases.remove(name.toLowerCase))
      .foreach { w =>
        lock.synchronized(openCatalogs.remove(w.catalog.id))
        wvlet.uni.io.FileSystem.deleteRecursively(wvlet.uni.io.IOPath.parse(w.root))
      }

  private def hasSchema(name: String): Boolean =
    hasOwnSchema(name) || schemaDatabase(name, create = false).isDefined

  // A schema that isn't a database of the `lstoreSchemas` folder
  private def hasOwnSchema(name: String): Boolean =
    schemas.contains(name.toLowerCase) || warehouse.exists(_.hasSchema(name))

  // An `alter table` operation as the engine's
  private def alterOpOf(key: String, op: AlterTableOps)(using Context): TableWriter.AlterOp =
    import TableWriter.AlterOp
    def unsupported(): Nothing =
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(s"${op.nodeName} in alter table is not supported by the wvlet engine")
    op match
      case a: AddColumnOp =>
        AlterOp.AddColumn(tableSpecOf(key, List(a.column)).columns.head, a.ifNotExists)
      case d: DropColumnOp =>
        AlterOp.DropColumn(d.column.leafName, d.ifExists)
      case r: RenameColumnOp =>
        AlterOp.RenameColumn(r.oldName.leafName, r.newName.leafName, r.ifExists)
      case t: AlterColumnSetDataTypeOp if t.using.isEmpty =>
        AlterOp.SetType(t.column.leafName, PType.fromDataType(t.dataType))
      case n: AlterColumnDropNotNullOp =>
        AlterOp.DropNotNull(n.column.leafName)
      case n: AlterColumnSetNotNullOp =>
        AlterOp.SetNotNull(n.column.leafName)
      case d: AlterColumnDropDefaultOp =>
        AlterOp.DropDefault(d.column.leafName)
      case d: AlterColumnSetDefaultOp =>
        val v = literalValueOf(ExpressionEvaluator.eval(d.defaultValue)).getOrElse(
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"The default of column ${d.column.leafName} must be a literal on the wvlet engine",
              d.defaultValue.sourceLocation
            )
        )
        // Cast to the column's type when the alter reaches this operation
        AlterOp.SetDefault(d.column.leafName, v, ptypeOfLiteral(v))
      case r: RenameTableOp =>
        AlterOp.RenameTable(tableKey(r.newName.fullName))
      case _ =>
        unsupported()
    end match

  end alterOpOf

  // Schemas made by `create schema`; tables of a schema are keyed `<schema>.<table>`
  private val schemas: mutable.Set[String] = shared.fold(mutable.Set.empty[String])(_.schemas)

  // The engine table spec of declared columns: types, literal defaults, and constraints
  private def tableSpecOf(name: String, columns: List[ColumnDef])(using
      Context
  ): TableWriter.TableSpec =
    if columns.isEmpty then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"No columns are declared for table ${name}: declare it with `table ${name} = { ... }`"
        )
    val specs = columns.map { c =>
      val ptype   = PType.fromDataType(c.columnType)
      val default =
        c.defaultValue match
          case None =>
            null
          case Some(e) =>
            val v = literalValueOf(ExpressionEvaluator.eval(e)).getOrElse(
              throw StatusCode
                .NOT_IMPLEMENTED
                .newException(
                  s"The default of column ${c
                      .columnName
                      .fullName} must be a literal on the wvlet engine",
                  e.sourceLocation
                )
            )
            ValueOps.cast(v, ptypeOfLiteral(v), ptype)
      TableWriter.ColumnSpec(
        c.columnName.leafName,
        ptype,
        default,
        notNull = c.notNull || c.primaryKey
      )
    }
    // Column-level `primary key` marks one column, as in SQL: a table has at most one
    val keys =
      columns.filter(_.primaryKey).map(_.columnName.leafName) match
        case Nil =>
          Nil
        case pk :: Nil =>
          List(List(pk))
        case pks =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"Table ${name} declares more than one primary key column: ${pks.mkString(", ")}"
            )
    val uniques = columns.filter(_.unique).map(c => List(c.columnName.leafName))
    TableWriter.TableSpec(specs, keys ++ uniques)

  end tableSpecOf

  private def ptypeOfLiteral(v: Any): PType =
    v match
      case _: Boolean =>
        PType.Bool
      case _: Long =>
        PType.Int64
      case _: Double =>
        PType.Float64
      case d: java.math.BigDecimal =>
        PType.decimal(math.max(d.precision, d.scale), d.scale)
      case null =>
        PType.Null
      case _ =>
        PType.Str

  // A literal expression as a Scala value
  private def literalValueOf(e: Expression): Option[Any] =
    e match
      case l: StringLiteral =>
        Some(l.unquotedValue)
      case l: LongLiteral =>
        Some(l.value)
      case l: DoubleLiteral =>
        Some(l.value)
      case l: DecimalLiteral =>
        Some(java.math.BigDecimal(l.stringValue))
      case _: TrueLiteral =>
        Some(true)
      case _: FalseLiteral =>
        Some(false)
      case _: NullLiteral =>
        Some(null)
      case _ =>
        None

  /** `save to ... with k: v, ...` option values: literals as Scala values */
  def saveOptionsOf(s: SaveTo)(using Context): Map[String, Any] =
    s.saveOptions
      .map { o =>
        val value: Any = literalValueOf(o.value).getOrElse(
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"Option ${o.key.fullName} must be a literal value", o.sourceLocation)
        )
        o.key.fullName -> value
      }
      .toMap

end WvletEngineSession

object WvletEngineSession:

  /** What a build wrote to a table that an incremental model may read */
  enum BuildChange:
    /** The table was rebuilt (a `table` model, or an incremental model's full refresh) */
    case Rebuilt

    /**
      * An incremental model's change was applied: its rows inserted and deleted (in `schema`), over
      * the table whose last file change was `before`
      */
    case Applied(before: Long, schema: Schema, inserts: Batch, deletes: Batch)

    def action: RefreshAction =
      this match
        case Rebuilt =>
          RefreshAction.Full("rebuilt")
        case _: Applied =>
          RefreshAction.Incremental(None)

  /**
    * The change of one source of a model: its inserted and its deleted rows as tables, an empty
    * table of its columns, its old version when the delta of a join reads it, and the row counts of
    * its inserts and deletes
    */
  case class SourceDelta(
      key: String,
      plus: TableSource,
      minus: TableSource,
      empty: TableSource,
      old: Option[TableSource],
      plusRows: Long,
      minusRows: Long
  )

  /**
    * The changes of every source of a model, unchanged sources as empty tables, and the move of its
    * time window since its recorded build
    */
  case class Delta(sources: Seq[SourceDelta], window: Option[WindowMove] = None)

  /** The move of a model's time window from the build time the model last read */
  case class WindowMove(oldMicros: Long)

  /** A model's action, the state it records, and its source changes when refreshed incrementally */
  case class Refresh(action: RefreshAction, state: Option[IncrementalState], delta: Option[Delta])

  private val deltaIds = java.util.concurrent.atomic.AtomicLong(0)

  // Names delta tables apart across the stages of a build
  private def nextDeltaId(): Long = deltaIds.incrementAndGet()

  /** The procedures of the L-Store catalog, run with `call [<database>.]<name>()` */
  val procedures: Seq[String] = Seq(
    "compact_catalog",
    "rewrite_files",
    "add_files",
    "remove_files",
    "repack",
    "check",
    "expire",
    "remove_orphans",
    "set_retention",
    "set_workspace",
    "create_text_index",
    "build_text_index",
    "drop_text_index",
    "create_vector_index",
    "build_vector_index",
    "drop_vector_index",
    "export_iceberg",
    "drop_iceberg_export"
  )

  /** The table key prefix of `show catalogs` / `schemas` / `tables` listings */
  private val ShowKeyPrefix = "$show/"

  private val SystemSchema = "system"

  /**
    * Ends the builds of `sessions` ([[WvletEngineSession.finishBuild]]). A failed commit discards
    * the builds not finished yet, then propagates. The databases that committed run their
    * after-write maintenance once every session is done
    */
  def finishBuilds(sessions: Seq[WvletEngineSession], publish: Boolean): Unit =
    val maintenance = mutable.ArrayBuffer.empty[() => Unit]
    try
      try
        sessions.foreach(_.commitBuild(publish, maintenance))
      catch
        case e: Throwable =>
          sessions.foreach(s =>
            try
              s.commitBuild(publish = false, maintenance)
            catch
              case cleanup: Throwable =>
                e.addSuppressed(cleanup)
          )
          throw e
    finally maintenance.foreach(_())

  val GpuDevice: String = "gpu"
  val CpuDevice: String = "cpu"

  /** Whether `use <name>` on the wvlet engine switches the device (`use gpu`, `use cpu`) */
  def isDevice(name: String): Boolean = name == GpuDevice || name == CpuDevice

  /** The rows a displayed result is counted up to; past them, its total is a lower bound */
  val MaxCountedRows: Long = 10000L

  val connectorType: String = "wvlet"

  /** The path of an in-memory database in `import ':memory:' as x`, as in DuckDB */
  val MemoryPath: String = ":memory:"

  /** How many times a transaction block re-runs after a conflict with a concurrent commit */
  val TransactionRetries: Int = 3

  /**
    * The TPC-H / TPC-DS scale factor of `prepareTPCH` / `prepareTPCDS` without `tpchScaleFactor` /
    * `tpcdsScaleFactor`, as on DuckDB
    */
  val defaultScaleFactor: Double = 0.01

  /**
    * True when the connector runs on the in-process engine: type `wvlet` without a host. A `wvlet`
    * connector with a host points to a remote wvlet server
    */
  def isInProcess(config: ConnectorConfig): Boolean =
    config.`type`.equalsIgnoreCase(connectorType) && config.host.isEmpty

  /**
    * The catalog name the compiler uses for a connector: its `catalog`, or `wvlet` for the
    * in-process engine, whose tables need no catalog configuration. Hive has no catalogs, so its
    * tables go by the connector's name
    */
  def defaultCatalogName(config: ConnectorConfig): Option[String] = config
    .catalog
    .orElse(Option.when(isInProcess(config))(connectorType))
    .orElse(Option.when(config.dbType == DBType.Hive)(config.name))

  /** The error for SQL statements (DDL, `execute`), which the engine can't run */
  def sqlNotSupported(sqls: Seq[String])(using ctx: Context): Exception =
    val hint =
      if ctx.global.compilerOptions.hasOtherEngines then
        ". Run them on a SQL engine (e.g. -t duckdb)"
      else
        ""
    StatusCode
      .NOT_IMPLEMENTED
      .newException(
        s"SQL statements are not supported by the wvlet engine${hint}:\n${sqls.mkString(";\n")}"
      )

  private val dataFileSuffixes = Seq(
    ".parquet",
    ".json",
    ".jsonl",
    ".ndjson",
    ".json.gz",
    ".jsonl.gz",
    ".ndjson.gz",
    ".csv",
    ".tsv",
    ".csv.gz",
    ".tsv.gz"
  )

  /** The table name of a data file or folder: its name without the data file extension */
  def tableNameOf(fileName: String): String =
    val lower = fileName.toLowerCase
    dataFileSuffixes.find(lower.endsWith).map(s => fileName.dropRight(s.length)).getOrElse(fileName)

  private def registerHosted(compiler: Compiler, catalogs: Iterable[HostedCatalog]): Unit = catalogs
    .foreach(h => compiler.addHostedCatalog(h.name, HostedCompileCatalog(h), h.defaultSchema))

  /**
    * Let `compiler` resolve the tables of the hosted catalogs of `engine` without a session of it.
    * The catalogs stay open, so this is for a command that compiles once
    */
  def registerHostedCatalogs(compiler: Compiler, engine: ConnectorConfig): Unit = registerHosted(
    compiler,
    engine.hostedCatalogs.map(HostedCatalog.of)
  )

  /** Whether connector `config` reads Parquet columns of bytes as text (`binaryAsString`) */
  def readsBinaryAsString(config: ConnectorConfig): Boolean = config
    .properties
    .get("binaryAsString")
    .exists(_.toString.toBooleanOption.contains(true))

  /**
    * Let `compiler` type the data files that the in-process engine reads relative to `baseDir`, as
    * a session's own catalog does. For builds and flows, whose compilation knows no tables of a
    * session and may target another dialect: the catalog is otherwise the compiler's default one.
    * `binaryAsString` and `s3` are the connector's ([[readsBinaryAsString]], [[S3Settings.of]]).
    * Files in the named locations of a server are read as the principal of `compiler`
    */
  def typeFilesWithEngine(
      compiler: Compiler,
      baseDir: String,
      binaryAsString: Boolean = false,
      s3: S3Settings = S3Settings.default
  ): Unit =
    val credentials = LocationCredentials(compiler.principal, compiler.accessControl)
    val engine      = WvletEngine(
      baseDir = baseDir,
      s3 = s3,
      binaryAsString = binaryAsString,
      locationCredentials = () => Some(credentials)
    )
    val default = compiler.getDefaultCatalog
    compiler.setDefaultCatalog(
      new InMemoryCatalog(default.catalogName, Nil, default.dbType):
        override def findFileSchema(path: String): Option[DataType.SchemaType] = engine.fileSchema(
          path
        )
        override def findRemoteFileSchema(path: String): Option[DataType.SchemaType] = engine
          .remoteFileSchema(path)
    )

  /**
    * A table source for a path by its extension (same rules as file references in queries), or a
    * folder (Iceberg table or a directory of Parquet files)
    */
  def sourceOf(
      name: String,
      path: String,
      isDirectory: Boolean,
      s3: S3Settings = S3Settings.default,
      binaryAsString: Boolean = false
  ): Option[TableSource] =
    if RemoteAccess.isRemote(path) then
      RemoteFiles.validate(path)
    val lower                                   = path.toLowerCase
    def endsWithAny(suffixes: String*): Boolean = suffixes.exists(lower.endsWith)
    if isDirectory || endsWithAny(".parquet", ".metadata.json") || lower.contains("*.parquet") then
      Some(ParquetSource(name, path, s3 = s3, binaryAsString = binaryAsString))
    else if RemoteAccess.isRemote(path) && RemoteText.isTextFile(path) then
      Some(RemoteText.source(name, path, s3))
    else if endsWithAny(".json", ".jsonl", ".ndjson", ".json.gz", ".jsonl.gz", ".ndjson.gz") then
      Some(JsonSource(name, path))
    else if endsWithAny(".csv", ".tsv", ".csv.gz", ".tsv.gz") then
      Some(CsvSource(name, path))
    else
      None

end WvletEngineSession
