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
package wvlet.lang.runner

import wvlet.lang.access.SecurableObject
import wvlet.lang.api.v1.query.QueryEngine
import wvlet.lang.api.v1.query.QueryOutcome
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.api.LinePosition
import wvlet.lang.compiler.PinnedModels
import wvlet.lang.compiler.analyzer.AccessCheck
import wvlet.lang.compiler.analyzer.GroupedRows
import wvlet.lang.compiler.udf.UdfCalls
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.planner.ExecutionPlanner
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.compiler.query.QuerySelector
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*
import wvlet.lang.compiler.dispatch.EngineEligibility
import wvlet.lang.compiler.connector.QueryResult as XPQueryResult
import wvlet.lang.connector.DBConnector
import wvlet.lang.connector.Connector
import wvlet.lang.runner.activity.CommandRunner
import wvlet.lang.runner.activity.ItemStore
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.connector.LocalFileExport
import wvlet.lang.engine.catalog.DataFileFormat
import wvlet.lang.runner.connector.SourceTableStaging
import wvlet.lang.runner.connector.KeyAccess
import wvlet.lang.runner.connector.KeyFilters
import wvlet.lang.runner.connector.SharedKeyedTransaction
import wvlet.lang.runner.connector.KeyedWrites
import wvlet.lang.connector.KeyedTable
import wvlet.lang.connector.KeyedTableStore
import wvlet.lang.connector.KeyedTransaction
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.RemoteFragmentSource
import wvlet.lang.runner.connector.RemoteEstimate
import wvlet.lang.runner.connector.RemotePartStats
import wvlet.lang.runner.connector.RemoteRowBudget
import wvlet.lang.runner.federation.DataBoundary
import wvlet.lang.runner.federation.DataBoundary.RowOwner
import wvlet.lang.runner.federation.FederationAggregation
import wvlet.lang.runner.federation.FederationOption
import wvlet.lang.runner.federation.FederationOptions
import wvlet.lang.runner.federation.FederationPart
import wvlet.lang.runner.federation.FederationParts
import wvlet.lang.runner.federation.FederationShipping
import wvlet.lang.runner.federation.FederationSplit
import wvlet.lang.runner.federation.InlineRows
import wvlet.lang.runner.federation.PartEstimator
import wvlet.lang.runner.federation.PinnedCopies
import wvlet.lang.engine.catalog.MemTable
import wvlet.lang.engine.catalog.StringRows
import wvlet.lang.engine.catalog.lstore.MirroredTable
import wvlet.lang.engine.catalog.lstore.MirroredTables
import wvlet.lang.engine.catalog.lstore.MirrorSnapshot
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.ValueOps
import wvlet.lang.runner.engine.NewSharedDatabase
import wvlet.lang.runner.engine.SharedDatabases
import wvlet.lang.runner.engine.WvletEngineConnector
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.json.JSON
import wvlet.uni.weaver.codec.PrimitiveWeaver.given

import java.nio.file.Path
import java.sql.SQLException
import java.util.IdentityHashMap
import scala.util.Try
import scala.util.control.NonFatal

case class QueryExecutorConfig(
    rowLimit: Int = 40,
    finalQueryAllRows: Boolean = false,
    taskQueue: Option[TaskQueue] = None,
    itemStore: Option[ItemStore] = None,
    oltpBlockRetries: Int = 0,
    commandRunner: Option[CommandRunner] = None
):
  /** Runs the commands of `sh"..."` stages of `run flow` */
  def withCommandRunner(runner: CommandRunner): QueryExecutorConfig = copy(commandRunner =
    Some(runner)
  )

  def noCommandRunner(): QueryExecutorConfig = copy(commandRunner = None)

  /**
    * Run a `transaction { … }` block of only OLTP statements again when its commit conflicts, up to
    * `n` times. With 0, the default, the conflict goes to the caller
    */
  def withOltpBlockRetries(n: Int): QueryExecutorConfig = copy(oltpBlockRetries = n)

  /** Return every row of a statement's last query; its other queries keep the row limit */
  def withFinalQueryAllRows(b: Boolean): QueryExecutorConfig = copy(finalQueryAllRows = b)

  def withTaskQueue(queue: TaskQueue): QueryExecutorConfig = copy(taskQueue = Some(queue))
  def noTaskQueue(): QueryExecutorConfig                   = copy(taskQueue = None)
  def withItemStore(store: ItemStore): QueryExecutorConfig = copy(itemStore = Some(store))
  def noItemStore(): QueryExecutorConfig                   = copy(itemStore = None)

class QueryExecutor(
    dbConnectorProvider: ConnectorProvider,
    profile: Profile,
    workEnv: WorkEnv,
    private var config: QueryExecutorConfig = QueryExecutorConfig()
) extends BasePlanExecutor(workEnv, profile):

  override protected def finalQueryAllRows: Boolean =
    config.finalQueryAllRows || super.finalQueryAllRows

  // The spool of the final query, taken by the query when it runs on the wvlet engine
  private var finalSpool: Option[PlanExecutor.FinalQueryOutput.Spooled] = None

  /**
    * Spool the final query when it runs on the wvlet engine. It doesn't stream: the tables a query
    * stages are dropped when it returns, so a streamed query reads every row in memory
    */
  override protected def executeFinalQuery(plan: LogicalPlan)(using Context): QueryResult =
    import PlanExecutor.FinalQueryOutput
    (finalQueryOutput, needsExactTotal) match
      case (s: FinalQueryOutput.Spooled, false) =>
        withFinalSpool(s)(executeQueryAllRows(plan))
      case (FinalQueryOutput.Consumed(_), false) if holdsFinalRows =>
        withFinalSpool(FinalQueryOutput.Spooled(BasePlanExecutor.HeldRowsMemoryBytes))(
          executeQuery(plan)
        )
      case (FinalQueryOutput.Consumed(sink), false) =>
        // Other engines return at most the row limit, as rows
        finalSink = Some(sink)
        try executeQuery(plan)
        finally finalSink = None
      case (FinalQueryOutput.Head(n), false) =>
        val savedConfig = config
        config = config.copy(rowLimit = n)
        try executeQuery(plan)
        finally config = savedConfig
      case _ =>
        super.executeFinalQuery(plan)

  // The sink of the final query, taken by the query when it runs on the wvlet engine
  private var finalSink: Option[ResultSink] = None

  private def withFinalSpool[A](s: PlanExecutor.FinalQueryOutput.Spooled)(body: => A): A =
    finalSpool = Some(s)
    try body
    finally finalSpool = None

  override protected def displayRowLimit: Int = config.rowLimit

  def setRowLimit(limit: Int): QueryExecutor =
    config = config.copy(rowLimit = limit)
    this

  override def close(): Unit = {
    // DB Connector will be closed by Airframe DI
  }

  def getDBConnector(profile: Profile): DBConnector = dbConnectorProvider.getConnector(profile)

  def getDBConnector(config: ConnectorConfig): DBConnector = dbConnectorProvider.getDBConnector(
    config
  )

  def getConnector(config: ConnectorConfig): Connector = connectorOf(config)

  /** True when the config names a SQL-engine connector (as opposed to a source connector) */
  def isEngineConnector(config: ConnectorConfig): Boolean = dbConnectorProvider.isEngineType(
    config.`type`
  )

  // The engine statements execute on: the profile's default engine until a `use <connector>`
  // statement switches it (#1861 Phase 2). Like the global default catalog/schema this is
  // session-level state: concurrent sessions must use separate QueryExecutor instances, as the
  // server does by building one script runner per client session (ScriptRunnerSessions, #1867)
  private var activeEngine: ConnectorConfig = defaultProfile.defaultEngine

  // The connector of the running transaction block's own session, in place of the shared one. Flow
  // stages read it on their own threads
  @volatile
  private var blockConnector: Option[(ConnectorConfig, WvletEngineConnector)] = None

  private def connectorOf(config: ConnectorConfig): Connector = blockConnector
    .collect {
      case (c, block) if c == config =>
        block
    }
    .getOrElse(dbConnectorProvider.getConnector(config))

  private def activeDBConnector: DBConnector = dbConnectorProvider.getDBConnector(activeEngine)

  private def sqlEngine: QueryEngine = QueryEngine.sql(activeEngine.`type`, activeEngine.name)

  // The active connector: a SQL engine, or the in-process wvlet engine
  private def activeConnector: Connector = connectorOf(activeEngine)

  override protected def activeDefaultEngine: Option[ConnectorConfig] = Some(activeEngine).filter(
    _ == defaultProfile.defaultEngine
  )

  override protected def columnsOf(table: TableName)(using context: Context): Option[SchemaType] =
    given QueryProgressMonitor = context.queryProgressMonitor
    val db                     = activeDBConnector
    val database               = table
      .catalog
      .getOrElse(
        db.runQuery("select current_database()") { rs =>
          rs.next()
          rs.getString(1)
        }
      )
    db.getTableDef(database, table.schema.getOrElse("main"), table.name).map(_.schemaType)

  // The in-process engine session when the active connector is a `wvlet` engine, which runs
  // typed plans directly instead of SQL
  override protected def activeEngineSession: Option[WvletEngineSession] =
    if WvletEngineSession.isInProcess(activeEngine) then
      connectorOf(activeEngine) match
        case w: WvletEngineConnector =>
          Some(w.session)
        case _ =>
          None
    else
      None

  // The profile's in-process engine session (its first in-process wvlet connector, or the default
  // one): it holds the L-Store databases imported while a SQL connector is active, and reads local
  // files on engines that can't
  private def localEngineSession: WvletEngineSession =
    connectorOf(engineConfig) match
      case w: WvletEngineConnector =>
        w.session
      case other =>
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(s"Expected the wvlet engine connector, but got ${other.connectorType}")

  // Resolve a profile connector name to a live connector, for per-stage `in <connector>` in
  // flows and cross-connector staging
  private def profileEngineResolver(name: String): Connector = connectorOf(
    requiredConnectorConfig(name)
  )

  override protected def connectTo(
      config: ConnectorConfig,
      catalogName: Option[String],
      schemaName: Option[String],
      written: List[String]
  )(using Context): Unit =
    val schema  = schemaName.getOrElse(config.connectionSchema)
    val catalog = catalogName
      .orElse(WvletEngineSession.defaultCatalogName(config))
      .getOrElse(
        // Without a catalog the switched engine could not drive name resolution or dialect
        // selection, silently leaving the previous engine's catalog active
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Connector '${config.name}' has no catalog configured. Add \"catalog\" to its " +
              s"profile entry or switch with `use ${config.name}.<catalog>.<schema>`"
          )
      )
    // Resolve the connector and its catalog BEFORE committing any state, so a connection
    // failure leaves the previous engine fully active
    val newCatalog = ConnectorCatalogs.catalogOf(connectorOf(config), config, catalog, schema)
    activeEngine = config
    useCatalog(config, newCatalog, written)

  end connectTo

  // Every profile connector becomes an activation target under its instance name, delivering
  // stage outputs through its MCP-shaped tools (e.g. activate('slack', tool: 'post_message'))
  private def profileActivationSinks: List[ActivationSink] =
    FlowExecutor.defaultActivationSinks ++
      defaultProfile.connectors.map(c => ConnectorActivationSink(c.name, () => connectorOf(c)))

  /**
    * Make tables of other connectors (e.g. Slack) referenced by the plan readable as session tables
    * on the active engine, and point the plan at them: typed sources read when the wvlet engine
    * scans them, or copies on a SQL engine
    */
  private def stageSourceTables(plan: LogicalPlan)(using Context): (LogicalPlan, List[String]) =
    // By the connector and the full name of the table
    val staged = scala.collection.mutable.Map.empty[(String, List[String]), String]
    // Named before they are created, so that a cancelled or failed copy is dropped too
    val created = scala.collection.mutable.ListBuffer.empty[String]
    // Keyed tables (OLTP) read only the key range of the filter right above their scan, when the
    // statement scans the table once; every scan of one store shares one transaction
    val scans   = scala.collection.mutable.Map.empty[(String, String), Int].withDefaultValue(0)
    val filters = scala.collection.mutable.Map.empty[(String, String), Expression]
    plan.traverse {
      case Filter(t @ TableScan(_, _, _, _, Some(src), _), cond, _) =>
        filters((src, t.name.name)) = cond
      case t @ TableScan(_, _, _, _, Some(src), _) =>
        scans((src, t.name.name)) += 1
    }
    val copied = scans.keys.filter(_._1 != activeEngine.name)
    if copied.nonEmpty && activeEngineSession.isEmpty then
      dataBoundary.checkCopies(copied, activeDBConnector, activeEngine.name)
    val keyedTxns = scala.collection.mutable.Map.empty[String, SharedKeyedTransaction]
    def keyedOf(source: Connector, src: String, table: String) = source
      .keyedTables
      .flatMap { store =>
        store
          .table(table)
          .map { t =>
            val txn = keyedTxns.getOrElseUpdate(
              src,
              SharedKeyedTransaction(store, statementKeyedTxn(src, store))
            )
            val access = filters
              .get((src, table))
              .filter(_ => scans((src, table)) == 1)
              .map(KeyFilters.accessOf(_, t))
              .getOrElse(KeyAccess.all)
            (t, txn, access)
          }
      }
    // Opened before the statement's transaction begins, and once for all tables of a store, so that
    // it isn't newer than the version the statement reads. A transaction block reads its own writes
    val mirrors = scala.collection.mutable.Map.empty[String, Option[MirrorSnapshot]]
    def mirrorOf(source: Connector, src: String, table: String): Option[MirroredTable] = source
      .keyedTables
      .flatMap {
        case m: MirroredTables
            if statementKeyedTxn(src, m).isEmpty &&
              activeEngineSession.exists(_.optimizer.isEnabled(Optimization.OltpMirrorScans)) =>
          mirrors.getOrElseUpdate(src, m.openMirror())
        case _ =>
          None
      }
      .flatMap(_.table(table))
    // Copies into a SQL engine hold their store's transaction until every table is copied, so
    // they read one version
    val copyTxns = scala.collection.mutable.Set.empty[SharedKeyedTransaction]
    def stage(p: LogicalPlan): LogicalPlan = p.transformUp {
      case t @ TableScan(_, _, _, _, Some(sourceName), _) if sourceName != activeEngine.name =>
        // The scan is replaced here, so the check before execution no longer sees it
        AccessCheck.assertScansChecked(t)
        val qualifiedName = t.name.qName
        val stagingTable  = staged.getOrElseUpdate(
          (sourceName, qualifiedName), {
            val source = profileEngineResolver(sourceName)
            // ULID-suffixed so concurrent queries staging the same source never collide;
            // the table is dropped when this query finishes
            val staging =
              s"${AccessCheck.StagedSourcePrefix}${sourceName}_${t.name.name}_${wvlet
                  .uni
                  .util
                  .ULID
                  .newULIDString
                  .toLowerCase}"
            created += staging
            val rowCount =
              activeEngineSession match
                case Some(session) =>
                  val keyed  = keyedOf(source, sourceName, t.name.name)
                  val mirror = keyed
                    .filterNot((table, _, access) => KeyAccess.isWholeKeys(access, table))
                    .flatMap(_ => mirrorOf(source, sourceName, t.name.name))
                  SourceTableStaging.stageTableOnEngine(
                    source,
                    qualifiedName,
                    session,
                    staging,
                    t.schema.fields,
                    keyed.map((_, txn, access) => (txn, access)),
                    mirror
                  )
                case None =>
                  keyedOf(source, sourceName, t.name.name) match
                    case Some((table, txn, access)) =>
                      if copyTxns.add(txn) then
                        txn.acquire()
                      Some(
                        SourceTableStaging.stageKeyedTable(
                          table,
                          txn,
                          access,
                          activeDBConnector,
                          activeEngine.name,
                          staging,
                          t.schema.fields
                        )
                      )
                    case None =>
                      Some(
                        SourceTableStaging.stageTable(
                          source,
                          qualifiedName,
                          activeDBConnector,
                          activeEngine.name,
                          staging,
                          t.schema.fields
                        )
                      )
            logStatement(
              SourceTableStaging.stagedMessage(s"${sourceName}.${t.name.name}", staging, rowCount)
            )
            AccessCheck.allowOwnTable(staging)
            staging
          }
        )
        AliasedRelation(
          TableRef(DoubleQuotedIdentifier(stagingTable, t.span), t.span),
          UnquotedIdentifier(t.name.name, t.span),
          None,
          t.span
        )
    }
    val rewritten =
      try
        stage(plan)
      catch
        case e: Throwable =>
          dropStaged(created.toList)
          throw e
      finally
        copyTxns.foreach(_.release())
    (rewritten, staged.values.toList)

  end stageSourceTables

  // Staged source tables and the results of flows and calls are per-query scratch space; drop them
  // so persistent engine databases do not accumulate them
  private def dropStaged(tables: List[String]): Unit = tables.foreach { staging =>
    try
      activeEngineSession match
        case Some(session) =>
          session.dropTemporary(staging)
        case None =>
          QueryCancel.runCleanup(
            activeDBConnector.execute(s"""drop table if exists "${staging}"""")
          )
    catch
      case scala.util.control.NonFatal(e) =>
        debug(s"Failed to drop staging table ${staging}: ${e.getMessage}")
  }

  def executeSingle(u: CompilationUnit, rootContext: Context): QueryResult =
    workEnv.info(s"Executing ${u.sourceFile.fileName}")
    val ctx = rootContext.withCompilationUnit(u).newContext(Symbol.NoSymbol)

    // val executionPlan = u.executionPlan // ExecutionPlanner.plan(u, ctx)
    val executionPlan = ExecutionPlanner.plan(u, ctx)
    val result        = execute(executionPlan, ctx)
    workEnv.info(s"Completed ${u.sourceFile.fileName}")
    result

  /** Lets the statements that `global` compiles read the databases that the server shares */
  def shareDatabases(global: GlobalContext): Unit = ConnectorCatalogs.shareDatabases(
    global,
    dbConnectorProvider,
    defaultProfile,
    inProcessEngines,
    dbConnectorProvider.getConnector
  )

  private def inProcessEngines: Seq[ConnectorConfig] = ConnectorCatalogs.inProcessEnginesOf(
    defaultProfile
  )

  private def createShared(c: CreateDatabase, shared: SharedDatabases)(using
      context: Context
  ): Unit =
    val g     = context.global
    val name  = c.alias.leafName.toLowerCase
    val named = activeEngineSession.getOrElse(localEngineSession).databaseFolderOf(c)
    // The list doesn't depend on the folder that the server runs in
    val folder =
      if RemoteAccess.isRemote(named) then
        named
      else
        Path.of(named).toAbsolutePath.normalize.toString
    val isSame =
      c.ifNotExists && g.accessControl.isVisible(g.principal, SecurableObject.catalog(name)) &&
        shared.current().exists(d => d.name == name && d.root == folder)
    if !isSame then
      val isFree =
        SharedDatabases.isValidName(name) &&
          !ConnectorCatalogs.catalogNamesOf(defaultProfile)(name) &&
          inProcessEngines
            .map(dbConnectorProvider.getConnector)
            .forall {
              case w: WvletEngineConnector =>
                !w.session.isDatabase(name) && w.session.canBeDatabaseAlias(name)
              case _ =>
                true
            } && !isSchemaOfSqlEngine(name)
      if !isFree then
        throw SharedDatabases.nameTaken(name)
      shared.create(
        NewSharedDatabase(name, folder, c.ifNotExists, g.principal, g.accessControl, g.accessAudit)
      )
      shareDatabases(g)

  end createShared

  // `<name>.<table>` would lead to the new database, away from the schema that it names now
  private def isSchemaOfSqlEngine(name: String): Boolean = defaultProfile
    .connectors
    .filter(c => !c.isHostedCatalog && isEngineConnector(c) && !WvletEngineSession.isInProcess(c))
    .exists { c =>
      val catalogs =
        defaultProfile.servedCatalogs.getOrElse(c.name, Set.empty) +
          ConnectorCatalogs.catalogNameOf(c)
      val schema = c.schema.getOrElse(c.connectionSchema)
      catalogs.exists(n =>
        ConnectorCatalogs
          .catalogOf(dbConnectorProvider.getConnector(c), c, n, schema)
          .listSchemaNames
          .exists(_.equalsIgnoreCase(name))
      )
    }

  override protected def executeDDL(ddl: TopLevelStatement)(using context: Context): QueryResult =
    checkOnlyKeyedWrites("a DDL statement")
    (ddl, dbConnectorProvider.sharedDatabases) match
      case (c: CreateDatabase, Some(shared)) =>
        createShared(c, shared)
        return QueryResult.empty
      // DuckDB would attach it, and the name lead there
      case (a: AttachDatabase, Some(shared))
          if shared.current().exists(_.name.equalsIgnoreCase(a.alias.leafName)) =>
        throw SharedDatabases.nameTaken(a.alias.leafName)
      case _ =>
    activeEngineSession match
      case Some(session) =>
        checkDropsOwnTable(ddl, defaultProfile.connectors)
        session.ddl(ddl)
        // Reads under a SQL connector go to localEngineSession, so only its databases are named
        if session eq localEngineSession then
          registerEngineDatabase(ddl, session)
        QueryResult.empty
      case None if importsOnEngine(ddl) =>
        val session = localEngineSession
        session.ddl(ddl)
        registerEngineDatabase(ddl, session)
        workEnv.info(s"Opened the L-Store database on the in-process wvlet engine")
        QueryResult.empty
      case None =>
        super.executeDDL(ddl)

  // L-Store databases live on the in-process engine whichever connector is active. DuckDB attaches
  // `import database '<path>' as x` itself, and a remote wvlet server opens databases on its own side
  private def importsOnEngine(ddl: TopLevelStatement): Boolean =
    activeEngine.dbType != DBType.Wvlet && (
      ddl match
        case _: CreateDatabase =>
          true
        case _: AttachDatabase =>
          activeEngine.dbType != DBType.DuckDB && activeEngine.dbType != DBType.Generic
        case _ =>
          false
    )

  // Name the imported database in the compiler, so `<alias>.<schema>.<table>` resolves to it after
  // `use <connector>` too
  private def registerEngineDatabase(ddl: TopLevelStatement, session: WvletEngineSession)(using
      context: Context
  ): Unit =
    val alias =
      ddl match
        case a: AttachDatabase =>
          Some(a.alias.leafName)
        case c: CreateDatabase =>
          Some(c.alias.leafName)
        case _ =>
          None
    alias.foreach(a => context.global.addEngineDatabase(a, session.databaseCatalog(a)))

  /** The database imported on the engine that a leaf reads from, if any */
  private def engineDatabaseOf(r: Relation)(using context: Context): Option[String] =
    r match
      case t: TableScan if t.connectorName.isEmpty =>
        t.name.catalog.filter(context.isEngineDatabase)
      case t: TableRef =>
        // Left unresolved when imported earlier in the same unit
        val parts = t.name.fullName.split("\\.").toList
        parts.headOption.filter(h => parts.size > 1 && context.isEngineDatabase(h))
      case _ =>
        None

  /** The column names of a SQL query on the active connector, without reading its rows */
  private def queryColumns(sql: String): List[String] =
    try
      activeDBConnector.queryColumns(sql)
    catch
      case e: SQLException =>
        throw StatusCode.SYNTAX_ERROR.newException(s"${e.getMessage}\n[sql]\n${sql}", e)

  override protected def runStatements(sqls: List[String])(using context: Context): Unit =
    if activeEngineSession.isDefined then
      throw WvletEngineSession.sqlNotSupported(sqls)
    checkOnlyKeyedWrites("a SQL statement")
    sqls.foreach: sql =>
      workEnv.info(s"Executing SQL:\n${context.hideSecrets(sql)}")
      debug(s"Executing SQL:\n${context.hideSecrets(sql)}")
      given monitor: QueryProgressMonitor = context.queryProgressMonitor
      monitor.statementSent(sqlEngine)
      try
        activeDBConnector.execute(sql)
      catch
        case e: SQLException =>
          throw StatusCode.SYNTAX_ERROR.newException(s"${e.getMessage}\n[sql]\n${sql}", e)

  override protected def executeTransaction(block: TransactionBlock)(body: () => Boolean)(using
      context: Context
  ): Unit =
    lazy val mayRunAgain      = readsAndWritesOnlyKeyedTables(block)
    def run(rerun: Int): Unit =
      // The rejected commit of this run. Any other error, also a conflict, ends the block
      var rejected: Option[Throwable] = None
      try
        runTransaction(block, e => rejected = Some(e))(body)
      catch
        case e: Throwable
            if rejected.exists(_ eq e) && rerun < config.oltpBlockRetries && mayRunAgain =>
          debug(s"Running the transaction block again after a conflict: ${e.getMessage}")
          QueryExecutor.waitBeforeRerun(rerun)
          run(rerun + 1)
    run(0)

  /** Runs `block` once, passing the error of a commit rejected by a conflict to `onRejected` */
  private def runTransaction(block: TransactionBlock, onRejected: Throwable => Unit)(
      body: () => Boolean
  )(using context: Context): Unit =
    def commitBlock(keyed: KeyedBlock): Unit =
      try
        keyed.commit()
      catch
        case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT =>
          onRejected(e)
          throw e
    activeEngineSession match
      case Some(session) =>
        val engine = activeEngine
        session.transaction(block.rollback) { blockSession =>
          // Each run of the block reads OLTP stores afresh
          val keyed = KeyedBlock()
          keyedBlock = Some(keyed)
          blockConnector = Some(engine -> WvletEngineConnector(engine, blockSession))
          try
            val commit = withBlockCatalog(session, blockSession)(body()) && !block.rollback
            if commit then
              keyed.checkOneStore(blockSession.writesDatabase)
              commitBlock(keyed)
            commit
          finally
            keyedBlock = None
            blockConnector = None
            keyed.rollback()
        }
      case None =>
        // SQL engines run each statement on a connection of their own, so a block there holds
        // only OLTP transactions, and its other writes fail (checkOnlyKeyedWrites)
        val keyed = KeyedBlock(onlyKeyedWrites = true)
        keyedBlock = Some(keyed)
        try
          if body() && !block.rollback then
            commitBlock(keyed)
        finally
          keyedBlock = None
          keyed.rollback()
    end match

  end runTransaction

  /**
    * Fails a write that isn't to an OLTP table inside a `transaction { … }` block that started
    * while a SQL engine was active: the engine can't hold a transaction across its statements
    */
  private def checkOnlyKeyedWrites(what: String): Unit =
    if keyedBlock.exists(_.onlyKeyedWrites) then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"A transaction block started on ${activeEngine.name} writes only OLTP tables, but " +
            s"this one runs ${what}: write other tables in a block on the in-process wvlet " +
            "engine with an L-Store database, or in SQL (BEGIN TRANSACTION ... COMMIT)"
        )

  // Every log line takes the log file's lock, which the statements of concurrent transaction
  // blocks would queue for
  private def logStatement(message: => String): Unit =
    if keyedBlock.isDefined then
      workEnv.debug(message)
    else
      workEnv.info(message)

  /**
    * The OLTP transactions of a running `transaction { … }` block, one per store, begun when the
    * block first reads or writes the store. Every statement of the block reads and writes in it, so
    * the block sees its own writes and commits them at its end. A conflict fails that run of the
    * block with `COMMIT_CONFLICT`
    */
  private class KeyedBlock(val onlyKeyedWrites: Boolean = false):
    private val txns    = scala.collection.mutable.LinkedHashMap.empty[String, KeyedTransaction]
    private val written = scala.collection.mutable.LinkedHashSet.empty[String]

    def txnOf(connector: String, store: KeyedTableStore): KeyedTransaction = txns.getOrElseUpdate(
      connector,
      store.begin()
    )

    /** The transaction of a write to `connector`, which must be the only store the block writes */
    def writeTxnOf(connector: String, store: KeyedTableStore, database: Option[String])(using
        context: Context
    ): KeyedTransaction =
      written += connector
      checkOneStore(database)
      txnOf(connector, store)

    /** Fails when the block writes to more than one store: OLTP connectors or L-Store databases */
    def checkOneStore(database: Option[String]): Unit =
      val stores =
        written.toSeq.map(c => s"OLTP connector ${c}") ++
          database.map(d => s"L-Store database ${d}")
      if stores.size > 1 then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"A transaction block writes to one store, but this one writes to ${stores.mkString(
                " and "
              )}: split it into one block per store"
          )

    def commit(): Unit = txns.foreach { (connector, txn) =>
      val version = commitKeyed(txn, s"The transaction block's writes to ${connector}")
      if written.contains(connector) then
        workEnv.info(
          s"Committed the transaction block's writes to ${connector} at version ${version}"
        )
    }

    def rollback(): Unit = txns.values.foreach(_.rollback())

  end KeyedBlock

  // The OLTP transactions of the running transaction block, if any
  private var keyedBlock: Option[KeyedBlock] = None

  /**
    * The transaction a statement reads store `connector` in: the running write statement's or the
    * block's. None outside both, where each statement reads in a transaction of its own
    */
  private def statementKeyedTxn(
      connector: String,
      store: KeyedTableStore
  ): Option[KeyedTransaction] = keyedWriteTxns
    .get(connector)
    .orElse(keyedBlock.map(_.txnOf(connector, store)))

  /** Commits `txn`, reporting a conflict as one the caller can run again */
  private def commitKeyed(txn: KeyedTransaction, what: String): Long =
    try
      txn.commit()
    catch
      case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT =>
        throw StatusCode
          .COMMIT_CONFLICT
          .newException(
            s"${what} conflicted with a concurrent commit and were discarded; run it again (${e
                .getMessage})",
            e
          )

  override protected def executeFlow(flow: FlowDef)(using context: Context): QueryResult =
    checkOnlyKeyedWrites("a flow")
    runFlow(flow)

  private def runFlow(flow: FlowDef, args: List[FunctionArg] = Nil)(using
      Context
  ): FlowExecutionResult =
    scala
      .util
      .Using
      .resource(FlowRunStore.forWorkEnv(workEnv)) { store =>
        FlowExecutor(
          activeConnector,
          workEnv,
          registry = Some(store),
          engineResolver = Some(profileEngineResolver),
          defaultEngineName = activeEngine.name,
          activationSinks = profileActivationSinks,
          taskQueue = config.taskQueue,
          itemStore = config.itemStore,
          commandRunner = config.commandRunner,
          dataBoundary = dataBoundary,
          cancelsOnInterrupt = true
        ).execute(flow, args = args)
      }

  override protected def activeConnectorName: String = activeEngine.name

  override protected def executeSave(save: Save)(using context: Context): QueryResult =
    trace(s"Executing save:\n${context.hideSecrets(save.pp)}")
    workEnv.trace(s"Executing save: ${context.hideSecrets(save.pp)}")
    keyedTargetOf(save) match
      case Some((connector, store, table)) =>
        // The engine has DuckDB's functions, and a compile per write would undo the plan cache
        val (written, ctx) =
          if context.dbType == DBType.DuckDB then
            (save, context)
          else
            forEngine(save)
        shippingForSave(executeKeyedSave(written, connector, store, table)(using ctx))
      case None =>
        executeSaveOnActive(save)

  private def executeSaveOnActive(save0: Save)(using context: Context): QueryResult =
    checkOnlyKeyedWrites(s"a write to ${save0.targetName}")
    save0 match
      case v: CreateView =>
        checkViewInputs(v)
        saveOnActive(v)
      case _ =>
        remoteQueries.clear()
        val inlined = withSaveInputs(save0)(withModelsInlined)
        checkSavedEngines(inlined)
        if skipsSave(inlined) then
          saveWithStagedSources(save0)
        else if savesRemoteParts(inlined) then
          saveWithRemoteParts(inlined)
        else
          saveWithShippedInputs(
            if needsInlined(inlined) then
              inlined
            else
              save0
          )

  // A save writes on the active engine, and the tables of another one are in a session of their own
  private def checkSavedEngines(save: Save)(using Context): Unit =
    if hasSeveralEngines && activeEngineSession.isDefined then
      enginesReadBy(save)
        .find(_.name != activeEngine.name)
        .foreach { other =>
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"A save on ${activeEngine.name} can't read tables of another Wvlet engine, ${other
                  .name}. Save the rows on ${other
                  .name}, to a file or to a database that ${activeEngine.name} opens",
              save.sourceLocation
            )
        }

  private def withSaveInputs(save: Save)(f: LogicalPlan => LogicalPlan): Save = save
    .transformChildren { case r: Relation =>
      f(r)
    }
    .asInstanceOf[Save]

  /** Save rows of the active connector, whose pinned models may read other connectors */
  private def saveWithShippedInputs(save: Save)(using context: Context): QueryResult =
    onEngineOf(save) {
      shippingForSave {
        checkPinned(save)
        saveWithStagedSources(withSaveInputs(save)(shipPinnedInputs))
      }
    }

  /**
    * Run a save, and drop what it shipped. Like flow stages, a save may copy a whole table, so
    * `maxRemoteRows` doesn't apply
    */
  private def shippingForSave(save: => QueryResult): QueryResult =
    val mark    = copies.size
    val owners  = pinnedInputOwners.size
    val limited = limitsRemoteRows
    limitsRemoteRows = false
    try
      save
    finally
      limitsRemoteRows = limited
      dropCopies(mark)
      pinnedInputOwners.takeInPlace(owners)

  /** Whether there is nothing to save, so nothing to ship or estimate */
  private def skipsSave(save: Save): Boolean =
    save match
      case s: SaveTo =>
        s.ifNotExists && s.isForTable && activeEngineSession.exists(_.hasTable(s.targetName))
      case _ =>
        false

  private def saveWithStagedSources(save: Save)(using context: Context): QueryResult =
    withStagedSources(save)(staged => saveOnActive(staged.asInstanceOf[Save]))

  /**
    * Whether the rows of `save` come from SQL connectors other than the active in-process engine.
    * An update or delete names its rows by filters over the target table, so its plan stays whole
    */
  private def savesRemoteParts(save: Save)(using Context): Boolean =
    save match
      case _: UpdateColumns | _: Delete =>
        false
      case _ =>
        // Remote parts are registered on the profile's engine session
        activeEngineSession.exists(_ eq engineSession) &&
        placementOf(save.child) != Placement.Active

  /**
    * Save a query whose tables are on other connectors to the active engine: its parts run on their
    * connectors as in a federated query, and the engine writes the rows
    */
  private def saveWithRemoteParts(save: Save)(using context: Context): QueryResult =
    shippingForSave {
      withRegisteredParts(shipPinnedInputs(save.child), Some(runShipper)) { (cut, parts) =>
        logParts(parts)
        saveWithStagedSources(withSaveInputs(save)(_ => withColumnNamesOf(save.child, cut)))
      }
    }

  // A join that runs in one part returns the columns of the same name under distinct names, which
  // must not become the names of the saved columns
  private def withColumnNamesOf(query: Relation, cut: LogicalPlan): LogicalPlan =
    val names = query.relationType.fields.map(_.name)
    cut match
      case r: Relation if names.distinct.size < names.size =>
        AliasedRelation(
          r,
          UnquotedIdentifier("_wv_saved", query.span),
          Some(names.map(NamedType(_, DataType.UnknownType)).toList),
          query.span
        )
      case _ =>
        cut

  /** A view keeps its query, not rows, so it can't read tables staged for one statement */
  private def checkViewInputs(view: CreateView)(using context: Context): Unit =
    val query                       = withModelsInlined(view.child)
    val site                        = leafSiteOf(query, sourcesOnActive = false)
    val isLocal                     = withReferences(query)
    def isOwn(r: Relation): Boolean =
      r match
        case t: TableScan if t.connectorName.isDefined =>
          t.connectorName.contains(activeEngine.name)
        case _ =>
          site(r) == activeSite
    FederationSplit
      .connectorReads(query)
      .find(r => !isLocal(r) && !isOwn(r))
      .foreach { r =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"View ${view.targetName} can't read ${inputName(r)}: a view on ${activeEngine
                .name} reads only that connector's tables. Use `save to ${view
                .targetName}` to store the rows, or a model to read them each time",
            view.sourceLocation
          )
      }

  private def saveOnActive(save: Save)(using context: Context): QueryResult =
    (save, activeEngineSession) match
      case (_, Some(session)) =>
        session.save(save)
        QueryResult.empty
      case (s: SaveTo, _) if s.isForFile && !context.dbType.supportSaveAsFile =>
        // Engines without local file output (e.g. Trino) hand the rows to the engine's writers
        executeSaveToLocalFile(s)
      case _ =>
        val statements = GenSQL.generateSaveSQL(save, context, Some(queryColumns))
        runStatements(statements)
        QueryResult.empty

  // The transactions of keyed-table stores (by connector) that the running write statement reads
  // and writes in: its scans of those stores are staged in them, so they read the version it
  // commits at, and its own writes
  private var keyedWriteTxns: Map[String, KeyedTransaction] = Map.empty

  private def keyedStoreOf(connector: String): Option[KeyedTableStore] = connectorConfig(connector)
    .filterNot(c => isEngineConnector(c) || WvletEngineSession.isInProcess(c))
    .flatMap(c => getConnector(c).keyedTables)

  /**
    * Whether `statement` is a query or a write whose every table is a table of a keyed-table store,
    * and that reads nothing else but inline rows, or a `transaction { … }` block of only such
    * statements. Those stores fix their tables' schemas, so its plan stays valid while the process
    * runs
    */
  def touchesOnlyKeyedTables(statement: LogicalPlan): Boolean =
    statement match
      case b: TransactionBlock =>
        b.body.nonEmpty && b.body.forall(touchesOnlyKeyedTables)
      case _ =>
        touchesOnlyKeyedTablesIn(statement)

  /**
    * Whether every statement of `block` is a query or a write on keyed-table stores alone, so that
    * running it again repeats no other effect. Unlike [[touchesOnlyKeyedTables]], which is about
    * reusing plans, its statements may hold subqueries
    */
  private def readsAndWritesOnlyKeyedTables(block: TransactionBlock): Boolean =
    block.body.nonEmpty && block.body.forall(touchesOnlyKeyedTablesIn(_, allowSubqueries = true))

  private def touchesOnlyKeyedTablesIn(
      statement: LogicalPlan,
      allowSubqueries: Boolean = false
  ): Boolean =
    var only = statement.isInstanceOf[Query] || statement.isInstanceOf[Save]
    def keyedTable(source: String, table: String): Boolean = keyedStoreOf(source).exists(
      _.table(table).isDefined
    )
    statement.traverse {
      case s: Save =>
        only &&= scala.util.Try(keyedTargetOf(s)).toOption.flatten.isDefined
      case t @ TableScan(_, _, _, _, source, _) =>
        only &&= source.exists(keyedTable(_, t.name.name))
      case _: Values                         =>
      case r: Relation if r.children.isEmpty =>
        only = false
    }
    statement.traverseExpressions {
      case e if !allowSubqueries && e.productIterator.exists(_.isInstanceOf[LogicalPlan]) =>
        only = false
    }
    only

  /** The connector, store, and table of a save whose target is a table of a keyed-table store */
  private def keyedTargetOf(save: Save): Option[(String, KeyedTableStore, KeyedTable)] =
    save.target match
      case q: QualifiedName if q.nameParts.size == 2 || q.nameParts.size == 3 =>
        val parts = q.nameParts
        keyedStoreOf(parts.head).map { store =>
          val table = store
            .table(parts.last)
            .getOrElse(
              throw StatusCode
                .TABLE_NOT_FOUND
                .newException(s"Table ${q.fullName} not found in connector ${parts.head}")
            )
          (parts.head, store, table)
        }
      case _ =>
        None

  /**
    * `append`, `update`, or `delete` on a table of a keyed-table store (an OLTP connector), as one
    * transaction of the store whichever engine is active. The engine computes the rows to write,
    * reading the store in the same transaction; a conflict with a concurrent commit fails the
    * statement with `COMMIT_CONFLICT`, and nothing is written
    */
  private def executeKeyedSave(
      save: Save,
      connector: String,
      store: KeyedTableStore,
      table: KeyedTable
  )(using context: Context): QueryResult =
    keyedBlock match
      case Some(block) =>
        val database = activeEngineSession.flatMap(_.writesDatabase)
        val n = writeKeyed(save, connector, block.writeTxnOf(connector, store, database), table)
        workEnv.debug(s"Staged ${n} rows for ${connector}.${table.name} in the transaction block")
      case None =>
        val txn   = store.begin()
        val saved = keyedWriteTxns
        keyedWriteTxns = saved + (connector -> txn)
        try
          val n       = writeKeyed(save, connector, txn, table)
          val version = commitKeyed(txn, s"The writes to ${connector}.${table.name}")
          workEnv.info(s"Wrote ${n} rows to ${connector}.${table.name} at version ${version}")
        finally
          keyedWriteTxns = saved
          txn.rollback()
    QueryResult.empty

  end executeKeyedSave

  // Writes the rows of `save` in `txn` and returns their number
  private def writeKeyed(save: Save, connector: String, txn: KeyedTransaction, table: KeyedTable)(
      using context: Context
  ): Long =
    save match
      case a: AppendTo if a.isMerge =>
        val sourceColumns =
          val fields = a.child.relationType.fields.map(_.name.name)
          if fields.nonEmpty then
            fields
          else
            engineRowsOf(a.child)._1
        val plan = wvlet
          .lang
          .compiler
          .transform
          .MergePlan
          .relation(
            {
              val tpe = SchemaType(
                None,
                Name.typeName(table.name),
                table.columns.map((n, t) => NamedType(Name.termName(n), t)).toList
              )
              TableScan(
                wvlet.lang.catalog.Catalog.TableName(None, None, table.name),
                tpe,
                tpe.fields,
                a.span,
                connectorName = Some(connector)
              )
            },
            a.mergeAlias,
            a.child,
            a.keyColumns.map(_.leafName),
            a.mergeClauses,
            table.columns.map(_._1),
            sourceColumns,
            table.key
          )
        val (names, rows) = engineRowsOf(plan)
        KeyedWrites.merge(
          txn,
          table,
          names,
          rows,
          a.keyColumns.map(_.leafName),
          a.mergeClauses,
          sourceColumns
        )
      case a: AppendTo =>
        withEngineRowsOf(a.child) { (names, rows) =>
          KeyedWrites.append(
            txn,
            table,
            names,
            rows,
            a.columns.map(_.leafName),
            a.keyColumns.map(_.leafName)
          )
        }
      case u: UpdateColumns =>
        val set = u
          .assignments
          .zipWithIndex
          .map((a, i) => SingleColumn(NameExpr.fromString(s"__wv_set_${i}"), a.expr, a.span))
        val (names, rows) = engineRowsOf(AddColumnsToRelation(u.child, set, u.span))
        KeyedWrites.update(txn, table, names, rows, u.assignments.map(_.target.leafName))
      case d: Delete =>
        withEngineRowsOf(d.child)((names, rows) => KeyedWrites.delete(txn, table, names, rows))
      case other =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"${other.nodeName} is not supported on ${connector}.${table.name}, a table of " +
              s"an OLTP connector: use append, append … on ${table
                  .key
                  .mkString(", ")}, update, or delete",
            context.sourceLocationAt(other.span)
          )

  /** The column names and all rows of `input`, computed on the in-process engine */
  private def engineRowsOf(input: Relation)(using Context): (Seq[String], Seq[IndexedSeq[Any]]) =
    onEngineSite(input) { r =>
      val result = engineSession.head(r, Int.MaxValue)
      val types  = result.schema.types
      (
        result.schema.names,
        result.rows.map(r => r.indices.map(i => keyedValue(r(i), types(i)))).toSeq
      )
    }

  /**
    * Gives `write` the column names and the rows of `input` after the engine computed all of them,
    * so it doesn't read what `write` writes. Many rows wait on disk, not on the heap
    */
  private def withEngineRowsOf[A](input: Relation)(
      write: (Seq[String], Iterator[IndexedSeq[Any]]) => A
  )(using Context): A =
    val spooled =
      onEngineSite(input)(engineSession.executeSpooled(_, QueryExecutor.keyedRowsBytes, None))
    try write(spooled.names, spooled.rowsWith(keyedValue))
    finally spooled.close()

  private def keyedValue(v: Any, tpe: PType): Any =
    tpe match
      // Kept as a number, since a table's integer column takes no text with a fraction
      case _: PType.Decimal =>
        v
      case t =>
        ValueOps.toExternal(v, t)

  private def onEngineSite[A](input: Relation)(run: Relation => A)(using Context): A =
    val inlined = withModelsInlined(input)
    onEngineOf(inlined) {
      checkPinned(inlined)
      onEngineWithParts(shipPinnedInputs(inlined))(run)
    }

  /** Runs `run` for `input` on the engine, together with its remote parts */
  private def onEngineWithParts[A](input: LogicalPlan)(run: Relation => A)(using Context): A =
    withRegisteredParts(input, shipper = None) { (plan, _) =>
      onSite(FederationSplit.engine) {
        val (staged, tables) = stageSourceTables(plan)
        try run(staged.asInstanceOf[Relation])
        finally tables.foreach(t => Try(engineSession.dropTemporary(t)))
      }
    }

  /**
    * `save to '<local file>'` on engines that can't write local files (e.g. Trino, Snowflake):
    * stream the result from the active engine and write the file with the wvlet engine's writers,
    * in any format they support (Parquet, CSV, TSV, JSON lines; by extension or `format:`)
    */
  private def executeSaveToLocalFile(save: SaveTo)(using context: Context): QueryResult =
    val targetPath = context.dataFilePath(save.targetName)
    if targetPath.contains("://") then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"Saving to a remote path is not supported on ${context.dbType}: ${UrlRedaction.redact(
              targetPath
            )}"
        )
    if needsLocalEngine(save.child) then
      workEnv.info("Auto-switched to the wvlet engine for local file read.")
      val (local, ctx) = forEngine(save)
      localEngineSession.save(local)(using ctx)
      return QueryResult.empty
    val options = localEngineSession.saveOptionsOf(save)
    // The Iceberg writer collects every row before committing, so it can't stream a remote result
    if DataFileFormat.of(targetPath, options.get("format").map(_.toString)) ==
        DataFileFormat.Iceberg
    then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"Saving to a local Iceberg table is not supported on ${context.dbType}; " +
            "save to a Parquet, CSV, TSV, or JSON file instead"
        )
    val baseSQL = GenSQL.generateSQLFromRelation(save.child, addHeader = false)
    given monitor: QueryProgressMonitor = context.queryProgressMonitor
    monitor.statementSent(sqlEngine)
    val n = LocalFileExport.write(activeDBConnector, baseSQL.sql, targetPath, options)
    workEnv.info(s"Saved ${n} rows to ${targetPath}")
    QueryResult.empty

  end executeSaveToLocalFile

  /**
    * Resolve a `run flow <name>` reference to its flow definition via the symbol table
    */
  private def resolveFlow(rf: RunFlow)(using context: Context): FlowDef =
    context.findTermSymbolByName(rf.flowName.fullName).map(_.tree) match
      case Some(f: FlowDef) =>
        f
      case _ =>
        throw StatusCode
          .FLOW_NOT_FOUND
          .newException(
            s"Flow '${rf.flowName.fullName}' is not found",
            rf.sourceLocation(using context)
          )

  /**
    * Execute flow runs embedded in a query plan and replace each RunFlow node with a reference to a
    * materialized flow-run summary table (stage, state, attempts, error), so that downstream query
    * operators and test statements read the summary rows
    */
  private def runEmbeddedFlows(q: Relation, created: String => Unit)(using
      context: Context
  ): Relation = q
    .transformUp { case rf: RunFlow =>
      requireSummaryTables("run flow")
      val flowResult = runFlow(resolveFlow(rf), rf.args)

      val summaryTable = s"${AccessCheck.FlowTablePrefix}run_${flowResult.runId.toLowerCase}"
      created(summaryTable)
      writeSummaryTable(
        summaryTable,
        List(
          "stage"    -> DataType.StringType,
          "state"    -> DataType.StringType,
          "attempts" -> DataType.LongType,
          "error"    -> DataType.StringType
        ),
        flowResult
          .stageResults
          .map { s =>
            // Exceptions like NullPointerException may carry a null message
            List(
              s.name,
              s.state.stateName,
              s.attempts.toLong,
              s.error.flatMap(e => Option(e.getMessage)).orNull
            )
          }
          .toList
      )
      TableRef(DoubleQuotedIdentifier(summaryTable, rf.span), rf.span)
    }
    .asInstanceOf[Relation]

  end runEmbeddedFlows

  /**
    * Execute ad-hoc connector tool calls (`call <connector>.<tool>(...)`) embedded in a query plan
    * and replace each CallTool node with a reference to a materialized single-row invocation
    * summary table (connector, tool, status, content), so that downstream query operators and test
    * statements read the result
    */
  private def runEmbeddedToolCalls(q: Relation, created: String => Unit)(using
      context: Context
  ): Relation =
    def jsonArgValue(toolName: String, e: Expression): JSON.JSONValue =
      e match
        case s: StringLiteral =>
          JSON.JSONString(s.unquotedValue)
        case l: LongLiteral =>
          JSON.JSONLong(l.value)
        case d: DoubleLiteral =>
          JSON.JSONDouble(d.value)
        case d: DecimalLiteral =>
          JSON.JSONDouble(d.value.toDouble)
        case _: TrueLiteral =>
          JSON.JSONBoolean(true)
        case _: FalseLiteral =>
          JSON.JSONBoolean(false)
        case _: NullLiteral =>
          JSON.JSONNull()
        // Negative (or explicitly signed) numbers parse as a unary expression over the literal
        case a: ArithmeticUnaryExpr =>
          jsonArgValue(toolName, a.child) match
            case JSON.JSONLong(v) =>
              JSON.JSONLong(
                if a.sign == Sign.Negative then
                  -v
                else
                  v
              )
            case JSON.JSONDouble(v) =>
              JSON.JSONDouble(
                if a.sign == Sign.Negative then
                  -v
                else
                  v
              )
            case _ =>
              throw StatusCode
                .INVALID_ARGUMENT
                .newException(s"Tool '${toolName}' arguments must be literal values, found: ${e}")
        case l: Literal =>
          JSON.JSONString(l.stringValue)
        case other =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"Tool '${toolName}' arguments must be literal values, found: ${other}")

    def databaseSession(ct: CallTool): Option[WvletEngineSession] =
      ct.qualifier match
        case None =>
          Some(
            activeEngineSession.getOrElse(
              throw StatusCode
                .NOT_IMPLEMENTED
                .newException(
                  s"${ct.toolName.fullName} is not supported by the ${activeEngine
                      .dbType
                      .toString
                      .toLowerCase} catalog of connector ${activeEngine.name}: only an " +
                    "L-Store database has it",
                  ct.sourceLocation(using context)
                )
            )
          )
        case Some(q) =>
          val name    = q.fullName
          val session = activeEngineSession
            .filter(_.isDatabase(name))
            .orElse(Some(localEngineSession).filter(_.isDatabase(name)))
          if session.isDefined && isProfileConnector(name) then
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"${name} names both an imported database and a connector of the profile: " +
                  "import the database with another alias (as <alias>) to call its procedures",
                ct.sourceLocation(using context)
              )
          session

    def callConnectorTool(ct: CallTool, connectorName: String, toolName: String): List[String] =
      val config = connectorConfig(connectorName).getOrElse(
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            if WvletEngineSession.procedures.contains(toolName.toLowerCase) then
              s"${toolName} is not supported by catalog ${connectorName}: only an L-Store " +
                "database imported on the wvlet engine has it"
            else
              s"Connector '${connectorName}' is not found in profile '${defaultProfile.name}'"
            ,
            ct.sourceLocation(using context)
          )
      )
      val target = connectorOf(config)
      if !target.tools.exists(_.name == toolName) then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Connector '${connectorName}' has no tool '${toolName}' (available: ${target
                .tools
                .map(_.name)
                .mkString(", ")})",
            ct.sourceLocation(using context)
          )
      val args = ct
        .args
        .map { arg =>
          val name = arg
            .name
            .getOrElse(
              throw StatusCode
                .INVALID_ARGUMENT
                .newException(
                  s"Tool arguments must be named, e.g. ${toolName}(channel: '#general')",
                  ct.sourceLocation(using context)
                )
            )
          name.name -> jsonArgValue(toolName, arg.value)
        }
      val result = target.invoke(toolName, JSON.JSONObject(args))
      val status =
        if result.isError then
          "error"
        else
          "ok"
      val content =
        result.content match
          case s: JSON.JSONString =>
            s.v
          case other =>
            other.toJSON
      List(connectorName, toolName, status, content)
    end callConnectorTool

    q.transformUp { case ct: CallTool =>
        requireSummaryTables("call")
        val row =
          databaseSession(ct) match
            case Some(session) =>
              session.callProcedure(ct)
            case None =>
              callConnectorTool(ct, ct.qualifier.get.fullName, ct.toolName.fullName)
        val summaryTable =
          s"${AccessCheck.CallResultPrefix}${wvlet.uni.util.ULID.newULIDString.toLowerCase}"
        created(summaryTable)
        writeSummaryTable(
          summaryTable,
          List("connector", "tool", "status", "content").map(_ -> DataType.StringType),
          List(row)
        )
        TableRef(DoubleQuotedIdentifier(summaryTable, ct.span), ct.span)
      }
      .asInstanceOf[Relation]

  end runEmbeddedToolCalls

  /** Refuse before anything ran: Hive can't keep the summary table, and the call isn't undone */
  private def requireSummaryTables(what: String): Unit =
    if activeEngine.dbType == DBType.Hive then
      throw StatusCode.NOT_IMPLEMENTED.newException(s"${what} is not supported on Hive")

  /**
    * Write a summary table (of `run flow` or a tool call) on the active engine as a temporary
    * table: a temp table on DuckDB and Snowflake, a table in the current schema on Trino, an
    * in-memory table (never in the warehouse) on the wvlet engine. Values are String, Long, or null
    */
  private def writeSummaryTable(
      table: String,
      columns: List[(String, DataType)],
      rows: List[List[Any]]
  )(using context: Context): Unit =
    AccessCheck.allowOwnTable(table)
    activeEngineSession match
      case Some(session) =>
        val schema = StringRows.schemaOf(columns)
        val batch  = StringRows.toBatch(schema, rows.map(_.map(v => Option(v).map(_.toString))))
        session.registerTemporary(MemTable(table, schema, Seq(batch)))
      case None =>
        given monitor: QueryProgressMonitor = context.queryProgressMonitor
        monitor.statementSent(sqlEngine)
        def lit(v: Any): String =
          v match
            case null =>
              "null"
            case n: Long =>
              n.toString
            case other =>
              context.dbType.stringLiteral(other.toString)
        def sqlType(t: DataType): String =
          t match
            case DataType.LongType =>
              "bigint"
            case _ =>
              "varchar"
        def quoted(name: String): String = activeDBConnector.dbType.identifierQuote(name)
        val columnDefs = columns.map((n, t) => s"${quoted(n)} ${sqlType(t)}").mkString(", ")
        activeDBConnector.dbType match
          case DBType.DuckDB | DBType.Generic | DBType.InMemory | DBType.Snowflake =>
            activeDBConnector.execute(
              s"create or replace temp table ${quoted(table)} (${columnDefs})"
            )
          case _ =>
            // Trino has no temporary tables: a regular table in the current schema
            activeDBConnector.execute(s"drop table if exists ${quoted(table)}")
            activeDBConnector.execute(s"create table ${quoted(table)} (${columnDefs})")
        if rows.nonEmpty then
          val values = rows.map(_.map(lit).mkString("(", ", ", ")")).mkString(", ")
          activeDBConnector.execute(s"insert into ${quoted(table)} values ${values}")
    end match

  end writeSummaryTable

  /**
    * The pushdowns into remote parts; from `wvlet.federation.disabled` /
    * `WVLET_FEDERATION_DISABLED` unless set
    */
  private var federationOptionsOverride: Option[FederationOptions] = None

  private def federationOptions: FederationOptions = federationOptionsOverride.getOrElse(
    FederationOptions.fromSystem()
  )

  /** Set which pushdowns into remote parts run, instead of reading them from the system */
  def setFederationOptions(options: FederationOptions): Unit =
    federationOptionsOverride = Some(options)

  private var remoteStats: RemotePartStats = RemotePartStats(RemotePartStats.defaultTimeout)

  /** Set how estimates of remote parts are fetched, e.g. with another timeout */
  def setRemoteStats(stats: RemotePartStats): Unit = remoteStats = stats

  private var partEstimator: PartEstimator = PartEstimator.none

  /** Set the estimates of remote parts that decide where a partial aggregation runs */
  def setPartEstimator(estimator: PartEstimator): Unit = partEstimator = estimator

  /**
    * Compiles the text of a statement's unit again for another SQL dialect, returning the new unit
    * and its context, or None when it doesn't compile for that dialect
    */
  private var recompiler
      : Option[(CompilationUnit, String, DBType, Context) => Option[(CompilationUnit, Context)]] =
    None

  // What a unit compiles to again, by its text, dialect, and the part of it that runs
  private case class Recompile(
      text: String,
      dbType: DBType,
      selection: Option[(QuerySelection, LinePosition)]
  )

  // Of the last unit compiled again, so a script's statements and loop iterations share them
  private var recompiled: (CompilationUnit, Map[Recompile, Option[(ExecutionPlan, Context)]]) =
    (CompilationUnit.empty, Map.empty)

  // The statements of that unit whose warning was shown, as a loop runs one many times
  private val warnedDialects = scala.collection.mutable.Set.empty[(Span, DBType)]

  /**
    * Compile statements again with `compiler` when they run on an engine with another dialect. The
    * caller releases each copy that `onCopy` gets with [[Compiler.releaseCopies]], also one that
    * failed to compile
    */
  def recompileWith(compiler: Compiler)(onCopy: CompilationUnit => Unit): Unit =
    recompiler = Some { (unit, text, dbType, context) =>
      val newUnit =
        if unit.isSQL then
          CompilationUnit.fromSqlString(text)
        else
          CompilationUnit.fromWvletString(text)
      newUnit.dbTypeOverride = Some(dbType)
      newUnit.sourceFile.hideParametersOf(unit.sourceFile)
      onCopy(newUnit)
      try
        val result = compiler.compileCopyOf(unit, newUnit)
        result.reportAllErrors
        val newContext = result
          .context
          .global
          .getContextOf(newUnit)
          .withDebugRun(context.isDebugRun)
          .withQueryProgressMonitor(context.queryProgressMonitor)
          .withRequiredPlacement(context.requiredPlacement)
        Some((newUnit, newContext))
      catch
        case NonFatal(e) if !isStopped(e) =>
          // Another statement of the unit may not compile for the dialect
          debug(s"Not compiled for ${dbType}: ${e.getMessage}")
          None
    }

  private def engineConfig: ConnectorConfig = inProcessEngines.head

  // The in-process engine that the running statement reads the tables of, if it reads any
  private var statementEngine: Option[ConnectorConfig] = None

  /**
    * The in-process engine that coordinates the running statement, whose site is
    * [[FederationSplit.engine]]. Each `wvlet` connector has a session with tables of its own
    */
  private def coordinator: ConnectorConfig = statementEngine
    .orElse(Some(activeEngine).filter(WvletEngineSession.isInProcess))
    .getOrElse(engineConfig)

  /**
    * The in-process engines whose tables a statement reads, also inside the models that are pinned
    * to other connectors. `plan` has the bodies of its other models inlined ([[withModelsInlined]])
    */
  private def enginesReadBy(plan: LogicalPlan)(using context: Context): List[ConnectorConfig] =
    val found = List.newBuilder[ConnectorConfig]
    def visit(p: LogicalPlan, home: String, path: List[Symbol]): Unit =
      val isLocal = withReferences(p)
      p.traverse {
        case r: Relation if FederationSplit.readsConnector(r) && !isLocal(r) =>
          val name =
            r match
              // Imported databases are on this engine, see registerEngineDatabase. Every engine reads
              // the hosted catalogs of the profile
              case _ if engineDatabaseOf(r).isDefined =>
                engineDatabaseOf(r)
                  .flatMap(context.connectorCatalog)
                  .filterNot(_.isHosted)
                  .fold("")(_ => engineConfig.name)
              case t: TableScan =>
                t.connectorName.getOrElse(home)
              case other =>
                FederationSplit.pinnedConnector(other).getOrElse(home)
          connectorConfig(name).filter(WvletEngineSession.isInProcess).foreach(found += _)
          r match
            case m: ModelScan if m.connector.isDefined =>
              val model = context.findModelOf(m)
              // Each body is expanded by itself, so a cycle over connectors shows only here
              if model.exists(s => path.exists(_ eq s)) then
                throw StatusCode
                  .RECURSIVE_MODEL_REFERENCE
                  .newException(
                    s"Recursive model reference detected: ${(m.name.name :: path.map(_.name.name))
                        .reverse
                        .mkString(" -> ")}",
                    m.sourceLocation
                  )
              visit(bodyOf(m), name, model.toList ++ path)
            case _ =>
      }
    end visit
    visit(plan, activeEngine.name, Nil)
    found.result().distinct

  end enginesReadBy

  /** Tells the references to the queries that a `with` of the plan names, which read no table */
  private def withReferences(plan: LogicalPlan): Relation => Boolean =
    val found                                          = IdentityHashMap[LogicalPlan, Boolean]()
    def mark(p: LogicalPlan, names: Set[String]): Unit = p.traverse {
      case t: TableRef if names.contains(t.name.fullName.toLowerCase) =>
        found.put(t, true)
    }
    plan.traverse { case w: WithQuery =>
      val names = w.queryDefs.map(_.alias.leafName.toLowerCase)
      w.queryDefs
        .zipWithIndex
        .foreach { (d, i) =>
          // A query sees the ones before it, and itself only when recursive
          mark(
            d.child,
            (
              if w.isRecursive then
                names
              else
                names.take(i)
            ).toSet
          )
        }
      mark(w.queryBody, names.toSet)
    }
    found.containsKey(_)

  /** Run `body` with the in-process engine that holds the tables of `plan` as the coordinator */
  private def onEngineOf[A](plan: LogicalPlan)(body: => A)(using context: Context): A =
    val engine =
      if hasSeveralEngines then
        enginesReadBy(plan) match
          case first :: second :: _ =>
            throw StatusCode
              .NOT_IMPLEMENTED
              .newException(
                s"A statement can't read tables of two Wvlet engines, ${first.name} and ${second
                    .name}. Save the rows of one to a file or to a database that the other opens",
                plan.sourceLocation
              )
          case engines =>
            engines.headOption
      else
        None
    val saved = statementEngine
    // Kept while a part of the statement runs on another connector
    statementEngine = Some(engine.getOrElse(coordinator))
    try body
    finally statementEngine = saved

  private lazy val hasSeveralEngines: Boolean =
    defaultProfile.connectors.count(WvletEngineSession.isInProcess) > 1

  private def siteOf(config: ConnectorConfig): String =
    if WvletEngineSession.isInProcess(config) && config.name == coordinator.name then
      FederationSplit.engine
    else
      config.name

  private def activeSite: String = siteOf(activeEngine)

  /**
    * The site reading the tables of a profile connector. Tables of source connectors (Slack) are
    * read by the engine, or copied into an active DuckDB when the statement runs there whole
    */
  private def connectorSite(name: String, sourcesOnActive: Boolean): String =
    connectorConfig(name) match
      case Some(c) if WvletEngineSession.isInProcess(c) =>
        siteOf(c)
      // Classified from the config type, so that labeling opens no connection
      case Some(c) if !dbConnectorProvider.isEngineType(c.`type`) =>
        if sourcesOnActive && activeSite != FederationSplit.engine &&
          activeEngine.dbType == DBType.DuckDB
        then
          activeSite
        else
          FederationSplit.engine
      case _ =>
        name

  private def dialectOf(site: String): DBType =
    if site == FederationSplit.engine then
      DBType.Wvlet
    else
      connectorConfig(site).map(_.dbType).getOrElse(DBType.Generic)

  private def readsLocalFiles(site: String): Boolean =
    site == FederationSplit.engine || {
      val t =
        if site == activeSite then
          activeDBConnector.dbType
        else
          dialectOf(site)
      t == DBType.DuckDB || t == DBType.Generic
    }

  /** Where a statement runs */
  private enum Placement:
    case Active
    case Whole(site: String)
    case Federated

  private def placementOf(plan: LogicalPlan)(using Context): Placement =
    checkPinned(plan)
    val leafSite = leafSiteOf(plan, sourcesOnActive = true)
    val isLocal  = withReferences(plan)
    val sites    = scala.collection.mutable.LinkedHashSet.empty[String]
    var files    = false
    plan.traverse {
      case _: FileScan | _: FileRef =>
        files = true
      case r: Relation if FederationSplit.readsConnector(r) && !isLocal(r) =>
        sites += leafSite(r)
    }
    // Only the engine's process holds user-defined functions, also for a statement reading only
    // files or values
    if UdfCalls.inPlan(plan) then
      sites += FederationSplit.engine
    // A statement reading only files keeps today's choice of engine (see executeQueryPlan)
    if sites.isEmpty then
      Placement.Active
    else
      if files && !sites.forall(readsLocalFiles) then
        sites += FederationSplit.engine
      sites.toList match
        case s :: Nil if s == activeSite =>
          Placement.Active
        case s :: Nil =>
          Placement.Whole(s)
        case _ =>
          Placement.Federated

  /**
    * Parts pinned with `in <connector>` name a profile connector that runs SQL, and a pinned model
    * reads only what its connector holds: delivering other inputs to it comes with small-side
    * shipping
    */
  private def checkPinned(plan: LogicalPlan)(using context: Context): Unit = plan.traverse {
    case r: Relation if FederationSplit.pinnedConnector(r).isDefined =>
      val name   = FederationSplit.pinnedConnector(r).get
      val config = connectorConfig(name).getOrElse(
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Unknown connector '${name}' in `in ${name}`. Connectors of profile " +
              s"'${defaultProfile.name}': ${profileConnectorNames.mkString(", ")}",
            r.sourceLocation
          )
      )
      if !WvletEngineSession.isInProcess(config) && !dbConnectorProvider.isEngineType(config.`type`)
      then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Connector '${name}' (${config.`type`}) doesn't run SQL, so nothing can run on it " +
              s"with `in ${name}`",
            r.sourceLocation
          )
      r match
        case m: ModelScan =>
          checkModelInputs(m, siteOf(config))
        case _ =>
  }

  /** The body of a pinned model, with the models that it reads from the same connector inlined */
  private def bodyOf(m: ModelScan)(using context: Context): Relation =
    // A scan that expansion can't replace has no body to look into
    val scan = m.copy(connector = None)
    scan.copyMetadataFrom(m)
    GenSQL.expand(scan, context.withPinnedModels(PinnedModels.Kept(m.connector)))

  /**
    * The inputs of a pinned model's body that are on another site than `site`, with their sites, in
    * the expanded body
    */
  private def modelInputs(m: ModelScan, site: String)(using
      context: Context
  ): (Relation, List[(Relation, String)]) =
    def inputSite(r: Relation): String =
      r match
        case _: FileScan | _: FileRef =>
          if readsLocalFiles(site) then
            site
          else
            FederationSplit.engine
        case _ if engineDatabaseOf(r).isDefined =>
          FederationSplit.engine
        case t: TableScan =>
          t.connectorName.map(connectorSite(_, sourcesOnActive = false)).getOrElse(site)
        case other =>
          FederationSplit
            .pinnedConnector(other)
            .map(connectorSite(_, sourcesOnActive = false))
            .getOrElse(site)
    val body   = bodyOf(m)
    val inputs = List.newBuilder[(Relation, String)]
    body.traverse {
      case r: Relation
          if FederationSplit.readsConnector(r) || r.isInstanceOf[FileScan] ||
            r.isInstanceOf[FileRef] =>
        val from = inputSite(r)
        if from != site then
          inputs += r -> from
    }
    (body, inputs.result())

  end modelInputs

  /**
    * A pinned model's inputs on other sites ship into its query as inline `VALUES` (checked for
    * size when the statement runs), so each must be allowed to leave its site
    */
  private def checkModelInputs(m: ModelScan, site: String)(using context: Context): Unit =
    modelInputs(m, site)
      ._2
      .foreach { (r, from) =>
        val to    = m.connector.get
        val owner = rowOwnerOf(r)
        if !dataBoundary.permits(owner, to) then
          val setting =
            owner match
              case RowOwner.Engine =>
                s"whose rows stay on the wvlet engine: set `${DataBoundary
                    .AcceptLocalRows}: true` in the properties of connector ${to} to send them there, "
              case RowOwner.Connector(name) =>
                s"whose rows don't leave it: set `${DataBoundary
                    .ShipRows}: true` in the properties of connector ${name} to send them to ${to}, "
              case _ =>
                "whose rows don't leave it: "
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"model ${m.name.name} runs on ${to}, but its input ${inputName(r)} is on ${from}, " +
                s"${setting}read the input from ${to}, or remove `in ${to}` to let the engine " +
                "join it",
              m.sourceLocation
            )
      }

  /**
    * A pinned model whose inputs on other sites are inlined into its body as `VALUES`, as raw SQL
    * on its connector. Fails with the input, its row count, and the limits when an input doesn't
    * fit
    */
  private def shipModelInputs(m: ModelScan)(using context: Context): Relation =
    val name           = m.connector.get
    val site           = siteOf(connectorConfig(name).get)
    val (body, inputs) = modelInputs(m, site)
    if inputs.isEmpty then
      m
    else
      val replacements = IdentityHashMap[LogicalPlan, Relation]()
      inputs
        .zipWithIndex
        .foreach { case ((r, from), i) =>
          val qualifier =
            r match
              case t: TableScan =>
                t.name.name
              case _ =>
                s"_wv_input${i + 1}"
          if !FederationShipping.shipsTypes(dialectOf(site), r) then
            throw StatusCode
              .NOT_IMPLEMENTED
              .newException(
                s"model ${m.name.name} runs on ${name}, but its input ${inputName(r)} on ${from} " +
                  s"has a column type that can't be sent as inline VALUES " +
                  s"(${r
                      .relationType
                      .fields
                      .map(_.toString)
                      .mkString(", ")}). Select the columns " +
                  s"it needs with portable types, or remove `in ${name}` to let the engine join it",
                m.sourceLocation
              )
          val rows = deliverInput(m, site, r, from)
          replacements.put(
            r,
            AliasedRelation(
              rows,
              UnquotedIdentifier(qualifier, r.span),
              Some(FederationShipping.columnNames(r.relationType.fields)),
              r.span
            )
          )
        }
      val shipped = body.transformUp {
        case r: Relation if replacements.containsKey(r) =>
          replacements.get(r)
      }
      val sql =
        GenSQL.generateFragmentSQL(shipped.asInstanceOf[Relation], dialectOf(site))(using
          runningOn(name)
        )
      val query = RawSQL(
        InterpolatedString(
          UnquotedIdentifier("sql", m.span),
          List(StringPart(s"(${sql})", m.span)),
          DataType.UnknownType,
          false,
          m.span
        ),
        m.span,
        Some(name)
      )
      pinnedInputOwners += query -> pinnedOwnersOf(inputs)
      AliasedRelation(query, UnquotedIdentifier(m.name.name, m.span), None, m.span)
    end if

  end shipModelInputs

  /**
    * The delivery ladder for one input of a pinned model on `site`: inline `VALUES` when the rows
    * fit the connector's inline limits, else a temporary copy on the connector when it takes
    * copies, else an error naming the input, its row count, the limits, and what would enable a
    * copy
    */
  private def deliverInput(m: ModelScan, site: String, r: Relation, from: String)(using
      Context
  ): InlineRows =
    val name                = m.connector.get
    val (maxRows, maxBytes) = shipLimits(site)
    val staging             = copyTarget(site)
    val copyMax             = copyMaxRows(site)
    val keep                = staging.map(_ => math.max(copyMax, maxRows)).getOrElse(maxRows)
    val evaluated           = engineRows(r, keep)
    val inline              = evaluated.flatMap(rows => inlineRowsOf(site, r, rows))
    inline.foreach { rows =>
      workEnv.info(
        f"Shipping ${rows.rows}%,d rows of ${inputName(r)} into model ${m
            .name
            .name} on ${name} (${rows.bytes}%,d bytes)"
      )
    }
    inline
      .orElse(
        evaluated
          .filter(_.size <= copyMax)
          .flatMap(rows => staging.map(s => copyInput(m, site, s, r, rows)))
      )
      .getOrElse {
        val counted = evaluated
          .map(_.size.toLong)
          .orElse(inputRows(r, from))
          .map { n =>
            if n > QueryExecutor.countedInputRows then
              f"more than ${QueryExecutor.countedInputRows}%,d rows"
            else
              f"${n}%,d rows"
          }
          .getOrElse("rows that couldn't be counted")
        val limits =
          f"over the inline limits of ${name} (shipMaxRows ${maxRows}%,d, shipMaxBytes " +
            f"${maxBytes}%,d)"
        val copies =
          if staging.isDefined then
            f" and its copy limit (copyMaxRows ${copyMax}%,d). Filter the input, raise the limits"
          else if PinnedCopies.needsStagingSchema(dialectOf(site)) then
            s", and ${name} has no stagingSchema for a temporary copy. Set `stagingSchema` on " +
              s"connector ${name} to a schema it can write, filter the input"
          else
            s", and ${name} (${dialectOf(site)}) takes no temporary copies. Filter the input"
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"model ${m.name.name} runs on ${name}, but its input ${inputName(r)} on ${from} " +
              s"has ${counted}, ${limits}${copies}, read it from ${name}, or remove " +
              s"`in ${name}` to let the engine join it",
            m.sourceLocation
          )
      }

  end deliverInput

  /**
    * Where `site` takes temporary copies: Some(schema) (None for its current schema) on DuckDB, and
    * on Trino and Snowflake only with `stagingSchema`; None when it takes none
    */
  private def copyTarget(site: String): Option[Option[String]] =
    val dbType = dialectOf(site)
    val schema = connectorConfig(site)
      .flatMap(_.properties.get("stagingSchema"))
      .map(_.toString.trim)
      .filter(_.nonEmpty)
    if !PinnedCopies.takesCopies(dbType) then
      None
    else if PinnedCopies.needsStagingSchema(dbType) then
      schema.map(Some(_))
    else
      Some(schema)

  /** The rows a temporary copy on `site` may hold: its connector's `copyMaxRows` */
  private def copyMaxRows(site: String): Int =
    // One more row is read to tell whether an input fits
    math.min(connectorLimit(site, "copyMaxRows", PinnedCopies.DefaultMaxRows), Int.MaxValue - 1)

  /**
    * Temporary copies (connector site, table) created by the running statement, dropped at its end
    */
  private val copies = scala.collection.mutable.ListBuffer.empty[(String, String)]

  /** The tables of temporary copies that the last statement created */
  def lastCopies: List[String] = lastCopyTables

  private var lastCopyTables: List[String] = Nil

  /**
    * Copy evaluated rows of a pinned model's input into a new table on its connector, as inline
    * rows reading the table. The table is dropped when the statement ends, whether it succeeds,
    * fails, or is cancelled ([[dropCopies]])
    */
  private def copyInput(
      m: ModelScan,
      site: String,
      schema: Option[String],
      r: Relation,
      rows: Seq[IndexedSeq[Any]]
  ): InlineRows =
    val dbType              = dialectOf(site)
    val (maxRows, maxBytes) = shipLimits(site)
    val types               = r.relationType.fields.map(_.dataType)
    val table               = PinnedCopies.tableName(schema, wvlet.uni.util.ULID.newULIDString)
    val create              = PinnedCopies
      .createTable(dbType, table, types)
      .getOrElse(
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(s"No ${dbType} column types for ${inputName(r)}")
      )
    val db                     = dbConnectorProvider.getDBConnector(connectorConfig(site).get)
    given QueryProgressMonitor = QueryProgressMonitor.noOp
    // Registered before the create, so that a create that ran but failed to report is dropped too
    copies += site -> table
    lastCopyTables = lastCopyTables :+ table
    db.execute(create)
    PinnedCopies
      .inserts(dbType, table, types, rows, maxRows, maxBytes)
      .foreach { sql =>
        checkCancelled()
        db.execute(sql)
      }
    workEnv.info(
      f"Copied ${rows.size}%,d rows of ${inputName(r)} into ${table} on ${m
          .connector
          .get} for model ${m.name.name}"
    )
    InlineRows(PinnedCopies.read(table), FederationShipping.schemaOf(r), rows.size, r.span)

  end copyInput

  /** Stop a copy between batches when the statement was cancelled */
  private def checkCancelled(): Unit =
    wvlet.lang.engine.exec.QueryToken.check()
    if Thread.currentThread().isInterrupted then
      throw QueryCancel.cancelled()

  /**
    * Drop the temporary copies created since `mark`, also after a cancelled statement; a failed
    * drop is logged, not thrown
    */
  private def dropCopies(mark: Int): Unit =
    if copies.size > mark then
      try
        given QueryProgressMonitor = QueryProgressMonitor.noOp
        QueryCancel.runCleanup {
          copies
            .drop(mark)
            .reverse
            .foreach { (site, table) =>
              Try(
                dbConnectorProvider
                  .getDBConnector(connectorConfig(site).get)
                  .execute(PinnedCopies.dropTable(table))
              ).failed
                .foreach(e => warn(s"Failed to drop the temporary copy ${table} on ${site}: ${e}"))
            }
        }
      finally
        copies.remove(mark, copies.size - mark)

  /** The plan with each pinned model's inputs from other sites inlined into it */
  private def shipPinnedInputs(plan: LogicalPlan)(using context: Context): LogicalPlan =
    if !FederationSplit.hasPinned(plan) then
      plan
    else
      plan.transformUp {
        case m: ModelScan if m.connector.isDefined =>
          shipModelInputs(m)
      }

  /** Which rows may be written into another connector's queries, by the profile's properties */
  private val dataBoundary = DataBoundary(defaultProfile.connectors)

  /** Whose rows a leaf of a statement reads */
  private def rowOwnerOf(r: Relation)(using Context): RowOwner =
    if engineDatabaseOf(r).isDefined then
      RowOwner.Engine
    else
      DataBoundary.ownerOf(r) { leaf =>
        val connector =
          leaf match
            case t: TableScan if t.connectorName.isDefined =>
              t.connectorName
            case other =>
              FederationSplit
                .pinnedConnector(other)
                .orElse(Option.when(FederationSplit.readsConnector(other))(activeEngine.name))
        connector.filter(n => !connectorConfig(n).exists(WvletEngineSession.isInProcess))
      }

  /**
    * The owners of the rows sent into each pinned model's query of the running statement. The query
    * may return them, so they don't go on to another connector just because the model's one does
    */
  private val pinnedInputOwners = scala
    .collection
    .mutable
    .ListBuffer
    .empty[(RawSQL, List[RowOwner])]

  /** Whose rows a leaf may hold: its own, and those of the inputs sent to a pinned model */
  private def rowOwnersOf(r: Relation)(using Context): List[RowOwner] =
    val sent =
      r match
        case m: ModelScan if m.connector.isDefined =>
          pinnedOwnersOf(modelInputs(m, siteOf(connectorConfig(m.connector.get).get))._2)
        case s: RawSQL =>
          pinnedInputOwners.filter(_._1 == s).flatMap(_._2).toList
        case _ =>
          Nil
    rowOwnerOf(r) :: sent

  private def pinnedOwnersOf(inputs: List[(Relation, String)])(using Context): List[RowOwner] =
    inputs.flatMap((r, _) => rowOwnersOf(r)).distinct

  /** Whether every row `input` reads may be written into the queries of a site */
  private def mayShip(site: String, input: LogicalPlan)(using Context): Boolean = dataBoundary
    .permitsAll(input, site, rowOwnersOf(_))

  /**
    * The names of a statement's local inputs whose rows and join keys stay out of a site's queries
    */
  private def localInputsKept(plan: LogicalPlan, site: String)(using Context): List[String] =
    dataBoundary.localInputsKept(plan, site, rowOwnersOf(_)).map(inputName).distinct

  /** The inline limits of a site: `shipMaxRows` and `shipMaxBytes` of its connector */
  private def shipLimits(site: String): (Int, Int) = (
    // One more row is read to tell whether an input fits
    math.min(
      connectorLimit(site, "shipMaxRows", FederationShipping.DefaultMaxRows),
      Int.MaxValue - 1
    ),
    connectorLimit(site, "shipMaxBytes", FederationShipping.DefaultMaxBytes)
  )

  /** A non-negative number property of a site's connector, or `default` when unset */
  private def connectorLimit(site: String, key: String, default: Int): Int =
    connectorConfig(site).flatMap(_.properties.get(key)) match
      case Some(v) =>
        Try(v.toString.toDouble.toInt)
          .toOption
          .filter(_ >= 0)
          .getOrElse(
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"${key} of connector '${site}' must be a non-negative number: ${v}")
          )
      case None =>
        default

  /**
    * The rows of `input`, evaluated on the engine (reading its remote parts, if any), as inline
    * `VALUES` for `site`; None when a column's type can't be written for the site's dialect or the
    * rows don't fit its limits
    */
  private def inlineRows(site: String, input: Relation)(using Context): Option[InlineRows] =
    val (maxRows, _) = shipLimits(site)
    if !FederationShipping.shipsTypes(dialectOf(site), input) then
      None
    else
      engineRows(input, maxRows).flatMap(rows => inlineRowsOf(site, input, rows))

  /** Evaluated rows of `input` as inline `VALUES` for `site`, if they fit its limits */
  private def inlineRowsOf(
      site: String,
      input: Relation,
      rows: Seq[IndexedSeq[Any]]
  ): Option[InlineRows] =
    val (maxRows, maxBytes) = shipLimits(site)
    val types               = input.relationType.fields.map(_.dataType)
    if rows.size > maxRows then
      None
    else
      FederationShipping
        .render(dialectOf(site), types, rows)
        .map(sql => InlineRows(sql, FederationShipping.schemaOf(input), rows.size, input.span))
        .filter(_.bytes <= maxBytes)

  /**
    * The rows of `input` evaluated on the engine (reading its remote parts, if any), or None when
    * it has more than `keep` rows
    */
  private def engineRows(input: Relation, keep: Int)(using Context): Option[Seq[IndexedSeq[Any]]] =
    val columns = input.relationType.fields.size
    onEngineWithParts(input) { r =>
      val result = engineSession.head(r, keep + 1)
      Option.when(result.rowCount <= keep && result.schema.names.size == columns)(
        result.toExternalRows()
      )
    }

  private def inputName(r: Relation): String =
    r match
      case t: TableScan =>
        t.connectorName.map(c => s"${c}.${t.name.name}").getOrElse(t.name.fullName)
      case t: TableRef =>
        t.name.fullName
      case f: FileScan =>
        s"'${f.filePath}'"
      case f: FileRef =>
        s"'${f.filePath}'"
      case m: ModelScan =>
        s"model ${m.name.name}"
      case s: RawSQL =>
        "sql\"...\"" + s.connector.map(c => s" in ${c}").getOrElse("")
      case other =>
        other.nodeName

  /**
    * The rows of an input on its site for error messages, counted up to one past
    * [[QueryExecutor.countedInputRows]]; None when they can't be counted
    */
  private def inputRows(r: Relation, site: String)(using context: Context): Option[Long] =
    val limit = QueryExecutor.countedInputRows + 1
    Try {
      if site == FederationSplit.engine then
        engineSession
          .execute(Limit(r, LongLiteral(limit, limit.toString, r.span), r.span), rowLimit = 1)
          .totalRows
          .toLong
      else
        val config = connectorConfig(site).get
        val sql    = GenSQL.generateFragmentSQL(r, config.dbType)(using runningOn(site))
        dbConnectorProvider
          .getDBConnector(config)
          .runQuery(
            s"select count(*) from (select 1 from (${sql}) as _wv_input limit ${limit}) as _wv_rows"
          ) { rs =>
            rs.next()
            rs.getLong(1)
          }
    }.toOption

  /** The split rules of the statements of the active connector */
  private def federationSites(plan: LogicalPlan)(using Context): FederationSplit.Sites =
    FederationParts
      .sitesOf(leafSiteOf(plan, sourcesOnActive = false), dialectOf)
      .copy(partialAgg =
        (e, _) =>
          FederationAggregation.worthPushing(
            dialectOf(e.site),
            partEstimator.estimate(e.site, e.input, e.keys)
          )
      )

  // Tables of databases imported on the engine carry no connector name; their first name part
  // names the database
  private def leafSiteOf(plan: LogicalPlan, sourcesOnActive: Boolean)(using
      context: Context
  ): Relation => String =
    val base    = FederationSplit.leafSite(activeSite, connectorSite(_, sourcesOnActive))
    val isLocal = withReferences(plan)
    r =>
      if isLocal(r) || engineDatabaseOf(r).isDefined then
        FederationSplit.engine
      else
        base(r)

  /** The context of SQL that is made for another connector than the active one */
  private def runningOn(connector: String)(using context: Context): Context = context
    .withPinnedModels(PinnedModels.OnlyOf(() => connector))

  private def onSite[A](site: String)(body: => A): A =
    val saved = activeEngine
    activeEngine =
      if site == FederationSplit.engine then
        coordinator
      else
        connectorConfig(site).getOrElse(
          throw StatusCode.UNEXPECTED_STATE.newException(s"Unknown connector: ${site}")
        )
    try body
    finally activeEngine = saved

  /**
    * The statement compiled for `dbType`: stdlib functions are inlined for the dialect that runs
    * them, so a statement leaving its connector is compiled again. Another statement of the script
    * may compile only for the active database, so it is left out then
    */
  private def forDialect(plan: LogicalPlan, dbType: DBType)(using
      context: Context
  ): (LogicalPlan, Context) =
    val unit = context.compilationUnit
    if context.dbType == dbType || unit.isEmpty || recompiler.isEmpty then
      (plan, context)
    else
      val text                         = unit.sourceFile.getContentAsString
      lazy val rest                    = textWithout(unit, plan)
      def compiles(t: String): Boolean = recompiled
        ._2
        .get(Recompile(t, dbType, runningSelection))
        .exists(_.isDefined)
      compiledAs(plan, dbType, text)
        .orElse {
          if compiles(text) then
            None
          else
            compiledAs(plan, dbType, rest)
        }
        .getOrElse {
          // A val may have other parts to compute in the new dialect, so its query isn't found there
          val reason =
            if compiles(text) || compiles(rest) then
              ""
            else
              s": it doesn't compile for ${dbType}"
          // The engine has the functions of DuckDB
          val isSame = reason.isEmpty && context.dbType == DBType.DuckDB
          if !isSame && warnedDialects.add((plan.span, dbType)) then
            workEnv.warn(
              s"This statement runs on ${dbType} with the functions of ${context
                  .dbType}, which may round or format values in another way${reason}"
            )
          (plan, context)
        }
    end if

  end forDialect

  /** The statement compiled for the wvlet engine, which runs it in place of the active database */
  private def forEngine[P <: LogicalPlan](plan: P)(using context: Context): (P, Context) =
    val (compiled, ctx) = forDialect(plan, DBType.Wvlet)
    (withKnownNames(compiled.asInstanceOf[P])(using ctx), ctx)

  /** The text of `unit` with blanks for the statements that `plan` doesn't need */
  private def textWithout(unit: CompilationUnit, plan: LogicalPlan): String =
    val text                              = StringBuilder(unit.sourceFile.getContentAsString)
    val models                            = scala.collection.mutable.Set.empty[String]
    def addModelsOf(p: LogicalPlan): Unit = p
      .collectAllNodes
      .foreach {
        case m: ModelScan if models.add(m.name.name) =>
          unit
            .resolvedPlan
            .traverse {
              case d: ModelDef if d.name.name == m.name.name =>
                addModelsOf(d.child)
            }
        case _ =>
      }
    addModelsOf(plan)
    QuerySelector
      .statements(unit.unresolvedPlan)
      .foreach { (statement, range) =>
        val isNeeded =
          range.containsInclusive(plan.span.start) || (
            statement match
              case _: TypeDef | _: TopLevelFunctionDef | _: ValDef | _: Import =>
                true
              case m: ModelDef =>
                models.contains(m.name.name)
              case other =>
                var isNamed = false
                other.traverse { case _: SelectAsAlias =>
                  isNamed = true
                }
                isNamed
          )
        if !isNeeded then
          // The places of the other statements, and the lines, stay
          (range.start until range.end.min(text.length)).foreach { i =>
            if text(i) != '\n' then
              text(i) = ' '
          }
      }
    text.toString

  end textWithout

  private def isPreview(plan: LogicalPlan): Boolean =
    var found = false
    plan.traverse { case g: GroupBy =>
      found ||= g.isPreview
    }
    found

  private def compiledAs(plan: LogicalPlan, dbType: DBType, text: String)(using
      context: Context
  ): Option[(LogicalPlan, Context)] =
    val unit = context.compilationUnit
    if !(recompiled._1 eq unit) then
      recompiled = (unit, Map.empty)
      warnedDialects.clear()
    val key    = Recompile(text, dbType, runningSelection)
    val result = recompiled
      ._2
      .getOrElse(
        key, {
          val c = recompiler
            .flatMap(_(unit, text, dbType, context))
            .map { (newUnit, newContext) =>
              (
                executionPlanOf(newUnit, runningSelection)(using newContext),
                newContext.withPinnedModels(context.pinnedModels)
              )
            }
          recompiled = (unit, recompiled._2.updated(key, c))
          c
        }
      )
    result.flatMap { (executionPlan, newContext) =>
      lazy val bound = withBoundNames(newContext)
      sameStatement(plan, executionPlan)
        .orElse(sameRelation(plan, newContext.compilationUnit))
        .orElse(
          // The query that computes a val isn't in the script
          valDefsOf(newContext.compilationUnit)
            .get(plan.span)
            .flatMap(v => ValEvaluator.queryFor(v, plan)(using bound))
        )
        .map { p =>
          val shown =
            if isPreview(plan) then
              GroupedRows.preview(p)
            else
              p
          shown -> bound
        }
    }

  end compiledAs

  private def valDefsOf(unit: CompilationUnit): Map[Span, ValDef] =
    val defs = Map.newBuilder[Span, ValDef]
    unit
      .resolvedPlan
      .traverse { case v: ValDef =>
        defs += v.span -> v
      }
    defs.result()

  private def isConstant(e: Expression): Boolean =
    e match
      case _: Literal =>
        true
      case a: ArrayConstructor =>
        a.values.forall(isConstant)
      case c: Cast =>
        isConstant(c.child)
      case _ =>
        false

  /**
    * A context for one run of a statement that was compiled again, with the vals and for-loop
    * variables bound in the running one. The next iteration of a loop has other values
    */
  private def withBoundNames(recompiled: Context)(using context: Context): Context =
    val ctx          = recompiled.newContext(recompiled.owner)
    lazy val valDefs = valDefsOf(recompiled.compilationUnit)
    context
      .scope
      .getAllEntries
      .reverse
      .foreach { e =>
        e.symbol.symbolInfo match
          case v: ValSymbolInfo =>
            e.symbol.tree match
              case d: ValDef if !isConstant(v.expr) && valDefs.contains(d.span) =>
                ValEvaluator.rebind(valDefs(d.span), v)(using ctx)
              case _ =>
                // A constant may be a new value in the recompiled unit, such as that of ulid_string
                ctx.scope.add(e.name, e.symbol)
          case _ =>
      }
    ctx

  end withBoundNames

  // Off while a save runs, also for the inputs it ships
  private var limitsRemoteRows = true

  /** The row budget of a statement's remote parts on a connector, from `maxRemoteRows` */
  private def rowBudgetOf(config: ConnectorConfig, plan: LogicalPlan)(using
      Context
  ): Option[RemoteRowBudget] =
    val limit: Option[Long] =
      config.properties.get("maxRemoteRows") match
        case Some(v) =>
          Try(v.toString.toDouble.toLong)
            .toOption
            .orElse(
              throw StatusCode
                .INVALID_ARGUMENT
                .newException(s"maxRemoteRows of connector '${config.name}' must be a number: ${v}")
            )
        case None =>
          config.dbType match
            case DBType.Trino | DBType.Snowflake | DBType.Hive =>
              Some(QueryExecutor.defaultMaxRemoteRows)
            case _ =>
              None
    limit
      .filter(_ > 0)
      .map { rows =>
        val kept = localInputsKept(plan, config.name)
        val hint =
          if kept.isEmpty then
            ""
          else
            s". To let '${config.name}' read only the rows matching ${kept.mkString(", ")}, set " +
              s"`${DataBoundary.AcceptLocalRows}: true` in its properties, which writes small " +
              "inputs and join keys into its queries"
        RemoteRowBudget(config.name, rows, hint)
      }

  end rowBudgetOf

  /** A remote part: the connector it runs on and its SQL */
  private case class RemotePart(site: String, sql: String)

  /**
    * Cut a statement into remote parts, pushing filters, columns, and limits into them as
    * [[FederationOptions]] allow. `part` makes the leaf that reads a part on the engine. Each
    * part's SQL is generated for its connector's dialect
    */
  private def cutStatement(plan: LogicalPlan, shipper: Option[FederationShipping.Shipper])(
      part: (RemotePart, FederationPart) => Relation
  )(using Context): LogicalPlan =
    FederationParts.split(plan, federationSites(plan), federationOptions, shipper) { p =>
      val config = connectorConfig(p.site).getOrElse(
        throw StatusCode.UNEXPECTED_STATE.newException(s"Unknown connector: ${p.site}")
      )
      part(
        RemotePart(
          p.site,
          GenSQL.generateFragmentSQL(p.body, config.dbType)(using runningOn(p.site))
        ),
        p
      )
    }

  override protected def stopScriptFunctions(): Unit = dbConnectorProvider
    .openEngines
    .foreach(_.session.stopScriptFunctions())

  // The session of the coordinator
  private def engineSession: WvletEngineSession =
    connectorOf(coordinator) match
      case w: WvletEngineConnector =>
        w.session
      case other =>
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(s"Expected the wvlet engine connector, but got ${other.connectorType}")

  /** A remote part registered on the engine session for one statement */
  private case class RegisteredPart(
      part: RemotePart,
      estimate: () => RemoteEstimate,
      budget: Option[RemoteRowBudget]
  )

  /**
    * Cut a statement spanning connectors into remote parts, register each on the engine session as
    * a table read from its connector when the engine scans it, and run `body` over the cut
    * statement. The parts are dropped afterwards. Each part's estimate is fetched from its
    * connector while the statement is cut, once per (connector, sql), except for parts holding
    * `explain`'s placeholder rows
    */
  private def withRegisteredParts[A](
      plan: LogicalPlan,
      shipper: Option[FederationShipping.Shipper],
      placeholders: Boolean = false
  )(body: (LogicalPlan, Seq[RegisteredPart]) => A)(using Context): A =
    val budgets = scala.collection.mutable.Map.empty[String, Option[RemoteRowBudget]]
    // Join keys may come from any input of the statement, so all of them must be allowed to go
    val sendsKeys  = scala.collection.mutable.Map.empty[String, Boolean]
    val parts      = List.newBuilder[RegisteredPart]
    val registered = List.newBuilder[String]
    val stats      = remoteStats.forStatement()
    val session    = engineSession
    try
      val cut =
        cutStatement(plan, shipper) { (p, fp) =>
          val body   = fp.body
          val config = connectorConfig(p.site).get
          val db     = dbConnectorProvider.getDBConnector(config)
          val name   =
            s"${AccessCheck.RemotePartPrefix}${p.site}_${wvlet
                .uni
                .util
                .ULID
                .newULIDString
                .toLowerCase}"
          val estimate =
            if federationOptions.isEnabled(FederationOption.RemoteStats) &&
              !(placeholders && FederationShipping.hasInlineRows(body))
            then
              stats.of(db, p.sql)
            else
              () => RemoteEstimate.unknown
          val budget =
            if limitsRemoteRows then
              budgets.getOrElseUpdate(p.site, rowBudgetOf(config, plan))
            else
              None
          val source = RemoteFragmentSource.ofSQL(
            db,
            name,
            p.sql,
            fp.fields,
            budget,
            estimate,
            parquet = federationOptions.isEnabled(FederationOption.ParquetTransport),
            sendsKeys = sendsKeys.getOrElseUpdate(p.site, mayShip(p.site, plan))
          )
          session.registerTemporary(source)
          registered += name
          AccessCheck.allowOwnTable(name)
          remoteQueries += p.site -> p.sql
          parts += RegisteredPart(p, estimate, budget)
          TableRef(DoubleQuotedIdentifier(name, body.span), body.span)
        }
      body(cut, parts.result())
    finally
      stats.close()
      // Dropping a part closes its source, which stops any remote query still open
      registered
        .result()
        .foreach { name =>
          try
            session.dropTemporary(name)
          catch
            case scala.util.control.NonFatal(e) =>
              debug(s"Failed to drop remote part ${name}: ${e.getMessage}")
        }
    end try

  end withRegisteredParts

  /**
    * Fail before any remote query starts when the estimated rows of a connector's parts exceed its
    * row budget (`maxRemoteRows`). Parts without an estimate pass, and the run-time count still
    * applies to them
    */
  private def checkEstimatedRows(parts: Seq[RegisteredPart]): Unit = parts
    .groupBy(_.part.site)
    .foreach { (site, onSite) =>
      onSite
        .head
        .budget
        .foreach { budget =>
          val estimated = onSite.map(p => p -> p.estimate().rows)
          val total     = estimated.flatMap(_._2).sum
          if total > budget.limit then
            val sqls = estimated
              .collect { case (p, Some(rows)) =>
                s"-- ~${rows} rows\n${UrlRedaction.redact(p.part.sql)}"
              }
              .mkString("\n")
            throw StatusCode
              .RESOURCE_EXHAUSTED
              .newException(
                s"The statement would read about ${total} rows from connector '${site}', more " +
                  s"than its limit of ${budget.limit}. Add a filter, or raise maxRemoteRows in " +
                  s"the connector's profile entry${budget.hint}\n[sql]\n${sqls}"
              )
        }
    }

  /** The name of a shipped input for messages: the tables it reads */
  private def shippedName(input: Relation): String =
    val leaves = List.newBuilder[String]
    input.traverse {
      case r: Relation if r.children.isEmpty =>
        leaves += inputName(r)
    }
    leaves.result().distinct.mkString(", ")

  /** Small inputs evaluated and inlined into remote parts as the statement runs */
  private def runShipper(using Context): FederationShipping.Shipper =
    // shipMaxBytes bounds all rows inlined into one connector's queries of a statement
    val inlinedBytes = scala.collection.mutable.Map.empty[String, Long].withDefaultValue(0L)
    FederationShipping.Shipper(
      mayShip = mayShip(_, _),
      inline =
        (site, input) =>
          val rows = inlineRows(site, input).filter(r =>
            inlinedBytes(site) + r.bytes <= shipLimits(site)._2
          )
          rows.foreach { r =>
            inlinedBytes(site) += r.bytes
            workEnv.info(
              f"Shipping ${r.rows}%,d rows of ${shippedName(input)} into ${site} (${r
                  .bytes}%,d bytes)"
            )
          }
          rows
    )

  private val remoteQueries = scala.collection.mutable.ListBuffer.empty[(String, String)]

  /**
    * The remote queries (connector, SQL) of the last federated statement, including those that read
    * inputs to ship
    */
  def lastRemoteQueries: List[(String, String)] = remoteQueries.toList

  /**
    * Run a statement spanning connectors on the wvlet engine: each remote part becomes a table of
    * the engine session, read from its connector when the engine scans it, and dropped after the
    * statement
    */
  private def executeFederated(plan: LogicalPlan)(using context: Context): QueryResult =
    withRegisteredParts(plan, Some(runShipper)) { (cut, parts) =>
      checkEstimatedRows(parts)
      logParts(parts)
      onSite(FederationSplit.engine)(executeOnActive(cut))
    }

  private def logParts(parts: Seq[RegisteredPart])(using context: Context): Unit = parts.foreach {
    p =>
      workEnv.info(
        s"Reading from ${p.part.site} (${p.estimate().describe}):\n${context.hideSecrets(
            p.part.sql
          )}"
      )
  }

  /** The `explain` lines of a statement's federation, if it leaves the active connector */
  private def explainFederation(plan0: LogicalPlan)(using Context): Option[String] =
    val plan = withModelsInlined(plan0)
    onEngineOf(plan)(explainSites(plan))

  private def explainSites(plan: LogicalPlan)(using Context): Option[String] =
    val ships                                                       = List.newBuilder[String]
    def shipLine(input: String, into: String, site: String): String =
      val (maxRows, maxBytes) = shipLimits(site)
      f"-- ships ${input} into ${into} as inline VALUES when it has at most ${maxRows}%,d rows " +
        f"and ${maxBytes}%,d bytes of SQL"
    plan.traverse {
      case m: ModelScan if m.connector.isDefined =>
        val site = siteOf(connectorConfig(m.connector.get).get)
        modelInputs(m, site)
          ._2
          .foreach { (r, _) =>
            ships += shipLine(inputName(r), s"model ${m.name.name} on ${m.connector.get}", site)
          }
    }
    val placement                                     = placementOf(plan)
    def withShips(lines: Seq[String]): Option[String] = Some(
      (ships.result() ++ lines).mkString("\n")
    )
    placement match
      case Placement.Active =>
        val lines = ships.result() ++ explainKeyedTables(plan)
        Option.when(lines.nonEmpty)(lines.mkString("\n"))
      case Placement.Whole(site) =>
        withShips(List(s"-- runs whole on ${site}"))
      case Placement.Federated =>
        // Rows are read and inlined only when the statement runs
        val shipper = FederationShipping.Shipper(
          mayShip = mayShip(_, _),
          inline =
            (site, input) =>
              val name = shippedName(input)
              Option.when(FederationShipping.shipsTypes(dialectOf(site), input)) {
                ships += shipLine(name, site, site) + "; otherwise the engine joins it"
                InlineRows(
                  s"(values /* rows of ${name}, read at run time */)",
                  FederationShipping.schemaOf(input),
                  0,
                  input.span
                )
              }
        )
        withRegisteredParts(plan, Some(shipper), placeholders = true) { (cut, parts) =>
          val lines = parts
            .zipWithIndex
            .map { (p, i) =>
              s"-- part ${i + 1} on ${p.part.site} (${p.estimate().describe}):\n${UrlRedaction
                  .redact(p.part.sql)}"
            }
          val enginePlan =
            cut match
              case r: Relation =>
                Try(onSite(FederationSplit.engine)(engineSession.explain(r))) match
                  case scala.util.Success(p) =>
                    Some(s"-- engine plan:\n${p}")
                  case scala.util.Failure(e) =>
                    debug(s"Failed to plan the federated statement on the engine: ${e.getMessage}")
                    None
              case _ =>
                None
          val kept = parts
            .map(_.part.site)
            .distinct
            .flatMap { site =>
              val names = localInputsKept(plan, site)
              Option.when(names.nonEmpty)(
                s"-- keeps the rows and join keys of ${names.mkString(", ")} out of ${site}'s " +
                  s"queries (set `${DataBoundary.AcceptLocalRows}: true` on ${site} to send them)"
              )
            }
          withShips(
            (("-- federated: the wvlet engine joins the parts below" +: kept) ++ lines) ++
              enginePlan
          )
        }
    end match

  end explainSites

  /** The engine's plan of a query over OLTP tables, which tells how it reads each of them */
  private def explainKeyedTables(plan: LogicalPlan)(using Context): Option[String] =
    var found = false
    plan.traverse { case TableScan(_, _, _, _, Some(source), _) =>
      found ||= source != activeEngine.name && profileEngineResolver(source).keyedTables.isDefined
    }
    activeEngineSession
      .filter(_ => found)
      .flatMap { session =>
        val (staged, tables) = stageSourceTables(plan)
        try
          staged match
            case r: Relation =>
              Some(s"-- engine plan:\n${session.explain(r)}")
            case _ =>
              None
        finally tables.foreach(t => Try(session.dropTemporary(t)))
      }

  override protected def runsOnEngine(r: Relation)(using context: Context): Boolean =
    super.runsOnEngine(r) && {
      val plan = withModelsInlined(r)
      placementOf(plan) == Placement.Active && !readsOtherConnectors(plan)
    }

  override protected def executeCommand(cmd: Command)(using context: Context): QueryResult =
    cmd match
      case e: ExplainPlan =>
        val result = super.executeCommand(cmd)
        explainFederation(e.child).foreach(printOutput)
        result
      case other =>
        super.executeCommand(other)

  override protected def executeQuery(plan0: LogicalPlan)(using context: Context): QueryResult =
    val mark   = copies.size
    val owners = pinnedInputOwners.size
    if mark == 0 then
      lastCopyTables = Nil
    try
      executeQueryOnSites(plan0)
    finally
      dropCopies(mark)
      pinnedInputOwners.takeInPlace(owners)

  // Whether the query that starts next may run on another connector as a whole
  private var isSoleQuery = false

  override protected def soleQueryStarts(): Unit = isSoleQuery = true

  private def executeQueryOnSites(plan: LogicalPlan)(using context: Context): QueryResult =
    val targets =
      if isSoleQuery then
        moveTargets(plan)
      else
        Nil
    isSoleQuery = false
    if targets.isEmpty then
      executeOnItsSites(plan)
    else
      executeOnAnyOf(plan, targets)

  /** The other connectors that may run the query of the statement with the same rows */
  private def moveTargets(plan: LogicalPlan)(using context: Context): List[ConnectorConfig] =
    val origin                      = activeEngine
    val global                      = context.global
    def groupOf(c: ConnectorConfig) = c
      .properties
      .get(EngineEligibility.SharedTables)
      .map(_.toString.trim)
    val group  = groupOf(origin).filter(_.nonEmpty)
    val others = defaultProfile.connectors.filter(c => c.name != origin.name && groupOf(c) == group)
    // A `use` statement names the engine or the schema, and a sink of the wvlet engine takes more
    // rows than another engine returns
    val isMovable =
      group.isDefined && others.nonEmpty &&
        (origin eq defaultProfile.defaultEngine) && blockConnector.isEmpty &&
        global.chosenSchema.isEmpty && global.chosenCatalog.isEmpty &&
        global.queryPlacement.isEmpty && context.requiredPlacement.isEmpty &&
        recompiler.isDefined && !context.compilationUnit.isEmpty &&
        (finalSink.isEmpty && finalSpool.isEmpty || !WvletEngineSession.isInProcess(origin))
    if !isMovable || !isWholeStatement(plan) || readsModel(plan) ||
      placementOf(plan) != Placement.Active
    then
      Nil
    else
      try
        EngineEligibility
          .of(context.compilationUnit, origin, others)
          .flatMap { v =>
            if !v.isEligible then
              debug(s"The query stays off ${v.connector}: ${v.reasons.mkString("; ")}")
            others.find(_.name == v.connector && v.isEligible)
          }
      catch
        // The query runs where it was written for
        case scala.util.control.NonFatal(e) =>
          warn(context.hideSecrets(s"Can't tell where else a query may run: ${e.getMessage}"))
          Nil

  end moveTargets

  // A selected part of a statement has the span of the whole one, which would run in its place
  private def isWholeStatement(plan: LogicalPlan)(using context: Context): Boolean =
    var isFound = false
    context
      .compilationUnit
      .resolvedPlan
      .traverse { case p: LogicalPlan =>
        isFound ||= p eq plan
      }
    isFound

  // The body of a model stays compiled for the dialect of the origin
  private def readsModel(plan: LogicalPlan): Boolean =
    var isFound = false
    plan.traverse { case _: ModelScan =>
      isFound = true
    }
    isFound

  /**
    * Run a query on the connector that its past runs choose, and when an engine runs out of memory,
    * on the next one. The rows of a query are returned at its end, so no row is sent twice
    */
  private def executeOnAnyOf(plan: LogicalPlan, targets: List[ConnectorConfig])(using
      context: Context
  ): QueryResult =
    val origin  = activeEngine
    val monitor = context.queryProgressMonitor
    val chosen  = monitor
      .history
      .flatMap(EngineRouter(origin, targets).choose(_, System.currentTimeMillis()))

    /** The first of the connectors that takes the query, with what runs it there */
    def firstOf(connectors: List[(ConnectorConfig, String)]): Option[(String, () => QueryResult)] =
      connectors
        .iterator
        .flatMap { (c, why) =>
          if c eq origin then
            Some(c.name -> (() => executeOnItsSites(plan)))
          else
            moveTo(c, plan, why).map(c.name -> _)
        }
        .nextOption()

    // The errors so far by connector, the latest last
    def run(
        name: String,
        body: () => QueryResult,
        errors: List[(String, Throwable, Boolean)]
    ): QueryResult =
      try
        body()
      catch
        case scala.util.control.NonFatal(e) if !isStopped(e) =>
          val failed = errors :+ (name, e, isOutOfMemory(e))
          val tried  = failed.map(_._1).toSet
          val rest   =
            if failed.exists(_._3) then
              origin :: targets
            else
              // A move must not make a query fail
              List(origin)
          val why =
            if failed.last._3 then
              s"${name} ran out of memory"
            else
              s"it failed on ${name}"
          firstOf(rest.filterNot(c => tried.contains(c.name)).map(_ -> why)) match
            case Some((next, again)) =>
              warn(
                context.hideSecrets(s"Running a query again on ${next}, as ${why}: ${e.getMessage}")
              )
              monitor.queryRestarts(
                if failed.last._3 then
                  QueryOutcome.OUT_OF_MEMORY
                else
                  QueryOutcome.FAILED
              )
              run(next, again, failed)
            case None =>
              // The error of the engine that the query was written for tells its author more
              val shown = failed.collectFirst { case (origin.name, error, _) =>
                error
              }
              throw shown.getOrElse(e)

    val (name, body) = firstOf(chosen.toList :+ (origin -> "")).get
    // The access check of another connector's compile replaces the origin's
    val checked = context.global.checkedTableNames
    try run(name, body, Nil)
    finally context.global.setCheckedTables(checked)

  end executeOnAnyOf

  // By the user, or at a limit that holds on every engine
  private def isStopped(e: Throwable): Boolean =
    Thread.currentThread().isInterrupted ||
      Iterator
        .iterate(e)(_.getCause)
        .takeWhile(_ != null)
        .take(20)
        .exists {
          case _: InterruptedException =>
            true
          case w: WvletLangException =>
            w.statusCode == StatusCode.QUERY_CANCELLED ||
            w.statusCode == StatusCode.OPERATION_TIMED_OUT ||
            QueryOutcome.isInputLimit(w.statusCode, Option(w.getMessage))
          case _ =>
            false
        }

  private def isOutOfMemory(e: Throwable): Boolean =
    e match
      case w: WvletLangException =>
        QueryOutcome.isOutOfMemory(w.statusCode, Option(w.getMessage))
      case other =>
        QueryOutcome.isOutOfMemory(StatusCode.UNEXPECTED_STATE, Option(other.getMessage))

  /**
    * What runs the query on another connector, compiled as if that one were in use. None if its
    * engine has no room, or the query doesn't compile there
    */
  private def moveTo(to: ConnectorConfig, plan: LogicalPlan, why: String)(using
      context: Context
  ): Option[() => QueryResult] =
    val monitor = context.queryProgressMonitor
    monitor
      .roomOn(to.name)
      .flatMap { room =>
        var isTaken = false
        try
          val origin   = context.global.checkedTableNames
          val compiled =
            try onConnection(to)(compiledOn(to, plan)).map((_, context.global.checkedTableNames))
            finally context.global.setCheckedTables(origin)
          compiled.map { case ((moved, ctx), checked) =>
            isTaken = true
            () =>
              try
                // Other engines return at most the row limit, so the wvlet engine does too
                finalSink = None
                finalSpool = None
                onConnection(to) {
                  logStatement(s"Running on ${to.name}: ${why}")
                  monitor.queryMoved(to.name, why)
                  context.global.setCheckedTables(checked)
                  executeOnItsSites(moved)(using ctx)
                }
              finally
                context.global.setCheckedTables(origin)
                room.close()
          }
        catch
          case scala.util.control.NonFatal(e) if !isStopped(e) =>
            warn(context.hideSecrets(s"Can't run a query on ${to.name}: ${e.getMessage}"))
            None
        finally
          if !isTaken then
            room.close()
      }

  end moveTo

  private def onConnection[A](to: ConnectorConfig)(body: => A)(using context: Context): A =
    val saved = activeEngine
    try context
        .global
        .keepingConnection {
          connectTo(to, to.catalog, to.schema)
          body
        }
    finally activeEngine = saved

  private def compiledOn(to: ConnectorConfig, plan: LogicalPlan)(using
      context: Context
  ): Option[(LogicalPlan, Context)] = recompiler
    .flatMap { compile =>
      val unit = context.compilationUnit
      compile(unit, unit.sourceFile.getContentAsString, dialectOf(siteOf(to)), context)
    }
    .flatMap { (unit, ctx) =>
      sameStatement(plan, ExecutionPlanner.plan(unit, ctx)).map(
        _ -> ctx.withPinnedModels(context.pinnedModels)
      )
    }

  /** The query of `plan` in the execution plan of its unit that was compiled again */
  private def sameStatement(plan: LogicalPlan, compiled: ExecutionPlan): Option[LogicalPlan] =
    def find(e: Any): Option[LogicalPlan] =
      e match
        case ExecuteQuery(p) if p.span == plan.span && p.getClass == plan.getClass =>
          Some(p)
        case ExecuteSave(s, _) if s.span == plan.span && s.getClass == plan.getClass =>
          Some(s)
        case _: LogicalPlan =>
          None
        case e: ExecutionPlan =>
          e.productIterator.flatMap(find).nextOption()
        case s: Iterable[?] =>
          s.iterator.flatMap(find).nextOption()
        case _ =>
          None
    find(compiled)

  /** The query of a for-loop, which isn't in the execution plan, in a unit compiled again */
  private def sameRelation(plan: LogicalPlan, unit: CompilationUnit): Option[LogicalPlan] =
    val found = List.newBuilder[Relation]
    unit
      .resolvedPlan
      .traverseExpressions {
        case s: SubQueryExpression
            if s.query.span == plan.span && s.query.getClass == plan.getClass =>
          found += s.query
      }
    (found.result(), plan) match
      case (q :: Nil, _) =>
        Some(q)
      case (Nil, l @ Limit(child, _, _)) =>
        sameRelation(child, unit).map(q => l.copy(child = q.asInstanceOf[Relation]))
      case _ =>
        None

  private def executeOnItsSites(plan0: LogicalPlan)(using context: Context): QueryResult =
    remoteQueries.clear()
    val inlined                                                   = withModelsInlined(plan0)
    def inlinedFor(plan: LogicalPlan)(using Context): LogicalPlan =
      if plan eq plan0 then
        inlined
      else
        withModelsInlined(plan)
    onEngineOf(inlined)(
      placementOf(inlined) match
        case Placement.Active =>
          executeOnActive(
            shipPinnedInputs(
              if needsInlined(inlined) then
                inlined
              else
                plan0
            )
          )
        case Placement.Whole(site) =>
          val (plan, ctx) = forDialect(plan0, dialectOf(site))
          logStatement(s"Running on ${site}, which holds every table of the statement")
          onSite(site)(
            executeOnActive(shipPinnedInputs(inlinedFor(plan)(using ctx))(using ctx))(using ctx)
          )
        case Placement.Federated =>
          val (plan, ctx) = forDialect(plan0, DBType.Wvlet)
          executeFederated(shipPinnedInputs(inlinedFor(plan)(using ctx))(using ctx))(using ctx)
    )

  /**
    * The plan with model bodies in place of model scans, so that each table a model reads gets the
    * site of its connector. Inlining would drop a pinned model's `in <connector>`, so the scan of
    * one stays, also inside other models
    */
  private def withModelsInlined(plan: LogicalPlan)(using context: Context): LogicalPlan =
    var hasUnpinned = false
    plan.traverse { case m: ModelScan =>
      hasUnpinned ||= m.connector.isEmpty
    }
    plan match
      case r: Relation if hasUnpinned =>
        GenSQL.expand(r, context.withPinnedModels(PinnedModels.Kept()))
      case other =>
        other

  /**
    * Whether `plan` runs with its models inlined: its tables of other connectors are staged, and
    * the inputs of its pinned models shipped, only where they are seen
    */
  private def needsInlined(plan: LogicalPlan): Boolean =
    readsOtherConnectors(plan) || FederationSplit.hasPinned(plan)

  /** Whether `plan` scans a table of a connector other than the active engine */
  private def readsOtherConnectors(plan: LogicalPlan): Boolean =
    var found = false
    plan.traverse { case TableScan(_, _, _, _, Some(source), _) =>
      found ||= source != activeEngine.name
    }
    found

  private def executeOnActive(plan0: LogicalPlan)(using context: Context): QueryResult =
    withStagedSources(plan0)(executeQueryPlan)

  /** Run `body` on `plan0` with its tables of other connectors staged on the active engine */
  private def withStagedSources(plan0: LogicalPlan)(body: LogicalPlan => QueryResult)(using
      Context
  ): QueryResult =
    val (plan, stagedTables) = stageSourceTables(plan0)
    try body(plan)
    finally dropStaged(stagedTables)
  end withStagedSources

  override protected def executeQueryAllRows(plan: LogicalPlan)(using
      context: Context
  ): QueryResult =
    val savedConfig = config
    config = config.copy(rowLimit = Int.MaxValue)
    try executeQuery(plan)
    finally config = savedConfig

  /**
    * Whether `r` reads only local files, and the active engine (e.g. Trino, Snowflake) can't see
    * them, so the in-process wvlet engine runs it. DuckDB reads them itself
    */
  private def needsLocalEngine(r: Relation): Boolean =
    def isRemotePath(p: String): Boolean = p.startsWith("s3://") || p.startsWith("https://")
    var hasLocalFile                     = false
    var hasNonFileInput                  = false
    r.traverse {
      case f: FileScan =>
        if !isRemotePath(f.filePath) then
          hasLocalFile = true
      case f: FileRef =>
        if !isRemotePath(f.filePath) then
          hasLocalFile = true
      case _: TableRef | _: TableScan | _: TableFunctionCall | _: RawSQL | _: ModelScan =>
        hasNonFileInput = true
    }
    hasLocalFile && !hasNonFileInput && {
      // Check the resolved connector: types without a runtime connector (e.g. -t hive) run on
      // the generic DuckDB fallback, which reads local files itself
      val dbType = activeDBConnector.dbType
      dbType != DBType.DuckDB && dbType != DBType.Generic
    }

  private def executeQueryPlan(plan: LogicalPlan)(using context: Context): QueryResult =
    val summaryTables = List.newBuilder[String]
    try executeQueryPlan(plan, summaryTables += _)
    finally dropStaged(summaryTables.result())

  private def executeQueryPlan(plan: LogicalPlan, createdSummary: String => Unit)(using
      context: Context
  ): QueryResult =
    trace(s"Executing query: ${context.hideSecrets(plan.pp)}")
    workEnv.trace(s"Executing plan: ${context.hideSecrets(plan.pp)}")
    // Execute any embedded flow runs and ad-hoc tool calls first, replacing them with their
    // summary tables
    val rewritten =
      plan match
        case q: Relation =>
          runEmbeddedToolCalls(runEmbeddedFlows(q, createdSummary), createdSummary)
        case other =>
          other
    (rewritten, activeEngineSession) match
      case (q: Relation, Some(session)) =>
        logStatement(s"Executing on the wvlet engine:\n${context.hideSecrets(q.pp)}")
        val spool = finalSpool
        val sink  = finalSink
        finalSpool = None
        finalSink = None
        sending(TestedError.Sent.Engine) {
          (spool, sink) match
            case (_, Some(sink)) =>
              session.executeInto(q, sink)
            case (Some(PlanExecutor.FinalQueryOutput.Spooled(budget, dir)), _) =>
              val rows = session.executeSpooled(q, budget, dir)
              spooledResults += rows
              rows
            case _ =>
              session.execute(q, config.rowLimit, exactTotal = needsExactTotal)
        }
      case (q: Relation, None) =>
        if needsLocalEngine(q) then
          workEnv.info("Auto-switched to the wvlet engine for local file read.")
          val (local, ctx) = forEngine(q)
          return sending(TestedError.Sent.Engine) {
            localEngineSession.execute(local, config.rowLimit, exactTotal = needsExactTotal)(using
              ctx
            )
          }
        val generatedSQL = GenSQL.generateSQLFromRelation(q)
        logStatement(s"Executing SQL:\n${context.hideSecrets(generatedSQL.sql)}")
        debug(s"Executing SQL:\n${context.hideSecrets(generatedSQL.sql)}")
        try
          given monitor: QueryProgressMonitor = context.queryProgressMonitor
          val connector                       = activeDBConnector
          monitor.statementSent(sqlEngine)
          sending(TestedError.Sent.Database) {
            SqlTableRows.query(connector, generatedSQL.sql, config.rowLimit)
          }
        catch
          case e: SQLException =>
            // Preserve existing error shape including the SQL text
            throw StatusCode
              .SYNTAX_ERROR
              .newException(s"${e.getMessage}\n[sql]\n${generatedSQL.sql}", e)
        end try
      case other =>
        QueryResult.empty
    end match

  end executeQueryPlan

end QueryExecutor

object QueryExecutor:
  /** The memory for the rows that an OLTP statement writes, before they go to disk */
  private val keyedRowsBytes = 32L << 20

  /**
    * Wait before running a conflicting block again, for a random time whose bound doubles with each
    * run, so that blocks on the same rows spread out. A cancel ends the wait and the query
    */
  private def waitBeforeRerun(rerun: Int): Unit =
    val boundMicros = 500L << rerun.min(6)
    try
      Thread.sleep(
        java
          .time
          .Duration
          .ofNanos(java.util.concurrent.ThreadLocalRandom.current().nextLong(boundMicros) * 1000L)
      )
    catch
      case _: InterruptedException =>
        throw QueryCancel.cancelled()

  /**
    * Rows a statement may read from a Trino or Snowflake connector into the wvlet engine, unless
    * the connector's profile entry sets `maxRemoteRows` (0 turns the limit off)
    */
  val defaultMaxRemoteRows: Long = 1000000L

  /** Error messages count an input's rows up to this many */
  val countedInputRows: Long = 1000000L
