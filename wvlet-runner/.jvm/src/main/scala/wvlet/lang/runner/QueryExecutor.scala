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

import wvlet.lang.connector.codec.JDBCCodec
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.CodeFormatterConfig
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.codegen.SqlGenerator
import wvlet.lang.compiler.parser.SqlParser
import wvlet.lang.compiler.planner.ExecutionPlanner
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.compiler.transform.ExpressionEvaluator
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.model.DataType.UnresolvedType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*
import wvlet.lang.compiler.connector.QueryResult as XPQueryResult
import wvlet.lang.connector.DBConnector
import wvlet.lang.connector.Connector
import wvlet.lang.runner.activity.ItemStore
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.connector.LocalFileExport
import wvlet.lang.engine.catalog.DataFileFormat
import wvlet.lang.runner.connector.SourceTableStaging
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.engine.catalog.MemTable
import wvlet.lang.engine.catalog.StringRows
import wvlet.lang.runner.engine.WvletEngineConnector
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.json.JSON
import wvlet.uni.log.LogLevel
import wvlet.uni.log.LogSupport
import wvlet.uni.weaver.Weaver
import wvlet.uni.weaver.codec.PrimitiveWeaver.given

import java.sql.SQLException
import scala.collection.immutable.ListMap
import scala.util.Try

case class QueryExecutorConfig(
    rowLimit: Int = 40,
    finalQueryAllRows: Boolean = false,
    taskQueue: Option[TaskQueue] = None,
    itemStore: Option[ItemStore] = None
):
  /** Return every row of a statement's last query; its other queries keep the row limit */
  def withFinalQueryAllRows(b: Boolean): QueryExecutorConfig = copy(finalQueryAllRows = b)

  def withTaskQueue(queue: TaskQueue): QueryExecutorConfig = copy(taskQueue = Some(queue))
  def noTaskQueue(): QueryExecutorConfig                   = copy(taskQueue = None)
  def withItemStore(store: ItemStore): QueryExecutorConfig = copy(itemStore = Some(store))
  def noItemStore(): QueryExecutorConfig                   = copy(itemStore = None)

class QueryExecutor(
    dbConnectorProvider: ConnectorProvider,
    defaultProfile: Profile,
    workEnv: WorkEnv,
    private var config: QueryExecutorConfig = QueryExecutorConfig()
) extends BasePlanExecutor(workEnv):

  override protected def finalQueryAllRows: Boolean = config.finalQueryAllRows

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

  def getConnector(config: ConnectorConfig): Connector = dbConnectorProvider.getConnector(config)

  /** True when the config names a SQL-engine connector (as opposed to a source connector) */
  def isEngineConnector(config: ConnectorConfig): Boolean = dbConnectorProvider.isEngineType(
    config.`type`
  )

  // The engine statements execute on: the profile's default engine until a `use <connector>`
  // statement switches it (#1861 Phase 2). Like the global default catalog/schema this is
  // session-level state: concurrent sessions must use separate QueryExecutor instances, as the
  // server does by building one script runner per client session (ScriptRunnerSessions, #1867)
  private var activeEngine: ConnectorConfig = defaultProfile.defaultEngine

  private def activeDBConnector: DBConnector = dbConnectorProvider.getDBConnector(activeEngine)

  // The active connector: a SQL engine, or the in-process wvlet engine
  private def activeConnector: Connector = dbConnectorProvider.getConnector(activeEngine)

  // The in-process engine session when the active connector is a `wvlet` engine, which runs
  // typed plans directly instead of SQL
  override protected def activeEngineSession: Option[WvletEngineSession] =
    if WvletEngineSession.isInProcess(activeEngine) then
      dbConnectorProvider.getConnector(activeEngine) match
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
    val config = defaultProfile
      .connectors
      .find(WvletEngineSession.isInProcess)
      .getOrElse(Profile.defaultWvletProfile.defaultEngine)
    dbConnectorProvider.getConnector(config) match
      case w: WvletEngineConnector =>
        w.session
      case other =>
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(s"Expected the wvlet engine connector, but got ${other.connectorType}")

  // Resolve a profile connector name to a live connector, for per-stage `on <connector>` in
  // flows and cross-connector staging
  private def profileEngineResolver(name: String): Connector = defaultProfile
    .connectors
    .find(_.name == name)
    .map(dbConnectorProvider.getConnector)
    .getOrElse(
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Connector '${name}' is not defined in profile '${defaultProfile.name}' " +
            s"(available: ${defaultProfile.connectors.map(_.name).mkString(", ")})"
        )
    )

  /**
    * Switch the active connector: `use <connector>[.<catalog>].<schema>`. Subsequent statements
    * plan and execute on the selected connector, and its catalog drives name resolution and the SQL
    * dialect
    */
  override protected def switchConnector(parts: List[String])(using context: Context): QueryResult =
    val connectorName = parts.head
    val config        = defaultProfile
      .connectors
      .find(_.name == connectorName)
      .getOrElse(
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Connector '${connectorName}' is not defined in profile '${defaultProfile.name}' " +
              s"(available: ${defaultProfile.connectors.map(_.name).mkString(", ")})"
          )
      )
    val (catalogName, schemaName) =
      parts.tail match
        case Nil =>
          (config.catalog, config.schema)
        case schema :: Nil =>
          (config.catalog, Some(schema))
        case catalog :: schema :: Nil =>
          (Some(catalog), Some(schema))
        case _ =>
          throw StatusCode
            .SYNTAX_ERROR
            .newException(
              s"Invalid connector reference: ${parts.mkString(".")}. " +
                "Expected format: <connector>, <connector>.<schema>, or <connector>.<catalog>.<schema>"
            )
    val schema  = schemaName.getOrElse("main")
    val catalog = catalogName
      .orElse(WvletEngineSession.defaultCatalogName(config))
      .getOrElse(
        // Without a catalog the switched engine could not drive name resolution or dialect
        // selection, silently leaving the previous engine's catalog active
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Connector '${connectorName}' has no catalog configured. Add \"catalog\" to its " +
              s"profile entry or switch with `use ${connectorName}.<catalog>.<schema>`"
          )
      )
    // Resolve the connector and its catalog BEFORE committing any state, so a connection
    // failure leaves the previous engine fully active
    val newCatalog = ConnectorCatalogs.catalogOf(
      dbConnectorProvider.getConnector(config),
      config,
      catalog,
      schema
    )
    activeEngine = config
    context.global.defaultCatalog = newCatalog
    context.global.defaultSchema = schema
    workEnv.info(s"Switched to connector: ${connectorName}")
    QueryResult.empty

  end switchConnector

  // Every profile connector becomes an activation target under its instance name, delivering
  // stage outputs through its MCP-shaped tools (e.g. activate('slack', tool: 'post_message'))
  private def profileActivationSinks: List[ActivationSink] =
    FlowExecutor.defaultActivationSinks ++
      defaultProfile
        .connectors
        .map(c => ConnectorActivationSink(c.name, () => dbConnectorProvider.getConnector(c)))

  /**
    * Make tables of other connectors (e.g. Slack) referenced by the plan readable as session tables
    * on the active engine, and point the plan at them: typed sources read when the wvlet engine
    * scans them, or copies on a SQL engine
    */
  private def stageSourceTables(plan: LogicalPlan): (LogicalPlan, List[String]) =
    val staged    = scala.collection.mutable.Map.empty[(String, String), String]
    val rewritten = plan.transformUp {
      case t @ TableScan(_, _, _, _, Some(sourceName), _) if sourceName != activeEngine.name =>
        val stagingTable = staged.getOrElseUpdate(
          (sourceName, t.name.name), {
            val source = profileEngineResolver(sourceName)
            // ULID-suffixed so concurrent queries staging the same source never collide;
            // the table is dropped when this query finishes
            val staging =
              s"__wv_src_${sourceName}_${t.name.name}_${wvlet
                  .uni
                  .util
                  .ULID
                  .newULIDString
                  .toLowerCase}"
            val rowCount =
              activeEngineSession match
                case Some(session) =>
                  SourceTableStaging.stageTableOnEngine(
                    source,
                    List(t.name.name),
                    session,
                    staging,
                    t.schema.fields
                  )
                case None =>
                  Some(
                    SourceTableStaging.stageTable(
                      source,
                      List(t.name.name),
                      activeDBConnector,
                      activeEngine.name,
                      staging,
                      t.schema.fields
                    )
                  )
            workEnv.info(
              SourceTableStaging.stagedMessage(s"${sourceName}.${t.name.name}", staging, rowCount)
            )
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
    (rewritten, staged.values.toList)

  end stageSourceTables

  def executeSingleSpec(sourceFolder: String, file: String): QueryResult =
    val compiler = Compiler(
      CompilerOptions(sourceFolders = List(sourceFolder), workEnv = WorkEnv(sourceFolder))
    )
    compiler.compilationUnitsInSourcePaths.find(_.sourceFile.fileName == file) match
      case Some(unit) =>
        val result = compiler.compileSingleUnit(unit)
        executeSingle(unit, result.context)
      case None =>
        throw StatusCode.FILE_NOT_FOUND.newException(s"File not found: ${file}")

  def executeSingle(u: CompilationUnit, rootContext: Context): QueryResult =
    workEnv.info(s"Executing ${u.sourceFile.fileName}")
    val ctx = rootContext.withCompilationUnit(u).newContext(Symbol.NoSymbol)

    // val executionPlan = u.executionPlan // ExecutionPlanner.plan(u, ctx)
    val executionPlan = ExecutionPlanner.plan(u, ctx)
    val result        = execute(executionPlan, ctx)
    workEnv.info(s"Completed ${u.sourceFile.fileName}")
    result

  override protected def executeDDL(ddl: TopLevelStatement)(using context: Context): QueryResult =
    activeEngineSession match
      case Some(session) =>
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
  // `import '<path>' as x` itself, and a remote wvlet server opens databases on its own side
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

  /**
    * The databases imported on the engine that `q` reads, and whether it reads anything else that
    * the active SQL connector would run
    */
  private def engineDatabaseReads(q: Relation)(using context: Context): (Set[String], Boolean) =
    val databases                                             = Set.newBuilder[String]
    var other                                                 = false
    def engineDatabaseOf(parts: List[String]): Option[String] = parts
      .headOption
      .filter(h => parts.size > 1 && context.isEngineDatabase(h))
    q.traverse {
      case t: TableScan =>
        t.name.catalog.filter(_ => t.connectorName.isEmpty).filter(context.isEngineDatabase) match
          case Some(db) =>
            databases += db
          case None =>
            other = true
      case r: TableRef =>
        // Left unresolved when imported earlier in the same unit
        engineDatabaseOf(r.name.fullName.split("\\.").toList) match
          case Some(db) =>
            databases += db
          case None =>
            other = true
      case _: TableFunctionCall | _: RawSQL | _: ModelScan =>
        other = true
    }
    (databases.result(), other)

  override protected def runStatements(sqls: List[String])(using context: Context): Unit =
    if activeEngineSession.isDefined then
      throw WvletEngineSession.sqlNotSupported(sqls)
    sqls.foreach: sql =>
      workEnv.info(s"Executing SQL:\n${UrlRedaction.redact(sql)}")
      debug(s"Executing SQL:\n${UrlRedaction.redact(sql)}")
      given monitor: QueryProgressMonitor = context.queryProgressMonitor
      try
        activeDBConnector.execute(sql)
      catch
        case e: SQLException =>
          throw StatusCode.SYNTAX_ERROR.newException(s"${e.getMessage}\n[sql]\n${sql}", e)

  override protected def executeTransaction(
      block: TransactionBlock
  )(body: () => Boolean)(using context: Context): Unit =
    activeEngineSession match
      case Some(session) =>
        session.transaction(block.rollback)(body())
      case None =>
        super.executeTransaction(block)(body)

  override protected def executeFlow(flow: FlowDef)(using context: Context): QueryResult =
    scala
      .util
      .Using
      .resource(FlowRunStore.forWorkEnv(workEnv)) { store =>
        val flowExecutor = FlowExecutor(
          activeConnector,
          workEnv,
          registry = Some(store),
          engineResolver = Some(profileEngineResolver),
          defaultEngineName = activeEngine.name,
          activationSinks = profileActivationSinks,
          taskQueue = config.taskQueue,
          itemStore = config.itemStore
        )
        flowExecutor.execute(flow)
      }

  override protected def profileConnectorNames: Seq[String] = defaultProfile.connectors.map(_.name)

  override protected def isProfileConnector(name: String): Boolean = defaultProfile
    .connectors
    .exists(_.name == name)

  override protected def executeSave(save: Save)(using context: Context): QueryResult =
    trace(s"Executing save:\n${UrlRedaction.redact(save.pp)}")
    workEnv.trace(s"Executing save: ${UrlRedaction.redact(save.pp)}")
    (save, activeEngineSession) match
      case (_, Some(session)) =>
        session.save(save)
        QueryResult.empty
      case (s: SaveTo, _) if s.isForFile && !context.dbType.supportSaveAsFile =>
        // Engines without local file output (e.g. Trino) hand the rows to the engine's writers
        executeSaveToLocalFile(s)
      case _ =>
        val statements = GenSQL.generateSaveSQL(save, context)
        runStatements(statements)
        QueryResult.empty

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
    val n = LocalFileExport.write(activeDBConnector, baseSQL.sql, targetPath, options)
    workEnv.info(s"Saved ${n} rows to ${targetPath}")
    QueryResult.empty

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
  private def runEmbeddedFlows(q: Relation)(using context: Context): Relation = q
    .transformUp { case rf: RunFlow =>
      val flow       = resolveFlow(rf)
      val connector  = activeConnector
      val flowResult =
        scala
          .util
          .Using
          .resource(FlowRunStore.forWorkEnv(workEnv)) { store =>
            FlowExecutor(
              connector,
              workEnv,
              registry = Some(store),
              engineResolver = Some(profileEngineResolver),
              defaultEngineName = activeEngine.name,
              activationSinks = profileActivationSinks,
              taskQueue = config.taskQueue,
              itemStore = config.itemStore
            ).execute(flow, args = rf.args)
          }

      val summaryTable = s"__wv_flow_run_${flowResult.runId.toLowerCase}"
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
  private def runEmbeddedToolCalls(q: Relation)(using context: Context): Relation =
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

    q.transformUp { case ct: CallTool =>
        val connectorName = ct.connectorName.fullName
        val toolName      = ct.toolName.fullName
        val config        = defaultProfile
          .connectors
          .find(_.name == connectorName)
          .getOrElse(
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"Connector '${connectorName}' is not found in profile '${defaultProfile.name}'",
                ct.sourceLocation(using context)
              )
          )
        val target = dbConnectorProvider.getConnector(config)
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

        val summaryTable = s"__wv_call_${wvlet.uni.util.ULID.newULIDString.toLowerCase}"
        writeSummaryTable(
          summaryTable,
          List("connector", "tool", "status", "content").map(_ -> DataType.StringType),
          List(List(connectorName, toolName, status, content))
        )
        TableRef(DoubleQuotedIdentifier(summaryTable, ct.span), ct.span)
      }
      .asInstanceOf[Relation]

  end runEmbeddedToolCalls

  /**
    * Write a summary table (of `run flow` or a tool call) on the active engine as a temporary
    * table: a temp table on SQL engines, an in-memory table (never in the warehouse) on the wvlet
    * engine. Values are String, Long, or null
    */
  private def writeSummaryTable(
      table: String,
      columns: List[(String, DataType)],
      rows: List[List[Any]]
  )(using context: Context): Unit =
    activeEngineSession match
      case Some(session) =>
        val schema = StringRows.schemaOf(columns)
        val batch  = StringRows.toBatch(schema, rows.map(_.map(v => Option(v).map(_.toString))))
        session.registerTemporary(MemTable(table, schema, Seq(batch)))
      case None =>
        given QueryProgressMonitor = context.queryProgressMonitor
        def lit(v: Any): String    =
          v match
            case null =>
              "null"
            case n: Long =>
              n.toString
            case other =>
              s"'${other.toString.replaceAll("'", "''")}'"
        def sqlType(t: DataType): String =
          t match
            case DataType.LongType =>
              "bigint"
            case _ =>
              "varchar"
        val columnDefs = columns.map((n, t) => s""""${n}" ${sqlType(t)}""").mkString(", ")
        activeDBConnector.execute(s"""create or replace temp table "${table}" (${columnDefs})""")
        if rows.nonEmpty then
          val values = rows.map(_.map(lit).mkString("(", ", ", ")")).mkString(", ")
          activeDBConnector.execute(s"""insert into "${table}" values ${values}""")

  end writeSummaryTable

  override protected def executeQuery(plan0: LogicalPlan)(using context: Context): QueryResult =
    // Tables resolved through a profile connector name must live on the engine active when
    // this query runs (an in-file `use <connector>` earlier in the unit has already switched
    // activeEngine by now) — except source connectors (Slack etc.), whose tables are staged
    // into the active engine below
    val foreignEngines = scala.collection.mutable.Set.empty[String]
    plan0.traverse { case t: TableScan =>
      t.connectorName
        .filter(_ != activeEngine.name)
        // Classified from the config type: instantiating the connector here would open a
        // connection just to reject the query
        .filter(name =>
          defaultProfile
            .connectors
            .find(_.name == name)
            .forall(c => dbConnectorProvider.isEngineType(c.`type`))
        )
        .foreach(foreignEngines += _)
    }
    if foreignEngines.nonEmpty then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"Query references connector(s) ${foreignEngines.mkString(
              ", "
            )} but the active engine is '${activeEngine
              .name}'. Cross-connector queries are not supported yet; run `use ${foreignEngines
              .head}` first to execute on that connector"
        )
    val (plan, stagedTables) = stageSourceTables(plan0)
    try executeQueryPlan(plan)
    finally
      // Staged source tables are per-query scratch space; drop them so persistent engine
      // databases do not accumulate them
      stagedTables.foreach { staging =>
        try
          activeEngineSession match
            case Some(session) =>
              session.dropTemporary(staging)
            case None =>
              activeDBConnector.execute(s"""drop table if exists "${staging}"""")
        catch
          case scala.util.control.NonFatal(e) =>
            debug(s"Failed to drop staging table ${staging}: ${e.getMessage}")
      }
  end executeQuery

  override protected def executeQueryAllRows(plan: LogicalPlan)(using
      context: Context
  ): QueryResult =
    val savedConfig = config
    config = config.copy(rowLimit = Int.MaxValue)
    try executeQuery(plan)
    finally config = savedConfig

  private def executeQueryPlan(plan: LogicalPlan)(using context: Context): QueryResult =
    trace(s"Executing query: ${UrlRedaction.redact(plan.pp)}")
    workEnv.trace(s"Executing plan: ${UrlRedaction.redact(plan.pp)}")
    // Execute any embedded flow runs and ad-hoc tool calls first, replacing them with their
    // summary tables
    val rewritten =
      plan match
        case q: Relation =>
          runEmbeddedToolCalls(runEmbeddedFlows(q))
        case other =>
          other
    (rewritten, activeEngineSession) match
      case (q: Relation, Some(session)) =>
        workEnv.info(s"Executing on the wvlet engine:\n${UrlRedaction.redact(q.pp)}")
        sending(TestedError.Sent.Engine) {
          session.execute(q, config.rowLimit, exactTotal = needsExactTotal)
        }
      case (q: Relation, None) =>
        // A query reading databases imported on the wvlet engine runs there
        val (databases, other) = engineDatabaseReads(q)
        if databases.nonEmpty then
          if other then
            throw StatusCode
              .NOT_IMPLEMENTED
              .newException(
                s"${databases.mkString(", ")} imported on the wvlet engine can't be read with " +
                  s"tables of '${activeEngine.name}' in one query yet: read them in a query of " +
                  "their own, or switch to the wvlet engine with use connector <name>"
              )
          workEnv.info(s"Reading ${databases.mkString(", ")} on the wvlet engine")
          return localEngineSession.execute(q, config.rowLimit, exactTotal = needsExactTotal)
        // A query reading only local files runs on the in-process wvlet engine when the active
        // engine (e.g. Trino, Snowflake) can't see local files. DuckDB reads them itself
        def isRemotePath(p: String): Boolean = p.startsWith("s3://") || p.startsWith("https://")
        def readsOnlyLocalFiles(r: Relation): Boolean =
          var hasLocalFile    = false
          var hasNonFileInput = false
          r.traverse {
            case f: FileScan =>
              if !isRemotePath(f.filePath) then
                hasLocalFile = true
            case f: FileRef =>
              if !isRemotePath(f.filePath) then
                hasLocalFile = true
            case _: TableRef | _: TableFunctionCall | _: RawSQL | _: ModelScan =>
              hasNonFileInput = true
          }
          hasLocalFile && !hasNonFileInput

        // Check the resolved connector: types without a runtime connector (e.g. -t hive) run on
        // the generic DuckDB fallback, which reads local files itself
        val engineDBType          = activeDBConnector.dbType
        val engineReadsLocalFiles = engineDBType == DBType.DuckDB || engineDBType == DBType.Generic
        if !engineReadsLocalFiles && readsOnlyLocalFiles(q) then
          workEnv.info("Auto-switched to the wvlet engine for local file read.")
          return localEngineSession.execute(q, config.rowLimit, exactTotal = needsExactTotal)
        val generatedSQL = GenSQL.generateSQLFromRelation(q)
        workEnv.info(s"Executing SQL:\n${UrlRedaction.redact(generatedSQL.sql)}")
        debug(s"Executing SQL:\n${UrlRedaction.redact(generatedSQL.sql)}")
        try
          given monitor: QueryProgressMonitor = context.queryProgressMonitor
          val connector                       = activeDBConnector

          val result =
            connector.sqlConnector match
              case Some(sc) =>
                // Engines that execute over HTTP instead of JDBC (Trino) return rows as
                // `Seq[Option[String]]` per column — no JDBC ResultSet, no `JDBCCodec`. DuckDB
                // deliberately stays on the JDBC branch below even though it has a stateful
                // `asSqlConnector` view: the cross-platform rows are varchar-coerced, and the
                // JDBC path preserves typed values for `test _.rows` assertions and the web UI.
                TableRows.fromCrossPlatformResult(sc.execute(generatedSQL.sql), config.rowLimit)
              case None =>
                sending(TestedError.Sent.Database) {
                  connector.runQuery(generatedSQL.sql) { rs =>
                    val metadata = rs.getMetaData
                    val fields   =
                      for i <- 1 to metadata.getColumnCount
                      yield NamedType(
                        Name.termName(metadata.getColumnName(i)),
                        Try(DataType.parse(metadata.getColumnTypeName(i))).getOrElse {
                          UnresolvedType(metadata.getColumnTypeName(i))
                        }
                      )
                    val outputType = SchemaType(None, Name.NoTypeName, fields.toList)
                    trace(outputType)

                    val codec    = JDBCCodec(rs)
                    val rowCodec = summon[Weaver[ListMap[String, Any]]]
                    var rowCount = 0
                    val it       = codec.mapMsgPackMapRows { msgpack =>
                      if rowCount <= config.rowLimit then
                        rowCodec.unweave(msgpack)
                      else
                        null
                    }

                    val rows = Seq.newBuilder[ListMap[String, Any]]
                    while it.hasNext do
                      val row = it.next()
                      rowCount += 1
                      if row != null && rowCount <= config.rowLimit then
                        rows += row

                    TableRows(outputType, rows.result(), rowCount, valueSource = ValueSource.Jdbc)
                  }
                }
          result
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
