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

import wvlet.lang.api.v1.query.QueryEngine
import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.InMemoryCatalog
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.Context
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.connector.SqlConnector
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.model.plan.*
import wvlet.lang.runner.connector.SqlConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession

import scala.collection.mutable

/**
  * The cross-platform `ExecutionPlan` interpreter: runs queries, multi-statement scripts, `test`
  * statements, `val` definitions, and `use` switching over [[SqlConnector]] engines (session-backed
  * DuckDB, Trino over REST) on JVM, Node.js, and Native alike. JVM-only plan nodes (save-to files,
  * flows) inherit [[BasePlanExecutor]]'s not-supported error.
  *
  * `use <connector>` switches the execution engine AND the SQL dialect of subsequent statements
  * (SQL is generated at execution time). Unlike the JVM `QueryExecutor`, no live catalog metadata
  * is registered — the thin CLIs compile catalog-free, so the switched engine gets an in-memory
  * catalog carrying its dialect and catalog/schema names.
  *
  * A `wvlet` connector without a host runs queries on the in-process columnar engine
  * ([[WvletEngineSession]]) instead of a SQL engine.
  */
class PlanExecutor(
    connectorProvider: SqlConnectorProvider,
    defaultProfile: Profile,
    workEnv: WorkEnv,
    rowLimit: Int = 40,
    initialEngineSessions: Map[ConnectorConfig, WvletEngineSession] = Map.empty
) extends BasePlanExecutor(workEnv):

  // The engine statements execute on: the profile's default engine until `use <connector>`
  // switches it. Session-level state — one PlanExecutor per session.
  private var activeConfig: ConnectorConfig = defaultProfile.defaultEngine

  private def activeConnector: SqlConnector = connectorProvider.getConnector(activeConfig)

  // The REPL's `rows` command changes it between statements
  private var currentRowLimit: Int = rowLimit

  override protected def displayRowLimit: Int = currentRowLimit

  override protected def executeFinalQuery(plan: LogicalPlan)(using context: Context): QueryResult =
    import PlanExecutor.FinalQueryOutput
    (finalQueryOutput, plan, engineSessionOf(activeConfig)) match
      // A statement with tests reads its rows in memory
      case (FinalQueryOutput.Spooled(budget, dir), q: Relation, Some(session))
          if !needsExactTotal =>
        workEnv.info(s"Executing on the wvlet engine:\n${context.hideSecrets(q.pp)}")
        sending(TestedError.Sent.Engine) {
          val rows = session.withProcedureResults(q)(session.executeSpooled(_, budget, dir))
          spooledResults += rows
          rows
        }
      case (FinalQueryOutput.Streamed, q: Relation, Some(session)) if !needsExactTotal =>
        workEnv.info(s"Executing on the wvlet engine:\n${context.hideSecrets(q.pp)}")
        sending(TestedError.Sent.Engine) {
          val rows = session.withProcedureResults(q)(session.openStream)
          spooledResults += rows
          rows
        }
      case (FinalQueryOutput.Consumed(_), q: Relation, Some(session))
          if !needsExactTotal && holdsFinalRows =>
        workEnv.info(s"Executing on the wvlet engine:\n${context.hideSecrets(q.pp)}")
        sending(TestedError.Sent.Engine) {
          val rows =
            session.withProcedureResults(q)(
              session.executeSpooled(_, BasePlanExecutor.HeldRowsMemoryBytes, None)
            )
          spooledResults += rows
          rows
        }
      case (FinalQueryOutput.Consumed(sink), q: Relation, Some(session)) if !needsExactTotal =>
        workEnv.info(s"Executing on the wvlet engine:\n${context.hideSecrets(q.pp)}")
        sending(TestedError.Sent.Engine) {
          session.withProcedureResults(q)(session.executeInto(_, sink))
        }
      case (FinalQueryOutput.Consumed(_), _, _) if !needsExactTotal =>
        executeQuery(plan)
      case (FinalQueryOutput.Head(n), _, _) if !needsExactTotal =>
        executeQuery(plan, n)
      case _ =>
        executeQueryAllRows(plan)
    end match

  end executeFinalQuery

  /** Set the maximum number of rows a query returns */
  def setRowLimit(limit: Int): PlanExecutor =
    currentRowLimit = limit
    this

  // In-process engine sessions, one per wvlet connector config (tables saved in a session stay
  // visible to later statements). `initialEngineSessions` lets a caller that already compiles
  // against a session's catalog (WvletEmbed) run on that same session
  private val engineSessions = mutable.Map.from(initialEngineSessions)

  // The session of the running transaction block, in place of its connector's
  private var blockSession: Option[(ConnectorConfig, WvletEngineSession)] = None

  private def engineSessionOf(config: ConnectorConfig): Option[WvletEngineSession] =
    if WvletEngineSession.isInProcess(config) then
      blockSession
        .collect {
          case (c, block) if c == config =>
            block
        }
        .orElse(
          Some(engineSessions.getOrElseUpdate(config, WvletEngineSession(config, workEnv.path)))
        )
    else
      None

  // The connector provider (and its cached connections) is owned by the caller
  override def close(): Unit =
    val sessions = engineSessions.values.toSeq
    engineSessions.clear()
    CloseAll(sessions*)

  override protected def stopScriptFunctions(): Unit = engineSessions
    .values
    .foreach(_.stopScriptFunctions())

  override protected def executeQuery(plan: LogicalPlan)(using context: Context): QueryResult =
    executeQuery(plan, currentRowLimit)

  override protected def executeQueryAllRows(plan: LogicalPlan)(using
      context: Context
  ): QueryResult = executeQuery(plan, Int.MaxValue)

  private def executeQuery(plan: LogicalPlan, limit: Int)(using context: Context): QueryResult =
    (plan, engineSessionOf(activeConfig)) match
      case (q: Relation, Some(session)) =>
        workEnv.info(s"Executing on the wvlet engine:\n${context.hideSecrets(q.pp)}")
        sending(TestedError.Sent.Engine) {
          session.withProcedureResults(q)(session.execute(_, limit, exactTotal = needsExactTotal))
        }
      case (q: Relation, None) =>
        val generatedSQL = GenSQL.generateSQLFromRelation(q)
        workEnv.info(s"Executing SQL:\n${context.hideSecrets(generatedSQL.sql)}")
        debug(s"Executing SQL:\n${context.hideSecrets(generatedSQL.sql)}")
        given monitor: QueryProgressMonitor = context.queryProgressMonitor
        monitor.statementSent(QueryEngine.sql(activeConfig.`type`, activeConfig.name))
        sending(TestedError.Sent.Database) {
          TableRows.fromCrossPlatformResult(activeConnector.execute(generatedSQL.sql), limit)
        }
      case _ =>
        QueryResult.empty

  override protected def executeSave(save: Save)(using context: Context): QueryResult =
    engineSessionOf(activeConfig) match
      case Some(session) =>
        session.save(save)
        QueryResult.empty
      case None =>
        super.executeSave(save)

  override protected def executeDDL(ddl: TopLevelStatement)(using context: Context): QueryResult =
    engineSessionOf(activeConfig) match
      case Some(session) =>
        checkDropsOwnTable(ddl, defaultProfile.connectors)
        session.ddl(ddl)
        QueryResult.empty
      case None =>
        super.executeDDL(ddl)

  override protected def executeTransaction(
      block: TransactionBlock
  )(body: () => Boolean)(using context: Context): Unit =
    engineSessionOf(activeConfig) match
      case Some(session) =>
        val config = activeConfig
        session.transaction(block.rollback) { own =>
          blockSession = Some(config -> own)
          try withBlockCatalog(session, own)(body())
          finally blockSession = None
        }
      case None =>
        super.executeTransaction(block)(body)

  override protected def runStatements(sqls: List[String])(using context: Context): Unit =
    if WvletEngineSession.isInProcess(activeConfig) then
      throw WvletEngineSession.sqlNotSupported(sqls)
    sqls.foreach { sql =>
      workEnv.info(s"Executing SQL:\n${context.hideSecrets(sql)}")
      debug(s"Executing SQL:\n${context.hideSecrets(sql)}")
      given monitor: QueryProgressMonitor = context.queryProgressMonitor
      monitor.statementSent(QueryEngine.sql(activeConfig.`type`, activeConfig.name))
      activeConnector.execute(sql)
    }

  override protected def activeDefaultEngine: Option[ConnectorConfig] = Some(activeConfig).filter(
    _ == defaultProfile.defaultEngine
  )

  override protected def columnsOf(table: TableName)(using Context): Option[SchemaType] =
    BuildSourceCatalog
      .SqlTableCatalog(activeConfig, () => activeConnector)
      .findTable(table, "main")
      .map(_.schemaType)

  override protected def activeEngineSession: Option[WvletEngineSession] = engineSessionOf(
    activeConfig
  )

  override protected def activeConnectorName: String = activeConfig.name

  override protected def profileConnectorNames: Seq[String] = defaultProfile.connectors.map(_.name)

  override protected def isProfileConnector(name: String): Boolean = defaultProfile
    .connectors
    .exists(_.name == name)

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
    checkRunsQueries(config)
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
    // Resolve the connector BEFORE committing state, so an unsupported type or connection
    // failure leaves the previous engine fully active
    val engineSession = engineSessionOf(config)
    if engineSession.isEmpty then
      connectorProvider.getConnector(config)
    activeConfig = config
    // Switch the SQL dialect along with the engine: SQL is generated at execution time from
    // context.dbType (= defaultCatalog.dbType), so replacing the default catalog makes every
    // statement after this `use` compile to the new engine's dialect. The thin CLIs run
    // catalog-free, so an in-memory catalog carrying the dialect (and catalog/schema names for
    // qualification) is all the switched engine needs
    val newDBType = DBType.fromString(config.`type`)
    context.global.defaultCatalog = engineSession
      .map(_.catalog)
      .getOrElse(
        InMemoryCatalog(
          catalogName = catalogName.getOrElse(connectorName),
          functions = Nil,
          catalogDBType = newDBType
        )
      )
    context.global.useConnection(config, parts.tail.dropRight(1).headOption, parts.tail.lastOption)
    // Raw SQL and names without a connector prefix now reach this connection
    context.global.defaultConnectionName = Some(config.name)
    workEnv.info(s"Switched to connector: ${connectorName} (dialect: ${newDBType})")
    QueryResult.empty

  end switchConnector

end PlanExecutor

object PlanExecutor:
  /** How the last query of a statement returns its rows */
  enum FinalQueryOutput:
    /** The displayed rows, at most the row limit, as the other queries */
    case Display

    /**
      * All rows, up to `memoryBudgetBytes` in memory and the rest on disk ([[SpooledRows]]), under
      * `directory` or the engine's spill folder
      */
    case Spooled(memoryBudgetBytes: Long, directory: Option[String] = None)

    /** At most `rows` rows */
    case Head(rows: Int)

    /** All rows, pulled from the running query by one reader ([[StreamedRows]]) */
    case Streamed

    /**
      * All rows of an in-process engine query, handed to `sink` while the query runs
      * ([[ConsumedRows]]). Queries on other engines return at most the row limit, as [[Display]]
      */
    case Consumed(sink: ResultSink)
