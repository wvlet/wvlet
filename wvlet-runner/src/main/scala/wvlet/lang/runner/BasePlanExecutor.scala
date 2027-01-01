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

import wvlet.lang.access.AccessControl
import wvlet.lang.access.Grant
import wvlet.lang.api.LinePosition
import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.analyzer.AccessCheck
import wvlet.lang.compiler.analyzer.QualifyTableNames
import wvlet.lang.compiler.analyzer.EngineFunctionValidator
import wvlet.lang.compiler.analyzer.GroupedRows
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.CodeFormatterConfig
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.codegen.SqlGenerator
import wvlet.lang.engine.dispatch.QueryTemplates
import wvlet.lang.compiler.parser.SqlParser
import wvlet.lang.compiler.planner.ExecutionPlanner
import wvlet.lang.compiler.query.QuerySelector
import wvlet.lang.compiler.typer.Typer
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.LongLiteral
import wvlet.lang.model.expr.SubQueryExpression
import wvlet.lang.model.plan.*
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.log.LogSupport
import scala.util.control.NonFatal

/**
  * The engine-agnostic `ExecutionPlan` interpreter shared by every platform: walks the plan, tracks
  * the last query result, evaluates `test` statements via [[TestEvaluator]], `val` definitions, and
  * the engine-independent commands. How SQL actually reaches an engine is left to subclasses
  * through [[executeQuery]] / [[runStatements]]; JVM-only plan nodes (save-to files, flows) default
  * to a clear not-supported error and are overridden by the JVM `QueryExecutor`. (The walk and
  * command handling moved verbatim from `QueryExecutor`.)
  */
abstract class BasePlanExecutor(val workEnv: WorkEnv, protected val defaultProfile: Profile)
    extends LogSupport
    with AutoCloseable:

  /** Run the compiled SQL of a query plan on the active engine and materialize the result. */
  protected def executeQuery(plan: LogicalPlan)(using Context): QueryResult

  /**
    * Run a query and materialize every row, ignoring the display row limit. Used where the result
    * drives execution (for-loop query iterables) rather than being shown to the user
    */
  protected def executeQueryAllRows(plan: LogicalPlan)(using Context): QueryResult

  /** Run side-effecting SQL statements (DDL, execute commands) on the active engine. */
  protected def runStatements(sqls: List[String])(using Context): Unit

  /** The in-process wvlet engine session, when the active connector is the wvlet engine */
  protected def activeEngineSession: Option[WvletEngineSession]

  /**
    * Runs `body` with `plan` typed by the tables that the engine session has now. A script compiles
    * before it opens a database, so its statements may read tables that were unknown then
    */
  private def withOpenedTables[P <: LogicalPlan, A](plan: P)(body: P => A)(using
      context: Context
  ): A =
    val readsUnknown = EngineFunctionValidator.readsUnknownTable(plan)
    var readsModel   = false
    var unknownModel = false
    plan.traverse { case m: ModelScan =>
      readsModel = true
      unknownModel ||= !m.schema.isResolved && m.connector.isEmpty
    }
    activeEngineSession match
      case Some(session) if readsUnknown || readsModel =>
        val global   = context.global
        val compiled = global.defaultCatalog
        val opened   = session.catalog
        global.defaultCatalog = opened
        try
          if readsUnknown then
            // The columns of a model over such a table are known once its body is in place
            val inlined =
              plan match
                case r: Relation if unknownModel =>
                  AccessCheck.checkAtRun(r)
                  GenSQL.expand(r, context.withPinnedModels(PinnedModels.Kept()))
                case other =>
                  other
            val typed = Typer.retype(inlined).asInstanceOf[P]
            AccessCheck.checkAtRun(typed)
            if !EngineFunctionValidator.readsUnknownTable(typed) then
              EngineFunctionValidator.validateAtRun(typed)
            body(typed)
          else
            body(plan)
        finally
          // A flow that the statement ran may have switched to another connector
          if global.defaultCatalog eq opened then
            global.defaultCatalog = compiled
      case _ =>
        body(plan)

  end withOpenedTables

  private def queryAllRows(plan: LogicalPlan)(using Context): QueryResult =
    withOpenedTables(plan)(executeQueryAllRows)

  /** Whether the active profile defines a connector named `name` */
  protected def isProfileConnector(name: String): Boolean = connectorConfig(name).isDefined

  protected def connectorConfig(name: String): Option[ConnectorConfig] = defaultProfile
    .connectors
    .find(_.name == name)

  /** The settings of a connector that a query names */
  protected def requiredConnectorConfig(name: String): ConnectorConfig = connectorConfig(name)
    .getOrElse(
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Connector '${name}' is not defined in profile '${defaultProfile.name}' " +
            s"(available: ${profileConnectorNames.mkString(", ")})"
        )
    )

  /** The name of the connector that statements run on now */
  protected def activeConnectorName: String

  /** The connector names of the active profile */
  protected def profileConnectorNames: Seq[String] = defaultProfile.connectors.map(_.name)

  /** Switch to the profile connector `parts.head`, then to its `[catalog.]schema` in the rest */
  private def switchConnector(parts: List[String])(using Context): QueryResult =
    val config = requiredConnectorConfig(parts.head)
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
    connectTo(config, catalogName, schemaName, parts.tail)
    workEnv.info(s"Switched to connector: ${config.name} (dialect: ${config.dbType})")
    QueryResult.empty

  /**
    * Makes `config` the active connection, with what a `use` statement wrote after its name. A
    * failure must leave the previous connection fully active
    */
  protected def connectTo(
      config: ConnectorConfig,
      catalogName: Option[String],
      schemaName: Option[String],
      written: List[String] = Nil
  )(using Context): Unit

  /** Sets what the compiler reads of the active connection, once it is open */
  protected def useCatalog(config: ConnectorConfig, catalog: Catalog, written: List[String])(using
      context: Context
  ): Unit =
    // The catalog also decides the dialect of the statements after this one
    context.global.defaultCatalog = catalog
    context.global.useConnection(config, written.dropRight(1).headOption, written.lastOption)
    // Raw SQL and names without a connector prefix now reach this connection
    context.global.defaultConnectionName = Some(config.name)

  /** Fails for a connector that runs no query: a catalog, whose tables the wvlet engine reads */
  protected def checkRunsQueries(c: ConnectorConfig): Unit =
    if c.isHostedCatalog then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"${c.name} is a catalog, which runs no queries: name its tables as " +
            s"${c.name}.<schema>.<table>, from any connector"
        )

  /** Handle `use connector <connector>[.<catalog>].<schema>`. */
  protected def executeUseConnector(u: UseConnector)(using Context): QueryResult = switchConnector(
    u.connector.fullName.split("\\.").toList
  )

  /**
    * Change the access policy for `grant` or `revoke`. The access check qualified the object and
    * required `ownership` on it, so this changes exactly what it checked
    */
  protected def executePrivilegeCommand(p: PrivilegeCommand)(using context: Context): QueryResult =
    val g   = context.global
    val obj = p
      .target
      .getOrElse {
        if !g.isAccessControlled then
          throw AccessControl.noPolicyError
        throw StatusCode
          .INTERNAL_ERROR
          .newException(s"The access check did not qualify ${p.objectKind} ${p.objectName}")
      }
    val grants = p.privileges.map(Grant(_, obj, p.grantee))
    p match
      case _: GrantPrivileges =>
        g.accessControl.grantAll(grants)
        g.accessAudit.changed(g.principal, isGrant = true, grants)
      case _: RevokePrivileges =>
        g.accessControl.revokeAll(grants)
        g.accessAudit.changed(g.principal, isGrant = false, grants)
    QueryResult.empty

  /**
    * Handle `use schema <name>`, and the shorthand `use <name>`: a device (`gpu`, `cpu`) on the
    * wvlet engine, an imported database, a profile connector, or else a schema. A shorthand naming
    * more than one of the first three is an error listing the explicit forms
    */
  protected def executeUseSchema(u: UseSchema)(using context: Context): QueryResult =
    val fullName  = u.schema.fullName
    val parts     = fullName.split("\\.").toList
    val name      = parts.head
    val single    = parts.size == 1
    val session   = activeEngineSession
    val device    = !u.explicit && single && session.isDefined && WvletEngineSession.isDevice(name)
    val database  = !u.explicit && single && session.exists(_.isImported(name))
    val connector = !u.explicit && isProfileConnector(name)
    val forms     = List(
      device    -> s"use device ${name}",
      database  -> s"use database ${name}",
      connector -> s"use connector ${fullName}"
    ).collect { case (true, form) =>
      form
    }
    if forms.size > 1 then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"use ${fullName} is ambiguous: write ${forms.mkString(", ")}, or use schema ${fullName}",
          u.sourceLocation
        )
    if device then
      switchDevice(name)
    else if !u.explicit && single && session.exists(_.useDatabase(name)) then
      context.global.useDatabase()
      workEnv.info(s"Switched to database: ${name}")
      QueryResult.empty
    else if connector then
      switchConnector(parts)
    else
      parts match
        case schema :: Nil =>
          context.global.useSchema(schema)
        case catalog :: schema :: Nil =>
          // Only the schema switches: switching the catalog needs more handling
          context.global.useSchema(schema)
        case _ =>
          throw StatusCode
            .SYNTAX_ERROR
            .newException(
              s"Invalid schema name: ${fullName}. Expected format: <schema_name> or <catalog_name>.<schema_name>",
              u.sourceLocation
            )
      workEnv.info(s"Switched to schema: ${context.global.defaultSchema}")
      QueryResult.empty

  end executeUseSchema

  /** Handle `use database <name>`: an imported database, or the connector's own */
  protected def executeUseDatabase(u: UseDatabase)(using context: Context): QueryResult =
    val name = u.name.leafName
    activeEngineSession match
      case None =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"use database ${name} runs only on the wvlet engine, with a database imported by " +
              s"import database '<path>' as ${name}",
            u.sourceLocation
          )
      case Some(s) if s.useDatabase(name, explicit = true) =>
        context.global.useDatabase()
        workEnv.info(s"Switched to database: ${name}")
        QueryResult.empty
      case Some(_) =>
        throw StatusCode
          .CATALOG_NOT_FOUND
          .newException(
            s"Database ${name} is not imported: import it first with import database '<path>' as ${name}",
            u.sourceLocation
          )

  /**
    * Handle `use device gpu|cpu`, and `use device auto|local|cluster` for a process with a cluster
    */
  protected def executeUseDevice(u: UseDevice)(using context: Context): QueryResult =
    val device    = u.device.leafName.toLowerCase
    val placement = QueryPlacement.of(device)
    if placement.isEmpty && !WvletEngineSession.isDevice(device) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Unknown device ${u.device.leafName}: write use device gpu, cpu, auto, local, or " +
            "cluster",
          u.sourceLocation
        )
    if activeEngineSession.isEmpty then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(s"use device ${device} runs only on the wvlet engine", u.sourceLocation)
    placement match
      case Some(p) =>
        if p == QueryPlacement.Cluster && !activeEngineSession.exists(_.hasCluster) then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              "This session has no cluster: send the query to a server started with " +
                "wvlet server --cluster-port",
              u.sourceLocation
            )
        // Not in the engine session, which the sessions of a server share
        context.global.queryPlacement = placement
        workEnv.info(s"Switched where queries run: ${p.label}")
        QueryResult.empty
      case None =>
        switchDevice(device)

  end executeUseDevice

  private def switchDevice(device: String)(using context: Context): QueryResult =
    // Switch before logging: info doesn't evaluate its message below the INFO level
    val switched = activeEngineSession.get.useDevice(device)
    val global   = context.global
    // The latest choice wins: a session on the cluster doesn't use the GPU
    if device != WvletEngineSession.CpuDevice &&
      global.queryPlacement.contains(QueryPlacement.Cluster)
    then
      global.queryPlacement = None
    workEnv.info(switched)
    QueryResult.empty

  protected def executeSave(save: Save)(using Context): QueryResult =
    throw notSupported("save statements")

  /**
    * The statement with the values of its interpolated names, such as of a loop variable. The
    * access check couldn't see them before, so the statement to run is checked by its real names
    */
  protected def withKnownNames[P <: LogicalPlan](statement: P)(using Context): P =
    if !GenSQL.hasUnboundName(statement) then
      statement
    else
      val bound = QualifyTableNames.atRun(GenSQL.bindNames(statement))
      if GenSQL.hasUnboundName(bound) then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            "Can't tell a name in this statement: its parts must be constants, vals, or loop variables",
            statement.sourceLocation
          )
      AccessCheck.checkNamesAtRun(bound)
      bound.asInstanceOf[P]

  private def checkDatabaseAlias(ddl: TopLevelStatement)(using ctx: Context): Unit =
    val alias =
      ddl match
        case a: AttachDatabase =>
          Some(a.alias)
        // A server refuses every name that is taken with the same message
        case c: CreateDatabase if !ctx.global.sharesDatabases =>
          Some(c.alias)
        case _ =>
          None
    alias
      .filter(a => profileConnectorNames.exists(_.equalsIgnoreCase(a.leafName)))
      .foreach { a =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"${a.leafName} can't be a database alias: it names a connector of the profile, " +
              "so the database's tables would be unreachable. Choose another alias with as <alias>",
            ddl.sourceLocation
          )
      }

  /**
    * Fail when `ddl`, run by the active in-process engine, drops a table of another connector. The
    * engine doesn't know that table, so `if exists` would hide that it is kept
    */
  protected def checkDropsOwnTable(ddl: TopLevelStatement, connectors: Seq[ConnectorConfig])(using
      Context
  ): Unit =
    ddl match
      case d: DropTable =>
        val parts = d.table.fullName.split("\\.").toList
        connectors
          .filter(c => parts.size > 2 && !c.isHostedCatalog)
          .filter(c => c.name == parts.head && c.name != activeConnectorName)
          .foreach { c =>
            throw StatusCode
              .NOT_IMPLEMENTED
              .newException(
                s"${d.table.fullName} is a table of connector ${c.name}: run `use connector ${c
                    .name}` before dropping it",
                d.sourceLocation
              )
          }
      case _ =>

  /** Run a catalog statement (create/drop schema or table, truncate) as SQL on the engine */
  protected def executeDDL(ddl: TopLevelStatement)(using ctx: Context): QueryResult =
    val statements = GenSQL.generateDDLSQL(ddl, ctx)
    runStatements(statements)
    QueryResult.empty

  protected def executeFlow(flow: FlowDef)(using Context): QueryResult =
    throw notSupported("flow execution")

  /**
    * Run `body` as one transaction (`transaction { … }`): it returns whether to commit, false when
    * a test in the block failed. An error in `body` discards the transaction
    */
  protected def executeTransaction(block: TransactionBlock)(body: () => Boolean)(using
      Context
  ): Unit =
    // SQL connectors run each statement on a connection of its own, which can't hold a transaction
    throw StatusCode
      .NOT_IMPLEMENTED
      .newException(
        "transaction { ... } runs on the wvlet engine with an L-Store database: for DuckDB or " +
          "Snowflake, compile it to SQL (BEGIN TRANSACTION ... COMMIT)",
        block.sourceLocation
      )

  /**
    * Run `body` of a transaction block of `session` with names resolving in the catalog of `block`,
    * the block's own session, which has the tables it stages
    */
  protected def withBlockCatalog[A](session: WvletEngineSession, block: WvletEngineSession)(
      body: => A
  )(using context: Context): A =
    val global = context.global
    if global.defaultCatalog eq session.catalog then
      global.defaultCatalog = block.catalog
    try body
    finally
      if global.defaultCatalog eq block.catalog then
        global.defaultCatalog = session.catalog

  /**
    * Called for each result as it is produced, in execution order and including those of debug
    * blocks, so that a caller sees the results before a statement that fails
    */
  protected def onResult(result: QueryResult): Unit = ()

  /** Show the text of a command that prints instead of returning a result (`explain`, `show`) */
  protected def printOutput(text: String): Unit = println(text)

  protected def notSupported(what: String): Exception = StatusCode
    .NOT_IMPLEMENTED
    .newException(s"${what} are not supported by this runner; use the JVM wvlet CLI instead")

  /**
    * Run the statement of `u` that `querySelection` picks at `linePosition`, e.g., the query
    * fragment above the cursor for the REPL's describe and subquery-run key chords
    */
  def executeSelectedStatement(
      u: CompilationUnit,
      querySelection: QuerySelection,
      linePosition: LinePosition,
      rootContext: Context
  ): QueryResult =
    workEnv.info(s"Executing ${u.sourceFile.fileName} (${linePosition}, ${querySelection})")
    val ctx       = rootContext.withCompilationUnit(u).newContext(Symbol.NoSymbol)
    val selection = Some((querySelection, linePosition))
    val saved     = selected
    selected = selection
    val result =
      try
        val executionPlan = executionPlanOf(u, selection)(using ctx)
        readingBuiltModels(ctx)(execute(executionPlan, ctx))
      finally
        selected = saved

    workEnv.info(s"Completed ${u.sourceFile.fileName}")
    result

  end executeSelectedStatement

  private var selected: Option[(QuerySelection, LinePosition)] = None

  /** What [[executeSelectedStatement]] runs of its unit, None for a whole unit */
  protected def runningSelection: Option[(QuerySelection, LinePosition)] = selected

  /** The plan that runs the selected part of `unit`, or all of it */
  protected def executionPlanOf(
      unit: CompilationUnit,
      selection: Option[(QuerySelection, LinePosition)]
  )(using context: Context): ExecutionPlan =
    selection match
      case Some((querySelection, linePosition)) =>
        val target = QuerySelector.selectQuery(unit, linePosition, querySelection)
        trace(context.hideSecrets(s"Selected statement: ${target}, ${querySelection}"))
        ExecutionPlanner.plan(unit, target)
      case None =>
        ExecutionPlanner.plan(unit, context)

  private var readsBuiltModels = false

  /**
    * Read the tables of the models that `wvlet build` persisted instead of running their queries
    * again, and tell which on stderr. For a CLI: the default is to run every model's query
    */
  def setReadsBuiltModels(enabled: Boolean): this.type =
    readsBuiltModels = enabled
    this

  /** The connector that statements run on, when it is the profile's default engine */
  protected def activeDefaultEngine: Option[ConnectorConfig]

  /** The columns of a table of the active SQL engine, None when it has no such table */
  protected def columnsOf(table: TableName)(using Context): Option[SchemaType]

  private def readingBuiltModels[A](context: Context)(body: => A): A =
    val global = context.global
    val engine = activeDefaultEngine.filter(_ => readsBuiltModels)
    engine match
      case None =>
        body
      case Some(config) =>
        // `use` may have switched to another engine meanwhile, which has none of the tables
        val reader = BuiltModelReader(
          config,
          context,
          table => activeDefaultEngine.flatMap(_ => builtTable(config, table)(using context)),
          activeEngineSession.map(_.catalog)
        )
        global.builtModelOf =
          (scan, symbol, connector) =>
            if activeDefaultEngine.isDefined && connector.forall(_ == config.name) then
              reader.relationFor(scan, symbol)
            else
              None
        try
          body
        finally
          global.builtModelOf = (_, _, _) => None
          try
            reader.notice(System.currentTimeMillis()).foreach(Console.err.println)
          catch
            case NonFatal(e) =>
              debug(s"Can't tell the built tables that were read: ${e.getMessage}")

  private def builtTable(engine: ConnectorConfig, table: TableName)(using
      Context
  ): Option[BuiltTable] =
    activeEngineSession match
      case Some(session) =>
        session.builtTable(table.fullName)
      case None if engine.dbType == DBType.DuckDB =>
        // A database file tells the time of its last write only, and one in memory has no build
        engine
          .properties
          .get("path")
          .map(_.toString)
          .filter(SourceIO.existsFile)
          .flatMap { path =>
            val writtenAt = SourceIO.lastUpdatedAt(path) max SourceIO.lastUpdatedAt(s"${path}.wal")
            columnsOf(table).map(BuiltTable(_, builtBeforeMillis = Some(writtenAt)))
          }
      case None =>
        None

  private var executing = false

  // Whether the statement being executed reads its results' row counts (`test _.size`)
  private var countsRows = false

  /** Whether query results must count all their rows, instead of stopping early */
  protected def needsExactTotal: Boolean = countsRows

  // The query whose result is printed in full (`run --format csv`), in the statement being executed
  private var finalQuery: Option[ExecuteQuery] = None

  private var currentFinalQueryOutput: PlanExecutor.FinalQueryOutput =
    PlanExecutor.FinalQueryOutput.Display

  /** How the last query of a statement returns its rows */
  protected def finalQueryOutput: PlanExecutor.FinalQueryOutput = currentFinalQueryOutput

  private var previewsGroups = false

  /** Whether [[setGroupPreview]] is on */
  def isGroupPreview: Boolean = previewsGroups

  /**
    * Show any value of each column for a query that ends in a `group by`, instead of the rows of
    * each group. For a CLI that only prints the result
    */
  def setGroupPreview(enabled: Boolean): this.type =
    previewsGroups = enabled
    this

  /** Set how the last query of a statement returns its rows */
  def setFinalQueryOutput(output: PlanExecutor.FinalQueryOutput): this.type =
    currentFinalQueryOutput = output
    this

  private var holding = false

  /**
    * Whether the final query's rows must be kept as [[SpooledRows]] instead of going to the
    * caller's [[ResultSink]] now: the running transaction block may still conflict and run again,
    * and a running loop may have a next iteration, whose rows are the result instead. The sink gets
    * the last ones once the outermost block or loop ended
    */
  protected def holdsFinalRows: Boolean = holding

  /** Spooled and streamed results not handed over by [[takeSpooled]] yet */
  protected val spooledResults = scala
    .collection
    .mutable
    .ListBuffer
    .empty[QueryResult & AutoCloseable]

  /**
    * The spooled and streamed results since the last call, also those of a statement that failed
    */
  def takeSpooled(): List[QueryResult & AutoCloseable] =
    val l = spooledResults.toList
    spooledResults.clear()
    l

  /** Whether the last query of a statement returns every row, instead of the displayed ones */
  protected def finalQueryAllRows: Boolean =
    finalQueryOutput != PlanExecutor.FinalQueryOutput.Display

  /** Execute the final query of a statement when [[finalQueryAllRows]] */
  protected def executeFinalQuery(plan: LogicalPlan)(using Context): QueryResult =
    executeQueryAllRows(plan)

  /** The last query of `e`, which is not one of its debug blocks */
  private def lastQuery(e: ExecutionPlan): Option[ExecuteQuery] =
    e match
      case q: ExecuteQuery =>
        Some(q)
      case ExecuteSave(_, q) =>
        lastQuery(q)
      case ExecuteFor(_, body) =>
        lastQuery(body)
      case ExecuteTransaction(_, body) =>
        lastQuery(body)
      case ExecuteTasks(tasks) =>
        tasks.reverseIterator.flatMap(lastQuery).nextOption()
      case _ =>
        None

  // The query of `e` when it is the last thing `e` does and no earlier query returns rows
  private def closingQuery(e: ExecutionPlan): Option[ExecuteQuery] =
    def returnsNothing(e: ExecutionPlan): Boolean =
      e match
        case ExecuteTasks(tasks) =>
          tasks.forall(returnsNothing)
        case ExecuteNothing | _: ExecuteValDef | _: ExecuteCommand | _: ExecuteDDL =>
          true
        case _ =>
          false
    e match
      case q: ExecuteQuery =>
        Some(q)
      case ExecuteTasks(tasks) =>
        tasks.filterNot(_ == ExecuteNothing) match
          case before :+ last if before.forall(returnsNothing) =>
            closingQuery(last)
          case _ =>
            None
      case _ =>
        None

  /** The query that runs next is all that its script does, and nothing reads its rows later */
  protected def soleQueryStarts(): Unit = {}

  private def reportTemplate(
      query: LogicalPlan,
      write: Option[String] = None,
      isRun: Boolean = true
  )(using ctx: Context): Unit =
    val monitor = ctx.queryProgressMonitor
    for
      scope <- monitor.templateScope
      q     <- Some(query).collect { case r: Relation =>
        r
      }
    do
      try
        val (template, features) = QueryTemplates.of(
          GenSQL.expand(q, ctx.withPinnedModels(PinnedModels.Inlined)),
          scope,
          write
        )
        monitor.templateFound(template, features, isRun)
      catch
        // The query runs, or fails, without it
        case e @ (NonFatal(_) | _: StackOverflowError) =>
          debug(ctx.hideSecrets(s"No template for the query: ${e.getMessage}"))

  // The save of `e` when it does nothing else, so that running `e` again repeats only the save
  private def onlySave(e: ExecutionPlan): Option[Save] = onlyTask(e).collect {
    case ExecuteSave(save, before) if doesNothing(before) =>
      save
  }

  // The query of `e` when it does nothing else, so that the time of `e` is the query's
  private def onlyQuery(e: ExecutionPlan): Option[ExecuteQuery] = onlyTask(e).collect {
    case q: ExecuteQuery =>
      q
  }

  private def doesNothing(e: ExecutionPlan): Boolean =
    e match
      case ExecuteTasks(tasks) =>
        tasks.forall(doesNothing)
      case other =>
        other == ExecuteNothing

  private def onlyTask(e: ExecutionPlan): Option[ExecutionPlan] =
    e match
      case ExecuteTasks(tasks) =>
        tasks.filterNot(doesNothing) match
          case List(one) =>
            onlyTask(one)
          case _ =>
            None
      case one =>
        Some(one)

  /** The rows of a query result that are displayed and returned */
  protected def displayRowLimit: Int

  /**
    * The queries of `e` whose rows its tests read (`_.rows`, `_.json`), and so need every row. A
    * test reads the query executed last before it. Debug blocks are executed as plans of their own
    */
  private def testedQueries(e: ExecutionPlan): List[ExecuteQuery] =
    var last: Option[ExecuteQuery]   = None
    val found                        = List.newBuilder[ExecuteQuery]
    def iter(e: ExecutionPlan): Unit =
      e match
        case q: ExecuteQuery =>
          last = Some(q)
        case ExecuteTest(t) if TestEvaluator.readsRows(t) =>
          found ++= last
        case ExecuteSave(_, q) =>
          iter(q)
        case ExecuteFor(_, body) =>
          iter(body)
        case ExecuteTransaction(_, body) =>
          iter(body)
        case ExecuteTasks(tasks) =>
          tasks.foreach(iter)
        case _ =>
    iter(e)
    found.result()

  /**
    * The queries of `e` that a test expects to fail: those executed last before an `_.error` test.
    * A query that is saved is none, as there is nothing to save when it fails, and neither is a
    * part of a statement
    */
  private def expectedToFail(e: ExecutionPlan): List[ExecuteQuery] =
    var last: Option[ExecuteQuery]   = None
    val found                        = List.newBuilder[ExecuteQuery]
    def iter(e: ExecutionPlan): Unit =
      e match
        case q: ExecuteQuery =>
          // The relation before a test in the middle runs without its surroundings (e.g. `with`),
          // so it may fail when the statement doesn't
          last = Some(q).filter(_.plan.isInstanceOf[Query])
        case ExecuteTest(t) =>
          if TestEvaluator.readsError(t) then
            found ++= last
        case ExecuteFor(_, body) =>
          last = None
          iter(body)
          last = None
        case ExecuteTransaction(_, body) =>
          last = None
          iter(body)
          last = None
        case ExecuteTasks(tasks) =>
          tasks.foreach(iter)
        case ExecuteSave(_, q) =>
          iter(q)
          last = None
        case _: ExecuteDebug =>
        case ExecuteNothing  =>
        case _               =>
          last = None
    iter(e)
    found.result()

  end expectedToFail

  // The last error of a sent query that a test may expect
  private var dataError: Option[Throwable] = None

  /** Send a query. Only its errors can be expected by a test, not those of preparing it */
  protected def sending[A](to: TestedError.Sent)(send: => A): A =
    try
      send
    catch
      case e: Exception =>
        dataError = Some(e).filter(TestedError.isDataError(to, _))
        throw e

  private def isDataError(e: Throwable): Boolean = dataError.exists { d =>
    (d eq e) || (d eq e.getCause)
  }

  private def readsRowCount(e: ExecutionPlan): Boolean =
    e match
      case _: ExecuteTest =>
        true
      case ExecuteDebug(_, d) =>
        readsRowCount(d)
      case ExecuteSave(_, q) =>
        readsRowCount(q)
      case ExecuteFor(_, body) =>
        readsRowCount(body)
      case ExecuteTransaction(_, body) =>
        readsRowCount(body)
      case ExecuteTasks(tasks) =>
        tasks.exists(readsRowCount)
      case _ =>
        false

  def execute(executionPlan: ExecutionPlan, context: Context): QueryResult =
    val (outerCounts, outerFinal) = (countsRows, finalQuery)
    // A debug block inside a statement runs here too, and keeps the statement's final query
    val nested = executing
    executing = true
    countsRows = outerCounts || readsRowCount(executionPlan)
    if finalQueryAllRows && !nested then
      finalQuery = lastQuery(executionPlan)
    try
      executePlan(executionPlan, context, nested)
    finally
      countsRows = outerCounts
      finalQuery = outerFinal
      executing = nested
      // A streamed result stops them when its query ends
      if !nested && !spooledResults.exists(_.isInstanceOf[StreamedRows]) then
        try
          stopScriptFunctions()
        catch
          case NonFatal(e) =>
            debug(s"Failed to stop script functions: ${e.getMessage}")

  /** Stop the processes of script functions that the ended statements started */
  protected def stopScriptFunctions(): Unit

  private def executePlan(
      executionPlan: ExecutionPlan,
      callerContext: Context,
      nested: Boolean
  ): QueryResult =
    // Read when a query runs, as a `use` statement may switch the connector
    val context = callerContext.withPinnedModels(PinnedModels.OnlyOf(() => activeConnectorName))
    var lastResult: QueryResult = QueryResult.empty
    val results                 = scala.collection.mutable.ListBuffer.empty[QueryResult]
    // Failed tests so far, which make a transaction block discard its writes
    var failedTests = 0
    val tested      = testedQueries(executionPlan)
    val failing     = expectedToFail(executionPlan)
    // A debug block's last query isn't the script's
    val soleSave =
      if nested then
        None
      else
        onlySave(executionPlan)
    val soleQuery =
      if nested then
        None
      else
        onlyQuery(executionPlan)
    val closing =
      if nested then
        None
      else
        closingQuery(executionPlan)

    // TODO: Use an external reporting object to collect the results
    def report(r: QueryResult): QueryResult =
      if !r.isEmpty then
        results += r
        onResult(r)
        // Update the last result only when there is no error
        if r.isSuccessfulQueryResult then
          // TODO Add a unique name to the last result
          trace(context.hideSecrets(s"last result is updated:\n${r}"))
          lastResult = r
        // log results
        def isMultiline(s: String): Boolean = s.split("\n").size > 1

        r match
          case t: TestSuccess =>
            if isMultiline(t.msg) then
              workEnv.debug(
                context.hideSecrets(s"Test passed: (${t.loc.locationString})\n${t.msg}")
              )
            else
              workEnv.debug(context.hideSecrets(s"Test passed: ${t.msg} (${t.loc.locationString})"))
          case t: TestFailure =>
            failedTests += 1
            if isMultiline(t.msg) then
              workEnv.error(
                context.hideSecrets(s"Test failed: (${t.loc.locationString})\n${t.msg}")
              )
            else
              workEnv.error(context.hideSecrets(s"Test failed: ${t.msg} (${t.loc.locationString})"))
          case w: WarningResult =>
            warn(s"${w.msg} (${w.loc.locationString})")
            workEnv.warn(s"Warning: ${w.msg}")
          case _ =>
      end if

      r
    end report

    def processQuery(q: ExecuteQuery)(using Context): QueryResult =
      withOpenedTables(q.plan)(runQuery(q, _))

    def runQuery(q: ExecuteQuery, plan: LogicalPlan)(using ctx: Context): QueryResult =
      if soleQuery.exists(_ eq q) then
        reportTemplate(plan)
        if !tested.exists(_ eq q) then
          soleQueryStarts()
      if closing.exists(_ eq q) then
        ctx
          .queryProgressMonitor
          .lastQueryStarted(Option.when(!finalQuery.exists(_ eq q))(displayRowLimit))
      if finalQuery.exists(_ eq q) then
        report(executeFinalQuery(plan))
      else if tested.exists(_ eq q) then
        val all = executeQueryAllRows(plan)
        // Display and return only the first rows, and keep all of them for the tests
        val shown = report(
          all match
            case t: TableRows =>
              t.take(displayRowLimit)
            case other =>
              other
        )
        if all.isSuccessfulQueryResult then
          lastResult = all
        shown
      else if previewsGroups && !countsRows then
        report(executeQuery(GroupedRows.preview(plan)))
      else
        report(executeQuery(plan))

    /**
      * Runs `body` while the rows of the final query are held, and then sends the last ones to the
      * caller's sink. `body` gets a function that drops all but the last ones held since its start
      */
    def holdingFinalRows(body: (() => Unit) => Unit): Unit =
      val before                      = spooledResults.size
      def heldRows: List[SpooledRows] =
        finalQueryOutput match
          case _: PlanExecutor.FinalQueryOutput.Consumed =>
            spooledResults
              .drop(before)
              .collect { case rows: SpooledRows =>
                rows
              }
              .toList
          case _ =>
            Nil

      def drop(rows: SpooledRows): Unit =
        spooledResults -= rows
        rows.close()

      def keepLast(): Unit = heldRows
        .dropRight(1)
        .foreach { rows =>
          drop(rows)
          results.filterInPlace(_ ne rows)
        }

      def send(sink: ResultSink): Unit =
        keepLast()
        heldRows.foreach { rows =>
          val sent =
            try rows.consumeInto(sink)
            finally drop(rows)
          results.mapInPlace(r =>
            if r eq rows then
              sent
            else
              r
          )
          if lastResult eq rows then
            lastResult = sent
        }

      if holding then
        body(() => keepLast())
      else
        holding = true
        try
          body(() => keepLast())
        catch
          case e: Throwable =>
            heldRows.foreach(drop)
            throw e
        finally
          holding = false
        finalQueryOutput match
          case PlanExecutor.FinalQueryOutput.Consumed(sink) =>
            send(sink)
          case _ =>

    end holdingFinalRows

    def processTransaction(block: TransactionBlock, body: ExecutionPlan)(using Context): Unit =
      val (reportedBefore, spooledBefore) = (results.size, spooledResults.size)
      val (failedBefore, inputBefore)     = (failedTests, lastResult)

      // A block runs again after a conflict, and only its last run counts
      def discardRun(): Unit =
        results.dropRightInPlace(results.size - reportedBefore)
        failedTests = failedBefore
        lastResult = inputBefore
        val spooled = spooledResults.drop(spooledBefore).toList
        spooledResults.dropRightInPlace(spooled.size)
        spooled.foreach(_.close())

      try
        holdingFinalRows { _ =>
          executeTransaction(block) { () =>
            discardRun()
            process(body)
            val passed = failedTests == failedBefore
            if !passed && !block.rollback then
              workEnv.warn("A test in the transaction block failed, so its writes were discarded")
            passed
          }
        }
      catch
        case e: Throwable =>
          discardRun()
          throw e
    end processTransaction

    def process(e: ExecutionPlan)(using ctx: Context): QueryResult =
      e match
        case q: ExecuteQuery if failing.exists(_ eq q) =>
          try
            processQuery(q)
          catch
            case e: Exception if isDataError(e) =>
              // Not reported, as it doesn't fail the run. The test after it checks the error
              workEnv.debug(ctx.hideSecrets(s"The query failed as tested: ${e.getMessage}"))
              lastResult = ErrorResult(e)
              QueryResult.empty
        case q: ExecuteQuery =>
          processQuery(q)
        case ExecuteSave(unbound, queryPlan) =>
          val save = withKnownNames(unbound)
          if activeEngineSession.isEmpty then
            // Before the queries of its tests run
            GenSQL.checkTarget(save)
          // Evaluate test/debug if exists, which report their own results
          process(queryPlan)
          if soleSave.exists(_ eq unbound) then
            ctx.queryProgressMonitor.onlyWriteStarted()
            QueryTemplates.writeOf(save).foreach(write => reportTemplate(save.child, Some(write)))
          report(withOpenedTables(save)(executeSave))
        case d @ ExecuteDebug(debugPlan, debugExecutionPlan) =>
          val debugInput = lastResult
          // The block's tables are only logged, but its failed tests fail the statement. They are
          // logged already, so add them without reporting them again
          val failures = testFailures(executeDebug(d))
          failedTests += failures.size
          results ++= failures
          debugInput
        case ExecuteTest(test) =>
          trace(ctx.hideSecrets(s"run test: ${test.testExpr}"))
          report(TestEvaluator.evaluate(test, lastResult, workEnv, displayRowLimit))
        case ExecuteTasks(tasks) =>
          val results = tasks.map { task =>
            process(task)
          }
          QueryResult.fromList(results)
        case ExecuteCommand(e) =>
          // Command produces no QueryResult other than errors
          report(executeCommand(e))
        case ExecuteDDL(unbound) =>
          val ddl = withKnownNames(unbound)
          checkDatabaseAlias(ddl)
          report(executeDDL(ddl))
        case ExecuteFlow(flow) =>
          // A flow builds its own tables, from the queries of the models it reads
          val built = context.global.builtModelOf
          context.global.builtModelOf = (_, _, _) => None
          try report(executeFlow(flow))
          finally context.global.builtModelOf = built
        case ExecuteValDef(v) =>
          ValEvaluator.bind(v)(queryAllRows)
          QueryResult.empty
        case ExecuteTransaction(block, body) =>
          processTransaction(block, body)
          QueryResult.empty
        case ExecuteFor(loop, body) =>
          val results = List.newBuilder[QueryResult]
          val values  = loopValues(loop).iterator
          var stopped = false
          holdingFinalRows { keepLast =>
            while !stopped && values.hasNext do
              val iterCtx = GenSQL.loopIterationContext(loop, values.next())
              results += process(body)(using iterCtx)
              keepLast()
              stopped = loop.until.exists(s => loopStops(loop, s)(using iterCtx))
          }
          QueryResult.fromList(results.result())
        case ExecuteNothing =>
          report(QueryResult.empty)

    process(executionPlan)(using context)
    // Prefer the last successful result when no results were accumulated.
    // This guards against execution paths that update `lastResult` but do not
    // add to the `results` builder (e.g., nested task flows).
    val aggregated = QueryResult.fromList(results.result())
    if aggregated.isEmpty && !lastResult.isEmpty then
      lastResult match
        case t: TableRows if tested.nonEmpty =>
          t.take(displayRowLimit)
        case other =>
          other
    else
      aggregated

  end executePlan

  private def executeDebug(debugPlan: ExecuteDebug)(using context: Context): QueryResult =
    val result = execute(debugPlan.debugExecutionPlan, context)
    // TODO: Output to REPL
    workEnv.info(result)
    result

  private def testFailures(r: QueryResult): Seq[TestFailure] = r
    .flatten
    .collect { case t: TestFailure =>
      t
    }

  /**
    * Evaluate the iterable of a for-loop to the literal values to bind, in iteration order: the
    * elements of an array expression, or the rows of a query result (the cell of a single-column
    * row)
    */
  private def loopValues(loop: ForLoop)(using ctx: Context): List[Expression] =
    def invalid(msg: String) = StatusCode
      .INVALID_LOOP_ITERABLE
      .newException(msg, loop.sourceLocation)

    val values =
      loop.iterable match
        case s: SubQueryExpression =>
          queryAllRows(s.query) match
            case t: TableRows =>
              t.valueRows.map(row => LoopValue.fromRow(row, t.schema.fields, s.span)).toList
            case other =>
              other.getError.foreach(e => throw e)
              throw invalid(s"for-loop query returned no table result")
        case other =>
          GenSQL
            .loopArrayValues(other)
            .getOrElse {
              throw invalid(
                s"for-loop iterable must be an array value or a (query), but found: ${other.pp}"
              )
            }

    values

  end loopValues

  /** Whether the `until` query of a for-loop returns a row after the current iteration */
  private def loopStops(loop: ForLoop, until: SubQueryExpression)(using ctx: Context): Boolean =
    val span = until.span
    queryAllRows(Limit(until.query, LongLiteral(1, "1", span), span)) match
      case t: TableRows =>
        t.rows.nonEmpty
      case other =>
        other.getError.foreach(e => throw e)
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"for-loop until query returned no table result", loop.sourceLocation)

  /** Whether the active connector is the wvlet engine, and `r` runs on it alone */
  protected def runsOnEngine(r: Relation)(using context: Context): Boolean =
    activeEngineSession.isDefined

  protected def executeCommand(cmd: Command)(using context: Context): QueryResult =
    cmd match
      case e: ExecuteExpr =>
        val cmd = GenSQL.generateExecute(e.expr)
        runStatements(List(cmd))
        QueryResult.empty
      case e @ ExplainPlan(r: Relation, _, _, _, _) if runsOnEngine(r) =>
        val session = activeEngineSession.get
        printOutput(
          withOpenedTables(r) { r =>
            if e.analyze then
              session.explainAnalyze(r)
            else
              reportTemplate(r, isRun = false)
              try session.explain(r)
              finally context.queryProgressMonitor.queryExplained()
          }
        )
        QueryResult.empty
      case e: ExplainPlan if e.analyze =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            "explain analyze runs queries over the wvlet engine's own tables and files only. Use " +
              "explain to show the plan of this statement",
            e.sourceLocation
          )
      case e: ExplainPlan =>
        // Expand RawSQL to a logical plan
        val plan = e
          .child
          .transformUp { case r: RawSQL =>
            val sql     = SqlGenerator(CodeFormatterConfig(sqlDBType = context.dbType)).print(r.sql)
            val unit    = CompilationUnit.fromSqlString(sql)
            val sqlPlan = SqlParser(unit).parse()
            var query: Option[Query] = None
            sqlPlan.traverseOnce { case q: Query =>
              query = Some(q)
            }
            query.getOrElse {
              throw StatusCode.SYNTAX_ERROR.newException(s"Failed to find query within SQL: ${sql}")
            }
          }
        val logicalPlanString = plan.pp
        printOutput(s"\n${logicalPlanString}")
        QueryResult.empty
      case s: ShowQuery =>
        context.findTermSymbolByName(s.name.fullName) match
          case Some(sym) =>
            sym.tree match
              case md: ModelDef =>
                sym.symbolInfo match
                  case m: ModelSymbolInfo =>
                    val query = m
                      .compilationUnit
                      .text(md.child.span)
                      // Remove indentation
                      .split("\n")
                      .map(_.trim)
                      .mkString("\n")

                    // TODO Report query in the provided output
                    printOutput(query)
                  case _ =>
              // TODO Support SelectAsAlias, already resolved models, etc.
              case _ =>
            QueryResult.empty
          case None =>
            WarningResult(s"${s.name} is not found", s.sourceLocation(using context))
      case u: UseConnector =>
        executeUseConnector(u)
      case u: UseSchema =>
        executeUseSchema(u)
      case u: UseDatabase =>
        executeUseDatabase(u)
      case u: UseDevice =>
        executeUseDevice(u)
      case p: PrivilegeCommand =>
        executePrivilegeCommand(p)
      case d: DescribeInput =>
        // For now, just return empty result since DESCRIBE INPUT is mainly for parsing validation
        // In a full implementation, this would query the prepared statement input metadata
        workEnv.info(s"DESCRIBE INPUT ${d.name.fullName}")
        QueryResult.empty
      case d: DescribeOutput =>
        // For now, just return empty result since DESCRIBE OUTPUT is mainly for parsing validation
        // In a full implementation, this would query the prepared statement output metadata
        workEnv.info(s"DESCRIBE OUTPUT ${d.name.fullName}")
        QueryResult.empty
    end match

  end executeCommand

end BasePlanExecutor

object BasePlanExecutor:
  /** The rows of a transaction block's final query kept in memory until its commit; more spill */
  private[runner] val HeldRowsMemoryBytes: Long = 16L << 20
