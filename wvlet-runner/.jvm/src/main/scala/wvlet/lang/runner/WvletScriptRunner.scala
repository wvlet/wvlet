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

import wvlet.lang.access.AccessAudit
import wvlet.lang.access.AccessControl
import wvlet.lang.access.Principal
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.compiler.lsp.CompletionItem
import wvlet.lang.compiler.QueryPlacement
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.lang.embedded.QueryLanguage
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.*
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.runner.*
import wvlet.uni.log.LogSupport
import wvlet.uni.log.Logger

import java.io.BufferedWriter
import java.io.FilterOutputStream
import java.io.IOException
import java.io.OutputStreamWriter
import java.sql.SQLException
import java.util.concurrent.ConcurrentLinkedQueue
import scala.util.control.NonFatal

case class WvletScriptRunnerConfig(
    // If true, the query result will be displayed with LESS command
    interactive: Boolean,
    resultLimit: Int = 40,
    maxColWidth: Int = 150,
    profile: Profile,
    catalog: Option[String],
    schema: Option[String],
    // Pre-compile the source folders in the background at startup. Disable for runners created
    // on demand (per-session runners on the server): the background compilation would race the
    // very statement that triggered the runner's creation within one compiler
    precompileSourcePaths: Boolean = true,
    // Who statements run as, and the policy deciding what they may touch. The default policy
    // allows everything, and nothing is checked
    principal: Principal = Principal.admin,
    accessControl: AccessControl = AccessControl.allowAll,
    // Where the access decisions of statements that run are reported
    accessAudit: AccessAudit = AccessAudit.none,
    // Run statements that differ from an earlier one only in literal values on its cached plan
    planCache: Boolean = true
):
  def withPrincipal(principal: Principal): WvletScriptRunnerConfig = copy(principal = principal)
  def withAccessControl(accessControl: AccessControl): WvletScriptRunnerConfig = copy(
    accessControl = accessControl
  )

  def withAccessAudit(accessAudit: AccessAudit): WvletScriptRunnerConfig = copy(accessAudit =
    accessAudit
  )

  def withPlanCache(enabled: Boolean): WvletScriptRunnerConfig = copy(planCache = enabled)

end WvletScriptRunnerConfig

class WvletScriptRunner(
    workEnv: WorkEnv,
    config: WvletScriptRunnerConfig,
    queryExecutor: QueryExecutor,
    threadManager: ThreadManager
) extends ScriptRunner
    with LogSupport:

  // What the running statement compiled again for another engine
  private val recompiledUnits = ConcurrentLinkedQueue[CompilationUnit]()

  // A CLI shows every result, while other clients ask per request
  private val previewsGroups = queryExecutor.isGroupPreview

  private var resultRowLimits: Int   = config.resultLimit
  private var resultMaxColWidth: Int = config.maxColWidth

  override def getResultRowLimit: Int              = resultRowLimits
  override def setResultRowLimit(limit: Int): Unit = resultRowLimits = limit
  override def getMaxColWidth: Int                 = resultMaxColWidth
  override def setMaxColWidth(size: Int): Unit     = resultMaxColWidth = size

  override def getCurrentCatalog: String = compiler.getDefaultCatalog.catalogName
  override def getCurrentSchema: String  = compiler.getDefaultSchema

  override def close(): Unit = queryExecutor.close()

  private val compiler =
    val c = Compiler(
      CompilerOptions(
        sourceFolders = List(workEnv.path),
        workEnv = workEnv,
        catalog = config.catalog,
        schema = config.schema
      ).withTypeRemoteFiles(true).withSchemaFiles(config.profile.schemaFiles)
    )

    // Set the default catalog given in the configuration. The in-process wvlet engine and Hive need
    // no catalog setting
    val defaultEngine = config.profile.defaultEngine
    config
      .catalog
      .orElse(WvletEngineSession.defaultCatalogName(defaultEngine.copy(catalog = None)))
      .foreach { catalog =>
        c.setDefaultCatalog(
          ConnectorCatalogs.catalogOf(
            queryExecutor.getConnector(defaultEngine),
            defaultEngine,
            catalog,
            config.schema.getOrElse(defaultEngine.connectionSchema)
          )
        )
      }
    c.setDefaultSchema(config.schema.getOrElse(defaultEngine.connectionSchema))
    c.setConnectionSchema(defaultEngine.connectionSchema)

    c.setAccessControl(config.principal, config.accessControl, config.accessAudit)
    // Raw SQL reaches the default engine's connection
    c.setDefaultConnectionName(defaultEngine.name)
    // `--catalog` serves through the default engine's connection too
    val served = config.profile.servedCatalogs
    c.setServedCatalogs(
      served ++
        served
          .get(defaultEngine.name)
          .map(cs => defaultEngine.name -> (cs ++ config.catalog.map(_.toLowerCase)))
    )

    // Register every profile connector by name for `from <connector>.<table>` and
    // `use <connector>` (#1861 Phase 2)
    ConnectorCatalogs.register(
      c,
      config.profile,
      queryExecutor.getConnector,
      queryExecutor.isEngineConnector
    )

    c

  end compiler

  queryExecutor.setRecompiler { (unit, dbType, context) =>
    val text    = unit.sourceFile.getContentAsString
    val newUnit =
      if unit.isSQL then
        CompilationUnit.fromSqlString(text)
      else
        CompilationUnit.fromWvletString(text)
    newUnit.dbTypeOverride = Some(dbType)
    newUnit.sourceFile.hideParametersOf(unit.sourceFile)
    recompiledUnits.add(newUnit)
    val result = compiler.compileCopyOf(unit, newUnit)
    if result.hasFailures then
      // Another statement of the unit may not compile for the dialect
      debug(s"Not compiled for ${dbType}: ${result.failureException.getMessage}")
      None
    else
      val newContext = result
        .context
        .global
        .getContextOf(newUnit)
        .withDebugRun(context.isDebugRun)
        .withQueryProgressMonitor(context.queryProgressMonitor)
        .withRequiredPlacement(context.requiredPlacement)
      Some((newUnit, newContext))
  }

  // Warm up the compiler by pre-compiling files in the source paths while the REPL is starting
  // up. The compiler's symbol table is not thread-safe, so runStatement must join this task
  // before compiling a statement; otherwise the two compilations race and fail with spurious
  // cyclic-reference errors
  private val precompileTask: Option[java.util.concurrent.Future[?]] =
    if config.precompileSourcePaths then
      Some(
        threadManager.runBackgroundTask { () =>
          val result = compiler.compileSourcePaths(contextFile = None)
          // Report compilation errors in the initialization phases
          if result.hasFailures then
            workEnv.logError(result.failureException)
        }
      )
    else
      None

  private def awaitPrecompile(): Unit = precompileTask.foreach { task =>
    try
      task.get()
    catch
      case _: InterruptedException =>
        Thread.currentThread().interrupt()
        throw StatusCode.QUERY_CANCELLED.newException("The query was cancelled")
      // Compilation failures are already logged inside the task. Any other failure will
      // resurface when the statement itself is compiled, so only record it for debugging
      case e: Exception =>
        debug(e)
  }

  // Plans of statements that touch only keyed-table stores, by shape
  private val plans = StatementPlans(
    compiler,
    compiler.compileSingleUnit,
    compiler.releaseUnit,
    queryExecutor.touchesOnlyKeyedTables
  )

  /** The number of statement shapes the plan cache holds */
  def cachedPlanCount: Int = plans.size

  /** The number of statements that ran a cached plan */
  def cachedPlanHits: Long = plans.hits

  // A cached plan runs only for a whole-text statement, and without an access policy: a policy is
  // refreshed and checked at every compile
  private def mayUsePlanCache(request: QueryRequest): Boolean =
    config.planCache && config.accessControl.isAllowAll && request.linePosition.isEmpty &&
      request.language.forall(_.equalsIgnoreCase("wvlet")) && (
        request.querySelection == QuerySelection.Single ||
          request.querySelection == QuerySelection.All
      )

  override def runStatement(request: QueryRequest, placement: Option[QueryPlacement])(using
      queryProgressMonitor: QueryProgressMonitor
  ): QueryResult =
    val shape = Option.when(mayUsePlanCache(request))(StatementShape.of(request.query)).flatten
    val (newUnit, cached) =
      try
        // The compiler must not be used concurrently with the background warm-up compilation
        awaitPrecompile()
        val cached = shape.flatMap(plans.cachedUnitOf)
        val unit   = cached
          .map(_._1)
          .getOrElse(QueryLanguage.unitOf(request.query, QueryLanguage.ofRequest(request.language)))
        (unit, cached)
      catch
        case NonFatal(e) =>
          queryProgressMonitor.close()
          return ErrorResult(e)

    try
      newUnit.sourceFile.hideParameters(queryProgressMonitor.parameterValues)
      queryProgressMonitor.sessionSecretsFound(compiler.secretsOfTexts)
      queryExecutor.shareDatabases(compiler.global)
      queryProgressMonitor.startCompile(newUnit)
      val rootContext: Either[Throwable, Context] =
        cached match
          case Some((_, ctx)) =>
            Right(ctx)
          case None =>
            val compileResult = compiler.compileStatement(newUnit)
            if compileResult.hasFailures then
              Left(compileResult.failureException)
            else
              plans.remember(shape, newUnit, compileResult.context)
              Right(compileResult.context)

      rootContext match
        case Right(root) =>
          // The probe compiles another unit, and a cached plan compiles none
          root.global.setContextUnit(newUnit)
          val ctx = root
            .global
            .getContextOf(newUnit)
            .withDebugRun(request.isDebugRun)
            .withQueryProgressMonitor(queryProgressMonitor)
            .withRequiredPlacement(placement)

          val result =
            try
              queryExecutor
                // A request-level maxRows (e.g. remote clients fetching structured results)
                // overrides the runner's interactive row limit
                .setRowLimit(request.maxRows.getOrElse(resultRowLimits))
                .setGroupPreview(previewsGroups || request.groupPreview)
                .executeSelectedStatement(
                  newUnit,
                  request.querySelection,
                  request.linePosition,
                  ctx
                )
            catch
              case NonFatal(e) =>
                ErrorResult(e)
          withErrorPlaces(result, newUnit, ctx)
        case Left(e) =>
          ErrorResult(e)
      end match
    catch
      case NonFatal(e) =>
        ErrorResult(e)
    finally
      releaseCompiled(newUnit)
      queryProgressMonitor.close()
    end try

  end runStatement

  // The engine finds some mistakes only when it plans the query, and records the nodes, not the
  // place. The message stays as it is
  private def withErrorPlaces(r: QueryResult, unit: CompilationUnit, ctx: Context): QueryResult =
    r match
      case ErrorResult(e: WvletLangException) if e.sourceLocation.position.isEmpty =>
        SourceLocator
          .placeOf(e, unit, unit.unresolvedPlan, ctx.global.getAllCompilationUnits)
          .fold(r) { place =>
            val located = e.copy(sourceLocation = place)
            located.setStackTrace(e.getStackTrace)
            ErrorResult(located)
          }
      case l: QueryResultList =>
        QueryResultList(l.list.map(withErrorPlaces(_, unit, ctx)))
      case p: PlanResult =>
        p.copy(result = withErrorPlaces(p.result, unit, ctx))
      case _ =>
        r

  // A session can run statements for months, so it keeps only those that later ones may refer to
  private def releaseCompiled(statement: CompilationUnit): Unit =
    compiler.releaseCopies(Iterator.continually(recompiledUnits.poll()).takeWhile(_ != null).toList)
    compiler.releaseStatement(statement)

  /** The number of compilation units the session holds, those of its source folder included */
  private[runner] def heldUnitCount: Int = compiler.heldUnitCount

  override def complete(statement: String, offset: Int): List[CompletionItem] =
    awaitPrecompile()
    queryExecutor.shareDatabases(compiler.global)
    compiler.completeStatement(statement, offset)

  override def runStatementInto(
      request: QueryRequest,
      sink: ResultSink,
      placement: Option[QueryPlacement]
  )(using queryProgressMonitor: QueryProgressMonitor): QueryResult =
    queryExecutor.setFinalQueryOutput(PlanExecutor.FinalQueryOutput.Consumed(sink))
    try runStatement(request, placement)
    finally queryExecutor.setFinalQueryOutput(PlanExecutor.FinalQueryOutput.Display)

  /**
    * Print the query result to stdout, using `less` for results wider than the terminal in
    * interactive mode
    *
    * @param terminalWidth
    *   the number of terminal columns
    */
  override def displayOutput(
      query: String,
      queryResult: QueryResult,
      terminalWidth: Int
  ): LastOutput =
    def print: LastOutput =
      val str            = queryResult.toPrettyBox(maxColWidth = resultMaxColWidth)
      val resultMaxWidth = str.split("\n").map(_.size).max
      if !config.interactive || resultMaxWidth <= terminalWidth then
        // The result fits in the terminal width
        val output = queryResult.toPrettyBox(
          maxWidth = Some(terminalWidth),
          maxColWidth = resultMaxColWidth
        )
        if output.trim.nonEmpty then
          println(output)
      else
        // Launch less command to enable scrolling of query results in the terminal
        val proc = ProcessUtil.launchInteractiveProcess("less", "-FXRSn")
        val out  =
          new BufferedWriter(
            new OutputStreamWriter(
              // Need to use a FilterOutputStream to accept keyboard events for less command along with the query result string
              new FilterOutputStream(proc.getOutputStream())
            )
          )
        try
          out.write(str)
          out.close()
        catch
          case _: IOException =>
          // The user quit less before it had read everything
        // Blocks until the process is finished
        proc.waitFor()

      LastOutput(query, str, queryResult)
    end print

    queryResult.getError match
      case None =>
        print
      case Some(e) =>
        workEnv.logError(e)
        LastOutput(query, e.getMessage, QueryResult.empty, error = Some(e))

  end displayOutput

  /**
    * Render the query result as a box cut to `maxWidth` columns without printing it, e.g., to show
    * it above the input being edited
    */
  override def renderOutput(query: String, queryResult: QueryResult, maxWidth: Int): LastOutput =
    queryResult.getError match
      case None =>
        val str = queryResult.toPrettyBox(
          maxWidth = Some(maxWidth),
          maxColWidth = resultMaxColWidth
        )
        LastOutput(query, str, queryResult)
      case Some(e) =>
        workEnv.logError(e)
        LastOutput(query, e.getMessage, QueryResult.empty, error = Some(e))

end WvletScriptRunner
