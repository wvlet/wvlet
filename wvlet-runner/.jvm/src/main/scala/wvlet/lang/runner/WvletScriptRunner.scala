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
import wvlet.lang.access.Principal
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.catalog.LazyCatalog
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.*
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.model.plan.PackageDef
import wvlet.lang.model.plan.Query
import wvlet.lang.runner.*
import wvlet.uni.log.LogSupport
import wvlet.uni.log.Logger

import java.io.BufferedWriter
import java.io.FilterOutputStream
import java.io.OutputStreamWriter
import java.sql.SQLException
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
    // Run statements that differ from an earlier one only in literal values on its cached plan
    planCache: Boolean = true
):
  def withPrincipal(principal: Principal): WvletScriptRunnerConfig = copy(principal = principal)
  def withAccessControl(accessControl: AccessControl): WvletScriptRunnerConfig = copy(
    accessControl = accessControl
  )

  def withPlanCache(enabled: Boolean): WvletScriptRunnerConfig = copy(planCache = enabled)

class WvletScriptRunner(
    workEnv: WorkEnv,
    config: WvletScriptRunnerConfig,
    queryExecutor: QueryExecutor,
    threadManager: ThreadManager
) extends ScriptRunner
    with LogSupport:

  private var units: List[CompilationUnit] = Nil

  private var resultRowLimits: Int   = config.resultLimit
  private var resultMaxColWidth: Int = config.maxColWidth

  override def getResultRowLimit: Int              = resultRowLimits
  override def setResultRowLimit(limit: Int): Unit = resultRowLimits = limit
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
      )
    )

    // Set the default catalog given in the configuration. The in-process wvlet engine needs no
    // catalog setting: its registered tables form the `wvlet` catalog
    val defaultEngine = config.profile.defaultEngine
    config
      .catalog
      .orElse(
        Option.when(WvletEngineSession.isInProcess(defaultEngine))(WvletEngineSession.connectorType)
      )
      .foreach { catalog =>
        c.setDefaultCatalog(
          ConnectorCatalogs.catalogOf(
            queryExecutor.getConnector(defaultEngine),
            defaultEngine,
            catalog,
            config.schema.getOrElse("main")
          )
        )
      }
    config
      .schema
      .foreach { schema =>
        c.setDefaultSchema(schema)
      }

    c.setAccessControl(config.principal, config.accessControl)
    // Raw SQL reaches the default engine's connection
    c.setDefaultConnectionName(defaultEngine.name)

    // Register every profile connector by name for `from <connector>.<table>` and
    // `use <connector>` (#1861 Phase 2); LazyCatalog defers connections to first use
    config
      .profile
      .connectors
      .foreach { conn =>
        val connSchema                               = conn.schema.getOrElse("main")
        val catalogName                              = conn.catalog.getOrElse(conn.name)
        def lazyCatalogOf(name: String): LazyCatalog = LazyCatalog(
          name,
          conn.dbType,
          () =>
            ConnectorCatalogs.catalogOf(queryExecutor.getConnector(conn), conn, name, connSchema)
        )
        c.addConnectorCatalog(
          conn.name,
          lazyCatalogOf(catalogName),
          connSchema,
          // Engines may span multiple catalogs (e.g. Trino), addressable with 4-part
          // <connector>.<catalog>.<schema>.<table> names
          catalogProvider =
            if queryExecutor.isEngineConnector(conn) then
              Some(lazyCatalogOf)
            else
              None
        )
      }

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
    val result = compiler.compileSingleUnit(contextUnit = newUnit)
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
      // Compilation failures are already logged inside the task. Any other failure will
      // resurface when the statement itself is compiled, so only record it for debugging
      case e: Exception =>
        debug(e)
  }

  // Plans of statements that touch only keyed-table stores, by shape
  private val planCache     = StatementPlanCache()
  private var planCacheHits = 0L

  /** The number of statement shapes the plan cache holds */
  def cachedPlanCount: Int = planCache.size

  /** The number of statements that ran a cached plan */
  def cachedPlanHits: Long = planCacheHits

  // A cached plan runs only for a whole-text statement, and without an access policy: a policy is
  // refreshed and checked at every compile
  private def mayUsePlanCache(request: QueryRequest): Boolean =
    config.planCache && config.accessControl.isAllowAll && request.linePosition.isEmpty && (
      request.querySelection == QuerySelection.Single ||
        request.querySelection == QuerySelection.All
    )

  /** A unit of `shape`'s text with the cached plan of its shape bound, and its root context */
  private def cachedUnitOf(shape: StatementShape): Option[(CompilationUnit, Context)] = planCache
    .get(shape)
    .collect { case c: StatementPlanCache.Cached =>
      c
    }
    .filter { c =>
      // An edited source file may change what the statement's names mean. A compile reloads an
      // edited unit, so compare modification times instead of asking the unit
      val stale = c.sources.exists((u, at) => u.sourceFile.lastUpdatedAt != at)
      if stale then
        planCache.clear()
      !stale
    }
    .flatMap { c =>
      StatementPlanCache
        .bind(c.plan, c.slots, shape.slots)
        .map { plan =>
          val unit = CompilationUnit.fromWvletString(shape.text)
          unit.resolvedPlan =
            plan match
              case p: PackageDef =>
                val pkg = p.copy(sourceFile = unit.sourceFile)
                pkg.copyMetadataFrom(p)
                pkg
              case other =>
                other
          planCacheHits += 1
          (unit, c.context)
        }
    }

  /**
    * Cache the plan of a compiled statement of `shape` when it touches only keyed-table stores and
    * its literals bind exactly. Any statement but a query or such a write may change what names
    * mean, so it empties the cache
    */
  private def remember(
      shape: Option[StatementShape],
      unit: CompilationUnit,
      rootContext: Context
  ): Unit =
    unit.resolvedPlan match
      case p: PackageDef if p.statements.size == 1 =>
        val statement = p.statements.head
        if queryExecutor.touchesOnlyKeyedTables(statement) then
          shape
            .filter(planCache.get(_).isEmpty)
            .foreach(s => planCache.put(s, probe(s, p, rootContext)))
        else if !statement.isInstanceOf[Query] then
          planCache.clear()
      case _ =>
        planCache.clear()

  // The plan of the statement with every literal changed must be the plan with them bound
  private def probe(
      shape: StatementShape,
      plan: PackageDef,
      rootContext: Context
  ): StatementPlanCache.Entry =
    try
      val other = shape.perturbed
      val exact =
        shape.slots.isEmpty ||
          other.key == shape.key && {
            val unit   = CompilationUnit.fromWvletString(other.text)
            val result = compiler.compileSingleUnit(unit)
            !result.hasFailures && (
              unit.resolvedPlan match
                case q: PackageDef =>
                  StatementPlanCache
                    .bind(plan, shape.slots, other.slots)
                    .collect { case p: PackageDef =>
                      p.statements
                    }
                    .contains(q.statements)
                case _ =>
                  false
            )
          }
      if exact then
        StatementPlanCache.Cached(
          plan,
          shape.slots,
          rootContext,
          compiler.localCompilationUnits.map(u => u -> u.sourceFile.lastUpdatedAt)
        )
      else
        StatementPlanCache.Uncacheable
    catch
      case NonFatal(e) =>
        debug(e)
        StatementPlanCache.Uncacheable

  override def runStatement(request: QueryRequest)(using
      queryProgressMonitor: QueryProgressMonitor
  ): QueryResult =
    val shape = Option.when(mayUsePlanCache(request))(StatementShape.of(request.query)).flatten
    // The compiler must not be used concurrently with the background warm-up compilation
    awaitPrecompile()
    val cached  = shape.flatMap(cachedUnitOf)
    val newUnit = cached.map(_._1).getOrElse(CompilationUnit.fromWvletString(request.query))
    units = newUnit :: units

    try
      queryProgressMonitor.startCompile(newUnit)
      val rootContext: Either[Throwable, Context] =
        cached match
          case Some((_, ctx)) =>
            Right(ctx)
          case None =>
            val compileResult = compiler.compileSingleUnit(contextUnit = newUnit)
            if compileResult.hasFailures then
              Left(compileResult.failureException)
            else
              remember(shape, newUnit, compileResult.context)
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

          queryExecutor
            // A request-level maxRows (e.g. remote clients fetching structured results)
            // overrides the runner's interactive row limit
            .setRowLimit(request.maxRows.getOrElse(resultRowLimits))
            .executeSelectedStatement(newUnit, request.querySelection, request.linePosition, ctx)
        case Left(e) =>
          ErrorResult(e)
    catch
      case NonFatal(e) =>
        ErrorResult(e)
    finally
      queryProgressMonitor.close()
    end try

  end runStatement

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
        out.write(str)
        out.flush()
        out.close()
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
