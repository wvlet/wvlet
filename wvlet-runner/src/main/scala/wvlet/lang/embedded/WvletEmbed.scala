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
package wvlet.lang.embedded

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.compiler.planner.ExecutionPlanner
import wvlet.lang.api.Span
import wvlet.lang.model.plan.ExtendDef
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.ModelDef
import wvlet.lang.model.plan.PackageDef
import wvlet.lang.model.plan.PartialQueryDef
import wvlet.lang.model.plan.TopLevelFunctionDef
import wvlet.lang.model.plan.TypeAlias
import wvlet.lang.model.plan.TypeDef
import wvlet.lang.model.plan.ValDef
import wvlet.lang.runner.PlanExecutor
import wvlet.lang.runner.PlanResult
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.QueryResultList
import wvlet.lang.runner.TableRows
import wvlet.lang.runner.connector.SqlConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.log.LogLevel

import scala.collection.mutable

/**
  * Wvlet's columnar query engine embedded in the application process, the way an app embeds DuckDB
  * or SQLite: run Wvlet queries on files with no server, no database, and no SQL generation. Data
  * is managed with Wvlet statements, not API calls.
  *
  * {{{
  * val engine = WvletEmbed.open("data")
  * engine.query("model orders = { from 'orders.parquet' }")
  * val result = engine.query("from orders group by o_orderstatus agg _.count as n")
  * result.rows.foreach(println)
  * engine.close()
  * }}}
  *
  * An engine is one session, like a REPL: tables written by `save to` or `create table`, the
  * database chosen by `use`, and definitions (`model`, `type`, `val`, `def`) stay visible to later
  * queries. A later definition of a name replaces the earlier one, and a call that fails keeps none
  * of its definitions. Calls on one engine run one at a time; open an engine per thread to run
  * queries in parallel.
  *
  * @param baseDir
  *   the folder that relative file paths in queries (`from 'x.parquet'`) resolve against
  */
class WvletEmbed private (val baseDir: String) extends AutoCloseable:
  private val config  = ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true)
  private val profile = Profile("embedded", List(config))
  private val workEnv = WorkEnv(baseDir, logLevel = LogLevel.WARN)
  private val session = WvletEngineSession(config, baseDir)

  // Compiles against the session's catalog, so saved tables are typed at compile time
  private val compiler =
    val c = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = workEnv, dbType = DBType.Wvlet))
    c.setDefaultCatalog(session.catalog)
    c.setDefaultSchema(WvletEmbed.schemaName)
    c

  private val connectorProvider = SqlConnectorProvider(profile)
  private val executor          = PlanExecutor(
    connectorProvider,
    profile,
    workEnv,
    rowLimit = Int.MaxValue,
    initialEngineSessions = Map(config -> session)
  )

  private var closed = false

  // One unit per definition kept from earlier calls, keyed by kind and name
  private val definitions = mutable.LinkedHashMap.empty[String, CompilationUnit]

  private def checkOpen(): Unit =
    if closed then
      throw StatusCode.INVALID_ARGUMENT.newException("The embedded engine is already closed")

  /** Names of the tables saved by queries */
  def tableNames: Seq[String] = synchronized(session.tableNames)

  /**
    * Compile and run Wvlet statements. Statements run in order (`save to`, `create table`, and
    * `test` included), and the rows of the last query are returned; text with no query (e.g. only
    * `save to`) gives an empty result.
    *
    * @throws WvletLangException
    *   when the query fails to compile, a statement fails, or a `test` assertion fails. The
    *   exception carries a status code and the source location
    */
  def query(text: String): WvletEmbedResult = synchronized {
    checkOpen()
    val unit    = CompilationUnit.fromWvletString(text)
    val newDefs = WvletEmbed.definitionsOf(ParserPhase.parseOnly(unit, isContextUnit = false), text)
    val replaced = newDefs.flatMap((key, _) => definitions.remove(key).map(key -> _))
    // Released before compiling, so the new definitions take effect within this call too
    replaced.foreach((_, u) => compiler.releaseUnit(u))
    try
      val compileResult = compiler.compileMultipleUnits(definitions.values.toList, unit)
      // A broken earlier definition fails only the queries that use it
      compileResult.reportErrorsInContextUnit
      val ctx = compileResult
        .context
        .global
        .getContextOf(unit)
        .withDebugRun(true)
        .newContext(Symbol.NoSymbol)
      val result = executor.execute(ExecutionPlanner.plan(unit, ctx), ctx)
      WvletEmbed.firstError(result).foreach(throw _)
      newDefs.foreach((key, defText) => definitions(key) = CompilationUnit.fromWvletString(defText))
      WvletEmbed
        .lastTable(result)
        .map(WvletEmbedResult.fromTableRows)
        .getOrElse(WvletEmbedResult.empty)
    catch
      case e: Throwable =>
        replaced.foreach((key, u) =>
          definitions(key) = CompilationUnit.fromWvletString(u.sourceFile.getContentAsString)
        )
        throw e
    finally
      compiler.releaseUnit(unit)
  }

  /** Release the engine. Later calls fail */
  override def close(): Unit = synchronized {
    if !closed then
      closed = true
      executor.close()
      connectorProvider.close()
  }

end WvletEmbed

object WvletEmbed:
  /** The schema registered tables belong to */
  val schemaName: String = "main"

  /** Open an engine that resolves relative paths against the current folder */
  def open(): WvletEmbed = open(".")

  /** Open an engine that resolves relative paths against `baseDir` */
  def open(baseDir: String): WvletEmbed = WvletEmbed(baseDir)

  // Statement results nest in lists and plan results; walk them in statement order
  private def flatten(r: QueryResult): Seq[QueryResult] =
    r match
      case l: QueryResultList =>
        l.list.flatMap(flatten)
      case p: PlanResult =>
        flatten(p.result)
      case other =>
        Seq(other)

  private def firstError(r: QueryResult): Option[Throwable] = flatten(r)
    .flatMap(_.getError)
    .headOption
    .map {
      case e: WvletLangException =>
        e
      case e =>
        StatusCode.INTERNAL_ERROR.newException(Option(e.getMessage).getOrElse(e.toString), e)
    }

  /**
    * The definitions of a parsed text that the engine keeps for later calls, as (key, source text)
    * pairs. Queries, other statements, and imports (which apply to their own text only) are not
    * kept. A definition in a `package` keeps its package.
    */
  private def definitionsOf(plan: LogicalPlan, text: String): Seq[(String, String)] =
    val (pkg, statements) =
      plan match
        case p: PackageDef if p.name.nonEmpty =>
          (s"${p.name.fullName}.", p.statements)
        case p: PackageDef =>
          ("", p.statements)
        case other =>
          ("", List(other))
    val header =
      if pkg.isEmpty then
        ""
      else
        s"package ${pkg.stripSuffix(".")}\n"
    def entry(kind: String, name: String, span: Span): (String, String) =
      s"${kind}:${pkg}${name}" -> (header + text.substring(span.start, span.end))
    statements.collect {
      case m: ModelDef =>
        entry("model", m.name.fullName, m.span)
      case t: TypeDef =>
        entry("type", t.name.name, t.span)
      case a: TypeAlias =>
        entry("type", a.alias.fullName, a.span)
      case e: ExtendDef =>
        entry("type", e.name.fullName, e.span)
      case v: ValDef =>
        entry("val", v.name.name, v.span)
      case f: TopLevelFunctionDef =>
        entry("def", f.functionDef.name.name, f.span)
      case d: PartialQueryDef =>
        entry("def", d.name.name, d.span)
      case f: FlowDef =>
        entry("flow", f.name.name, f.span)
    }

  end definitionsOf

  private def lastTable(r: QueryResult): Option[TableRows] =
    flatten(r)
      .collect { case t: TableRows =>
        t
      }
      .lastOption

end WvletEmbed
