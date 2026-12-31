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
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.CompileResult
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.BasePlanExecutor
import wvlet.lang.runner.CloseAll
import wvlet.lang.runner.QueryExecutor
import wvlet.lang.runner.QueryExecutorConfig
import wvlet.lang.runner.StatementPlans
import wvlet.lang.runner.StatementShape
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineConnector
import wvlet.lang.runner.engine.WvletEngineSession

/**
  * Profile connectors run on [[QueryExecutor]], as in the CLI and the server: keyed (OLTP) tables,
  * federation, and the plan cache
  */
private[lang] object EmbedBackendCompat:
  def forProfile(baseDir: String, workEnv: WorkEnv, profile: Profile): EmbedBackend =
    QueryExecutorBackend(workEnv, EmbedBackend.withEngine(profile))

private class QueryExecutorBackend(workEnv: WorkEnv, profile: Profile) extends EmbedBackend:
  private val engine        = profile.defaultEngine
  private val provider      = ConnectorProvider(workEnv)
  private val queryExecutor = QueryExecutor(
    provider,
    profile,
    workEnv,
    QueryExecutorConfig(rowLimit = WvletEmbed.otherQueryRows)
  )

  override val session: WvletEngineSession =
    provider.getConnector(engine) match
      case w: WvletEngineConnector =>
        w.session
      case _ =>
        provider.close()
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Connector ${engine.name} is not an in-process engine")

  override def executor: BasePlanExecutor = queryExecutor

  // The tables a query stages are dropped when it returns
  override def streams: Boolean = false

  private var plans: Option[StatementPlans] = None

  override def configure(compiler: Compiler, compile: CompilationUnit => CompileResult): Unit =
    compiler.setDefaultConnectionName(engine.name)
    ConnectorCatalogs.register(
      compiler,
      profile,
      queryExecutor.getConnector,
      queryExecutor.isEngineConnector
    )
    plans = Some(
      StatementPlans(compiler, compile, compiler.releaseUnit, queryExecutor.touchesOnlyKeyedTables)
    )

  override def cachedUnitOf(text: String): Option[(CompilationUnit, Context)] =
    for
      p     <- plans
      shape <- StatementShape.of(text)
      hit   <- p.cachedUnitOf(shape)
    yield hit

  override def remember(text: Option[String], unit: CompilationUnit, rootContext: Context): Unit =
    plans.foreach(_.remember(text.flatMap(StatementShape.of), unit, rootContext))

  override def clearPlans(): Unit = plans.foreach(_.clear())

  override def cachedPlanHits: Long = plans.map(_.hits).getOrElse(0L)

  override def close(): Unit = CloseAll(queryExecutor, provider)

end QueryExecutorBackend
