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
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.CompileResult
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.BasePlanExecutor
import wvlet.lang.runner.CloseAll
import wvlet.lang.runner.PlanExecutor
import wvlet.lang.runner.connector.SqlConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession

/**
  * Where an embedded engine's statements run: the engine session it compiles against, the executor,
  * and the plan cache when the platform has one
  */
private[lang] trait EmbedBackend extends AutoCloseable:
  /** The in-process engine session that queries run on and whose catalog the compiler reads */
  def session: WvletEngineSession

  def executor: BasePlanExecutor

  /** Whether the final query can stream its rows to the cursor */
  def streams: Boolean

  /**
    * Prepare the engine's compiler. `compile` compiles a unit as the engine's calls do, with the
    * kept definitions
    */
  def configure(compiler: Compiler, compile: CompilationUnit => CompileResult): Unit = ()

  /** A unit of `text` with a cached plan bound, and its root context */
  def cachedUnitOf(text: String): Option[(CompilationUnit, Context)] = None

  /**
    * Offer a compiled statement to the plan cache. Without `text` (SQL) nothing is cached, but a
    * statement other than a query still empties the cache
    */
  def remember(text: Option[String], unit: CompilationUnit, rootContext: Context): Unit = ()

  /** Empty the plan cache, when names may mean something else */
  def clearPlans(): Unit = ()

  /** The number of statements that ran a cached plan */
  def cachedPlanHits: Long = 0

end EmbedBackend

private[lang] object EmbedBackend:
  /** The engine of an embedded engine without a profile */
  val engineConfig: ConnectorConfig = ConnectorConfig(
    name = "wvlet",
    `type` = "wvlet",
    default = true
  )

  /**
    * The profile with an in-process engine as its default: its own default engine when that is one,
    * or else [[engineConfig]] beside its connectors, under a name that none of them has
    */
  def withEngine(profile: Profile): Profile =
    val withDefault =
      if profile.connectors.nonEmpty && WvletEngineSession.isInProcess(profile.defaultEngine) then
        profile
      else
        Profile(
          profile.name,
          engineConfig.withName(profile.freeEngineName) +:
            profile.connectors.map(_.copy(default = false))
        )
    withDefault.withHostedCatalogs()

  /** Statements on [[PlanExecutor]], with the profile's SQL engines and no plan cache */
  def planExecutor(baseDir: String, workEnv: WorkEnv, profile: Profile): EmbedBackend =
    val p = withEngine(profile)
    if !WvletEngineSession.isInProcess(p.defaultEngine) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException("The embedded engine needs an in-process engine")
    PlanExecutorBackend(baseDir, workEnv, p)

end EmbedBackend

private class PlanExecutorBackend(baseDir: String, workEnv: WorkEnv, profile: Profile)
    extends EmbedBackend:
  private val engine                      = profile.defaultEngine
  override val session                    = WvletEngineSession(engine, baseDir)
  private val connectorProvider           = SqlConnectorProvider(profile)
  override val executor: BasePlanExecutor = PlanExecutor(
    connectorProvider,
    profile,
    workEnv,
    rowLimit = WvletEmbed.otherQueryRows,
    initialEngineSessions = Map(engine -> session)
  )

  override def streams: Boolean = true

  override def configure(compiler: Compiler, compile: CompilationUnit => CompileResult): Unit =
    session.registerHostedCatalogs(compiler)

  override def close(): Unit = CloseAll(executor, connectorProvider)

end PlanExecutorBackend
