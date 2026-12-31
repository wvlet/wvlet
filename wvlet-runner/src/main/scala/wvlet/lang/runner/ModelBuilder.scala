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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.PinnedModels
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.pipeline.BuildModel
import wvlet.lang.compiler.pipeline.IncrementalBuild
import wvlet.lang.compiler.pipeline.ModelBuildPlanner
import wvlet.lang.compiler.pipeline.ModelTest
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.runner.compat.Sleep
import wvlet.lang.runner.connector.SqlConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID

import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * `wvlet build` of the npm and Native CLIs: builds the selected models of a [[ModelBuildPlan]] one
  * at a time, in build order, on the caller. Models run on the in-process wvlet engine (tables
  * persist in its `warehouse`), DuckDB, or Trino, through the same engine sessions and
  * [[SqlConnectorProvider]] as `wvlet run`.
  *
  * Compared with the JVM build on the flow executor: models run one at a time, `timeout` is not
  * enforced (a query on Node.js can't be interrupted), and a model can't read a model built on
  * another engine. With `recordsRun`, `wvlet flow session` shows the build as it shows one of the
  * JVM, and cancelling it there stops it before its next model. `retries`, `retry_delay`,
  * `backoff`, and `max_retry_delay` apply as on the JVM, and a failed model skips its downstream
  * models.
  */
class ModelBuilder(profile: Profile, workEnv: WorkEnv, recordsRun: Boolean = false)
    extends AutoCloseable
    with LogSupport:

  private val connectorProvider = SqlConnectorProvider(profile)

  // One in-process engine session per wvlet connector, so a model reads the tables built before it
  private val engineSessions = mutable.Map.empty[ConnectorConfig, WvletEngineSession]

  // Sessions whose L-Store writes are staged until the build ends
  private val staged      = mutable.LinkedHashSet.empty[WvletEngineSession]
  private var building    = false
  private var incremental = IncrementalBuild.empty

  private def engineSessionOf(config: ConnectorConfig): Option[WvletEngineSession] =
    if WvletEngineSession.isInProcess(config) then
      val session = engineSessions.getOrElseUpdate(config, WvletEngineSession(config, workEnv.path))
      if building && staged.add(session) then
        session.beginBuild(incremental)
      Some(session)
    else
      None

  /** The profile connector a model is built on: its `engine:`, or the profile's default engine */
  private def engineOf(m: BuildModel): ConnectorConfig = ModelBuildPlan.engineOf(profile, m)

  /** Whether the target relation of a model is readable on its engine */
  private def isBuilt(m: BuildModel)(using ctx: Context): Boolean =
    val config = engineOf(m)
    engineSessionOf(config) match
      case Some(session) =>
        session.hasTable(m.targetName)
      case None =>
        try
          given QueryProgressMonitor = ctx.queryProgressMonitor
          connectorProvider
            .getConnector(config)
            .execute(s"select 1 from ${config.dbType.qualifiedName(m.targetName)} limit 0")
          true
        catch
          case NonFatal(e) =>
            debug(s"${m.targetName} is not readable: ${e.getMessage}")
            false

  /**
    * Fail when a selected model reads a model built on another engine: the JVM flow executor stages
    * such tables, this builder doesn't
    */
  private def checkSameEngineReads(plan: ModelBuildPlan): Unit = plan
    .selected
    .foreach { m =>
      val engine = engineOf(m).name
      plan
        .graph
        .upstreams(m.name)
        .flatMap(plan.graph.get)
        .find(u => engineOf(u).name != engine)
        .foreach { u =>
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"Model ${m.name} runs on '${engine}' and reads ${u.name} built on '${engineOf(u)
                  .name}'. Reading models across engines needs the JVM wvlet CLI"
            )
        }
    }

  /** Run the save statement of a model on its engine */
  private def buildModel(model: BuildModel, untyped: ModelBuildPlan): Unit =
    val plan           = untyped.withRemoteTypes(model.name).getOrElse(untyped)
    val m              = plan.graph.get(model.name).getOrElse(model)
    val config         = engineOf(m)
    given ctx: Context = plan.context.withPinnedModels(PinnedModels.OnlyOf(() => config.name))
    val save           = ModelBuildPlanner.saveStatement(m, plan.graph)
    engineSessionOf(config) match
      case Some(session) =>
        workEnv.info(s"Building ${m.name} on the wvlet engine")
        session.save(save)
      case None =>
        given QueryProgressMonitor = ctx.queryProgressMonitor
        val connector              = connectorProvider.getConnector(config)
        def columnsOf(sql: String) =
          connector
            .execute(s"select * from (\n${sql}\n) as wv_columns limit 0")
            .columns
            .map(_.name.name)
            .toList
        GenSQL
          .generateSaveSQL(save, ctx, Option.when(m.spec.isSnapshot)(columnsOf))
          .foreach { sql =>
            workEnv.info(s"Building ${m.name}:\n${ctx.hideSecrets(sql)}")
            connector.execute(sql)
          }

  /** The rows of a model's table, when its engine knows them without a scan */
  private def rowsOf(m: BuildModel)(using ctx: Context): Option[Long] =
    val config = engineOf(m)
    try
      engineSessionOf(config) match
        case _ if m.spec.isView =>
          None
        case Some(session) =>
          session.rowCount(m.targetName)
        case None if config.dbType == DBType.DuckDB || config.dbType == DBType.Snowflake =>
          given QueryProgressMonitor = ctx.queryProgressMonitor
          val sql = s"select count(*) as n from ${config.dbType.qualifiedName(m.targetName)}"
          TableRows
            .fromCrossPlatformResult(connectorProvider.getConnector(config).execute(sql), 1)
            .rows
            .headOption
            .flatMap(_.values.headOption)
            .flatMap(_.toString.toLongOption)
        case None =>
          None
    catch
      case NonFatal(e) =>
        debug(s"Failed to count the rows of ${m.name}: ${e.getMessage}")
        None

  /** Run a data test on the engine of its models */
  private def runTest(test: ModelTest, run: ModelTestRun): StageResult =
    val config = test
      .engine
      .flatMap(e => profile.connectors.find(_.name == e))
      .getOrElse(profile.defaultEngine)
    try
      run.run(test) { (q, limit, ctx) =>
        given Context = ctx.withPinnedModels(PinnedModels.OnlyOf(() => config.name))
        engineSessionOf(config) match
          case Some(session) =>
            session.execute(q, limit)
          case None =>
            given QueryProgressMonitor = ctx.queryProgressMonitor
            val sql                    = GenSQL.generateSQLFromRelation(q, addHeader = false).sql
            TableRows.fromCrossPlatformResult(
              connectorProvider.getConnector(config).execute(sql),
              limit
            )
      }
      StageResult(test.name, StageState.Success, attempts = 1)
    catch
      case NonFatal(e) =>
        StageResult(test.name, StageState.Failed, attempts = 1, error = Some(e))

  /** Build a model, retrying failed attempts as its `retries` config allows */
  private def buildWithRetries(m: BuildModel, plan: ModelBuildPlan): StageResult =
    val config = StageExecutionConfig.fromConfigItems(m.spec.stageConfig)
    if config.timeoutMillis.isDefined then
      warn(s"timeout of model ${m.name} is not enforced by this wvlet CLI; use the JVM CLI for it")
    val startedAt                   = System.currentTimeMillis()
    var attempt                     = 0
    var result: Option[StageResult] = None
    while result.isEmpty do
      attempt += 1
      try
        buildModel(m, plan)
        val elapsed = System.currentTimeMillis() - startedAt
        result = Some(
          StageResult(
            m.name,
            StageState.Success,
            attempt,
            table = Some(m.targetName),
            rows = rowsOf(m)(using plan.context),
            elapsedMillis = Some(elapsed)
          )
        )
      catch
        case NonFatal(e) =>
          if attempt <= config.retries then
            val delay = config.retryDelayFor(attempt)
            warn(
              s"Building ${m.name} failed (attempt ${attempt}), retrying in ${delay} ms: ${e
                  .getMessage}"
            )
            Sleep.sleepMillis(delay)
          else
            result = Some(StageResult(m.name, StageState.Failed, attempt, error = Some(e)))
    result.get

  end buildWithRetries

  /**
    * Build the selected models of the plan in build order. Fails before building anything when an
    * unselected upstream model is not built yet. A failed model skips the models that read it. The
    * models written to an L-Store database commit together at the end, so a failed build publishes
    * none of them. An `incremental` model is skipped when its sources are unchanged, unless
    * `fullRefresh`. `contextMicros` sets the time the models' `current_date` and `now()` read, the
    * build's start by default. The data tests of the plan run on the built rows: a failed one skips
    * the models built on them, and fails the build
    */
  def build(
      planned: ModelBuildPlan,
      fullRefresh: Boolean = false,
      contextMicros: Option[Long] = None
  ): FlowExecutionResult =
    given ctx: Context = planned.context
    checkSameEngineReads(planned)
    planned.checkUpstreamsBuilt(isBuilt)
    val plan  = planned.withRunnableTests(workEnv)(isBuilt)
    val tests = ModelTestRun(plan, workEnv)
    building = true
    incremental = contextMicros.foldLeft(plan.incrementalBuild(fullRefresh))(_.withContextMicros(_))
    engineSessions.keys.toSeq.foreach(engineSessionOf)
    val runId    = ULID.newULIDString
    val recorder =
      Option.when(recordsRun)(
        BuildRunRecorder(
          FileFlowRunStore.forWorkEnv(workEnv),
          ModelBuildPlanner.BuildFlowName,
          runId,
          plan
            .steps
            .map {
              case m: BuildModel =>
                m.name
              case t: ModelTest =>
                t.name
            }
        )
      )
    var succeeded = false
    try
      val result =
        try
          buildModels(plan, tests, runId, recorder)
        catch
          case e: Throwable =>
            finishBuild(commit = false)
            throw e
      val actions = staged.toSeq.flatMap(_.buildActions).toMap
      finishBuild(commit = !result.hasError)
      succeeded = !result.hasError
      plan.withTestResults(plan.withRefreshActions(result, actions, engineOf), tests)
    finally
      recorder.foreach(_.finish(succeeded))

  end build

  private def finishBuild(commit: Boolean): Unit =
    building = false
    val sessions = staged.toSeq
    staged.clear()
    WvletEngineSession.finishBuilds(sessions, commit)

  private def buildModels(
      plan: ModelBuildPlan,
      tests: ModelTestRun,
      runId: String,
      recorder: Option[BuildRunRecorder]
  ): FlowExecutionResult =
    workEnv.info(s"Building ${plan.selected.size} models (run: ${runId})")
    // The models that aren't built and the tests that didn't pass
    val failed                                              = mutable.Set.empty[String]
    def cancelled(name: String, attempts: Int): StageResult =
      val r = StageResult.cancelledInBuild(name, attempts)
      recorder.foreach(_.finished(r))
      r
    def step(name: String, after: List[String])(body: => StageResult): StageResult =
      val r =
        if after.exists(failed.contains) then
          val skipped = StageResult(name, StageState.Skipped, attempts = 0)
          recorder.foreach(_.finished(skipped))
          skipped
        else if recorder.exists(_.isCancelRequested) then
          cancelled(name, attempts = 0)
        else
          recorder.foreach(_.started(name))
          val done = body
          // A request made while the last step ran must stop the commit too
          if done.state == StageState.Success && recorder.exists(_.isCancelRequested) then
            cancelled(name, done.attempts)
          else
            recorder.foreach(_.finished(done))
            done
      if r.state != StageState.Success then
        failed += name
      r
    val results = plan
      .steps
      .map {
        case m: BuildModel =>
          step(m.name, plan.graph.upstreams(m.name) ++ plan.gatesOf(m).map(_.name))(
            buildWithRetries(m, plan)
          )
        case t: ModelTest =>
          step(t.name, t.upstreams.map(_.name))(runTest(t, tests))
      }
    FlowExecutionResult(ModelBuildPlanner.BuildFlowName, runId, results)

  end buildModels

  override def close(): Unit =
    val sessions = engineSessions.values.toSeq
    engineSessions.clear()
    CloseAll((sessions :+ connectorProvider)*)

end ModelBuilder
