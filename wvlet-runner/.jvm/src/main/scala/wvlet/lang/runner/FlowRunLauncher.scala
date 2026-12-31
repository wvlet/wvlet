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
import wvlet.lang.compiler.QueryPlacement
import wvlet.lang.engine.catalog.LocationCredentials
import wvlet.lang.engine.runtime.PlanAccelerator
import wvlet.lang.runner.activity.CommandRunner
import wvlet.lang.runner.activity.ItemStore
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.CompileResult
import wvlet.lang.compiler.CompileWith
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.pipeline.IncrementalBuild
import wvlet.lang.compiler.pipeline.RefreshAction
import wvlet.lang.model.expr.FunctionArg
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.connector.Connector
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.SharedDatabases
import wvlet.lang.runner.engine.WvletEngineConnector
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.lang.runner.federation.DataBoundary
import wvlet.uni.control.Control
import wvlet.uni.log.LogSupport

import java.time.ZonedDateTime
import scala.collection.mutable
import scala.concurrent.duration.FiniteDuration

/**
  * Compiles the flows of a work folder and executes (or resumes) them with profile-selected
  * connectors. Shared by the `wvlet flow` CLI and the server's flow mutation API so both launch
  * runs through the same path
  */
object FlowRunLauncher extends LogSupport:

  export FlowLoader.LoadedFlows
  export FlowLoader.parseFlowCall

  /**
    * [[FlowLoader.loadFlows]], with the tables of the connectors of `connectors`, by default the
    * `profile` that runs the flows. A connector opens when a flow names one of its tables, and
    * closes after compiling, so the loaded flows hold no database
    */
  def loadFlows(
      workFolder: String,
      workEnv: WorkEnv,
      profile: Option[Profile] = None,
      principal: Principal = Principal.admin,
      accessControl: AccessControl = AccessControl.allowAll,
      connectors: Option[Profile] = None,
      sharedDatabases: Option[SharedDatabases] = None
  ): LoadedFlows = FlowLoader.loadFlows(
    workFolder,
    workEnv,
    profile,
    principal,
    accessControl,
    connectors
      .orElse(profile)
      .fold(CompileWith.default)(ConnectorCatalogs.compileWith(_, workEnv, sharedDatabases))
  )

  /**
    * Execute (or resume) a compiled flow. Connectors are resolved through the profile, and run
    * records land in the given store (owned by the caller). Activity stages dispatch to the workers
    * of the given task queue, and their items are recorded in the given item store (owned by the
    * caller)
    */
  def execute(
      loaded: LoadedFlows,
      flowName: String,
      profile: Profile,
      workEnv: WorkEnv,
      store: FlowRunStore,
      resumeFrom: Option[FlowRunRecord] = None,
      args: List[FunctionArg] = Nil,
      taskQueue: Option[TaskQueue] = None,
      itemStore: Option[ItemStore] = None,
      run: FlowRunOptions = FlowRunOptions()
  ): FlowExecutionResult =
    val (unit, flow) = loaded.find(flowName)
    runFlowDef(
      flow,
      unit,
      loaded.compileResult,
      profile,
      workEnv,
      store,
      resumeFrom,
      args,
      taskQueue,
      itemStore,
      run = run,
      typeStage = loaded.typeStage
    )._1

  end execute

  /**
    * Execute (or resume) the given flow definition, compiled in the given unit. Also runs flows
    * planned by the compiler rather than written by the user, such as `wvlet build`
    */
  def executeFlowDef(
      flow: FlowDef,
      unit: CompilationUnit,
      compileResult: CompileResult,
      profile: Profile,
      workEnv: WorkEnv,
      store: FlowRunStore,
      resumeFrom: Option[FlowRunRecord] = None,
      args: List[FunctionArg] = Nil,
      taskQueue: Option[TaskQueue] = None,
      itemStore: Option[ItemStore] = None,
      oneTransaction: Boolean = false,
      incremental: IncrementalBuild = IncrementalBuild.empty
  ): FlowExecutionResult =
    runFlowDef(
      flow,
      unit,
      compileResult,
      profile,
      workEnv,
      store,
      resumeFrom,
      args,
      taskQueue,
      itemStore,
      oneTransaction,
      incremental
    )._1

  private def connectorOf(
      profile: Profile,
      connectors: ConnectorProvider,
      name: String
  ): Connector = profile
    .connectors
    .find(_.name == name)
    .map(connectors.getConnector)
    .getOrElse(
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Connector '${name}' is not defined in the profile")
    )

  private def activationSinksOf(
      profile: Profile,
      connectors: ConnectorProvider
  ): List[ActivationSink] =
    FlowExecutor.defaultActivationSinks ++
      profile.connectors.map(c => ConnectorActivationSink(c.name, () => connectors.getConnector(c)))

  /**
    * An executor for several runs that share `connectors`, whose stages and activations may name
    * any connector of `profile`
    */
  def executorOf(
      profile: Profile,
      connectors: ConnectorProvider,
      workEnv: WorkEnv,
      store: FlowRunStore,
      itemStore: ItemStore,
      typeStage: StageTyping,
      rerunsOnSameUpstream: Boolean = false
  ): FlowExecutor = FlowExecutor(
    connectors.getConnector(profile.defaultEngine),
    workEnv,
    registry = Some(store),
    engineResolver = Some(connectorOf(profile, connectors, _)),
    defaultEngineName = profile.defaultEngine.name,
    dataBoundary = DataBoundary(profile.connectors),
    activationSinks = activationSinksOf(profile, connectors),
    itemStore = Some(itemStore),
    typeStage = typeStage,
    rerunsOnSameUpstream = rerunsOnSameUpstream
  )

  /**
    * [[executeFlowDef]], also returning the action each `incremental` model of `incremental` took,
    * by target name
    */
  def runFlowDef(
      flow: FlowDef,
      unit: CompilationUnit,
      compileResult: CompileResult,
      profile: Profile,
      workEnv: WorkEnv,
      store: FlowRunStore,
      resumeFrom: Option[FlowRunRecord] = None,
      args: List[FunctionArg] = Nil,
      taskQueue: Option[TaskQueue] = None,
      itemStore: Option[ItemStore] = None,
      oneTransaction: Boolean = false,
      incremental: IncrementalBuild = IncrementalBuild.empty,
      run: FlowRunOptions = FlowRunOptions(),
      typeStage: StageTyping = StageTyping.none,
      stageTests: Map[String, StageTest] = Map.empty
  ): (FlowExecutionResult, Map[String, RefreshAction]) =
    val global = compileResult.context.global
    Control.withResource(
      ConnectorProvider(
        workEnv,
        cluster = run.cluster,
        locationCredentials = Some(LocationCredentials(global.principal, global.accessControl)),
        sharedDatabases = run.sharedDatabases
      )
    ) { dbConnectorProvider =>
      // The flow may have been compiled before a database was shared
      ConnectorCatalogs.shareDatabases(
        global,
        dbConnectorProvider,
        profile,
        profile.connectors.filter(WvletEngineSession.isInProcess),
        dbConnectorProvider.getConnector
      )
      // With oneTransaction, the wvlet engine sessions the stages use stage their L-Store writes
      // and commit them when every stage succeeded
      val sessions                        = mutable.LinkedHashSet.empty[WvletEngineSession]
      def staged(c: Connector): Connector =
        c match
          case w: WvletEngineConnector if oneTransaction =>
            sessions.synchronized {
              if sessions.add(w.session) then
                w.session.beginBuild(incremental)
            }
          case _ =>
        c
      // A SQL connector, or the in-process wvlet engine, which runs stages as plans
      val connector = staged(dbConnectorProvider.getConnector(profile.defaultEngine))

      given ctx: Context = compileResult
        .context
        .withCompilationUnit(unit)
        .newContext(Symbol.NoSymbol)
        .withRequiredPlacement(run.cluster.map(_ => QueryPlacement.Cluster))

      var isFinished                           = false
      var actions                              = Map.empty[String, RefreshAction]
      def finishBuilds(publish: Boolean): Unit =
        isFinished = true
        actions = sessions.toSeq.flatMap(_.buildActions).toMap
        WvletEngineSession.finishBuilds(sessions.toSeq, publish)

      val executor = FlowExecutor(
        connector,
        workEnv,
        registry = Some(store),
        engineResolver = Some(name => staged(connectorOf(profile, dbConnectorProvider, name))),
        defaultEngineName = profile.defaultEngine.name,
        activationSinks = activationSinksOf(profile, dbConnectorProvider),
        taskQueue = taskQueue,
        itemStore = itemStore,
        project = run.project,
        revision = run.revision,
        auditUser = run.auditUser,
        waitForRunSlot = run.waitForRunSlot,
        isCancelRequested = run.isCancelRequested,
        stageSlots = run.stageSlots,
        typeStage = typeStage,
        commandRunner = run.commandRunner,
        stageTests = stageTests,
        forBuild = oneTransaction,
        publish = () => finishBuilds(publish = true),
        remoteStages = run.stageLauncher.map(RemoteStages(_, compileResult, profile)),
        dataBoundary = DataBoundary(profile.connectors),
        maxStatementTime = run.maxStatementTime
      )
      val result =
        try
          val r = executor.execute(flow, resumeFrom, args, runTime = run.runTime, runId = run.runId)
          if oneTransaction then
            r.withCancelledAsErrors
          else
            r
        catch
          case e: Throwable =>
            if !isFinished then
              WvletEngineSession.finishBuilds(sessions.toSeq, publish = false)
            throw e
      // A failed or cancelled build publishes none of its models
      if !isFinished then
        finishBuilds(publish = !result.hasError)
      (result, actions)
    }

  end runFlowDef

end FlowRunLauncher

/**
  * How one flow run is started
  *
  * @param runTime
  *   The logical run time (`run_time`), e.g. a schedule's fire time; default: now
  * @param runId
  *   The id of a new run, chosen by the caller to report it before the run starts
  * @param project
  *   The deployed project the flow was compiled from
  * @param revision
  *   The project revision the flow was compiled from
  * @param auditUser
  *   The user the run executes as, tagged with the run id on statements sent to external engines
  *   when the run is not started by a query
  * @param waitForRunSlot
  *   Whether a run over its flow's `concurrency:` limit waits instead of being skipped
  * @param isCancelRequested
  *   Asked regularly while the run executes, besides the run store
  * @param stageSlots
  *   Where the run's stages get the slots their queries run in
  * @param cluster
  *   The cluster that stages on the in-process wvlet engine must run on; None to run them here
  * @param commandRunner
  *   Runs the commands of `sh"..."` stages, which fail without one
  * @param stageLauncher
  *   Runs query stages in other processes, which share the tables through an L-Store database on an
  *   object store; None to run them here
  * @param maxStatementTime
  *   How long a statement of a stage may run; None for no limit
  * @param sharedDatabases
  *   The databases that the server shares by name with every run
  */
case class FlowRunOptions(
    runTime: Option[ZonedDateTime] = None,
    runId: Option[String] = None,
    project: Option[String] = None,
    revision: Option[Int] = None,
    auditUser: Option[String] = None,
    waitForRunSlot: Boolean = false,
    isCancelRequested: () => Boolean = () => false,
    stageSlots: StageSlots = StageSlots.unlimited,
    cluster: Option[PlanAccelerator] = None,
    commandRunner: Option[CommandRunner] = None,
    stageLauncher: Option[FlowStageLauncher] = None,
    maxStatementTime: Option[FiniteDuration] = None,
    sharedDatabases: Option[SharedDatabases] = None
):
  def withSharedDatabases(d: SharedDatabases): FlowRunOptions = copy(sharedDatabases = Some(d))
  def noSharedDatabases(): FlowRunOptions                     = copy(sharedDatabases = None)
  def withMaxStatementTime(d: FiniteDuration): FlowRunOptions = copy(maxStatementTime = Some(d))
  def noMaxStatementTime(): FlowRunOptions                    = copy(maxStatementTime = None)
  def withStageLauncher(l: FlowStageLauncher): FlowRunOptions = copy(stageLauncher = Some(l))
  def noStageLauncher(): FlowRunOptions                       = copy(stageLauncher = None)
  def withCommandRunner(r: CommandRunner): FlowRunOptions     = copy(commandRunner = Some(r))
  def noCommandRunner(): FlowRunOptions                       = copy(commandRunner = None)
  def withRunTime(t: ZonedDateTime): FlowRunOptions           = copy(runTime = Some(t))
  def noRunTime(): FlowRunOptions                             = copy(runTime = None)
  def withRunId(id: String): FlowRunOptions                   = copy(runId = Some(id))
  def noRunId(): FlowRunOptions                               = copy(runId = None)
  def withProject(name: String): FlowRunOptions               = copy(project = Some(name))
  def noProject(): FlowRunOptions                             = copy(project = None)
  def withRevision(n: Int): FlowRunOptions                    = copy(revision = Some(n))
  def noRevision(): FlowRunOptions                            = copy(revision = None)
  def withAuditUser(user: String): FlowRunOptions             = copy(auditUser = Some(user))
  def noAuditUser(): FlowRunOptions                           = copy(auditUser = None)
  def withWaitForRunSlot(b: Boolean): FlowRunOptions          = copy(waitForRunSlot = b)
  def withIsCancelRequested(f: () => Boolean): FlowRunOptions = copy(isCancelRequested = f)
  def withStageSlots(slots: StageSlots): FlowRunOptions       = copy(stageSlots = slots)
  def withCluster(a: PlanAccelerator): FlowRunOptions         = copy(cluster = Some(a))
  def noCluster(): FlowRunOptions                             = copy(cluster = None)

end FlowRunOptions
