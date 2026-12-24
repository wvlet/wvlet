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

import wvlet.lang.compiler.QueryPlacement
import wvlet.lang.engine.runtime.PlanAccelerator
import wvlet.lang.runner.activity.CommandRunner
import wvlet.lang.runner.activity.ItemStore
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.access.AccessControl
import wvlet.lang.access.Principal
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.CompileResult
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.pipeline.IncrementalBuild
import wvlet.lang.compiler.pipeline.RefreshAction
import wvlet.lang.compiler.transform.FlowCheck
import wvlet.lang.model.expr.FunctionArg
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.Query
import wvlet.lang.model.plan.RunFlow
import wvlet.lang.connector.Connector
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineConnector
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.control.Control
import wvlet.uni.log.LogSupport

import java.time.ZonedDateTime
import scala.collection.mutable

/**
  * Compiles the flows of a work folder and executes (or resumes) them with profile-selected
  * connectors. Shared by the `wvlet flow` CLI and the server's flow mutation API so both launch
  * runs through the same path
  */
object FlowRunLauncher extends LogSupport:

  /** Flow definitions compiled from the .wv sources of a work folder, with their defining units */
  case class LoadedFlows(
      flows: List[(CompilationUnit, FlowDef)],
      compileResult: CompileResult,
      typesFiles: Boolean
  ):
    /**
      * Loading sends no request for the remote files that stages read: a stage gets their types
      * right before it runs, as they are then
      */
    def typeStage: StageTyping =
      (flow, stage) =>
        for
          unit <- unitOf(flow)
          if typesFiles
          (result, typed) <- compileResult.withRemoteTypes(unit, flow, Some(stage))
          // The same text, so the same place
          f <- FlowRunLauncher.flowsOf(typed).find(f => f.name == flow.name && f.span == flow.span)
        yield f -> result.context.withCompilationUnit(typed).newContext(Symbol.NoSymbol)

    // The unit of `flow`, by its place when a jump found it by its symbol: names may repeat
    private def unitOf(flow: FlowDef): Option[CompilationUnit] = flows
      .find(_._2 eq flow)
      .orElse(
        flows.filter((_, f) => f.name == flow.name && f.span == flow.span) match
          case List(one) =>
            Some(one)
          case _ =>
            None
      )
      .map(_._1)

    /** The flow with the given name, or a FLOW_NOT_FOUND error listing the available flows */
    def find(name: String): (CompilationUnit, FlowDef) = flows
      .find(_._2.name.name == name)
      .getOrElse(throw errorOfMissing(name))

    /** The compile error of the file that defines the flow, if that is why it is missing */
    private def errorOfMissing(name: String): Throwable =
      val failures = compileResult.failureReport
      failures
        .collectFirst {
          case (unit, e) if flowsIn(unit.unresolvedPlan).exists(_.name.name == name) =>
            e
        }
        .getOrElse {
          val available =
            s"Flow '${name}' is not found. Available flows: ${flows
                .map(_._2.name.name)
                .mkString(", ")}"
          // A file that can't be parsed may define the flow
          val message =
            if failures.isEmpty then
              available
            else
              s"${available}\nFiles with compile errors:\n${failures
                  .values
                  .map(_.getMessage)
                  .mkString("\n")}"
          StatusCode.FLOW_NOT_FOUND.newException(message)
        }

  end LoadedFlows

  /**
    * Parse a flow reference (`F` or `F(segment = 'a')`) with the regular wvlet parser, so the CLI,
    * the server, and the `run flow` statement share one syntax
    */
  def parseFlowCall(input: String): (String, List[FunctionArg]) =
    val unit = CompilationUnit.fromWvletString(s"run flow ${input}")
    val plan = ParserPhase.parseOnly(unit)
    var parsed: Option[(String, List[FunctionArg])] = None
    plan.traverse { case q: Query =>
      q.child match
        case r: RunFlow =>
          parsed = Some((r.flowName.fullName, r.args))
        case _ =>
    }
    parsed.getOrElse(
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Invalid flow reference '${input}': expected a flow name or a flow call like \"F(param = 'value')\""
        )
    )

  /**
    * Compile all .wv files in the work folder and collect flow definitions. With the `profile` that
    * will run them, the in-process wvlet engine types the data files they read. Runs of the result
    * execute as `principal`, each stage checked against its grants in `accessControl` when it runs
    */
  def loadFlows(
      workFolder: String,
      workEnv: WorkEnv,
      profile: Option[Profile] = None,
      principal: Principal = Principal.admin,
      accessControl: AccessControl = AccessControl.allowAll
  ): LoadedFlows =
    val compiler = Compiler(
      CompilerOptions(sourceFolders = List(workFolder), workEnv = workEnv).withSchemaFiles(
        profile.toList.flatMap(_.schemaFiles)
      )
    )
    compiler.setAccessControl(principal, accessControl)
    val engine = profile.map(_.defaultEngine).filter(WvletEngineSession.isInProcess)
    engine.foreach { e =>
      WvletEngineSession.typeFilesWithEngine(
        compiler,
        workEnv.path,
        WvletEngineSession.readsBinaryAsString(e)
      )
    }
    val compileResult = compiler.compile()
    profile.foreach(checkActivationTargets(compileResult, _))
    val flows = compileResult
      .units
      .filterNot(_.isFailed)
      .flatMap(unit => flowsOf(unit).map(unit -> _))
    LoadedFlows(flows, compileResult, typesFiles = engine.isDefined)

  end loadFlows

  /** Only the profile that runs the flows knows the targets, so the compiler can't check them */
  private def checkActivationTargets(compileResult: CompileResult, profile: Profile): Unit =
    val targets =
      (FlowExecutor.defaultActivationSinks.map(_.name) ++ profile.connectors.map(_.name)).toSet
    compileResult
      .units
      .filterNot(_.isFailed)
      .foreach { unit =>
        given Context = compileResult.context.withCompilationUnit(unit)
        try
          flowsOf(unit).foreach(FlowCheck.checkActivationTargets(_, targets))
        catch
          case e: WvletLangException =>
            unit.setFailed(e)
      }

  private def flowsOf(unit: CompilationUnit): List[FlowDef] = flowsIn(unit.resolvedPlan)

  private def flowsIn(plan: LogicalPlan): List[FlowDef] =
    val flows = List.newBuilder[FlowDef]
    plan.traverse { case f: FlowDef =>
      flows += f
    }
    flows.result()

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
      typeStage: StageTyping = StageTyping.none
  ): (FlowExecutionResult, Map[String, RefreshAction]) =
    Control.withResource(ConnectorProvider(workEnv, cluster = run.cluster)) { dbConnectorProvider =>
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

      val executor = FlowExecutor(
        connector,
        workEnv,
        registry = Some(store),
        engineResolver = Some(name =>
          profile
            .connectors
            .find(_.name == name)
            .map(c => staged(dbConnectorProvider.getConnector(c)))
            .getOrElse(
              throw StatusCode
                .INVALID_ARGUMENT
                .newException(s"Connector '${name}' is not defined in the profile")
            )
        ),
        defaultEngineName = profile.defaultEngine.name,
        activationSinks =
          FlowExecutor.defaultActivationSinks ++
            profile
              .connectors
              .map(c => ConnectorActivationSink(c.name, () => dbConnectorProvider.getConnector(c))),
        taskQueue = taskQueue,
        itemStore = itemStore,
        project = run.project,
        revision = run.revision,
        auditUser = run.auditUser,
        waitForRunSlot = run.waitForRunSlot,
        isCancelRequested = run.isCancelRequested,
        stageSlots = run.stageSlots,
        typeStage = typeStage,
        commandRunner = run.commandRunner
      )
      val result =
        try
          executor.execute(flow, resumeFrom, args, runTime = run.runTime, runId = run.runId)
        catch
          case e: Throwable =>
            WvletEngineSession.finishBuilds(sessions.toSeq, publish = false)
            throw e
      val actions = sessions.toSeq.flatMap(_.buildActions).toMap
      // A failed build publishes none of its models
      WvletEngineSession.finishBuilds(sessions.toSeq, publish = !result.hasError)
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
    commandRunner: Option[CommandRunner] = None
):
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
