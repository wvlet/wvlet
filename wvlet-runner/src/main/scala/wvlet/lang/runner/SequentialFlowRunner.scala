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

import wvlet.lang.api.StatementSecrets
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.PinnedModels
import wvlet.lang.compiler.QueryCancel
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.transform.FlowParams
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.FunctionArg
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.model.plan.Save
import wvlet.lang.model.plan.TableRef
import wvlet.lang.model.plan.TableScan
import wvlet.lang.runner.FlowLowering.LoweredStage
import wvlet.lang.runner.FlowRunStore.SlotClaim
import wvlet.lang.runner.compat.LocalTime
import wvlet.lang.runner.compat.RunLease
import wvlet.lang.runner.compat.Sleep
import wvlet.lang.runner.connector.SqlConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.control.Control
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID

import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * Runs the flows of the npm and Native CLIs, by the rules of [[FlowRunState]] that the JVM's
  * executor uses too. One stage at a time runs on the caller's thread, on the in-process wvlet
  * engine, DuckDB, or Trino.
  *
  * A stage that waits (`wait`, `wait until`, or before a retry) holds up no other stage. The time
  * that it waits for another stage to end doesn't count toward its `timeout:`. A timeout stops a
  * statement where [[QueryCancel.withTimeout]] can, and otherwise fails the stage when the
  * statement ends. A cancel request stops the run before its next stage.
  *
  * What it can't run fails before the first stage: activities, shell commands, and other connectors
  */
class SequentialFlowRunner(
    loaded: FlowLoader.LoadedFlows,
    profile: Profile,
    workEnv: WorkEnv,
    activationSinks: List[ActivationSink] = SequentialFlowRunner.defaultActivationSinks,
    leaseMillis: Long = 60000L
) extends AutoCloseable
    with LogSupport:
  import SequentialFlowRunner.*

  private val store             = FileFlowRunStore.forWorkEnv(workEnv)
  private val files             = FlowRunFiles(FlowRunFiles.folderOf(workEnv))
  private val connectorProvider = SqlConnectorProvider(profile)
  private val sessions          = mutable.Map.empty[ConnectorConfig, WvletEngineSession]
  private val engines           = mutable.Map.empty[String, FlowStageEngine]

  private val defaultEngineName: String = profile.defaultEngine.name

  private def engineNameOf(ls: LoweredStage): String =
    ls.stage.engine.fold(defaultEngineName)(_.leafName)

  private def engineOf(name: String): FlowStageEngine = engines.getOrElseUpdate(
    name, {
      val config =
        if name == defaultEngineName then
          profile.defaultEngine
        else
          profile
            .connectors
            .find(_.name == name)
            .getOrElse(
              throw StatusCode
                .INVALID_ARGUMENT
                .newException(s"Connector '${name}' is not defined in the profile")
            )
      if WvletEngineSession.isInProcess(config) then
        WvletStageEngine(sessions.getOrElseUpdate(config, WvletEngineSession(config, workEnv.path)))
      else
        SqlConnectorStageEngine(config.dbType, connectorProvider.getConnector(config))
    }
  )

  private def engineOf(ls: LoweredStage): FlowStageEngine = engineOf(engineNameOf(ls))

  /** Run the flow with the given name, and then the flows that it jumps to */
  def run(name: String, args: List[FunctionArg] = Nil): FlowExecutionResult =
    val (unit, flow) = loaded.find(name)
    given Context    = loaded
      .compileResult
      .context
      .withCompilationUnit(unit)
      .newContext(Symbol.NoSymbol)
    run(flow, args, jumpDepth = 0)

  private def run(definition: FlowDef, args: List[FunctionArg], jumpDepth: Int)(using
      ctx: Context
  ): FlowExecutionResult =
    val schedule      = FlowScheduleConfig.fromFlow(definition)
    val startedAt     = System.currentTimeMillis()
    val paramBindings = FlowParams.bind(definition, args)
    val bindings      =
      FlowBindings.runTimeBindings(LocalTime.format(startedAt, schedule.timezone)) ++ paramBindings
    val runArgs = FlowBindings.renderBindings(paramBindings)
    ctx.global.addSecrets(StatementSecrets.valuesInArgs(runArgs))
    val flow    = FlowParams.substitute(definition, bindings)
    val lowered = FlowLowering.lower(flow)
    val owner   = ULID.newULIDString
    val plan    = FlowRunPlan(
      ULID.newULIDString,
      flow.name.name,
      lowered.stages,
      startedAt,
      args = runArgs,
      runTimeMillis = Some(startedAt),
      owner = Some(owner),
      hideSecrets = ctx.hideSecrets
    )
    workEnv.info(s"Executing flow ${plan.flowName} (run: ${plan.runId})")
    val unmet = FlowRunState.unmetDependency(
      flow,
      plan.runId,
      project = None,
      Some(store),
      rerunsOnSameUpstream = false,
      nowMillis = startedAt
    )
    unmet match
      case Some(reason) =>
        workEnv.info(s"Skipping all stages of flow ${plan.flowName}: ${reason}")
        val names = flow.stages.map(_.name.name).toSet
        skip(plan.copy(stages = plan.stages.filter(s => names.contains(s.name))))
      case None =>
        val jumpTargets = FlowPreflight.jumpTargetsOf(lowered.stages)
        checkRunnable(flow :: jumpTargets.values.toList)
        FlowPreflight.checkActivationTargets(flow :: jumpTargets.values.toList, activationSinks)
        val execution = Execution(definition, bindings, lowered, plan, schedule)
        if !execution.start() then
          workEnv.info(
            s"Flow ${plan.flowName} is at its concurrency limit; run ${plan.runId} is skipped"
          )
          skip(plan)
        else
          val result = execution.run()
          execution
            .jumps
            .foreach { target =>
              if jumpDepth + 1 > MaxJumpDepth then
                warn(s"Skipping jump to flow ${target}: max jump depth (${MaxJumpDepth}) reached")
              else
                workEnv.info(s"Jumping from flow ${plan.flowName} to flow ${target}")
                try
                  run(jumpTargets(target), Nil, jumpDepth + 1)
                catch
                  // This flow has its result
                  case e: WvletLangException if e.statusCode == StatusCode.FLOW_RUN_LOST =>
                    warn(e.getMessage)
            }
          result
    end match

  end run

  private def skip(plan: FlowRunPlan): FlowExecutionResult =
    val run = FlowRunState.start(plan).endOpenStages(StageState.Skipped)
    store.start(
      run.finishedRecord(System.currentTimeMillis()).copy(state = FlowRunRecord.STATE_SKIPPED),
      seen = None
    )
    run.result

  /** Fail when a stage needs what only the JVM's executor has */
  private def checkRunnable(flows: List[FlowDef]): Unit = flows.foreach { flow =>
    val stages                          = FlowLowering.lower(flow).stages
    def unsupported(what: String): Unit =
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"${what}, which only the JVM wvlet CLI runs. Install it with Homebrew or a release package: " +
            "https://wvlet.org/wvlet/docs/usage/install#homebrew-recommended"
        )
    val hooks = FlowNotifyConfig.fromFlow(flow)
    if !hooks.isEmpty then
      engineOf(defaultEngineName)
    (hooks.onFailure ++ hooks.onSuccess ++ hooks.onFinish)
      .map(_.target)
      .filter(isUnsupportedTarget)
      .foreach(t => unsupported(s"Flow ${flow.name.name} delivers to the connector '${t}'"))
    stages.foreach { ls =>
      val engine = engineNameOf(ls)
      if ls.activity.isDefined then
        unsupported(s"Stage ${ls.name} invokes an activity")
      ls.activateTargets
        .map(_.target)
        .filter(isUnsupportedTarget)
        .foreach(t => unsupported(s"Stage ${ls.name} delivers to the connector '${t}'"))
      if ls.shell.isDefined then
        unsupported(s"Stage ${ls.name} runs a shell command")
      profile
        .connectors
        .find(_.name == engine)
        .filterNot(c =>
          WvletEngineSession.isInProcess(c) || SupportedTypes.contains(c.`type`.toLowerCase)
        )
        .foreach(c =>
          unsupported(s"Stage ${ls.name} runs on the ${c.`type`} connector '${engine}'")
        )
      (ls.body.toList ++ ls.waitUntil.map(_.input)).foreach(
        _.traverse {
          case t: TableScan =>
            t.connectorName.foreach(checkOwnTable(ls, _, t.name.fullName))
          case t: TableRef =>
            // `connector.schema.table`. A shorter name may start with a schema of the engine
            t.name.fullName.split('.') match
              case Array(c, _, _) =>
                checkOwnTable(ls, c, t.name.fullName)
              case _ =>
        }
      )
      // Fails here when the engine can't be reached or isn't installed
      engineOf(engine)
    }
    FlowPreflight.checkStageEngines(stages, engineNameOf)
  }

  private def isConnector(name: String): Boolean = profile.connectors.exists(_.name == name)

  private def isUnsupportedTarget(target: String): Boolean =
    isConnector(target) && !activationSinks.exists(_.name == target)

  private def checkOwnTable(ls: LoweredStage, owner: String, table: String): Unit =
    val engine     = engineNameOf(ls)
    val ownCatalog = profile.connectors.find(_.name == engine).flatMap(_.catalog)
    if owner != engine && !ownCatalog.contains(owner) && isConnector(owner) then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"Stage ${ls.name} on '${engine}' reads '${table}' of connector '${owner}'. " +
            "This CLI's flows read only the tables of the engine that a stage runs on"
        )

  /**
    * An attempt of a stage that isn't at its end: about to run, or waiting
    *
    * @param isRetry
    *   Whether the attempt starts when the wait ends
    */
  private class Attempt(val stage: LoweredStage, val number: Int, var isRetry: Boolean):
    var startedAt = 0L
    var wakeAt    = 0L
    // The end of the stage's `wait`
    var waitsUntil             = 0L
    var deadline: Option[Long] = None
    var passedSensors          = 0
    // Whether it wrote where a retry would write again: to a saved table or an activation target
    var hasWritten      = false
    def name: String    = stage.name
    def isPast(t: Long) = deadline.exists(_ <= t)

  private class Execution(
      definition: FlowDef,
      bindings: Map[String, Expression],
      lowered: FlowLowering.LoweredFlow,
      plan: FlowRunPlan,
      schedule: FlowScheduleConfig
  )(using ctx: Context):
    private var state = FlowRunState.start(
      plan,
      withRequests = plan.stages.filter(engineOf(_).supportsRequests).map(_.name).toSet
    )

    private val attempts                   = mutable.ListBuffer.empty[Attempt]
    private var cancelled                  = false
    private var timedOut                   = false
    private var lease: Option[RunLease]    = None
    private var flowDeadline: Option[Long] = None

    private def now: Long = System.currentTimeMillis()

    /** The flows that the run continues in. A timed-out or cancelled run doesn't jump */
    def jumps: List[String] =
      if cancelled || timedOut then
        Nil
      else
        state.jumps.distinct

    /** Record the run. False when its flow is at its concurrency limit */
    def start(): Boolean =
      val record = state.runningRecord(now + leaseMillis)
      schedule.concurrency match
        case Some(limit) =>
          store.claimRunSlot(record, limit) match
            case SlotClaim.Claimed =>
              true
            case SlotClaim.NoFreeSlot =>
              false
            case SlotClaim.RunLost =>
              throw lost
        case None =>
          if !store.start(record, seen = None) then
            throw lost
          true

    private def lost = StatusCode
      .FLOW_RUN_LOST
      .newException(
        s"Run ${plan.runId} is not this execution's any more: another process ended or deleted it"
      )

    private def save(record: => FlowRunRecord): Unit =
      state = state.withEndTimes(now)
      val saved = lease.fold(store.save(record))(_.writing(store.save(record)))
      if !saved then
        throw lost

    private def saveProgress(): Unit = save(state.runningRecord(now + leaseMillis))

    def run(): FlowExecutionResult =
      flowDeadline = schedule.timeoutMillis.map(now + _)
      lease = Some(
        RunLease.keep(files.fileOf(plan.runId), plan.owner.get, leaseMillis)(
          store.refreshLease(plan.runId, plan.owner, now + leaseMillis)
        )
      )
      try
        while !state.isDone do
          val before = state
          step()
          if state != before then
            saveProgress()
        val finishedAt = now
        save(state.finishedRecord(finishedAt))
        store.clearCancelRequest(plan.runId)
        val result = state.result
        workEnv.info(s"Completed flow ${plan.flowName} (run: ${plan.runId})")
        dropTablesOfOtherEngines(result)
        FlowNotifier(engineOf(defaultEngineName), activationSinks, workEnv).notify(
          definition,
          result,
          state.finishedRecord(finishedAt),
          LocalTime.format(_, schedule.timezone)
        )
        result
      finally
        lease.foreach(_.close())

    // The run tables on the default engine are cleaned up with their run
    private def dropTablesOfOtherEngines(result: FlowExecutionResult): Unit =
      if result.isSuccess then
        lowered
          .stages
          .filter(_.stage.engine.isDefined)
          .foreach { ls =>
            try
              engineOf(ls).dropTable(plan.tableOf(ls.name))
            catch
              case NonFatal(e) =>
                debug(s"Failed to drop run table of stage ${ls.name}: ${e.getMessage}")
          }

    /** Take the next step of the run: end it, start or continue one attempt, or sleep */
    private def step(): Unit =
      if store.cancelRequested(plan.runId) then
        workEnv.info(s"Cancellation of run ${plan.runId} was requested; cancelling")
        cancelled = true
        state = state.cancel()
      else if flowDeadline.exists(_ <= now) then
        endByTimeout()
      else
        val (next, decisions) = state.schedule(now, limit = 1)
        state = next
        decisions.foreach {
          case StageDecision.Start(ls, number) =>
            attempts += started(Attempt(ls, number, isRetry = false))
          case StageDecision.Skip(ls) =>
            workEnv.info(s"Stage ${ls.name} is skipped")
        }
        attempts.minByOption(_.wakeAt) match
          case Some(a) if a.wakeAt <= now =>
            continue(a)
          case Some(a) if decisions.isEmpty =>
            val wakeAt = flowDeadline.fold(a.wakeAt)(_.min(a.wakeAt))
            Sleep.sleepMillis((wakeAt - now).max(1L).min(CancelPollMillis))
          case None if decisions.isEmpty =>
            state = state.endOpenStages(StageState.Skipped)
          case _ =>

    private def endByTimeout(): Unit =
      timedOut = true
      val message =
        s"Flow ${plan.flowName} timed out after ${schedule
            .timeoutMillis
            .getOrElse(0L)}ms (run: ${plan.runId})"
      workEnv.error(message)
      state = state.failOpenStages(StatusCode.OPERATION_TIMED_OUT.newException(message))

    private def started(a: Attempt): Attempt =
      val config = plan.stageConfigs(a.name)
      workEnv.info(s"Running stage ${a.name} (attempt ${a.number}/${config.retries + 1})")
      a.isRetry = false
      a.startedAt = now
      a.deadline = config.timeoutMillis.map(a.startedAt + _)
      a.waitsUntil = a.stage.waitMillis.fold(0L)(a.startedAt + _)
      wakeAt(a, a.waitsUntil)
      a

    /** Goes on at `time`, or when the attempt times out */
    private def wakeAt(a: Attempt, time: Long): Unit = a.wakeAt = a.deadline.fold(time)(_.min(time))

    /** Run what the attempt has to do now. It ends, or sets when it goes on */
    private def continue(a: Attempt): Unit =
      if a.isRetry then
        state = state.retry(a.name, now).getOrElse(state)
        started(a)
      if a.wakeAt <= now then
        val begin = now
        saveProgress()
        val isWaiting =
          try
            if a.isPast(now) then
              throw stageTimeout(a)
            val waits = QueryCancel.withTimeout(remainingMillis(a))(proceed(a))
            if a.isPast(now) then
              throw stageTimeout(a)
            waits
          catch
            case NonFatal(e) =>
              if flowDeadline.exists(_ <= now) then
                endByTimeout()
              else
                val isLate = a.isPast(now) && isTimeout(e)
                ended(
                  a,
                  Some(
                    if isLate then
                      stageTimeout(a)
                    else
                      e
                  ),
                  retriable = !(isLate && a.hasWritten)
                )
              true
        if !isWaiting then
          ended(a, None)
        // The other attempts couldn't go on meanwhile
        val spent = now - begin
        attempts
          .filter(_ ne a)
          .foreach { o =>
            o.deadline = o.deadline.map(_ + spent)
            if o.waitsUntil > now then
              wakeAt(o, o.waitsUntil)
          }
      end if

    end continue

    private def remainingMillis(a: Attempt): Option[Long] = (a.deadline ++ flowDeadline)
      .minOption
      .map(d => (d - now).max(1L))

    private def stageTimeout(a: Attempt): Throwable = StatusCode
      .OPERATION_TIMED_OUT
      .newException(
        s"Stage ${a.name} timed out after ${plan
            .stageConfigs(a.name)
            .timeoutMillis
            .getOrElse(0L)}ms" + (
          if a.hasWritten then
            ". Its rows are already written, so it isn't retried"
          else
            ""
        )
      )

    private def isTimeout(e: Throwable): Boolean =
      e match
        case w: WvletLangException =>
          w.statusCode == StatusCode.OPERATION_TIMED_OUT
        case _ =>
          false

    /** The sensors of the stage, and then its body. True when the stage waits for a sensor */
    private def proceed(a: Attempt): Boolean =
      def typed() =
        val (stage, context) = FlowLoader.typedStage(
          loaded.typeStage,
          definition,
          bindings,
          a.stage
        )
        (stage, context.withPinnedModels(PinnedModels.OnlyOf(() => engineNameOf(a.stage))))
      var waits = false
      while !waits && a.passedSensors < a.stage.waitUntil.size do
        val (stage, typedContext) = typed()
        val poll                  = FlowLowering.sensorPollRelation(
          stage.waitUntil(a.passedSensors),
          plan.stageNames,
          plan.tableOf,
          lowered.routeFilters,
          a.name
        )
        if engineOf(a.stage).hasRows(poll)(using typedContext) then
          a.passedSensors += 1
        else
          val interval = plan.stageConfigs(a.name).pollIntervalMillis.max(1L)
          wakeAt(a, now + interval)
          state = state.sensorWaiting(a.name, a.startedAt, now)
          waits = true
      if !waits then
        state = state.sensorCleared(a.name)
        val (stage, typedContext) = typed()
        materialize(stage)(using typedContext)
        a.hasWritten = stage.body.exists(_.isInstanceOf[Save])
        activate(a)
      waits

    end proceed

    private def materialize(ls: LoweredStage)(using Context): Unit =
      val body = ls
        .body
        .getOrElse(
          throw StatusCode.NOT_IMPLEMENTED.newException(s"Stage ${ls.name} has no executable body")
        )
      FlowLowering.rewriteStageRefs(
        body,
        ls.name,
        plan.stageNames,
        plan.tableOf,
        lowered.routeFilters
      ) match
        case save: Save =>
          engineOf(ls).save(save, hooksOf(ls))
        case query =>
          engineOf(ls).createTableAs(plan.tableOf(ls.name), query, hooksOf(ls))

    private def hooksOf(ls: LoweredStage): StatementHooks = NoHooks.copy(request =
      state.progress(ls.name).request
    )

    private def activate(a: Attempt)(using Context): Unit = a
      .stage
      .activateTargets
      .foreach { spec =>
        activationSinks
          .find(_.name == spec.target)
          .foreach { sink =>
            workEnv.info(s"[activate] stage ${a.name}: delivering its rows to '${spec.target}'")
            sink.activate(
              ActivationRequest(
                spec.target,
                spec.params,
                a.name,
                plan.tableOf(a.name),
                engineOf(a.stage).activationSource
              )
            )
            a.hasWritten = true
          }
      }

    private def ended(a: Attempt, error: Option[Throwable], retriable: Boolean = true): Unit =
      attempts -= a
      val (next, outcome) =
        error match
          case None =>
            state.attemptSucceeded(a.stage, a.number, now)
          case Some(e) =>
            state.attemptFailed(a.stage, a.number, e, retriable = retriable)
      state = next
      outcome match
        case AttemptOutcome.Succeeded =>
          state = state.rowsCounted(a.name, rowsOf(a.stage))
        case AttemptOutcome.Failed(e) =>
          workEnv.error(s"Stage ${a.name} failed after ${a.number} attempts: ${e.getMessage}")
        case AttemptOutcome.Retry(number, delay) =>
          workEnv.warn(s"Stage ${a.name} attempt ${a.number} failed, retrying in ${delay}ms")
          val retry = Attempt(a.stage, number, isRetry = true)
          retry.wakeAt = now + delay
          attempts += retry
        case AttemptOutcome.Cancelled | AttemptOutcome.Ignored =>

    private def rowsOf(ls: LoweredStage): Option[Long] =
      try
        ls.body match
          case Some(_: Save) =>
            None
          case _ =>
            engineOf(ls).rowCount(plan.tableOf(ls.name))
      catch
        case NonFatal(e) =>
          debug(s"Failed to count the rows of stage ${ls.name}: ${e.getMessage}")
          None

  end Execution

  override def close(): Unit = Control.closeResources((sessions.values.toSeq :+ connectorProvider)*)

end SequentialFlowRunner

object SequentialFlowRunner:
  // As FlowExecutorConfig of the JVM
  private val MaxJumpDepth     = 8
  private val CancelPollMillis = 500L

  private val SupportedTypes = Set("duckdb", "trino")

  private val NoHooks = StatementHooks(_ => (), () => ())

  def defaultActivationSinks: List[ActivationSink] = List(FileActivationSink(), UniWebhookSink())
