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

import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.compiler.query.QueryAudit
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.FlowSymbolInfo
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.analyzer.AccessCheck
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.compiler.transform.FlowCheck
import wvlet.lang.compiler.transform.FlowParams
import wvlet.lang.compiler.transform.ShellStage
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*
import wvlet.lang.connector.CancellableStatement
import wvlet.lang.connector.Connector
import wvlet.lang.connector.DBConnector
import wvlet.lang.runner.activity.ActivityExecutor
import wvlet.lang.runner.activity.ActivityJson
import wvlet.lang.runner.activity.BatchConfig
import wvlet.lang.runner.activity.BatchExecutor
import wvlet.lang.runner.activity.BatchResult
import wvlet.lang.runner.activity.CommandRunner
import wvlet.lang.runner.activity.InMemoryItemStore
import wvlet.lang.runner.activity.ItemRecord
import wvlet.lang.runner.activity.ItemState
import wvlet.lang.runner.activity.ItemStore
import wvlet.lang.runner.activity.CommandOrigin
import wvlet.lang.runner.activity.StageCommand
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.runner.activity.TaskQueueActivityExecutor
import wvlet.lang.runner.activity.Uninterruptible
import wvlet.lang.runner.connector.RemoteEstimate
import wvlet.lang.runner.connector.RemotePartStats
import wvlet.lang.runner.connector.SourceTableStaging
import wvlet.lang.runner.federation.FederationOption
import wvlet.lang.runner.federation.FederationOptions
import wvlet.lang.runner.federation.FederationParts
import wvlet.lang.runner.federation.FederationSplit
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID

import java.time.ZonedDateTime
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.ThreadFactory
import java.util.concurrent.TimeUnit
import scala.collection.mutable
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/**
  * Configuration of the flow executor
  *
  * @param maxParallelism
  *   Maximum number of stages that can run concurrently
  * @param cancelPollIntervalMillis
  *   Interval for polling the run registry for cross-process cancellation requests
  * @param maxJumpDepth
  *   Maximum depth of `-> Flow` jump chains; guards against jump cycles (flow A -> B -> A)
  * @param leaseTimeoutMillis
  *   Liveness lease duration of the run record. The executor refreshes the lease periodically while
  *   running; a running record whose lease has expired (e.g. after a process crash) frees its
  *   `concurrency:` slot and is treated as failed by cross-flow dependency evaluation
  */
case class FlowExecutorConfig(
    maxParallelism: Int = 4,
    cancelPollIntervalMillis: Long = 500L,
    maxJumpDepth: Int = 8,
    leaseTimeoutMillis: Long = 60_000L
):
  def withMaxParallelism(n: Int): FlowExecutorConfig                 = copy(maxParallelism = n)
  def withCancelPollIntervalMillis(millis: Long): FlowExecutorConfig = copy(
    cancelPollIntervalMillis = millis
  )

  def withMaxJumpDepth(depth: Int): FlowExecutorConfig = copy(maxJumpDepth = depth)

  def withLeaseTimeoutMillis(millis: Long): FlowExecutorConfig = copy(leaseTimeoutMillis = millis)

/**
  * Compiles a flow, as loaded, again for one of its stages, with the types that the remote files it
  * reads have now, and gives the context to run it in. None when there are none to read
  */
type StageTyping = (FlowDef, String) => Option[(FlowDef, Context)]

/** The check that a stage runs with the queries it is given, failing the stage by an error */
type StageTest = ModelTestRun.TestQuery => Unit

object StageTyping:
  val none: StageTyping = (_, _) => None

/**
  * Runs the body of a single stage and materializes the result into the given target table.
  * Injectable for testing the scheduler without a database
  */
trait FlowStageRunner:
  def run(stage: StageDef, targetTable: String)(using ctx: Context): Unit

  /**
    * Run the stage body reporting liveness through the given heartbeat callback. Runners of
    * long-running non-SQL work should invoke `heartbeat()` periodically when the stage has a
    * `heartbeat:` config; the default implementation ignores the callback
    */
  def runWithHeartbeat(stage: StageDef, targetTable: String, heartbeat: () => Unit)(using
      ctx: Context
  ): Unit = run(stage, targetTable)

/**
  * The flow executor implementing the stage execution model with a ready-set DAG scheduler.
  *
  * Each stage progresses through the state machine defined in [[StageState]]. The scheduler is a
  * single-threaded event loop over a completion queue:
  *
  *   - A pending stage becomes *decidable* once all stages it references (via `from`, `merge`,
  *     `depends on`, or `if` triggers) reached a terminal state.
  *   - A decidable stage is *ready* when its implicit success dependencies succeeded, or its `if`
  *     trigger evaluates to true; otherwise it is skipped.
  *   - All ready stages are launched concurrently on a bounded worker pool (`maxParallelism`).
  *   - A failing attempt is retried up to `retries` times; retries are scheduled asynchronously
  *     with the configured backoff instead of blocking a worker thread.
  *   - A `timeout` config bounds each attempt: on expiry the attempt is treated as failed
  *     (retryable), the underlying SQL statement is cancelled server-side (best-effort via JDBC
  *     `Statement.cancel()`), and the worker thread is interrupted so that the worker slot is freed
  *     immediately for other stages and retries.
  *   - A `heartbeat` config bounds attempt liveness: an attempt that produces no heartbeat within
  *     the interval is treated as a retryable failure like a timeout. An executing SQL statement
  *     counts as alive; custom [[FlowStageRunner]]s report liveness through `runWithHeartbeat`.
  *
  * A successful stage is materialized as a run-scoped table (`__wv_flow_<run_id>_<stage>`), so
  * stage names never collide with real tables and concurrent runs do not interfere. Parallel stages
  * materialize through per-worker sessions sharing the same database instance.
  *
  * Flow operators in stage bodies are lowered with [[FlowLowering]] before scheduling: fork stages
  * are flattened, route cases become filter predicates on the target stages' reads, wait becomes a
  * pre-materialization delay, and end is a pass-through. Activate operators deliver the
  * materialized stage output to the [[ActivationSink]] registered for the target name (local file
  * export is built in), falling back to a logging stub for unknown targets; a sink failure fails
  * the attempt and follows the stage's retry policy.
  *
  * A `-> Flow` jump transfers control only: when the jumping stage succeeds, the target flow is
  * triggered as a new run (with its own run id) after the current flow completes. Jump chains are
  * bounded by `maxJumpDepth` to guard against cycles (flow A -> B -> A).
  *
  * The flow-level `concurrency: N` config is enforced through the run store: the executor
  * atomically claims a run slot before scheduling any stage and records the run as skipped when the
  * limit is already reached. Flow-level cron schedules are evaluated by [[FlowScheduler]], which
  * triggers runs through this executor.
  *
  * @param connector
  *   The database connector used to materialize stage results
  * @param workEnv
  *   Work environment for logging
  * @param config
  *   Executor configuration (parallelism)
  * @param stageRunner
  *   Optional stage body runner override (for testing the scheduler)
  * @param retryScheduler
  *   Optional (delayMillis, action) scheduler override (for testing retry backoff)
  * @param activityExecutors
  *   Executors of `activity '<type>'` stages, matched by [[ActivityExecutor.name]]
  * @param taskQueue
  *   Task queue dispatching activity types without a local executor to remote workers
  * @param itemStore
  *   Store of activity items; defaults to the task queue's store, else an in-memory store
  * @param project
  *   The deployed project the flow was compiled from: recorded on every run, and cross-flow
  *   dependencies and run slots count only that project's runs
  * @param revision
  *   The project revision the flow was compiled from, recorded on every run
  * @param auditUser
  *   The user a run started outside a query runs for: statements sent to external engines carry
  *   `QueryAudit(auditUser, runId)` unless the caller's thread already has an audit
  * @param waitForRunSlot
  *   Whether a run over its flow's `concurrency:` limit waits for another run to end instead of
  *   being skipped
  * @param isCancelRequested
  *   Asked regularly while the run executes, besides the run store: a store keeps no cancel request
  *   for a run that waits for a slot and has no record yet
  * @param stageSlots
  *   Where stages get the slots their queries run in. Waiting for one counts neither toward a
  *   stage's `timeout:` nor as a missed heartbeat
  * @param typeStage
  *   Types the remote files a stage reads, right before each attempt and sensor poll
  * @param rerunsOnSameUpstream
  *   Whether a flow that `depends on` another may run again without a new success of it, as each
  *   window of a backfill does
  */
class FlowExecutor(
    connector: Connector,
    workEnv: WorkEnv,
    config: FlowExecutorConfig = FlowExecutorConfig(),
    stageRunner: Option[FlowStageRunner] = None,
    retryScheduler: Option[(Long, () => Unit) => Unit] = None,
    registry: Option[FlowRunStore] = None,
    activationSinks: List[ActivationSink] = FlowExecutor.defaultActivationSinks,
    // Resolve a profile connector name to a live connector, for `stage <name> in <connector>`
    // and for reading connector-qualified tables of other connectors (#1861 Phase 2/3)
    engineResolver: Option[String => Connector] = None,
    // The profile connector name of `connector`, used to decide which table references are
    // foreign and need staging
    defaultEngineName: String = "default",
    activityExecutors: List[ActivityExecutor] = Nil,
    taskQueue: Option[TaskQueue] = None,
    itemStore: Option[ItemStore] = None,
    project: Option[String] = None,
    revision: Option[Int] = None,
    auditUser: Option[String] = None,
    waitForRunSlot: Boolean = false,
    isCancelRequested: () => Boolean = () => false,
    stageSlots: StageSlots = StageSlots.unlimited,
    typeStage: StageTyping = StageTyping.none,
    commandRunner: Option[CommandRunner] = None,
    // The stages that check rows and write none, by name
    stageTests: Map[String, StageTest] = Map.empty,
    forBuild: Boolean = false,
    rerunsOnSameUpstream: Boolean = false
) extends LogSupport:

  // Activity items share the task queue's store, so queue dispatch and batch admission see the
  // same records
  private lazy val activityItemStore: ItemStore = itemStore
    .orElse(taskQueue.map(_.store))
    .getOrElse(InMemoryItemStore())

  /** The executor of an activity type: a registered executor, else remote workers via the queue */
  private def activityExecutorFor(activityType: String): ActivityExecutor = activityExecutors
    .find(_.name == activityType)
    .orElse(taskQueue.map(q => TaskQueueActivityExecutor(activityType, q)))
    .getOrElse(
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"No executor for activity '${activityType}': register an ActivityExecutor, or run " +
            "the flow on a wvlet server, whose workers execute activities"
        )
    )

  // The engine of the flow's default connector: SQL, or the in-process wvlet engine
  private val defaultEngine: FlowStageEngine = FlowStageEngine.of(connector)

  private def resolveConnector(name: String): Connector =
    if name == defaultEngineName then
      connector
    else
      engineResolver
        .map(_.apply(name))
        .getOrElse(
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"Connector '${name}' cannot be resolved: run the flow with a profile that defines it"
            )
        )

  private def resolveEngine(name: String): FlowStageEngine =
    if name == defaultEngineName then
      defaultEngine
    else
      FlowStageEngine.of(resolveConnector(name))

  /** The engine a stage runs on: its `in <connector>` selection, or the flow's engine */
  private def engineFor(ls: FlowLowering.LoweredStage): FlowStageEngine = ls
    .stage
    .engine
    .map(e => resolveEngine(e.leafName))
    .getOrElse(defaultEngine)

  private def engineNameFor(ls: FlowLowering.LoweredStage): String = ls
    .stage
    .engine
    .map(_.leafName)
    .getOrElse(defaultEngineName)

  import FlowExecutor.FlowEvent
  import FlowExecutor.FlowEvent.*

  @volatile
  private var cancelled = false

  private val eventQueue = LinkedBlockingQueue[FlowEvent]()

  // The batch of each running activity attempt, so a cancellation can drain it
  private val activeBatches = ConcurrentHashMap[(String, Int), BatchExecutor]()

  // Runs whose commands must stop. Only a server that stops leaves them to a resumed run
  private val stoppedRuns = ConcurrentHashMap.newKeySet[String]()

  /** Ask the batch of an activity attempt to drain; false when the attempt has no batch */
  private def requestBatchCancel(key: (String, Int)): Boolean =
    Option(activeBatches.get(key)) match
      case Some(batch) =>
        batch.cancel()
        true
      case None =>
        false

  /**
    * Request cancellation. Stages that have not started yet will end in the cancelled state, and
    * in-flight attempts are stopped: their SQL statements are cancelled server-side (best-effort)
    * and their worker threads are interrupted. An activity attempt drains its batch instead, so its
    * items can confirm their cancellation
    */
  def cancel(): Unit =
    cancelled = true
    eventQueue.put(CancelRequested)

  /**
    * Why the flow's cross-flow dependency (`depends on X` or `if X.failed/done`) doesn't let the
    * run start, if so. `depends on X` needs a success of X that no earlier run of the flow could
    * read
    */
  private def unmetDependency(flow: FlowDef, runId: String): Option[String] = flow
    .dependency
    .flatMap { dep =>
      registry match
        case None =>
          Some("no run registry is available to look up its cross-flow dependency")
        case Some(reg) =>
          // A running record whose liveness lease expired belongs to a dead process and is
          // observed as failed, so dependent flows are not blocked by a phantom run forever
          val now                                         = System.currentTimeMillis()
          def latestStateOf(name: String): Option[String] = reg
            .latestRunOf(name, project)
            .map(_.effectiveStateAt(now))
          dep match
            case DependsOnFlow(flowName, _) =>
              val upstream = flowName.fullName
              reg.latestExecutedRunOf(upstream, project) match
                case None =>
                  Some(s"flow ${upstream} has not run")
                case Some(up) if up.effectiveStateAt(now) != FlowRunRecord.STATE_SUCCESS =>
                  Some(
                    s"the last run of flow ${upstream} (${up.runId}) is ${up.effectiveStateAt(now)}"
                  )
                case Some(up) if !rerunsOnSameUpstream =>
                  reg
                    .latestExecutedRunOf(flow.name.name, project, except = Some(runId))
                    .filter(
                      _.firstReadAtMillis >= up.finishedAtMillis.getOrElse(up.startedAtMillis)
                    )
                    .map(last =>
                      s"flow ${upstream} has not succeeded again since its last run (${last.runId})"
                    )
                case _ =>
                  None
            case FlowStatePredicate(flowName, predicate, _) =>
              val state = latestStateOf(flowName.fullName)
              val holds =
                predicate match
                  case "failed" =>
                    state.contains(FlowRunRecord.STATE_FAILED)
                  case "done" =>
                    state.exists(_ != FlowRunRecord.STATE_RUNNING)
                  case _ =>
                    false
              Option.when(!holds)(
                s"the last run of flow ${flowName.fullName} is ${state.getOrElse("missing")}"
              )
          end match
    }

  /**
    * Execute the given flow. When `resumeFrom` holds the record of a previous failed or cancelled
    * run, the run is resumed under the same run id: stages recorded as successful keep their
    * materialized run-scoped tables and are not re-executed, and the remaining stages run with a
    * fresh retry budget. `args` binds the declared flow parameters (positional or named); declared
    * defaults fill in unbound parameters, and a missing required parameter fails the run before any
    * stage executes.
    *
    * `runTime` is the logical time of the run: the schedule fire time for scheduler-triggered and
    * backfill runs, and the current wall clock otherwise. Stage bodies can reference it through the
    * implicit `run_time` (timestamp) and `run_date` (`'yyyy-MM-dd'` string) bindings; a declared
    * flow parameter of the same name takes precedence.
    *
    * The resolved bindings and the logical run time are persisted on the run record, so a resumed
    * run re-binds the arguments and `run_time` of its original invocation when the caller passes
    * neither explicitly
    */
  def execute(
      flow: FlowDef,
      resumeFrom: Option[FlowRunRecord] = None,
      args: List[FunctionArg] = Nil,
      runTime: Option[ZonedDateTime] = None,
      runId: Option[String] = None
  )(using ctx: Context): FlowExecutionResult =
    val zoneId        = FlowScheduleConfig.fromFlow(flow).zoneId
    val effectiveArgs =
      if args.isEmpty then
        resumeFrom.map(r => FlowExecutor.recordedArgsOf(flow, r)).getOrElse(Nil)
      else
        args
    // A manual run evaluates "now" in the flow's configured timezone, so that run_date
    // agrees with what the flow's schedule would produce
    val resolvedRunTime = runTime
      .orElse(
        resumeFrom
          .flatMap(_.runTimeMillis)
          .map(millis => java.time.Instant.ofEpochMilli(millis).atZone(zoneId))
      )
      .getOrElse(ZonedDateTime.now(zoneId))
    // Under an access policy, each run sees the grants as they are when it starts
    if ctx.global.isAccessControlled then
      ctx.global.accessControl.refresh()
    val paramBindings = FlowParams.bind(flow, effectiveArgs)
    val bindings      = FlowExecutor.runTimeBindings(resolvedRunTime) ++ paramBindings
    executeInternal(
      FlowParams.substitute(flow, bindings),
      flow,
      bindings,
      resumeFrom,
      jumpDepth = 0,
      runArgs = FlowExecutor.renderBindings(paramBindings),
      runTimeMillis = resolvedRunTime.toInstant.toEpochMilli,
      newRunId = runId,
      callerAudit = QueryAudit.current
    )

  end execute

  /** Resolve a flow referenced by a `-> Flow` jump through the compilation context */
  private def resolveJumpTarget(name: String)(using ctx: Context): FlowDef =
    ctx.findTermSymbolByName(name).map(_.tree) match
      case Some(f: FlowDef) =>
        f
      case _ =>
        throw StatusCode
          .FLOW_NOT_FOUND
          .newException(s"Flow '${name}' referenced by a -> jump is not found")

  // The caller's audit (a `run flow` statement's query) wins; otherwise each run, jumps included,
  // is tagged with its own run id
  // `definition` is the flow before its parameters were bound to `bindings`
  private def executeInternal(
      flow: FlowDef,
      definition: FlowDef,
      bindings: Map[String, Expression],
      resumeFrom: Option[FlowRunRecord],
      jumpDepth: Int,
      runArgs: Map[String, String],
      runTimeMillis: Long,
      newRunId: Option[String] = None,
      callerAudit: Option[QueryAudit] = None
  )(using ctx: Context): FlowExecutionResult =
    val runId = resumeFrom.map(_.runId).orElse(newRunId).getOrElse(ULID.newULIDString)
    QueryAudit.withCurrent(callerAudit.orElse(auditUser.map(QueryAudit(_, runId)))) {
      runInternal(
        flow,
        definition,
        bindings,
        resumeFrom,
        jumpDepth,
        runArgs,
        runTimeMillis,
        runId,
        callerAudit
      )
    }

  private def runInternal(
      flow: FlowDef,
      definition: FlowDef,
      bindings: Map[String, Expression],
      resumeFrom: Option[FlowRunRecord],
      jumpDepth: Int,
      runArgs: Map[String, String],
      runTimeMillis: Long,
      runId: String,
      callerAudit: Option[QueryAudit]
  )(using ctx: Context): FlowExecutionResult =
    val startedAt = System.currentTimeMillis()
    workEnv.info(s"Executing flow ${flow.name.name} (run: ${runId})")
    // The run store takes changes of the run only from its latest execution
    val owner = Some(ULID.newULIDString)
    // What this execution starts from: the store refuses it if the run changed since then
    val seen = resumeFrom.orElse(registry.flatMap(_.get(runId)))

    // Evaluate cross-flow dependencies against the run registry before scheduling any stage.
    // A resumed run already passed this gate when it originally started
    val unmet =
      if resumeFrom.isEmpty then
        unmetDependency(flow, runId)
      else
        None
    if unmet.isDefined then
      workEnv.info(s"Skipping all stages of flow ${flow.name.name}: ${unmet.get}")
      val skipped = FlowExecutionResult(
        flow.name.name,
        runId,
        flow.stages.map(s => StageResult(s.name.name, StageState.Skipped, 0))
      )
      val record = FlowRunRecord(
        runId,
        flow.name.name,
        FlowRunRecord.STATE_SKIPPED,
        startedAt,
        Some(System.currentTimeMillis()),
        skipped.stageResults.map(r => StageRunRecord(r.name, r.state.stateName, r.attempts)),
        args = runArgs,
        runTimeMillis = Some(runTimeMillis),
        project = project,
        revision = revision,
        owner = owner
      )
      if !registry.forall(_.start(record, seen)) then
        throw FlowExecutor.runLost(runId)
      return skipped

    // Lower flow operators (fork/route/wait/activate/end) into SQL-expressible stage bodies
    // plus orchestration metadata
    val lowered                                         = FlowLowering.lower(flow)
    val flowStages                                      = lowered.stages
    val stageNames                                      = lowered.stageNames
    val routeFilters                                    = lowered.routeFilters
    val stageConfigs: Map[String, StageExecutionConfig] =
      flowStages.map(ls => ls.name -> StageExecutionConfig.fromConfigItems(ls.stage.config)).toMap

    // Resolve jump targets eagerly so that a reference to an undefined flow fails the run
    // before any stage executes
    val jumpTargetFlows: Map[String, FlowDef] =
      flowStages.flatMap(_.jumpTargets).distinct.map(name => name -> resolveJumpTarget(name)).toMap

    // Likewise for a misspelled activation target, whose delivery would never arrive
    val activationTargets = activationSinks.map(_.name).toSet
    (flow :: jumpTargetFlows.values.toList).foreach { f =>
      val definingUnit =
        f.symbol.symbolInfo match
          case i: FlowSymbolInfo =>
            i.compilationUnit
          case _ =>
            ctx.compilationUnit
      FlowCheck.checkActivationTargets(f, activationTargets)(using
        ctx.withCompilationUnit(definingUnit)
      )
    }

    // Run tables live on the engine of the stage that produced them, so a stage can only read
    // stage outputs materialized on its own engine. Fail eagerly with a clear message instead
    // of a table-not-found error mid-run
    val engineOfStage: Map[String, String] =
      flowStages.map(ls => ls.name -> engineNameFor(ls)).toMap
    flowStages.foreach { ls =>
      ls.stage
        .inputRefs
        .map(_.fullName)
        .filter(stageNames.contains)
        .foreach { upstream =>
          val upstreamEngine = engineOfStage(upstream)
          if upstreamEngine != engineNameFor(ls) then
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"Stage ${ls.name} runs on '${engineNameFor(ls)}' but reads stage ${upstream} " +
                  s"materialized on '${upstreamEngine}'. Stages reading another stage's output " +
                  "must run on the same engine"
              )
        }
    }

    // Stages materialize into run-scoped tables so that concurrent runs and real tables with the
    // same name never collide
    def tableFor(stageName: String): String = FlowExecutor.stageTableName(runId, stageName)

    // Stage bodies read the run tables of earlier stages, which the run created itself. A stage
    // that reads remote files runs in a context of its own
    def tableIn(stageContext: Context)(stageName: String): String =
      val table = tableFor(stageName)
      AccessCheck.allowOwnTable(table)(using stageContext)
      table

    // In-flight attempt tracking, keyed by (stage, attempt). Worker threads register their
    // active SQL statement while it executes; the scheduler thread cancels statements and
    // interrupts workers on timeout or flow cancellation
    val activeStatements = ConcurrentHashMap[(String, Int), CancellableStatement]()
    val activeFutures    = ConcurrentHashMap[(String, Int), java.util.concurrent.Future[?]]()
    // Liveness of in-flight attempts: last heartbeat per attempt, plus the periodic stall
    // checks scheduled for stages with a heartbeat: config
    val lastBeats       = ConcurrentHashMap[(String, Int), java.lang.Long]()
    val heartbeatChecks = ConcurrentHashMap[(String, Int), java.util.concurrent.Future[?]]()

    def beat(key: (String, Int)): Unit = lastBeats.put(key, System.currentTimeMillis())

    val slotWaits = ConcurrentHashMap[(String, Int), StageSlots.Wait]()

    def withStageSlot[A](key: (String, Int), stage: FlowLowering.LoweredStage)(body: => A): A =
      val wait = slotWaits.computeIfAbsent(key, _ => StageSlots.Wait())
      wait.begin()
      val slot =
        try
          stageSlots.acquire(stage.stage.engine.map(_.leafName))
        finally
          beat(key)
          wait.end()
      try body
      finally slot.close()

    // Stop an in-flight attempt: cancel its SQL statement server-side (best-effort) and
    // interrupt its worker thread so that the worker slot is freed immediately
    def cancelAttempt(key: (String, Int)): Unit =
      Option(activeStatements.remove(key)).foreach { stmt =>
        try
          stmt.cancel()
        catch
          case NonFatal(e) =>
            debug(
              s"Failed to cancel the statement of stage ${key._1} (attempt ${key._2}): ${e
                  .getMessage}"
            )
      }
      Option(activeFutures.remove(key)).foreach(_.cancel(true))
      Option(heartbeatChecks.remove(key)).foreach(_.cancel(false))
      lastBeats.remove(key)

    // Asks the batches of the in-flight attempts to drain, and returns the attempts that have one
    def stopBatches(): Set[(String, Int)] =
      // Before the look at the batches, as one may be created right now
      stoppedRuns.add(runId)
      val draining = inFlightAttempts.filter(requestBatchCancel)
      if resumeFrom.isDefined then
        // Commands of the execution before this one, which no batch may wait for yet
        for
          runner <- commandRunner
          ls     <- flowStages
          if ls.shell.isDefined
          item <- activityItemStore.listItems(runId, ls.name)
          if !item.isTerminal
        do
          try
            Uninterruptible(runner.cancel(item.attemptId))
          catch
            case NonFatal(e) =>
              warn(s"Failed to stop the command of ${item.itemKey}: ${e.getMessage}")
      draining

    def inFlightAttempts: Set[(String, Int)] =
      (activeStatements.keySet().asScala ++ activeFutures.keySet().asScala).toSet

    def clearAttempt(key: (String, Int)): Unit =
      activeStatements.remove(key)
      activeFutures.remove(key)
      Option(heartbeatChecks.remove(key)).foreach(_.cancel(false))
      lastBeats.remove(key)

    // Items of the activity stages that ran, whose tables hold one row per item. Written by workers
    val activityItems = ConcurrentHashMap[String, Long]()

    // The rows of a stage's materialized table, when its engine can tell them cheaply. Test stage
    // runners have no table to count, and stages saving to their own target count only in a build
    def rowsOf(ls: FlowLowering.LoweredStage): Option[Long] =
      if stageRunner.isDefined || stageTests.contains(ls.name) then
        None
      else
        try
          ls.body match
            case Some(s: Save) if forBuild && s.isForTable && !s.isInstanceOf[CreateView] =>
              engineFor(ls).savedRowCount(s.targetName)
            case Some(_: Save) =>
              None
            case _ =>
              engineFor(ls).rowCount(tableFor(ls.name))
        catch
          case NonFatal(e) =>
            debug(s"Failed to count the rows of stage ${ls.name}: ${e.getMessage}")
            None

    val runBody: (FlowLowering.LoweredStage, String, (String, Int)) => Unit =
      stageRunner match
        case Some(r) =>
          (ls, table, attemptKey) => r.runWithHeartbeat(ls.stage, table, () => beat(attemptKey))
        case None =>
          (ls, table, attemptKey) =>
            // Sleep in slices no longer than half the heartbeat interval so that an
            // intentional wait or sensor poll is never mistaken for a stalled attempt.
            // Slices run on the worker thread and stay interruptible for cancellation
            def maxSlice = stageConfigs(ls.name)
              .heartbeatMillis
              .map(h => (h / 2).max(1L))
              .getOrElse(1000L)
              .min(1000L)
            def sleepWithHeartbeat(delay: Long): Unit =
              val deadline = System.currentTimeMillis() + delay
              while System.currentTimeMillis() < deadline do
                Thread.sleep((deadline - System.currentTimeMillis()).max(1L).min(maxSlice))
                beat(attemptKey)

            // The stage with the types its remote files have now, and the context to run it in
            def typed(): (FlowLowering.LoweredStage, Context) = typeStage(definition, ls.name)
              .flatMap { (f, typedContext) =>
                FlowLowering
                  .lower(FlowParams.substitute(f, bindings))
                  .stages
                  .find(_.name == ls.name)
                  .map(_ -> typedContext.withRequiredPlacement(ctx.requiredPlacement))
              }
              .getOrElse(ls -> ctx)

            // Checked when the stage runs, so a revoked grant stops the next stage
            AccessCheck.checkStage(ls.stage, stageNames)
            ls.activateTargets
              .foreach(spec => AccessCheck.checkSink(spec.target, spec.params, ls.stage.span))
            if ls.shell.isDefined && commandRunner.isEmpty then
              throw StatusCode
                .NOT_IMPLEMENTED
                .newException(
                  s"Stage ${ls.name} runs a shell command, which needs a wvlet server with machines"
                )
            // A wait operator delays the materialization of this stage
            ls.waitMillis
              .foreach { delay =>
                workEnv.info(s"Stage ${ls.name} waits for ${delay}ms")
                sleepWithHeartbeat(delay)
              }
            // Event sensors poll their condition until it holds. The stage's timeout: (and the
            // regular retry/failure policy) bounds the polling like any other attempt work
            if ls.waitUntil.nonEmpty then
              // Report sensor liveness to the scheduler on every poll, so run snapshots can
              // show "waiting since / last poll" instead of an indistinguishable running state
              val waitingSinceMillis = System.currentTimeMillis()
              def reportPoll(): Unit = eventQueue.put(
                SensorWaiting(ls.name, waitingSinceMillis, System.currentTimeMillis())
              )
              ls.waitUntil
                .indices
                .foreach { i =>
                  def hasRows(engine: FlowStageEngine): Boolean =
                    val (stage, typedContext) = typed()
                    val poll                  = FlowExecutor.sensorPollRelation(
                      stage.waitUntil(i),
                      stageNames,
                      tableIn(typedContext),
                      routeFilters,
                      ls.name
                    )
                    engine.hasRows(poll)(using typedContext)
                  val interval = stageConfigs(ls.name).pollIntervalMillis.max(1L)
                  workEnv.info(s"Stage ${ls.name} waits until its sensor condition holds")
                  beat(attemptKey)
                  reportPoll()
                  val sensorEngine = engineFor(ls)
                  while !withStageSlot(attemptKey, ls)(hasRows(sensorEngine)) do
                    sleepWithHeartbeat(interval)
                    beat(attemptKey)
                    reportPoll()
                }
              // All sensors passed: the stage now does real work, no longer waiting
              eventQueue.put(SensorCleared(ls.name))
            end if
            val (typedStage, typedContext) = typed()

            def materialize(stage: FlowLowering.LoweredStage): Unit =
              withStageSlot(attemptKey, stage) {
                materializeStage(
                  stage,
                  stageNames,
                  tableIn(typedContext),
                  routeFilters,
                  registerStatement =
                    stmt =>
                      beat(attemptKey)
                      activeStatements.put(attemptKey, stmt)
                  ,
                  deregisterStatement =
                    () =>
                      activeStatements.remove(attemptKey)
                      beat(attemptKey)
                )(using typedContext)
              }
            // Re-executed stages restart their attempt count on resume, so attempt 1 is the resume
            // itself and later attempts are stage retries within this run
            val resumeStart = resumeFrom.isDefined && attemptKey._2 == 1
            (typedStage.activity, typedStage.shell) match
              case (_, Some(shell)) =>
                val commands =
                  runShellStage(
                    flow.name.name,
                    typedStage,
                    shell,
                    runId,
                    table,
                    stageConfigs(ls.name),
                    materialize,
                    attemptKey,
                    resumeStart
                  )(using typedContext)
                activityItems.put(ls.name, commands)
              case (Some(spec), None) =>
                val items =
                  runActivityStage(
                    typedStage,
                    spec,
                    runId,
                    table,
                    stageConfigs(ls.name),
                    materialize,
                    attemptKey,
                    resumeStart
                  )(using typedContext)
                activityItems.put(ls.name, items)
              case (None, None) =>
                materialize(typedStage)
            end match
            // Deliver the materialized output to activation sinks. A sink exception fails the
            // attempt and follows the stage's retry policy
            ls.activateTargets
              .foreach { spec =>
                beat(attemptKey)
                activationSinks.find(_.name == spec.target) match
                  case Some(sink) =>
                    workEnv.info(
                      s"[activate] stage ${ls
                          .name}: delivering materialized output ${table} to '${spec.target}'"
                    )
                    sink.activate(
                      ActivationRequest(
                        spec.target,
                        spec.params,
                        ls.name,
                        table,
                        defaultEngine.activationSource
                      )
                    )
                  case None =>
                    workEnv.info(
                      s"[activate] stage ${ls.name}: sending materialized output ${table} to '${spec
                          .target}'"
                    )
              }

    // Stages recorded as successful in the resumed run keep their materialized tables and are
    // not re-executed. Stage records that no longer match a stage of the flow are ignored
    val resumedStages: Map[String, StageRunRecord] = resumeFrom
      .map {
        _.stages
          .filter { s =>
            s.state == StageState.Success.stateName && s.table.isDefined &&
            stageNames.contains(s.name)
          }
          .map(s => s.name -> s)
          .toMap
      }
      .getOrElse(Map.empty)
    if resumedStages.nonEmpty then
      workEnv.info(
        s"Resuming run ${runId}: reusing ${resumedStages.size} successful stage(s): ${resumedStages
            .keys
            .mkString(", ")}"
      )

    // All mutable scheduler state below is owned by this (caller) thread; worker threads only
    // post events to the eventQueue
    val states = mutable
      .Map
      .from(
        flowStages.map(ls =>
          ls.name -> (
            if resumedStages.contains(ls.name) then
              StageState.Success
            else
              StageState.Pending
          )
        )
      )
    // Re-executed stages get a fresh retry budget; reused stages keep their recorded attempts
    val attempts = mutable.Map.empty[String, Int].withDefaultValue(0)
    resumedStages.foreach((name, s) => attempts(name) = s.attempts)
    val errors = mutable.Map.empty[String, Throwable]
    // Stage timings and row counts. A stage's time runs from its first attempt to its terminal
    // state, so retries and sensor polling count toward it. Reused stages keep their recorded
    // numbers
    val stageStartedAt  = mutable.Map.empty[String, Long]
    val stageFinishedAt = mutable.Map.empty[String, Long]
    val stageRows       = mutable.Map.empty[String, Long]
    resumedStages.foreach { (name, s) =>
      s.startedAtMillis.foreach(stageStartedAt(name) = _)
      s.finishedAtMillis.foreach(stageFinishedAt(name) = _)
      s.rows.foreach(stageRows(name) = _)
    }
    // Sensor liveness of polling `wait until` stages, updated via SensorWaiting/SensorCleared
    // events. Snapshots surface these so operators can tell a waiting sensor from a running query
    val waitingSince = mutable.Map.empty[String, Long]
    val lastPollAt   = mutable.Map.empty[String, Long]
    // (stage, attempt) pairs whose outcome has been decided (guards against duplicate events
    // from a timed-out attempt completing later)
    val handledAttempts  = mutable.Set.empty[(String, Int)]
    var scheduledRetries = 0
    var runningCount     = 0
    var cancellationDone = false
    // Jump targets of successfully completed stages, triggered after this flow completes
    val pendingJumps = mutable.ListBuffer.empty[String]

    val threadFactory =
      new ThreadFactory:
        override def newThread(r: Runnable): Thread =
          val t = Thread(r, s"wvlet-flow-${flow.name.name}")
          t.setDaemon(true)
          t

    val workerPool = Executors.newFixedThreadPool(config.maxParallelism.max(1), threadFactory)
    val timer      = Executors.newSingleThreadScheduledExecutor(threadFactory)

    // Rows are counted after a stage has been reported as successful, on a thread of their own: a
    // slow or hung count neither fails nor delays a stage, nor takes a worker from another one
    val countPool         = Executors.newSingleThreadExecutor(threadFactory)
    def stopPools(): Unit =
      workerPool.shutdownNow()
      timer.shutdownNow()
      countPool.shutdownNow()

    var pendingCounts                                  = 0
    def countRows(ls: FlowLowering.LoweredStage): Unit =
      if registry.isDefined then
        if activityItems.containsKey(ls.name) then
          stageRows(ls.name) = activityItems.get(ls.name)
        else
          pendingCounts += 1
          countPool.submit(
            QueryAudit.inherit(
              new Runnable:
                override def run(): Unit = eventQueue.put(RowsCounted(runId, ls.name, rowsOf(ls)))
            )
          )

    def rowsCounted(countedRun: String, stage: String, rows: Option[Long]): Unit =
      if countedRun == runId then
        pendingCounts -= 1
        rows.foreach(stageRows(stage) = _)

    // Wait briefly for the counts of the last stages, so the final record has them
    def awaitCounts(): Unit =
      val deadline  = System.currentTimeMillis() + FlowExecutor.RowCountGraceMillis
      var remaining = FlowExecutor.RowCountGraceMillis
      while pendingCounts > 0 && remaining > 0 && !cancelled do
        eventQueue.poll(remaining, TimeUnit.MILLISECONDS) match
          case RowsCounted(countedRun, stage, rows) =>
            rowsCounted(countedRun, stage, rows)
          case _ =>
        // Other events (late attempts, deadlines) no longer matter: every stage has ended
        remaining = deadline - System.currentTimeMillis()

    // Set once the store has recorded this execution, whose lease there is something to refresh of
    @volatile
    var recorded = false

    // Check the registry for a cross-process cancellation request (wvlet flow session cancel).
    // A transient store failure neither ends the periodic check nor fails the run
    def checkCancelRequest(reg: FlowRunStore): Unit =
      try
        if !cancelled && (isCancelRequested() || reg.cancelRequested(runId)) then
          workEnv.info(s"Cancellation of run ${runId} was requested; cancelling")
          cancel()
      catch
        case NonFatal(e) =>
          warn(s"Failed to check for a cancellation of run ${runId}: ${e.getMessage}")

    registry.foreach { reg =>
      val interval = config.cancelPollIntervalMillis.max(1L)
      timer.scheduleAtFixedRate(
        new Runnable:
          override def run(): Unit = checkCancelRequest(reg)
        ,
        interval,
        interval,
        TimeUnit.MILLISECONDS
      )
      // Refresh the run's liveness lease so that other processes can distinguish this run from
      // one whose process died mid-run. Refresh well before expiry to tolerate delays
      val leaseInterval = (config.leaseTimeoutMillis / 3).max(1L)
      timer.scheduleAtFixedRate(
        new Runnable:
          override def run(): Unit =
            // Keep the periodic task alive on transient store failures
            try
              val lease = System.currentTimeMillis() + config.leaseTimeoutMillis
              if recorded && !reg.refreshLease(runId, owner, lease) then
                eventQueue.put(RunLost(runId))
            catch
              case NonFatal(e) =>
                warn(s"Failed to refresh the lease of run ${runId}: ${e.getMessage}")
        ,
        leaseInterval,
        leaseInterval,
        TimeUnit.MILLISECONDS
      )
    }
    val scheduleRetry: (Long, () => Unit) => Unit = retryScheduler.getOrElse { (delay, action) =>
      timer.schedule(
        new Runnable:
          def run(): Unit = action()
        ,
        delay,
        TimeUnit.MILLISECONDS
      )
    }

    // When the last stage ended, so waiting for row counts doesn't add to the run time
    var runFinishedAt: Option[Long] = None
    // Set when the caller was interrupted while waiting for row counts
    var interrupted = false

    // The current run state as a persistable record
    def currentRecord(finished: Boolean): FlowRunRecord =
      val stageRecords = flowStages.map { ls =>
        val name  = ls.name
        val state = states(name)
        StageRunRecord(
          name,
          state.stateName,
          attempts(name),
          errors.get(name).map(_.getMessage),
          if state == StageState.Success then
            Some(tableFor(name))
          else
            None
          ,
          // Sensor liveness only applies while the stage is actually running its poll loop
          waitingSinceMillis =
            if state == StageState.Running then
              waitingSince.get(name)
            else
              None
          ,
          lastPollAtMillis =
            if state == StageState.Running then
              lastPollAt.get(name)
            else
              None
          ,
          startedAtMillis = stageStartedAt.get(name),
          finishedAtMillis = stageFinishedAt.get(name),
          rows = stageRows.get(name)
        )
      }
      val flowState =
        if finished then
          FlowRunRecord.flowStateOf(states.values)
        else
          FlowRunRecord.STATE_RUNNING
      FlowRunRecord(
        runId,
        flow.name.name,
        flowState,
        startedAt,
        if finished then
          runFinishedAt.orElse(Some(System.currentTimeMillis()))
        else
          None
        ,
        stageRecords,
        leaseExpiresAtMillis =
          if finished then
            None
          else
            Some(System.currentTimeMillis() + config.leaseTimeoutMillis)
        ,
        args = runArgs,
        runTimeMillis = Some(runTimeMillis),
        project = project,
        revision = revision,
        owner = owner
      )
    end currentRecord

    // Another execution took the run over, or it was deleted. Its stages write the same run tables
    // as the ones here, so stop at once and leave the record, hooks, and jumps to the new owner
    def stopLostRun(): Nothing =
      // Nobody will ask for the commands of a deleted run
      if registry.exists(_.get(runId).isEmpty) then
        stopBatches()
      inFlightAttempts.foreach(cancelAttempt)
      stopPools()
      val e = FlowExecutor.runLost(runId)
      workEnv.warn(e.getMessage)
      throw e

    // Persist a snapshot of the run so that other processes (wvlet flow session) can observe it
    def persistSnapshot(finished: Boolean = false): Unit =
      endStageTimes()
      if !registry.forall(_.save(currentRecord(finished))) then
        stopLostRun()

    def endStageTimes(): Unit =
      // A started stage that reached a terminal state without a recorded finish (failed,
      // cancelled, or timed out) finishes now
      val now = System.currentTimeMillis()
      stageStartedAt
        .keys
        .foreach { name =>
          if states(name).isTerminal && !stageFinishedAt.contains(name) then
            stageFinishedAt(name) = now
        }

    def evalTrigger(t: StageTrigger): Boolean =
      t match
        case StatePredicate(stageName, "failed", _) =>
          states.get(stageName.fullName).contains(StageState.Failed)
        case StatePredicate(stageName, "done", _) =>
          states.get(stageName.fullName).exists(_.isTerminal)
        case StatePredicate(_, _, _) =>
          false
        case TriggerAnd(left, right, _) =>
          evalTrigger(left) && evalTrigger(right)
        case TriggerOr(left, right, _) =>
          evalTrigger(left) || evalTrigger(right)

    // Upstream stages referenced from this stage via from/merge/depends on. Names that do not
    // match a stage (e.g. real tables or models) impose no state dependency
    def upstreamStagesOf(ls: FlowLowering.LoweredStage): List[String] = ls
      .stage
      .upstreamRefs
      .map(_.fullName)
      .distinct
      .filter(stageNames.contains)

    // Stages whose terminal states this stage's scheduling decision depends on
    def schedulingRefsOf(ls: FlowLowering.LoweredStage): List[String] =
      ls.stage.trigger match
        case Some(t) =>
          // An explicit trigger overrides the implicit success dependency
          t.stageRefs.map(_.fullName).distinct.filter(stageNames.contains)
        case None =>
          upstreamStagesOf(ls)

    def isDecidable(ls: FlowLowering.LoweredStage): Boolean = schedulingRefsOf(ls).forall(n =>
      states(n).isTerminal
    )

    def isReady(ls: FlowLowering.LoweredStage): Boolean =
      ls.stage.trigger match
        case Some(t) =>
          evalTrigger(t)
        case None =>
          upstreamStagesOf(ls).forall(up => states(up) == StageState.Success)

    def submitAttempt(ls: FlowLowering.LoweredStage, attempt: Int): Unit =
      val name = ls.name
      // An activity stage's timeout and heartbeat bound each item (enforced by its batch), not
      // the attempt: stopping the attempt would not stop the items' external work. Those of a
      // command count from its start on the machine
      val stageConfig =
        if ls.activity.isEmpty && ls.shell.isEmpty then
          stageConfigs(name)
        else
          stageConfigs(name).noTimeout().noHeartbeat()
      states(name) = StageState.Running
      stageStartedAt.getOrElseUpdate(name, System.currentTimeMillis())
      runningCount += 1
      workEnv.info(s"Running stage ${name} (attempt ${attempt}/${stageConfig.retries + 1})")
      // Attempts that wait for a slot hold the workers, so the time until a worker is free is part
      // of the wait
      if stageSlots ne StageSlots.unlimited then
        val wait = StageSlots.Wait()
        wait.begin()
        slotWaits.put((name, attempt), wait)
      val future = workerPool.submit(
        QueryAudit.inherit(
          new Runnable:
            override def run(): Unit =
              val result =
                try
                  Option(slotWaits.get((name, attempt))).foreach { wait =>
                    beat((name, attempt))
                    wait.end()
                  }
                  // Sinks read the table in the context of the run
                  runBody(ls, tableIn(ctx)(name), (name, attempt))
                  AttemptResult(ls, attempt, None, finishedAtMillis = System.currentTimeMillis())
                catch
                  case NonFatal(e) =>
                    AttemptResult(ls, attempt, Some(e))
                  case e: InterruptedException =>
                    throw e
                  case e: Throwable =>
                    // A fatal error (e.g. OutOfMemoryError) fails the attempt; unreported, the
                    // scheduler would wait for its result forever
                    workEnv.error(s"Stage ${name} failed with ${e}")
                    AttemptResult(ls, attempt, Some(e))
              eventQueue.put(result)
        )
      )
      activeFutures.put((name, attempt), future)
      beat((name, attempt))
      // Enforce the heartbeat interval: an attempt that produced no heartbeat within the
      // interval is treated as a retryable failure, like a timeout. An executing SQL statement
      // counts as alive (statement-level liveness approximation for SQL stages)
      stageConfig
        .heartbeatMillis
        .foreach { interval =>
          val key   = (name, attempt)
          val check = timer.scheduleAtFixedRate(
            new Runnable:
              override def run(): Unit =
                // Before the last beat: a wait that ends beats first
                val waiting  = Option(slotWaits.get(key)).exists(_.isWaiting)
                val last     = Option(lastBeats.get(key)).map(_.longValue).getOrElse(0L)
                val sqlAlive = activeStatements.containsKey(key)
                if !sqlAlive && !waiting && System.currentTimeMillis() - last > interval then
                  eventQueue.put(
                    AttemptResult(
                      ls,
                      attempt,
                      Some(
                        StatusCode
                          .OPERATION_TIMED_OUT
                          .newException(s"Stage ${name} produced no heartbeat within ${interval}ms")
                      ),
                      timedOut = true
                    )
                  )
            ,
            interval,
            interval,
            TimeUnit.MILLISECONDS
          )
          heartbeatChecks.put(key, check)
        }
      // Bound the attempt duration with the configured timeout. The timed-out attempt is
      // reported as a retryable failure; a late completion event is ignored via handledAttempts
      stageConfig
        .timeoutMillis
        .foreach { timeout =>
          val submittedAt                  = System.currentTimeMillis()
          def timeOutIn(delay: Long): Unit = timer.schedule(
            new Runnable:
              override def run(): Unit =
                val wait      = Option(slotWaits.get((name, attempt)))
                val waited    = wait.map(_.millis).getOrElse(0L)
                val remaining = submittedAt + timeout + waited - System.currentTimeMillis()
                if !activeFutures.containsKey((name, attempt)) then
                  () // The attempt has ended
                else if wait.exists(_.isWaiting) then
                  timeOutIn(remaining.max(100L))
                else if waited > 0 && remaining > 0 then
                  timeOutIn(remaining)
                else
                  eventQueue.put(
                    AttemptResult(
                      ls,
                      attempt,
                      Some(
                        StatusCode
                          .OPERATION_TIMED_OUT
                          .newException(s"Stage ${name} timed out after ${timeout}ms")
                      ),
                      timedOut = true
                    )
                  )
            ,
            delay,
            TimeUnit.MILLISECONDS
          )
          timeOutIn(timeout)
        }

    end submitAttempt

    // Launch every pending stage that has become decidable; skipping a stage can make later
    // stages decidable, so iterate to a fixpoint
    def launchReadyStages(): Unit =
      var progress = true
      while progress do
        progress = false
        flowStages.foreach { ls =>
          val name = ls.name
          if states(name) == StageState.Pending && isDecidable(ls) then
            if isReady(ls) then
              submitAttempt(ls, attempts(name) + 1)
            else
              workEnv.info(s"Stage ${name} is skipped")
              states(name) = StageState.Skipped
              progress = true
        }

    def handleCancellation(): Unit =
      if !cancellationDone then
        cancellationDone = true
        // Stop in-flight attempts before marking the remaining stages cancelled. An activity
        // attempt drains its batch instead, so its stage stays running until the attempt returns
        val draining = stopBatches()
        (inFlightAttempts -- draining).foreach(cancelAttempt)
        flowStages.foreach { ls =>
          val drainingStage = draining.exists(_._1 == ls.name)
          if !states(ls.name).isTerminal && !drainingStage then
            states(ls.name) = StageState.Cancelled
        }

    // The flow-level `timeout:` deadline expired. A timeout is an error, not an operator
    // cancel: in-flight attempts are stopped like a cancellation, but every non-terminal stage
    // is marked failed with the flow-timeout error, so the run records as failed and the
    // on_failure hooks fire. An already-processed cancellation takes precedence
    var flowTimeoutDone                              = false
    def handleFlowTimeout(timeoutMillis: Long): Unit =
      if !flowTimeoutDone && !cancellationDone then
        flowTimeoutDone = true
        val message = s"Flow ${flow.name.name} timed out after ${timeoutMillis}ms (run: ${runId})"
        workEnv.error(message)
        stopBatches()
        inFlightAttempts.foreach(cancelAttempt)
        flowStages.foreach { ls =>
          if !states(ls.name).isTerminal then
            errors(ls.name) = StatusCode.OPERATION_TIMED_OUT.newException(message)
            states(ls.name) = StageState.Failed
        }

    def allTerminal: Boolean = states.values.forall(_.isTerminal)

    val scheduleConfig = FlowScheduleConfig.fromFlow(flow)

    // Enforce the flow-level concurrency limit by atomically claiming a run slot in the run
    // store. Resumed runs already own their slot (their record is re-marked as running)
    val slotClaimed =
      (registry, scheduleConfig.concurrency) match
        case (Some(reg), Some(limit)) if resumeFrom.isEmpty =>
          // A run that can't be started any more would wait for a slot forever
          def claim(): Boolean =
            reg.claimRunSlot(currentRecord(finished = false), limit, seen) match
              case FlowRunStore.SlotClaim.Claimed =>
                true
              case FlowRunStore.SlotClaim.NoFreeSlot =>
                false
              case FlowRunStore.SlotClaim.RunLost =>
                stopLostRun()
          try
            var claimed = claim()
            if !claimed && waitForRunSlot then
              workEnv.info(
                s"Run ${runId} waits: flow ${flow.name.name} is at its concurrency limit"
              )
              while !claimed && !cancelled do
                // A cancellation is an event, so it ends the wait at once
                eventQueue.poll(config.cancelPollIntervalMillis.max(1L) * 4, TimeUnit.MILLISECONDS)
                if !cancelled then
                  try
                    claimed = claim()
                  catch
                    // The wait may take hours, so it outlasts a store that fails for a moment
                    case NonFatal(e) if !FlowExecutor.isRunLost(e) =>
                      warn(s"Failed to claim a run slot for run ${runId}: ${e.getMessage}")
            claimed
          catch
            case e: Throwable =>
              stopPools()
              throw e
        case _ =>
          if !registry.forall(_.start(currentRecord(finished = false), seen)) then
            stopLostRun()
          true
    recorded = slotClaimed
    if !slotClaimed then
      stopPools()
      val (stageState, runState) =
        if waitForRunSlot then
          StageState.Cancelled -> FlowRunRecord.STATE_CANCELLED
        else
          StageState.Skipped -> FlowRunRecord.STATE_SKIPPED
      workEnv.info(
        s"Flow ${flow.name.name} is at its concurrency limit; run ${runId} is ${runState}"
      )
      flowStages.foreach(ls => states(ls.name) = stageState)
      registry.foreach { reg =>
        if reg.start(currentRecord(finished = true).copy(state = runState), seen) then
          reg.clearCancelRequest(runId)
        else
          stopLostRun()
      }
      return FlowExecutionResult(
        flow.name.name,
        runId,
        flowStages.map(ls => StageResult(ls.name, stageState, 0))
      )

    // Bound the whole run with the flow-level timeout. The deadline is armed when the run
    // starts executing, so a resumed run gets the full budget from its resume start rather
    // than the original invocation
    scheduleConfig
      .timeoutMillis
      .foreach { timeout =>
        timer.schedule(
          new Runnable:
            override def run(): Unit = eventQueue.put(FlowDeadlineExceeded)
          ,
          timeout,
          TimeUnit.MILLISECONDS
        )
      }

    try
      var done = false
      while !done do
        if cancelled then
          handleCancellation()
        else
          launchReadyStages()
        if allTerminal then
          done = true
        else if runningCount == 0 && scheduledRetries == 0 then
          // Defensive: no outstanding work can change any state. This indicates a scheduling
          // bug (the stage DAG is acyclic by construction), so skip the undecidable remainder
          flowStages
            .filter(ls => !states(ls.name).isTerminal)
            .foreach { ls =>
              workEnv.warn(s"Stage ${ls.name} is unschedulable; marking as skipped")
              states(ls.name) = StageState.Skipped
            }
          done = true
        else
          eventQueue.take() match
            case CancelRequested =>
            // handled at the top of the loop via the cancelled flag
            case FlowDeadlineExceeded =>
              handleFlowTimeout(scheduleConfig.timeoutMillis.getOrElse(0L))
            case SensorWaiting(stage, since, lastPoll) =>
              waitingSince(stage) = since
              lastPollAt(stage) = lastPoll
            case SensorCleared(stage) =>
              waitingSince.remove(stage)
              lastPollAt.remove(stage)
            case RetryDue(s, attempt) =>
              scheduledRetries -= 1
              if states(s.name) == StageState.Retrying then
                submitAttempt(s, attempt)
            case RowsCounted(countedRun, stage, rows) =>
              rowsCounted(countedRun, stage, rows)
            // A jumped flow shares the queue
            case RunLost(lostRun) =>
              if lostRun == runId then
                stopLostRun()
            case AttemptResult(s, attempt, error, timedOut, finishedAtMillis) =>
              val name = s.name
              if !handledAttempts.contains((name, attempt)) then
                handledAttempts += name -> attempt
                // A timed-out attempt is still running: stop it so its worker slot is freed.
                // A completed attempt only needs its tracking entries cleared
                if timedOut then
                  cancelAttempt((name, attempt))
                else
                  clearAttempt((name, attempt))
                runningCount -= 1
                attempts(name) = attempt
                // The attempt reached an outcome; any sensor-waiting marker is stale now
                waitingSince.remove(name)
                lastPollAt.remove(name)
                if states(name) == StageState.Running then
                  error match
                    case None =>
                      states(name) = StageState.Success
                      stageFinishedAt(name) = finishedAtMillis
                      countRows(s)
                      pendingJumps ++= s.jumpTargets
                    case Some(e) =>
                      errors(name) = e
                      val stageConfig  = stageConfigs(name)
                      val maxAttempts  = stageConfig.retries + 1
                      val nonRetryable =
                        e match
                          case we: WvletLangException =>
                            we.statusCode == StatusCode.NOT_IMPLEMENTED ||
                            we.statusCode == StatusCode.PERMISSION_DENIED
                          case _ =>
                            false
                      // A cancelled run does not retry: the stage ends as cancelled
                      if cancelled then
                        states(name) = StageState.Cancelled
                      // attempt_failed: decide between retrying and failed
                      else if nonRetryable || attempt >= maxAttempts then
                        val message =
                          s"Stage ${name} failed after ${attempt} attempts: ${e.getMessage}"
                        // A build reports its failures at the end
                        if forBuild then
                          workEnv.info(message)
                        else
                          workEnv.error(message)
                        states(name) = StageState.Failed
                      else
                        val delay = stageConfig.retryDelayFor(attempt)
                        workEnv.warn(
                          s"Stage ${name} attempt ${attempt} failed, retrying in ${delay}ms"
                        )
                        states(name) = StageState.Retrying
                        scheduledRetries += 1
                        scheduleRetry(delay, () => eventQueue.put(RetryDue(s, attempt + 1)))
                end if
              end if
        end if
        persistSnapshot()
      end while
      runFinishedAt = Some(System.currentTimeMillis())
      // Every stage has ended: an interrupt now only ends the wait, so the run is still recorded
      try
        awaitCounts()
      catch
        case _: InterruptedException =>
          interrupted = true
      // A build publishes its models after this, so a request that came during the last stage, too
      // late to stop it, still cancels the build
      if forBuild then
        registry.foreach(checkCancelRequest)
        if cancelled && states.values.forall(_.isSuccess) then
          flowStages
            .map(_.name)
            .maxByOption(stageFinishedAt.getOrElse(_, 0L))
            .foreach(states(_) = StageState.Cancelled)
    finally
      stopPools()
    end try

    try
      persistSnapshot(finished = true)
      // The run reached a terminal state; a pending cancellation request is no longer relevant
      registry.foreach(_.clearCancelRequest(runId))
    finally
      if interrupted then
        Thread.currentThread().interrupt()

    // Report results in stage definition order for deterministic summaries
    val stageResults = flowStages.map { ls =>
      val name  = ls.name
      val state = states(name)
      StageResult(
        name,
        state,
        attempts(name),
        if state == StageState.Failed then
          errors.get(name)
        else
          None
        ,
        if state == StageState.Success then
          Some(tableFor(name))
        else
          None
        ,
        rows = stageRows.get(name),
        elapsedMillis =
          for
            start <- stageStartedAt.get(name)
            end   <- stageFinishedAt.get(name)
          yield end - start
      )
    }
    val result = FlowExecutionResult(flow.name.name, runId, stageResults)
    workEnv.info(s"Completed flow ${flow.name.name} (run: ${runId})")

    // Run tables of stages on non-default engines are unreachable for the retention job
    // (it only holds the flow's default connector), so drop them once the whole run
    // succeeded. Failed runs keep them so `flow resume` can reuse successful stages
    if result.isSuccess then
      flowStages
        .filter(_.stage.engine.isDefined)
        .foreach { ls =>
          try
            engineFor(ls).dropTable(tableFor(ls.name))
          catch
            case NonFatal(e) =>
              debug(s"Failed to drop run table of stage ${ls.name}: ${e.getMessage}")
        }

    // Fire the flow-level notification hooks now that the terminal snapshot is persisted.
    // A notification failure is logged and never changes the run result
    notifyRunResult(flow, result, currentRecord(finished = true))

    // Trigger the control-only jumps recorded by successful stages, each as a new run of the
    // target flow. Jump chains are bounded by maxJumpDepth to terminate cycles (A -> B -> A).
    // A timed-out run does not jump: its deadline already expired
    if pendingJumps.nonEmpty && !cancelled && !flowTimeoutDone then
      pendingJumps
        .toList
        .distinct
        .foreach { target =>
          if jumpDepth + 1 > config.maxJumpDepth then
            workEnv.warn(
              s"Skipping jump to flow ${target}: max jump depth (${config.maxJumpDepth}) reached"
            )
          else
            workEnv.info(s"Jumping from flow ${flow.name.name} to flow ${target}")
            // A jump carries no arguments, so the target flow runs with its parameter defaults
            // and the current wall clock as its run time
            val targetFlow    = jumpTargetFlows(target)
            val jumpRunTime   = ZonedDateTime.now(FlowScheduleConfig.fromFlow(targetFlow).zoneId)
            val paramBindings = FlowParams.bind(targetFlow, Nil)
            val bindings      = FlowExecutor.runTimeBindings(jumpRunTime) ++ paramBindings
            try
              executeInternal(
                FlowParams.substitute(targetFlow, bindings),
                targetFlow,
                bindings,
                resumeFrom = None,
                jumpDepth = jumpDepth + 1,
                runArgs = FlowExecutor.renderBindings(paramBindings),
                runTimeMillis = jumpRunTime.toInstant.toEpochMilli,
                callerAudit = callerAudit
              )
            catch
              // Like a failure of the target, it doesn't change the result of this run
              case NonFatal(e) if FlowExecutor.isRunLost(e) =>
                workEnv.warn(s"Jump to flow ${target}: ${e.getMessage}")
        }
    end if

    result

  end runInternal

  /**
    * Fire the flow-level notification hooks (`on_failure:` / `on_success:` / `on_finish:`) of a
    * terminal run. The run summary, one row per stage with the values of the run repeated, is
    * materialized as a short-lived table so that the regular activation sinks (file, webhook,
    * ServiceLoader) can deliver it like a stage output; any failure here is logged and never
    * changes the run result
    */
  private def notifyRunResult(flow: FlowDef, result: FlowExecutionResult, run: FlowRunRecord)(using
      Context
  ): Unit =
    val hooks = FlowNotifyConfig.fromFlow(flow).hooksFor(result.hasError)
    if hooks.nonEmpty then
      val summaryTable = s"${AccessCheck.FlowTablePrefix}notify_${result.runId.toLowerCase}"
      AccessCheck.allowOwnTable(summaryTable)
      val zone                              = FlowScheduleConfig.fromFlow(flow).zoneId
      def timeOf(millis: Option[Long]): Any = millis.map(FlowExecutor.timestampOf(_, zone)).orNull
      val timestamp                         = DataType.TimestampType(
        DataType.TimestampField.TIMESTAMP,
        withTimeZone = false
      )
      try
        val source = defaultEngine.activationSource
        defaultEngine.replaceTableWithRows(
          summaryTable,
          List(
            "flow"            -> DataType.StringType,
            "run_id"          -> DataType.StringType,
            "stage"           -> DataType.StringType,
            "state"           -> DataType.StringType,
            "attempts"        -> DataType.LongType,
            "error"           -> DataType.StringType,
            "run_state"       -> DataType.StringType,
            "run_time"        -> timestamp,
            "run_started_at"  -> timestamp,
            "run_finished_at" -> timestamp
          ),
          result
            .stageResults
            .map { s =>
              // Exceptions like NullPointerException may carry a null message
              List(
                result.flowName,
                result.runId,
                s.name,
                s.state.stateName,
                s.attempts.toLong,
                s.error.flatMap(e => Option(e.getMessage)).orNull,
                run.state,
                timeOf(run.runTimeMillis),
                timeOf(Some(run.startedAtMillis)),
                timeOf(run.finishedAtMillis)
              )
            }
            .toList
        )
        hooks.foreach { spec =>
          try
            AccessCheck.checkSink(spec.target, spec.params, flow.span)
            activationSinks.find(_.name == spec.target) match
              case Some(sink) =>
                workEnv.info(
                  s"[notify] flow ${result.flowName} (run: ${result
                      .runId}): delivering the run summary to '${spec.target}'"
                )
                sink.activate(
                  ActivationRequest(spec.target, spec.params, result.flowName, summaryTable, source)
                )
              case None =>
                workEnv.warn(
                  s"[notify] flow ${result.flowName}: no activation sink named '${spec
                      .target}' is registered"
                )
          catch
            case NonFatal(e) =>
              workEnv.warn(
                s"[notify] flow ${result.flowName}: notification to '${spec.target}' failed: ${e
                    .getMessage}"
              )
        }
      catch
        case NonFatal(e) =>
          workEnv.warn(
            s"[notify] flow ${result.flowName}: failed to prepare the run summary: ${e.getMessage}"
          )
      finally
        try
          defaultEngine.dropTable(summaryTable)
        catch
          case NonFatal(_) =>
        end try
      end try
    end if

  end notifyRunResult

  /**
    * Execute the lowered stage body and materialize the result as a run-scoped table. References to
    * other stages in the body are rewritten to their run-scoped table names (with routing
    * predicates applied when this stage is a route target). Materialization runs on a dedicated
    * session so that parallel stages do not contend on a single connection
    */
  /**
    * Run an activity stage: evaluate the stage input, invoke the activity once per distinct `for
    * each` key (or once for a bare `activity`) through a [[BatchExecutor]], and materialize one row
    * per item (`item_key, state, attempts, output, error`) as the stage output. Items are keyed by
    * the run id, so a resumed run reuses finished items; cancelled items run again only when
    * `resumeStart` marks the first attempt of a resumed run. The stage fails when any item failed
    * or has an unknown outcome
    */
  private def runActivityStage(
      ls: FlowLowering.LoweredStage,
      spec: FlowLowering.ActivitySpec,
      runId: String,
      table: String,
      stageConfig: StageExecutionConfig,
      materialize: FlowLowering.LoweredStage => Unit,
      attemptKey: (String, Int),
      resumeStart: Boolean
  )(using ctx: Context): Long =
    val itemColumn             = "__wv_item"
    val itemKeys: List[String] =
      spec.forEachKey match
        case Some(key) =>
          // Materialize the distinct fan-out keys of the input as the stage table first, reusing
          // the regular stage-reference rewriting and cross-engine staging
          val keys = ls
            .body
            .map { body =>
              Distinct(
                Project(
                  FlowExecutor.forEachInput(body),
                  List(SingleColumn(UnquotedIdentifier(itemColumn, Span.NoSpan), key, Span.NoSpan)),
                  Span.NoSpan
                ),
                Span.NoSpan
              )
            }
          materialize(ls.copy(body = keys))
          engineFor(ls).rowValues(table, List(itemColumn)).flatten.flatten
        case None =>
          // A single invocation: the input is evaluated (and must succeed), not shipped
          materialize(ls)
          List(ls.name)

    val batchConfig = BatchConfig(
      concurrency = stageConfig.concurrency.getOrElse(BatchConfig().concurrency),
      timeoutMillis = stageConfig.timeoutMillis,
      heartbeatMillis = stageConfig.heartbeatMillis,
      retryUncertain = stageConfig.retryUncertain,
      retryFailed = stageConfig.retryFailed,
      rerunCancelled = resumeStart
    )
    workEnv.info(
      s"Stage ${ls.name} invokes activity '${spec.activityType}' for ${itemKeys
          .size} item(s) (concurrency: ${batchConfig.concurrency})"
    )
    val batch = BatchExecutor(
      activityExecutorFor(spec.activityType),
      activityItemStore,
      batchConfig
    )
    activeBatches.put(attemptKey, batch)
    val result =
      try batch.execute(
          runId = runId,
          stageName = ls.name,
          activityType = spec.activityType,
          itemKeys = itemKeys,
          baseInput = Map("run_id" -> runId, "stage" -> ls.name)
        )
      finally activeBatches.remove(attemptKey)
    materializeActivityResult(engineFor(ls), table, result)

    if result.hasErrors || result.cancelled then
      val summary = result
        .items
        .groupMapReduce(_.state)(_ => 1)(_ + _)
        .toList
        .sorted
        .map((state, n) => s"${n} ${state}")
        .mkString(", ")
      throw StatusCode
        .ACTIVATION_FAILED
        .newException(s"Activity '${spec.activityType}' of stage ${ls.name}: ${summary}")
    result.items.size.toLong

  end runActivityStage

  /**
    * Runs the commands of an `sh"..."` stage, and replaces the stage table with one row per
    * command. Returns their number
    */
  private def runShellStage(
      flowName: String,
      ls: FlowLowering.LoweredStage,
      shell: FlowShell,
      runId: String,
      table: String,
      stageConfig: StageExecutionConfig,
      materialize: FlowLowering.LoweredStage => Unit,
      attemptKey: (String, Int),
      resumeStart: Boolean
  )(using ctx: Context): Long =
    val runner                                 = commandRunner.get
    val needs                                  = ShellStage.needsOf(ls.stage)
    def writeRows(rows: List[List[Any]]): Unit = engineFor(ls).replaceTableWithRows(
      table,
      FlowShell.resultType.fields.map(f => f.name.name -> f.dataType).toList,
      rows
    )
    val commands =
      try
        commandsOf(flowName, ls, shell, table, materialize)
      catch
        case NonFatal(e) =>
          // A stage that runs after a failure reads the rows of commands, not the values
          writeRows(Nil)
          throw e
    val batchConfig = BatchConfig(
      concurrency = stageConfig.concurrency.getOrElse(BatchConfig().concurrency),
      retryUncertain = stageConfig.retryUncertain,
      // Whoever sets `retries` of a command, or resumes the run, asks for it
      retryFailed = true,
      rerunCancelled = resumeStart
    )
    workEnv.info(
      s"Stage ${ls.name} runs ${commands.size} command(s) (concurrency: ${batchConfig.concurrency})"
    )
    val batch = BatchExecutor(
      runner.executorOf(commands.toMap, needs),
      activityItemStore,
      batchConfig
    )
    activeBatches.put(attemptKey, batch)
    if stoppedRuns.contains(runId) then
      batch.cancel()
    val result =
      try
        batch.recordEnded(runId, ls.name)(runner.resultOf)
        batch.execute(
          runId = runId,
          stageName = ls.name,
          activityType = FlowShell.Prefix,
          itemKeys = commands.map(_._1)
        )
      finally
        activeBatches.remove(attemptKey)

    writeRows(
      result
        .items
        .map { r =>
          val outcome = runner.outcomeOf(r.attemptId)
          List(
            r.itemKey,
            r.state,
            r.attempts,
            r.output.flatMap(o => ActivityJson.decode(o).get(CommandRunner.OutputKey)).orNull,
            r.error.orNull,
            outcome.flatMap(_.exitCode).getOrElse(null),
            outcome.flatMap(_.machine).orNull,
            outcome.flatMap(_.startedAt).orNull,
            outcome.flatMap(_.endedAt).orNull,
            outcome.map(_.jobId).orNull
          )
        }
    )

    val others = result.items.filter(_.state != ItemState.Succeeded.stateName)
    if others.nonEmpty then
      def describe(r: ItemRecord): String =
        val key = shell.forEachKey.fold("")(_ => s"${r.itemKey}: ")
        val job = runner.outcomeOf(r.attemptId).fold("")(o => s" (job ${o.jobId})")
        s"${key}${r.error.getOrElse(r.state)}${job}"
      val counts = others
        .groupMapReduce(_.state)(_ => 1)(_ + _)
        .toList
        .sorted
        .map((state, n) => s"${n} ${state}")
        .mkString(", ")
      // Which `retries` don't repeat
      val code =
        if runner.isAllowed(needs) then
          StatusCode.TASK_FAILED
        else
          StatusCode.PERMISSION_DENIED
      throw code.newException(
        s"${others.size} of ${result.items.size} command(s) of stage ${ls
            .name} did not succeed: ${counts}. ${describe(others.head)}"
      )
    result.items.size.toLong

  end runShellStage

  /** The commands of a stage by item key, in the order of the keys */
  private def commandsOf(
      flowName: String,
      ls: FlowLowering.LoweredStage,
      shell: FlowShell,
      table: String,
      materialize: FlowLowering.LoweredStage => Unit
  )(using ctx: Context): List[(String, StageCommand)] =
    val command = ShellStage.commandOf(shell)
    val holes   = ShellStage.holesOf(shell)
    val values  = shell.forEachKey.toList ++ holes
    val names   = values.indices.map(i => s"__wv_value_${i}").toList
    val rows    =
      if values.isEmpty then
        List(Nil)
      else
        val columns = values
          .zip(names)
          .map { (v, name) =>
            SingleColumn(
              UnquotedIdentifier(name, Span.NoSpan),
              Cast(v, DataType.StringType, span = Span.NoSpan),
              Span.NoSpan
            )
          }
        val input = shell
          .forEachKey
          .flatMap(_ => ls.body)
          .map(FlowExecutor.forEachInput)
          .getOrElse(EmptyRelation(Span.NoSpan))
        materialize(
          ls.copy(body = Some(Distinct(Project(input, columns, Span.NoSpan), Span.NoSpan)))
        )
        engineFor(ls).rowValues(table, names)

    def fail(message: String) = throw StatusCode.INVALID_ARGUMENT.newException(message)
    val commands              = rows.map { row =>
      row
        .zip(values)
        .collectFirst { case (None, v) =>
          fail(s"A value of the command of stage ${ls.name} is null (${v.span})")
        }
      val texts         = row.flatten
      val (key, filled) =
        if shell.forEachKey.isDefined then
          (texts.head, texts.tail)
        else
          (ls.name, texts)
      key ->
        StageCommand(
          command.render(filled),
          command.textOf(filled),
          CommandOrigin(flowName, ls.name, shell.forEachKey.map(_ => key))
        )
    }
    commands
      .groupBy(_._1)
      .find(_._2.size > 1)
      .foreach { (key, _) =>
        fail(s"Stage ${ls.name} has two different commands for the key '${key}'")
      }
    commands.sortBy(_._1)

  end commandsOf

  /** Replace the stage table with one row per activity item */
  private def materializeActivityResult(
      stageEngine: FlowStageEngine,
      table: String,
      result: BatchResult
  )(using Context): Unit = stageEngine.replaceTableWithRows(
    table,
    List(
      "item_key" -> DataType.StringType,
      "state"    -> DataType.StringType,
      "attempts" -> DataType.IntType,
      "output"   -> DataType.StringType,
      "error"    -> DataType.StringType
    ),
    result
      .items
      .map(r => List(r.itemKey, r.state, r.attempts, r.output.orNull, r.error.orNull))
      .toList
  )

  private def materializeStage(
      ls: FlowLowering.LoweredStage,
      stageNames: Set[String],
      tableFor: String => String,
      routeFilters: Map[(String, String), Expression],
      registerStatement: CancellableStatement => Unit,
      deregisterStatement: () => Unit
  )(using ctx: Context): Unit =
    val body = ls
      .body
      .getOrElse(
        throw StatusCode.NOT_IMPLEMENTED.newException(s"Stage ${ls.name} has no executable body")
      )

    val hooks = StatementHooks(registerStatement, deregisterStatement)
    stageTests.get(ls.name) match
      case Some(test) =>
        test { (query, rowLimit, testContext) =>
          given Context = testContext
          withForeignTables(ls, query, tableFor)(_.query(_, rowLimit))
        }
      case None =>
        val executable = FlowExecutor.rewriteStageRefs(
          body,
          ls.name,
          stageNames,
          tableFor,
          routeFilters
        )
        withForeignTables(ls, executable, tableFor) {
          case (stageEngine, save: Save) =>
            // A stage whose body persists its result (`save to t`, `save as view v`, as in the
            // stages `wvlet build` plans for materialized models) writes to its own target instead
            // of a run-scoped stage table
            debug(s"Saving stage ${ls.name}")
            stageEngine.save(save, hooks)
          case (stageEngine, staged) =>
            // A regular (non-temp) table: parallel stages materialize on separate sessions, and
            // temp tables are session-scoped. The registered handle lets the scheduler stop the
            // statement on a timeout or cancellation while it is executing
            stageEngine.createTableAs(tableFor(ls.name), staged, hooks)
        }
    end match

  end materializeStage

  /** Run `body` of a stage on its engine, with the tables it reads from other connectors */
  private def withForeignTables[A](
      ls: FlowLowering.LoweredStage,
      body: Relation,
      tableFor: String => String
  )(run: (FlowStageEngine, Relation) => A)(using Context): A =
    val stageEngine = engineFor(ls)

    // Materialize tables living on other connectors into run-scoped staging tables on this
    // stage's engine, and point the body at them
    val remoteStats   = RemotePartStats(RemotePartStats.defaultTimeout).forStatement()
    val stagingTables = mutable.ListBuffer.empty[String]
    try
      val staged = stageForeignTables(
        body,
        engineNameFor(ls),
        stageEngine,
        tableFor,
        ls.name,
        stagingTables,
        remoteStats
      )
      run(stageEngine, staged)
    finally
      remoteStats.close()
      dropStagingTables(stageEngine, stagingTables.toList)
    end try

  end withForeignTables

  private def dropStagingTables(stageEngine: FlowStageEngine, stagingTables: List[String]): Unit =
    // Staging tables only feed the stage statement; drop them immediately (a retried attempt
    // re-stages from the source)
    stagingTables.foreach { staging =>
      try
        stageEngine.dropTable(staging)
      catch
        case NonFatal(e) =>
          debug(s"Failed to drop staging table ${staging}: ${e.getMessage}")
    }

  /**
    * Point a stage's body at tables of other connectors. On the wvlet engine, the parts of the body
    * that run on one SQL connector (its tables with their portable filters, the columns the stage
    * reads, limits, and joins and aggregations of that connector's tables) are cut out as for a
    * federated statement, and each is read from its connector when the stage scans it. Tables of
    * source connectors (e.g. Slack), and every foreign table of a stage on DuckDB, are staged whole
    * into run-scoped staging tables. `stagingTables` collects the tables to drop after the stage
    */
  private def stageForeignTables(
      body: Relation,
      engineName: String,
      engine: FlowStageEngine,
      tableFor: String => String,
      stageName: String,
      stagingTables: mutable.ListBuffer[String],
      remoteStats: RemotePartStats.StatementStats
  )(using Context): Relation =
    var stagedCount                = 0
    def nextStagingTable(): String =
      stagedCount += 1
      val staging = tableFor(s"${stageName}__src${stagedCount}")
      stagingTables += staging
      staging

    val withParts =
      if engine.dbType == DBType.Wvlet then
        readRemoteParts(body, engineName, engine, stageName, remoteStats)(nextStagingTable)
      else
        body

    // One staging copy per distinct (connector, table), even when referenced multiple times
    val stagedTables = mutable.Map.empty[(String, String), String]
    withParts
      .transformUp {
        case t @ TableScan(_, _, _, _, Some(sourceName), _) if sourceName != engineName =>
          if engine.dbType != DBType.DuckDB && engine.dbType != DBType.Wvlet then
            throw StatusCode
              .NOT_IMPLEMENTED
              .newException(
                s"Stage ${stageName} runs on '${engineName}' (${engine.dbType}) and reads " +
                  s"'${sourceName}.${t
                      .name
                      .name}': staging is supported only into DuckDB and the wvlet engine"
              )
          val stagingTable = stagedTables.getOrElseUpdate(
            (sourceName, t.name.fullName), {
              val staging = nextStagingTable()
              materializeForeignTable(resolveConnector(sourceName), t, staging, engine, engineName)
              staging
            }
          )
          val span = t.span
          AliasedRelation(
            TableRef(DoubleQuotedIdentifier(stagingTable, span), span),
            UnquotedIdentifier(t.name.name, span),
            None,
            span
          )
      }
      .asInstanceOf[Relation]

  end stageForeignTables

  /**
    * Cut the parts of a stage's body that run on one SQL connector, as federated statements do
    * ([[FederationParts]]), and register each on the wvlet engine as a staging table read from its
    * connector when scanned
    */
  private def readRemoteParts(
      body: Relation,
      engineName: String,
      engine: FlowStageEngine,
      stageName: String,
      remoteStats: RemotePartStats.StatementStats
  )(nextStagingTable: () => String)(using Context): Relation =
    val sqlConnectors = mutable.Map.empty[String, Option[DBConnector]]
    def sqlConnector(name: String): Option[DBConnector] = sqlConnectors.getOrElseUpdate(
      name,
      resolveConnector(name) match
        case db: DBConnector =>
          Some(db)
        case _ =>
          None
    )
    def leafSite(r: Relation): String =
      r match
        case t: TableScan =>
          t.connectorName
            .filter(c => c != engineName && sqlConnector(c).isDefined)
            .getOrElse(FederationSplit.engine)
        case _ =>
          FederationSplit.engine

    var remote = false
    body.traverse {
      case r: Relation if leafSite(r) != FederationSplit.engine =>
        remote = true
    }
    // A stage reading no SQL connector's table keeps its plan as written
    if !remote then
      body
    else
      val sites   = FederationParts.sitesOf(leafSite, site => sqlConnector(site).get.dbType)
      val options = FederationOptions.fromSystem()
      FederationParts
        .split(body, sites, options) { part =>
          val db       = sqlConnector(part.site).get
          val sql      = GenSQL.generateFragmentSQL(part.body, db.dbType)
          val staging  = nextStagingTable()
          val estimate =
            if options.isEnabled(FederationOption.RemoteStats) then
              remoteStats.of(db, sql)
            else
              () => RemoteEstimate.unknown
          engine.stageRemotePart(
            db,
            staging,
            sql,
            part.fields,
            estimate,
            options.isEnabled(FederationOption.ParquetTransport)
          )
          workEnv.info(
            s"Stage ${stageName} reads from ${part.site} as ${staging} when scanned:\n${UrlRedaction
                .redact(sql)}"
          )
          TableRef(DoubleQuotedIdentifier(staging, part.body.span), part.body.span)
        }
        .asInstanceOf[Relation]
    end if

  end readRemoteParts

  // Make a foreign connector's table readable as a staging table on the target engine
  private def materializeForeignTable(
      source: Connector,
      table: TableScan,
      stagingTable: String,
      engine: FlowStageEngine,
      engineName: String
  ): Unit =
    val qualifiedName = table.name.catalog.toList ++ table.name.schema.toList :+ table.name.name
    val rowCount      = engine.stageForeignTable(
      source,
      qualifiedName,
      stagingTable,
      table.schema.fields,
      engineName
    )
    val tableName = s"${table.connectorName.getOrElse("")}.${table.name.name}"
    workEnv.info(SourceTableStaging.stagedMessage(tableName, stagingTable, rowCount))

  end materializeForeignTable

end FlowExecutor

object FlowExecutor:

  // The columns that a stage computes from the input of its `for each`
  private def forEachInput(body: Relation): Relation =
    body match
      case _: Values | AliasedRelation(_: Values, _, _, _) =>
        // The SQL generator would select the columns from these twice
        body
      case _ =>
        BracedRelation(body, Span.NoSpan)

  /**
    * The activation sinks available by default: sinks registered via the Java ServiceLoader
    * (`META-INF/services/wvlet.lang.runner.ActivationSink`) followed by the built-in file export
    * and webhook sinks. ServiceLoader sinks come first, so external modules can override a built-in
    * target name without touching the executor
    */
  def defaultActivationSinks: List[ActivationSink] =
    val loaded = java.util.ServiceLoader.load(classOf[ActivationSink]).iterator().asScala.toList
    loaded ++ List(FileActivationSink(), WebhookActivationSink())

  /**
    * Rewrite stage references inside a stage's relation to their run-scoped tables (applying route
    * predicates when the reading stage is a route target), and lower merge (fan-in) into union all
    */
  private[runner] def rewriteStageRefs(
      body: Relation,
      readerStage: String,
      stageNames: Set[String],
      tableFor: String => String,
      routeFilters: Map[(String, String), Expression]
  ): Relation =
    // Reference a source stage's run-scoped table, filtered with the routing predicate when
    // the reader stage is a route target of the source. The result is aliased back to the
    // stage name so that qualified column references (e.g. `clean.customer_id` in a join
    // condition) still bind after the table is renamed to its run-scoped form
    def stageTableRef(stageName: String, span: Span): Relation =
      val ref = TableRef(DoubleQuotedIdentifier(tableFor(stageName), span), span)
      val src =
        routeFilters.get((readerStage, stageName)) match
          case Some(pred) =>
            Filter(ref, pred, span)
          case None =>
            ref
      AliasedRelation(src, UnquotedIdentifier(stageName, span), None, span)

    def rule(visible: Set[String]): PartialFunction[LogicalPlan, LogicalPlan] =
      case t: TableRef if visible.contains(t.name.fullName) =>
        stageTableRef(t.name.fullName, t.span)
      // A user-provided alias (`from clean as c`) supersedes the stage-name alias the
      // rewrite adds around the run-scoped table: collapse to keep the user's alias only
      case a @ AliasedRelation(inner: AliasedRelation, _, _, _)
          if inner.columnNames.isEmpty && inner.child.isInstanceOf[TableRef | Filter] &&
            stageNames.contains(inner.alias.fullName) =>
        a.copy(child = inner.child)
      case m: FlowMerge =>
        m.sources
          .map { src =>
            // Only stage references map to run-scoped tables; other sources are regular
            // tables and are read as-is, consistent with `from` inside a stage body
            if stageNames.contains(src.fullName) then
              stageTableRef(src.fullName, src.span)
            else
              TableRef(UnquotedIdentifier(src.fullName, src.span), src.span)
          }
          .reduceLeft[Relation] { (l, r) =>
            Union(l, r, isDistinct = false, m.span)
          }

    // Bottom-up, like transformUp, but a CTE (`with orders as { ... }`) hides a stage of the same
    // name from the queries after its definition
    def loop(plan: LogicalPlan, visible: Set[String]): LogicalPlan =
      plan match
        case w: WithQuery =>
          var inScope = visible
          val defs    = w
            .queryDefs
            .map { d =>
              if w.isRecursive then
                inScope -= d.alias.fullName
              val rewritten = loop(d, inScope).asInstanceOf[AliasedRelation]
              inScope -= d.alias.fullName
              rewritten
            }
          w.copy(queryDefs = defs, queryBody = loop(w.queryBody, inScope).asInstanceOf[Relation])
        case other =>
          rule(visible).applyOrElse(other.mapChildren(loop(_, visible)), identity[LogicalPlan])

    loop(body, stageNames).asInstanceOf[Relation]

  end rewriteStageRefs

  /**
    * The polling query of a `wait until` sensor: selects one row from the sensor's input filtered
    * by the condition, so a non-empty result means the condition holds for at least one row
    */
  /** The relation a sensor polls: rows of the stage input that satisfy the sensor condition */
  private[runner] def sensorPollRelation(
      sensor: FlowLowering.SensorSpec,
      stageNames: Set[String],
      tableFor: String => String,
      routeFilters: Map[(String, String), Expression],
      readerStage: String
  ): Relation =
    val input = rewriteStageRefs(sensor.input, readerStage, stageNames, tableFor, routeFilters)
    // The braced input forces a subquery boundary, so a condition over an aggregated input
    // (e.g. `select count(*) as cnt | wait until _.cnt > 0`) filters the aggregate's result
    // instead of being merged into its where clause
    Filter(BracedRelation(input, Span.NoSpan), sensor.condition, Span.NoSpan)

  private val runTimeFormat = java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")

  /** The local time of an instant in the time zone of the flow, as `run_time` is */
  private def timestampOf(millis: Long, zone: java.time.ZoneId): String = java
    .time
    .Instant
    .ofEpochMilli(millis)
    .atZone(zone)
    .format(runTimeFormat)

  private val runDateFormat = java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd")

  /**
    * The implicit parameter bindings derived from the logical run time: `run_time` as a timestamp
    * literal and `run_date` as a `'yyyy-MM-dd'` string, both rendered in the zone of the given time
    */
  def runTimeBindings(runTime: ZonedDateTime): Map[String, Expression] = Map(
    "run_time" ->
      GenericLiteral(
        DataType.TimestampType(DataType.TimestampField.TIMESTAMP, withTimeZone = false),
        SingleQuoteString(runTime.format(runTimeFormat), Span.NoSpan),
        Span.NoSpan
      ),
    "run_date" -> SingleQuoteString(runTime.format(runDateFormat), Span.NoSpan)
  )

  /**
    * Render resolved parameter bindings as wvlet literals for persistence on the run record (e.g.
    * `segment -> 'a'`), so that `session show` can display the flow call form and resume can
    * re-bind the original values
    */
  def renderBindings(bindings: Map[String, Expression]): Map[String, String] = bindings.map(
    (name, value) => name -> value.pp
  )

  /**
    * Reconstruct the flow arguments persisted on a run record as named arguments, parsed with the
    * regular flow-call grammar, so that resuming a parameterized run re-binds exactly the values
    * its original invocation resolved. Recorded parameters that the flow no longer declares are
    * dropped; parameters added since the run follow the regular default/missing-argument rules
    */
  def recordedArgsOf(flow: FlowDef, record: FlowRunRecord): List[FunctionArg] = argsOf(
    flow,
    record.args,
    record.runId
  )

  /** The flow arguments that [[renderBindings]] rendered for run `runId` */
  def argsOf(flow: FlowDef, rendered: Map[String, String], runId: String): List[FunctionArg] =
    val recorded = flow
      .params
      .flatMap(p => rendered.get(p.name.name).map(v => s"${p.name.name} = ${v}"))
    if recorded.isEmpty then
      Nil
    else
      val call = s"${flow.name.name}(${recorded.mkString(", ")})"
      try
        val unit                    = CompilationUnit.fromWvletString(s"run flow ${call}")
        val plan                    = ParserPhase.parseOnly(unit)
        var args: List[FunctionArg] = Nil
        plan.traverse { case q: Query =>
          q.child match
            case r: RunFlow =>
              args = r.args
            case _ =>
        }
        args
      catch
        case NonFatal(e) =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"Cannot re-bind the recorded arguments of run ${runId} (${call}): ${e.getMessage}",
              e
            )

  /** The run-scoped table name holding the materialized result of a stage */
  def stageTableName(runId: String, stageName: String): String =
    s"${AccessCheck.FlowTablePrefix}${runId.toLowerCase}_${stageName}"

  /** Drop the run-scoped tables of the given stages (best-effort cleanup) */
  def dropRunTables(connector: Connector, runId: String, stageNames: Seq[String]): Unit =
    val engine = FlowStageEngine.of(connector)
    stageNames.foreach { name =>
      try
        engine.dropTable(stageTableName(runId, name))
      catch
        case NonFatal(e) =>
      // best-effort cleanup
    }

  private def runLost(runId: String): WvletLangException = StatusCode
    .FLOW_RUN_LOST
    .newException(
      s"Run ${runId} is not this execution's any more: another process resumed, ended, or deleted it"
    )

  /** Whether an execution failed because its run belongs to another one now */
  def isRunLost(e: Throwable): Boolean =
    e match
      case w: WvletLangException =>
        w.statusCode == StatusCode.FLOW_RUN_LOST
      case _ =>
        false

  /** How long a finished run waits for the row counts of its last stages */
  private val RowCountGraceMillis: Long = 5000L

  private enum FlowEvent:
    case AttemptResult(
        stage: FlowLowering.LoweredStage,
        attempt: Int,
        error: Option[Throwable],
        timedOut: Boolean = false,
        // When a successful attempt finished its work
        finishedAtMillis: Long = 0L
    )

    // The row count of a succeeded stage arrived (None when it is unknown). A jumped flow shares the
    // queue, so a late count names its run
    case RowsCounted(runId: String, stage: String, rows: Option[Long])

    case RetryDue(stage: FlowLowering.LoweredStage, attempt: Int)
    case CancelRequested
    // A lease refresh found that the run has another owner or was deleted
    case RunLost(runId: String)
    // The flow-level timeout: deadline expired; the run fails with all non-terminal stages
    case FlowDeadlineExceeded
    // A polling `wait until` stage reports when it started waiting and its latest poll time,
    // so run snapshots can render the waiting state distinctly from running work
    case SensorWaiting(stage: String, sinceMillis: Long, lastPollMillis: Long)
    // The stage's sensors all passed; it is no longer waiting
    case SensorCleared(stage: String)

end FlowExecutor
