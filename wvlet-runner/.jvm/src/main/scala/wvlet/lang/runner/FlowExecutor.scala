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

import wvlet.lang.access.AccessNeeds
import wvlet.lang.api.Span
import wvlet.lang.api.StatementSecrets
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.compiler.query.QueryAudit
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.FlowSymbolInfo
import wvlet.lang.compiler.PinnedModels
import wvlet.lang.compiler.QueryCancel
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.analyzer.AccessCheck
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.transform.FlowCheck
import wvlet.lang.compiler.transform.FlowParams
import wvlet.lang.compiler.transform.ShellStage
import wvlet.lang.engine.exec.Uninterruptible
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*
import wvlet.lang.connector.CancellableStatement
import wvlet.lang.connector.Connector
import wvlet.lang.connector.DBConnector
import wvlet.lang.engine.catalog.lstore.LogWarehouse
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
import wvlet.lang.runner.connector.RemoteEstimate
import wvlet.lang.runner.connector.RemotePartStats
import wvlet.lang.runner.connector.SourceTableStaging
import wvlet.lang.runner.engine.WvletEngineConnector
import wvlet.lang.runner.federation.DataBoundary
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
import java.util.concurrent.ScheduledThreadPoolExecutor
import java.util.concurrent.ThreadFactory
import java.util.concurrent.TimeUnit
import scala.collection.mutable
import scala.concurrent.duration.FiniteDuration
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

/** The check that a stage runs with the queries it is given, failing the stage by an error */
type StageTest = ModelTestRun.TestQuery => Unit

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
  * Each stage progresses through the state machine defined in [[StageState]]. [[FlowRunState]]
  * holds the rules; the scheduler asks it in a single-threaded event loop over a completion queue:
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
  * export is built in), and an unknown target fails the flow before it starts; a sink failure fails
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
  * @param publish
  *   Publishes what a build wrote. Runs once every stage has succeeded, before the run is recorded
  *   as a success: a failure fails the run
  * @param rerunsOnSameUpstream
  *   Whether a flow that `depends on` another may run again without a new success of it, as each
  *   window of a backfill does
  * @param maxStatementTime
  *   How long a statement of a stage, a poll of a sensor, or a delivery may run before its attempt
  *   fails like one over its `timeout:`. The time a stage waits between them doesn't count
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
    publish: () => Unit = () => (),
    rerunsOnSameUpstream: Boolean = false,
    // Runs the query stages that can leave this process in others
    remoteStages: Option[RemoteStages] = None,
    // Which rows a stage may write into another connector's queries. By default none
    dataBoundary: DataBoundary = DataBoundary(Nil),
    maxStatementTime: Option[FiniteDuration] = None,
    // An interrupt of the thread that runs the flow cancels the run. By default it stays recorded as
    // running, so that it can be resumed after a server stopped
    cancelsOnInterrupt: Boolean = false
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
  private val defaultEngine: FederatedStageEngine = FederatedStageEngine.of(connector)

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

  private def resolveEngine(name: String): FederatedStageEngine =
    if name == defaultEngineName then
      defaultEngine
    else
      FederatedStageEngine.of(resolveConnector(name))

  /** The engine a stage runs on: its `in <connector>` selection, or the flow's engine */
  private def engineFor(ls: FlowLowering.LoweredStage): FederatedStageEngine = ls
    .stage
    .engine
    .map(e => resolveEngine(e.leafName))
    .getOrElse(defaultEngine)

  private def runningOn(ls: FlowLowering.LoweredStage, context: Context): Context = context
    .withPinnedModels(PinnedModels.OnlyOf(() => engineNameFor(ls)))

  private def engineNameFor(ls: FlowLowering.LoweredStage): String = ls
    .stage
    .engine
    .map(_.leafName)
    .getOrElse(defaultEngineName)

  import FlowExecutor.FlowEvent
  import FlowExecutor.FlowEvent.*

  // Every run of this executor stops: the current one, and those it would jump to
  @volatile
  private var cancelled = false

  // The events of the current run. A run that was jumped to or a later window has its own, so it
  // never sees a late event of the one before
  @volatile
  private var currentEvents = LinkedBlockingQueue[FlowEvent]()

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
    currentEvents.put(CancelRequested)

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
    val runId   = resumeFrom.map(_.runId).orElse(newRunId).getOrElse(ULID.newULIDString)
    val secrets = StatementSecrets.valuesInArgs(runArgs)
    ctx.global.addSecrets(secrets)
    try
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
    finally ctx.global.removeSecrets(secrets)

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
    val eventQueue = LinkedBlockingQueue[FlowEvent]()
    // Before the first look at `cancelled`, so that a cancel wakes this run or is seen by it
    currentEvents = eventQueue
    // A request to cancel this run only
    @volatile
    var runCancelled         = false
    def isCancelled: Boolean = cancelled || runCancelled
    // The run store takes changes of the run only from its latest execution
    val owner = Some(ULID.newULIDString)
    // What this execution starts from: the store refuses it if the run changed since then
    val seen = resumeFrom.orElse(registry.flatMap(_.get(runId)))

    // Such a run passed its flow's concurrency limit, and may have written since
    val hasStarted = seen.exists(_.mayHaveRun)

    // Evaluate cross-flow dependencies against the run registry before scheduling any stage
    val unmet =
      if !hasStarted && resumeFrom.isEmpty then
        FlowRunState.unmetDependency(
          flow,
          runId,
          project,
          registry,
          rerunsOnSameUpstream,
          nowMillis = System.currentTimeMillis()
        )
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
    val lowered      = FlowLowering.lower(flow)
    val flowStages   = lowered.stages
    val stageNames   = lowered.stageNames
    val routeFilters = lowered.routeFilters
    val plan         = FlowRunPlan(
      runId,
      flow.name.name,
      flowStages,
      startedAt,
      args = runArgs,
      runTimeMillis = Some(runTimeMillis),
      project = project,
      revision = revision,
      owner = owner,
      hideSecrets = ctx.hideSecrets
    )
    val stageConfigs = plan.stageConfigs

    val jumpTargetFlows = FlowPreflight.jumpTargetsOf(flowStages)
    FlowPreflight.checkActivationTargets(flow :: jumpTargetFlows.values.toList, activationSinks)
    FlowPreflight.checkStageEngines(flowStages, engineNameFor)
    remoteStages.foreach { r =>
      r.check(flowStages)
      r.whyNone.foreach(why => workEnv.info(s"Every stage runs in this process: ${why}"))
    }

    // Stages materialize into run-scoped tables so that concurrent runs and real tables with the
    // same name never collide
    def tableFor(stageName: String): String = plan.tableOf(stageName)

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

    // Attempts inside a call that can't beat, such as a statement, which their `timeout:` bounds
    val busyAttempts                               = ConcurrentHashMap.newKeySet[(String, Int)]()
    def busy[A](key: (String, Int))(body: => A): A =
      busyAttempts.add(key)
      try
        body
      finally
        beat(key)
        busyAttempts.remove(key)

    // Attempts that were told to stop, which may still run beside their retry
    val stoppedAttempts = ConcurrentHashMap.newKeySet[(String, Int)]()

    // Fails when an attempt of a build's model was stopped, so that it can't replace the rows of its
    // retry. An in-process engine calls this in the lock that a retry's write waits for
    def checkMayWrite(key: (String, Int)): Unit =
      if forBuild && stoppedAttempts.contains(key) then
        throw StatusCode
          .QUERY_CANCELLED
          .newException(s"Attempt ${key._2} of ${key._1} was stopped before it wrote its rows")

    val slotWaits = ConcurrentHashMap[(String, Int), StageSlots.Wait]()

    val threadFactory =
      new ThreadFactory:
        override def newThread(r: Runnable): Thread =
          val t = Thread(r, s"wvlet-flow-${flow.name.name}")
          t.setDaemon(true)
          t

    val timer = ScheduledThreadPoolExecutor(1, threadFactory)
    // A sensor sets a limit at each poll, for days
    timer.setRemoveOnCancelPolicy(true)

    // `stop` stops the statement, which the interrupt of a timed-out attempt may not do
    def runTimeLimit(ls: FlowLowering.LoweredStage, attempt: Int)(stop: () => Unit): RunTimeLimit =
      RunTimeLimit(timer, maxStatementTime, ls.name) { e =>
        stop()
        eventQueue.put(AttemptResult(ls, attempt, Some(e), timedOut = true))
      }

    // The attempt of a stage with items fails by itself, once it has replaced the stage's table
    def withinRunTimeOfItems[A](ls: FlowLowering.LoweredStage, stop: () => Unit)(body: => A): A =
      val worker = Thread.currentThread()
      val limit  =
        RunTimeLimit(timer, maxStatementTime, ls.name) { _ =>
          stop()
          worker.interrupt()
        }
      try limit.run(body)
      finally
        if limit.hasExpired then
          Thread.interrupted()

    def withinRunTime[A](key: (String, Int), ls: FlowLowering.LoweredStage)(body: => A): A =
      if maxStatementTime.isEmpty then
        body
      else
        QueryCancel.runStoppable { stop =>
          if ls.activity.isDefined || ls.shell.isDefined then
            withinRunTimeOfItems(ls, stop)(body)
          else
            runTimeLimit(ls, key._2)(stop).run(body)
        }

    def withStageSlot[A](key: (String, Int), stage: FlowLowering.LoweredStage)(body: => A): A =
      val wait = slotWaits.get(key)
      wait.begin()
      val slot =
        try
          stageSlots.acquire(stage.stage.engine.map(_.leafName))
        finally
          beat(key)
          wait.end()
      try withinRunTime(key, stage)(body)
      finally slot.close()

    // Where the wait for a process is one like the wait for a slot
    def progressOf(key: (String, Int), limit: RunTimeLimit): FlowStageProgress =
      val launch = slotWaits.get(key)
      new FlowStageProgress:
        override def isWaiting(): Unit =
          limit.pause()
          if !launch.isWaiting then
            launch.begin()
        override def isRunning(): Unit =
          beat(key)
          limit.start()
          if launch.isWaiting then
            launch.end()
        override def isStopped: Boolean = stoppedAttempts.contains(key)

    // Stop an in-flight attempt: cancel its SQL statement server-side (best-effort) and
    // interrupt its worker thread so that the worker slot is freed immediately
    def cancelAttempt(key: (String, Int)): Unit =
      stoppedAttempts.add(key)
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
        do
          try
            activityItemStore
              .listItems(runId, ls.name)
              .filterNot(_.isTerminal)
              .foreach { item =>
                try
                  Uninterruptible(runner.cancel(item.attemptId))
                catch
                  case NonFatal(e) =>
                    warn(s"Failed to stop the command of ${item.itemKey}: ${e.getMessage}")
              }
          catch
            case NonFatal(e) =>
              warn(s"Failed to list the commands of stage ${ls.name}: ${e.getMessage}")
        for
          remote  <- remoteStages
          stage   <- resumeFrom.get.stages
          request <- stage.request
        do
          try
            Uninterruptible(remote.cancel(request))
          catch
            case NonFatal(e) =>
              warn(s"Failed to stop the task of stage ${stage.name}: ${e.getMessage}")
      end if
      draining
    end stopBatches

    def inFlightAttempts: Set[(String, Int)] =
      (activeStatements.keySet().asScala ++ activeFutures.keySet().asScala).toSet

    def clearAttempt(key: (String, Int)): Unit =
      activeStatements.remove(key)
      activeFutures.remove(key)
      Option(heartbeatChecks.remove(key)).foreach(_.cancel(false))
      lastBeats.remove(key)

    // With remote stages, what each attempt committed, and the version that readers of a stage's
    // table read. Only the scheduler thread writes the versions, before it starts a reader
    val outcomes      = ConcurrentHashMap[(String, Int), FlowStageOutcome]()
    val stageVersions = ConcurrentHashMap[String, java.lang.Long]()

    // Activities and commands replace a table of their items, which may happen again
    def writesOnce(ls: FlowLowering.LoweredStage): Boolean =
      !forBuild && ls.activity.isEmpty && ls.shell.isEmpty && !stageTests.contains(ls.name) &&
        ls.body.isDefined && engineNameFor(ls) == defaultEngineName &&
        defaultEngine.supportsRequests
    val startState = FlowRunState.start(
      plan,
      resumeFrom,
      withRequests = flowStages.filter(writesOnce).map(_.name).toSet,
      seen = seen
    )
    // The request id of each stage that has one, for all of its attempts
    val requests =
      flowStages.flatMap(ls => startState.progress(ls.name).request.map(ls.name -> _)).toMap

    // What the default engine's stage table holds, when its versions matter
    def storedOutcome(ls: FlowLowering.LoweredStage): Option[FlowStageOutcome] =
      (remoteStages, connector) match
        case (Some(r), w: WvletEngineConnector)
            if r.whyNone.isEmpty && engineNameFor(ls) == defaultEngineName &&
              !stageTests.contains(ls.name) && !ls.body.exists(_.isInstanceOf[Save]) =>
          RemoteStages.outcomeOf(w.session, tableFor(ls.name), requests.get(ls.name))
        case _ =>
          None

    def pinStages(query: Relation)(using Context): Relation = RemoteStages.pinned(
      query,
      stageVersions.asScala.map((stage, version) => tableFor(stage) -> version.longValue).toMap
    )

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
            def typed(): (FlowLowering.LoweredStage, Context) =
              val (stage, typedContext) = FlowLoader.typedStage(typeStage, definition, bindings, ls)
              (stage, runningOn(ls, typedContext.withRequiredPlacement(ctx.requiredPlacement)))

            val request               = requests.get(ls.name)
            def hasCommitted: Boolean = request.exists { id =>
              val target =
                ls.body match
                  case Some(save: Save) =>
                    Some(GenSQL.bindSaveTarget(save)).filter(_.isForTable).map(_.targetName)
                  case _ =>
                    Some(table)
              target.exists(defaultEngine.hasCommitted(_, id))
            }
            // The rows of an earlier attempt, which this one won't write again
            val committedBefore = ctx.global.isAccessControlled && hasCommitted

            // Checked when the stage runs, so a revoked grant stops the next stage
            def checkAccess(): AccessNeeds = AccessCheck.checkStage(
              ls.stage,
              stageNames,
              engineFor(ls).targetExists(_),
              hasSaved = committedBefore
            )
            val needsAtStart = checkAccess()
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
                  def hasRows(engine: FederatedStageEngine): Boolean =
                    val (stage, typedContext) = typed()
                    val poll                  = FlowLowering.sensorPollRelation(
                      stage.waitUntil(i),
                      stageNames,
                      tableIn(typedContext),
                      routeFilters,
                      ls.name
                    )
                    engine.hasRows(pinStages(poll)(using typedContext))(using typedContext)
                  val interval = stageConfigs(ls.name).pollIntervalMillis.max(1L)
                  workEnv.info(s"Stage ${ls.name} waits until its sensor condition holds")
                  beat(attemptKey)
                  reportPoll()
                  val sensorEngine = engineFor(ls)
                  while !withStageSlot(attemptKey, ls)(busy(attemptKey)(hasRows(sensorEngine))) do
                    sleepWithHeartbeat(interval)
                    beat(attemptKey)
                    reportPoll()
                }
              // All sensors passed: the stage now does real work, no longer waiting
              eventQueue.put(SensorCleared(ls.name))
            end if
            // The table that the stage saves to may have been created during the wait
            val accessNeeds =
              if ls.waitMillis.isDefined || ls.waitUntil.nonEmpty then
                checkAccess()
              else
                needsAtStart
            val (typedStage, typedContext) = typed()

            def materialize(stage: FlowLowering.LoweredStage): Unit =
              withStageSlot(attemptKey, stage)(
                busy(attemptKey) {
                  materializeStage(
                    stage,
                    stageNames,
                    tableIn(typedContext),
                    routeFilters,
                    pinStages(_)(using typedContext),
                    request,
                    beforeSave =
                      () =>
                        // Another attempt may have committed the rows, and then nothing is written
                        if ctx.global.isAccessControlled && !hasCommitted then
                          ls.body
                            .foreach {
                              case s: Save =>
                                AccessCheck.checkStageSave(
                                  ls.stage,
                                  s,
                                  engineFor(ls).targetExists(_)
                                )
                              case _ =>
                            },
                    registerStatement =
                      stmt =>
                        checkMayWrite(attemptKey)
                        activeStatements.put(attemptKey, stmt)
                    ,
                    deregisterStatement = () => activeStatements.remove(attemptKey)
                  )(using typedContext)
                }
              )
            val limit =
              new StatementLimit:
                override def apply[A](body: => A): A = withinRunTime(attemptKey, ls)(body)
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
                    resumeStart,
                    limit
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
                    resumeStart,
                    limit
                  )(using typedContext)
                activityItems.put(ls.name, items)
              case (None, None) if committedBefore || hasCommitted =>
                workEnv.info(s"Stage ${ls.name} has committed its rows in an earlier attempt")
              case (None, None) =>
                remoteStages match
                  case Some(remote) =>
                    def query = FlowLowering.rewriteStageRefs(
                      typedStage.body.get,
                      ls.name,
                      stageNames,
                      tableIn(typedContext),
                      routeFilters
                    )
                    remote.whyNot(plan.flowName, typedStage, query, accessNeeds)(using
                      typedContext
                    ) match
                      case None =>
                        val inputs =
                          ls.stage
                            .inputRefs
                            .map(_.fullName)
                            .distinct
                            .flatMap(s => Option(stageVersions.get(s)).map(s -> _.longValue))
                            .toMap
                        // Without a slot, as it takes neither memory nor CPUs of this process
                        val remoteLimit = runTimeLimit(ls, attemptKey._2)(() => ())
                        val outcome     =
                          try remote.run(
                              plan,
                              ls.name,
                              attemptKey._2,
                              FlowBindings.runTimeOf(bindings),
                              inputs,
                              request,
                              accessNeeds,
                              progressOf(attemptKey, remoteLimit)
                            )
                          finally remoteLimit.pause()
                        outcomes.put(attemptKey, outcome)
                      case Some(why) =>
                        remote.runsHere(ls.name, why)
                        if remote.whyNone.isEmpty then
                          workEnv.info(s"Stage ${ls.name} runs in this process: ${why}")
                        materialize(typedStage)
                    end match
                  case None =>
                    materialize(typedStage)
            end match
            if !outcomes.containsKey(attemptKey) then
              storedOutcome(ls).foreach(outcomes.put(attemptKey, _))
            // Deliver the materialized output to activation sinks. A sink exception fails the
            // attempt and follows the stage's retry policy
            ls.activateTargets
              .foreach { spec =>
                beat(attemptKey)
                val sink = FlowPreflight.sinkOf(spec.target, activationSinks)
                workEnv.info(
                  s"[activate] stage ${ls.name}: delivering materialized output ${table} to '${spec
                      .target}'"
                )
                withinRunTime(attemptKey, ls)(
                  busy(attemptKey) {
                    sink.activate(
                      ActivationRequest(
                        spec.target,
                        spec.params,
                        ls.name,
                        table,
                        engineFor(ls).activationSource
                      )
                    )
                  }
                )
              }

    // Stages recorded as successful in the resumed run keep their materialized tables and are
    // not re-executed. Stage records that no longer match a stage of the flow are ignored
    val reusedStages = plan.reusableStages(resumeFrom)
    if reusedStages.nonEmpty then
      workEnv.info(
        s"Resuming run ${runId}: reusing ${reusedStages.size} successful stage(s): ${reusedStages
            .map(_.name)
            .mkString(", ")}"
      )

    // Owned by this (caller) thread; worker threads only post events to the eventQueue
    var flowRun = startState
    // Readers of a reused table get its recorded version. A run of an older version has none: its
    // tables are read as they are now, each looked up once for all its readers
    for
      reused <- reusedStages
      ls     <- flowStages.find(_.name == reused.name)
    do
      reused
        .version
        .orElse(storedOutcome(ls).map(_.version))
        .foreach { version =>
          flowRun = flowRun.committedAt(ls.name, version)
          val readable =
            connector match
              case w: WvletEngineConnector if remoteStages.isDefined =>
                w.session.readableVersion(tableFor(ls.name), version)
              case _ =>
                version
          stageVersions.put(ls.name, readable)
        }
    var cancellationDone = false

    // A stage in another process keeps a thread that waits for it
    val parallelism = config.maxParallelism.max(1) + remoteStages.map(_.parallelism).getOrElse(0)
    val workerPool  = Executors.newFixedThreadPool(parallelism, threadFactory)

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
        val committed = Option(outcomes.get((ls.name, flowRun.progress(ls.name).attempts)))
        if activityItems.containsKey(ls.name) then
          flowRun = flowRun.rowsCounted(ls.name, Some(activityItems.get(ls.name)))
        else if committed.isDefined then
          flowRun = flowRun.rowsCounted(ls.name, committed.flatMap(_.rows))
        else
          pendingCounts += 1
          countPool.submit(
            QueryAudit.inherit(
              new Runnable:
                override def run(): Unit = eventQueue.put(RowsCounted(ls.name, rowsOf(ls)))
            )
          )

    def rowsCounted(stage: String, rows: Option[Long]): Unit =
      pendingCounts -= 1
      flowRun = flowRun.rowsCounted(stage, rows)

    // Wait briefly for the counts of the last stages, so the final record has them
    def awaitCounts(): Unit =
      val deadline  = System.currentTimeMillis() + FlowExecutor.RowCountGraceMillis
      var remaining = FlowExecutor.RowCountGraceMillis
      while pendingCounts > 0 && remaining > 0 && !isCancelled do
        eventQueue.poll(remaining, TimeUnit.MILLISECONDS) match
          case RowsCounted(stage, rows) =>
            rowsCounted(stage, rows)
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
        // The caller cancels the runs that this one jumps to, too
        val stopsAll = isCancelRequested()
        if !isCancelled && (stopsAll || reg.cancelRequested(runId)) then
          workEnv.info(s"Cancellation of run ${runId} was requested; cancelling")
          if stopsAll then
            cancelled = true
          else
            runCancelled = true
          eventQueue.put(CancelRequested)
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
                eventQueue.put(RunLost)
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
    // Set when the caller was interrupted in a cancellable run, or while waiting for row counts
    var interrupted = false
    var isPublished = false

    def runningRecord: FlowRunRecord = flowRun.runningRecord(
      System.currentTimeMillis() + config.leaseTimeoutMillis
    )

    def finishedRecord: FlowRunRecord = flowRun.finishedRecord(
      runFinishedAt.getOrElse(System.currentTimeMillis())
    )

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
      flowRun = flowRun.withEndTimes(System.currentTimeMillis())
      val record =
        if finished then
          finishedRecord
        else
          runningRecord
      if !registry.forall(_.save(record)) then
        stopLostRun()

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
      workEnv.info(s"Running stage ${name} (attempt ${attempt}/${stageConfig.retries + 1})")
      // Until a worker is free
      val slotWait = StageSlots.Wait()
      slotWait.begin()
      slotWaits.put((name, attempt), slotWait)
      val clock =
        new StatementClock:
          override def start(): Unit =
            beat((name, attempt))
            slotWait.end()
          override def pause(): Unit = slotWait.begin()
      val future = workerPool.submit(
        QueryAudit.inherit(
          new Runnable:
            override def run(): Unit =
              val result =
                try
                  clock.start()
                  // Sinks read the table in the context of the run
                  def runAttempt(): Unit =
                    StatementClock.run(clock)(runBody(ls, tableIn(ctx)(name), (name, attempt)))
                  // A stopped attempt may outlive the build, whose end doesn't wait for it
                  if forBuild then
                    LogWarehouse.stagingOnly(runAttempt())
                  else
                    runAttempt()
                  AttemptResult(ls, attempt, None, finishedAtMillis = System.currentTimeMillis())
                catch
                  case NonFatal(e) =>
                    AttemptResult(ls, attempt, Some(e))
                  case e: InterruptedException =>
                    throw e
                  case e: Throwable =>
                    // A fatal error (e.g. OutOfMemoryError) fails the attempt; unreported, the
                    // scheduler would wait for its result forever
                    workEnv.error(s"Stage ${name} failed with ${plan.shownError(e)}")
                    AttemptResult(ls, attempt, Some(e))
              eventQueue.put(result)
        )
      )
      activeFutures.put((name, attempt), future)
      beat((name, attempt))
      // Enforce the heartbeat interval: an attempt that produced no heartbeat within the
      // interval is treated as a retryable failure, like a timeout. A busy attempt counts as alive
      stageConfig
        .heartbeatMillis
        .foreach { interval =>
          val key   = (name, attempt)
          val check = timer.scheduleAtFixedRate(
            new Runnable:
              override def run(): Unit =
                // Before the last beat: a wait or a busy attempt that ends beats first
                val waiting = slotWait.isWaiting
                val isBusy  = busyAttempts.contains(key)
                val last    = Option(lastBeats.get(key)).map(_.longValue).getOrElse(0L)
                if !isBusy && !waiting && System.currentTimeMillis() - last > interval then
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
      // reported as a retryable failure; a late completion event is ignored
      stageConfig
        .timeoutMillis
        .foreach { timeout =>
          val submittedAt                  = System.currentTimeMillis()
          def timeOutIn(delay: Long): Unit = timer.schedule(
            new Runnable:
              override def run(): Unit =
                val waited    = slotWait.millis
                val remaining = submittedAt + timeout + waited - System.currentTimeMillis()
                if !activeFutures.containsKey((name, attempt)) then
                  () // The attempt has ended
                else if slotWait.isWaiting then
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

    def launchReadyStages(): Unit =
      val (next, decisions) = flowRun.schedule(System.currentTimeMillis())
      flowRun = next
      decisions.foreach {
        case StageDecision.Start(ls, attempt) =>
          submitAttempt(ls, attempt)
        case StageDecision.Skip(ls) =>
          workEnv.info(s"Stage ${ls.name} is skipped")
      }

    def handleCancellation(): Unit =
      if !cancellationDone then
        cancellationDone = true
        // Stop in-flight attempts before marking the remaining stages cancelled. An activity
        // attempt drains its batch instead, so its stage stays running until the attempt returns
        val draining = stopBatches()
        (inFlightAttempts -- draining).foreach(cancelAttempt)
        flowRun = flowRun.cancel(except = draining.map(_._1))

    // The flow-level `timeout:` deadline expired. A timeout is an error, not an operator
    // cancel: in-flight attempts are stopped like a cancellation, but every non-terminal stage
    // is marked failed with the flow-timeout error, so the run records as failed and the
    // on_failure hooks fire. An already-processed cancellation takes precedence
    var flowTimeoutDone                              = false
    def handleFlowTimeout(timeoutMillis: Long): Unit =
      if !flowTimeoutDone && !cancellationDone then
        flowTimeoutDone = true
        val message = plan.flowTimeoutMessage(timeoutMillis)
        workEnv.error(message)
        stopBatches()
        inFlightAttempts.foreach(cancelAttempt)
        flowRun = flowRun.failOpenStages(StatusCode.OPERATION_TIMED_OUT.newException(message))

    val scheduleConfig = FlowScheduleConfig.fromFlow(flow)

    // Enforce the flow-level concurrency limit by atomically claiming a run slot in the run
    // store. Runs that started before own their slot (their record is re-marked as running)
    val slotClaimed =
      try
        (registry, scheduleConfig.concurrency) match
          case (Some(reg), Some(limit)) if !hasStarted =>
            // A run that can't be started any more would wait for a slot forever
            def claim(): Boolean =
              reg.claimRunSlot(runningRecord, limit, seen) match
                case FlowRunStore.SlotClaim.Claimed =>
                  true
                case FlowRunStore.SlotClaim.NoFreeSlot =>
                  false
                case FlowRunStore.SlotClaim.RunLost =>
                  stopLostRun()
            var claimed = claim()
            if !claimed && waitForRunSlot then
              workEnv.info(
                s"Run ${runId} waits: flow ${flow.name.name} is at its concurrency limit"
              )
              while !claimed && !isCancelled do
                // A cancellation is an event, so it ends the wait at once
                eventQueue.poll(config.cancelPollIntervalMillis.max(1L) * 4, TimeUnit.MILLISECONDS)
                if !isCancelled then
                  try
                    claimed = claim()
                  catch
                    // The wait may take hours, so it outlasts a store that fails for a moment
                    case NonFatal(e) if !FlowExecutor.isRunLost(e) =>
                      warn(s"Failed to claim a run slot for run ${runId}: ${e.getMessage}")
            claimed
          case _ =>
            if !registry.forall(_.start(runningRecord, seen)) then
              stopLostRun()
            true
      catch
        case e: Throwable =>
          stopPools()
          throw e
    recorded = slotClaimed

    // Fire the flow-level notification hooks once the end of the run is recorded. A notification
    // failure is logged and never changes the run result
    def notifyHooks(result: FlowExecutionResult, run: FlowRunRecord): Unit = FlowNotifier(
      defaultEngine,
      activationSinks,
      workEnv
    ).notify(flow, result, run, FlowExecutor.timestampOf(_, scheduleConfig.zoneId))

    if !slotClaimed && !waitForRunSlot && resumeFrom.isDefined then
      stopPools()
      // Recorded as skipped, it could never be resumed
      throw StatusCode
        .RESOURCE_EXHAUSTED
        .newException(
          s"Flow ${flow.name.name} is at its concurrency limit; resume run ${runId} later"
        )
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
      flowRun = flowRun.endOpenStages(stageState)
      val ended = finishedRecord.copy(state = runState)
      registry.foreach { reg =>
        if reg.start(ended, seen) then
          reg.clearCancelRequest(runId)
        else
          stopLostRun()
      }
      val result = FlowExecutionResult(
        flow.name.name,
        runId,
        flowStages.map(ls => StageResult(ls.name, stageState, 0))
      )
      // A skipped run never ran, so its hooks have nothing to tell
      if runState == FlowRunRecord.STATE_CANCELLED then
        notifyHooks(result, ended)
      return result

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

    def cancelByInterrupt(): Unit =
      interrupted = true
      runCancelled = true

    def nextEvent(): FlowEvent =
      try
        eventQueue.take()
      catch
        case _: InterruptedException if cancelsOnInterrupt =>
          cancelByInterrupt()
          CancelRequested

    try
      var done = false
      while !done do
        if cancelsOnInterrupt && Thread.interrupted() then
          cancelByInterrupt()
        if isCancelled then
          handleCancellation()
        else
          launchReadyStages()
        if flowRun.isDone then
          done = true
        else if !flowRun.hasWork then
          // Defensive: no outstanding work can change any state. This indicates a scheduling
          // bug (the stage DAG is acyclic by construction), so skip the undecidable remainder
          flowStages
            .filter(ls => !flowRun.stateOf(ls.name).isTerminal)
            .foreach(ls => workEnv.warn(s"Stage ${ls.name} is unschedulable; marking as skipped"))
          flowRun = flowRun.endOpenStages(StageState.Skipped)
          done = true
        else
          nextEvent() match
            case CancelRequested =>
            // handled at the top of the loop
            case FlowDeadlineExceeded =>
              handleFlowTimeout(scheduleConfig.timeoutMillis.getOrElse(0L))
            case SensorWaiting(stage, since, lastPoll) =>
              flowRun = flowRun.sensorWaiting(stage, since, lastPoll)
            case SensorCleared(stage) =>
              flowRun = flowRun.sensorCleared(stage)
            case RetryDue(s, attempt) =>
              flowRun
                .retry(s.name, System.currentTimeMillis())
                .foreach { next =>
                  flowRun = next
                  submitAttempt(s, attempt)
                }
            case RowsCounted(stage, rows) =>
              rowsCounted(stage, rows)
            case RunLost =>
              stopLostRun()
            case AttemptResult(s, attempt, error, timedOut, finishedAtMillis) =>
              val name = s.name
              if flowRun.isOpen(name, attempt) then
                // A timed-out attempt is still running: stop it so its worker slot is freed.
                // A completed attempt only needs its tracking entries cleared
                if timedOut then
                  cancelAttempt((name, attempt))
                else
                  clearAttempt((name, attempt))
                val (next, outcome) =
                  error match
                    case None =>
                      flowRun.attemptSucceeded(s, attempt, finishedAtMillis)
                    case Some(e) =>
                      flowRun.attemptFailed(s, attempt, e, isCancelled)
                flowRun = next
                outcome match
                  case AttemptOutcome.Succeeded =>
                    Option(outcomes.get((name, attempt))).foreach { o =>
                      stageVersions.put(name, o.version)
                      flowRun = flowRun.committedAt(name, o.version)
                    }
                    countRows(s)
                  case AttemptOutcome.Failed(e) =>
                    val message = s"Stage ${name} failed after ${attempt} attempts: ${e.getMessage}"
                    // A build reports its failures at the end
                    if forBuild then
                      workEnv.info(message)
                    else
                      workEnv.error(message)
                  case AttemptOutcome.Retry(nextAttempt, delay) =>
                    workEnv.warn(s"Stage ${name} attempt ${attempt} failed, retrying in ${delay}ms")
                    scheduleRetry(delay, () => eventQueue.put(RetryDue(s, nextAttempt)))
                  case AttemptOutcome.Cancelled | AttemptOutcome.Ignored =>
                end match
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
        if isCancelled && flowRun.isAllSuccess then
          flowRun = flowRun.cancelLastStage
        if flowRun.isAllSuccess then
          // Fails if the run was taken over or cleaned up while this process stood still
          persistSnapshot()
          try
            publish()
            isPublished = true
          catch
            case e: Throwable =>
              registry.foreach { r =>
                try
                  if r.save(finishedRecord.copy(state = FlowRunRecord.STATE_FAILED)) then
                    r.clearCancelRequest(runId)
                catch
                  case NonFatal(suppressed) =>
                    e.addSuppressed(suppressed)
              }
              throw e
    catch
      case e: Throwable =>
        // An interrupt of its worker doesn't stop every statement
        activeStatements
          .values()
          .forEach { stmt =>
            try
              stmt.cancel()
            catch
              case NonFatal(suppressed) =>
                e.addSuppressed(suppressed)
          }
        if interrupted then
          Thread.currentThread().interrupt()
        throw e
    finally
      stopPools()
    end try

    try
      persistSnapshot(finished = true)
      // The run reached a terminal state; a pending cancellation request is no longer relevant
      registry.foreach(_.clearCancelRequest(runId))
    catch
      // The tables matter more than the record of how they were built
      case NonFatal(e) if isPublished =>
        warn(s"The build ${runId} is published, but its run wasn't recorded: ${e.getMessage}")
    finally
      if interrupted && !cancelsOnInterrupt then
        Thread.currentThread().interrupt()

    val result = flowRun.result
    workEnv.info(s"Completed flow ${flow.name.name} (run: ${runId})")

    // Run tables of stages on non-default engines are unreachable for the retention job
    // (it only holds the flow's default connector), so drop them once the whole run
    // succeeded. Failed and cancelled runs keep them so that a resume can reuse successful stages
    if finishedRecord.state == FlowRunRecord.STATE_SUCCESS then
      flowStages
        .filter(engineNameFor(_) != defaultEngineName)
        .foreach { ls =>
          try
            engineFor(ls).dropTable(tableFor(ls.name))
          catch
            case NonFatal(e) =>
              debug(s"Failed to drop run table of stage ${ls.name}: ${e.getMessage}")
        }

    notifyHooks(result, finishedRecord)

    // The run is recorded and its hooks were told: now the interrupted caller stops, too
    if interrupted && cancelsOnInterrupt then
      throw InterruptedException(s"Flow ${flow.name.name} was interrupted (run: ${runId})")

    // Trigger the control-only jumps recorded by successful stages, each as a new run of the
    // target flow. Jump chains are bounded by maxJumpDepth to terminate cycles (A -> B -> A).
    // A timed-out run does not jump: its deadline already expired
    if !isCancelled && !flowTimeoutDone then
      flowRun
        .jumps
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
            val targetFlow  = jumpTargetFlows(target)
            val jumpRunTime = ZonedDateTime.now(FlowScheduleConfig.fromFlow(targetFlow).zoneId)
            try
              val paramBindings = FlowParams.bind(targetFlow, Nil)
              val bindings      = FlowExecutor.runTimeBindings(jumpRunTime) ++ paramBindings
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
              case NonFatal(e) =>
                workEnv.warn(s"Jump to flow ${target}: ${e.getMessage}")
        }
    end if

    result

  end runInternal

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
      resumeStart: Boolean,
      limit: StatementLimit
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
          limit(engineFor(ls).rowValues(table, List(itemColumn))).flatten.flatten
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
    limit(materializeActivityResult(engineFor(ls), table, result))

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
      resumeStart: Boolean,
      limit: StatementLimit
  )(using ctx: Context): Long =
    val runner                                 = commandRunner.get
    val needs                                  = ShellStage.needsOf(ls.stage)
    def writeRows(rows: List[List[Any]]): Unit = limit(
      engineFor(ls).replaceTableWithRows(
        table,
        FlowShell.resultType.fields.map(f => f.name.name -> f.dataType).toList,
        rows
      )
    )
    val commands =
      try
        commandsOf(flowName, ls, shell, table, materialize, limit)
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
      materialize: FlowLowering.LoweredStage => Unit,
      limit: StatementLimit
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
        limit(engineFor(ls).rowValues(table, names))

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
      if ctx.global.hasAddedSecret(command.textOf(filled)) then
        fail(
          s"The command of stage ${ls.name} has the value of a flow argument whose name marks a " +
            "secret, and commands are kept in the job history. Read it from a file on the machine"
        )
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
      stageEngine: FederatedStageEngine,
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
      pinStages: Relation => Relation,
      request: Option[String],
      beforeSave: () => Unit,
      registerStatement: CancellableStatement => Unit,
      deregisterStatement: () => Unit
  )(using ctx: Context): Unit =
    val body = ls
      .body
      .getOrElse(
        throw StatusCode.NOT_IMPLEMENTED.newException(s"Stage ${ls.name} has no executable body")
      )

    val hooks = StatementHooks(registerStatement, deregisterStatement, request, beforeSave)
    stageTests.get(ls.name) match
      case Some(test) =>
        test { (query, rowLimit, testContext) =>
          given Context = runningOn(ls, testContext)
          withForeignTables(ls, query, tableFor)(_.query(_, rowLimit))
        }
      case None =>
        val executable = pinStages(
          FlowLowering.rewriteStageRefs(body, ls.name, stageNames, tableFor, routeFilters)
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
  )(run: (FederatedStageEngine, Relation) => A)(using Context): A =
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

  private def dropStagingTables(
      stageEngine: FederatedStageEngine,
      stagingTables: List[String]
  ): Unit =
    // Staging tables only feed the stage statement; drop them immediately (a retried attempt
    // re-stages from the source)
    stagingTables.foreach { staging =>
      try
        // Also when the stage was stopped
        QueryCancel.runCleanup(stageEngine.dropTable(staging))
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
      engine: FederatedStageEngine,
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

    engine match
      case d: DBStageEngine =>
        val copied = mutable.LinkedHashSet.empty[(String, String)]
        withParts.traverse {
          case t @ TableScan(_, _, _, _, Some(sourceName), _) if sourceName != engineName =>
            copied += sourceName -> t.name.name
        }
        dataBoundary.checkCopies(copied, d.db, engineName)
      case _ =>
      // The wvlet engine runs on this machine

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
      engine: FederatedStageEngine,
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
      // A name without a connector is a table of the stage's engine. An earlier stage's result is
      // one too, wherever its rows came from, as a saved table would be
      def ownerOf(r: Relation): DataBoundary.RowOwner =
        DataBoundary.ownerOf(r) {
          case t: TableScan =>
            t.connectorName.filter(_ != engineName)
          case other =>
            FederationSplit.pinnedConnector(other).filter(_ != engineName)
        }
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
            options.isEnabled(FederationOption.ParquetTransport),
            sendsKeys = dataBoundary.permitsAll(body, part.site, r => List(ownerOf(r))),
            storedNames = part.storedNames(db.dbType)
          )
          workEnv.info(
            s"Stage ${stageName} reads from ${part.site} as ${staging} when scanned:\n${summon[
                Context
              ].hideSecrets(sql)}"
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
      engine: FederatedStageEngine,
      engineName: String
  ): Unit =
    val rowCount = engine.stageForeignTable(
      source,
      table.name.qName,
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

  private val runTimeFormat = java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")

  /** The local time of an instant in the time zone of the flow, as `run_time` is */
  private def timestampOf(millis: Long, zone: java.time.ZoneId): String = java
    .time
    .Instant
    .ofEpochMilli(millis)
    .atZone(zone)
    .format(runTimeFormat)

  /**
    * The implicit parameter bindings of the logical run time ([[FlowBindings.runTimeBindings]]),
    * rendered in the zone of the given time
    */
  def runTimeBindings(runTime: ZonedDateTime): Map[String, Expression] = FlowBindings
    .runTimeBindings(runTime.format(runTimeFormat))

  export FlowBindings.argsOf
  export FlowBindings.recordedArgsOf
  export FlowBindings.renderBindings

  /** The run-scoped table name holding the materialized result of a stage */
  def stageTableName(runId: String, stageName: String): String = FlowRunPlan.stageTableName(
    runId,
    stageName
  )

  /** Drop the run-scoped tables of the given stages. Tries all, and then fails if one failed */
  def dropRunTables(connector: Connector, runId: String, stageNames: Seq[String]): Unit =
    val engine   = FederatedStageEngine.of(connector)
    val failures = stageNames.flatMap { name =>
      try
        engine.dropTable(stageTableName(runId, name))
        None
      catch
        case NonFatal(e) =>
          Some(e)
    }
    failures.headOption.foreach(e => throw e)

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

    // The row count of a succeeded stage arrived (None when it is unknown)
    case RowsCounted(stage: String, rows: Option[Long])

    case RetryDue(stage: FlowLowering.LoweredStage, attempt: Int)
    case CancelRequested
    // A lease refresh found that the run has another owner or was deleted
    case RunLost
    // The flow-level timeout: deadline expired; the run fails with all non-terminal stages
    case FlowDeadlineExceeded
    // A polling `wait until` stage reports when it started waiting and its latest poll time,
    // so run snapshots can render the waiting state distinctly from running work
    case SensorWaiting(stage: String, sinceMillis: Long, lastPollMillis: Long)
    // The stage's sensors all passed; it is no longer waiting
    case SensorCleared(stage: String)

end FlowExecutor
