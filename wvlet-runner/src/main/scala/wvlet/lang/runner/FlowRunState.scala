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
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.compiler.analyzer.AccessCheck
import wvlet.lang.model.plan.*
import wvlet.lang.runner.FlowLowering.LoweredStage
import wvlet.uni.util.ULID

/**
  * What doesn't change during one execution of a flow run
  *
  * @param stages
  *   The stages in scheduling order
  * @param args
  *   The resolved flow arguments, rendered for the run record
  * @param owner
  *   The id of this execution, see [[FlowRunRecord.owner]]
  * @param hideSecrets
  *   Removes the secrets of the flow's source texts from a message
  */
private[runner] case class FlowRunPlan(
    runId: String,
    flowName: String,
    stages: List[LoweredStage],
    startedAtMillis: Long,
    args: Map[String, String] = Map.empty,
    runTimeMillis: Option[Long] = None,
    project: Option[String] = None,
    revision: Option[Int] = None,
    owner: Option[String] = None,
    hideSecrets: String => String = UrlRedaction.redact
):
  private lazy val argSecrets = StatementSecrets.valuesInArgs(args)

  private def shown(message: String): String = argSecrets.hide(hideSecrets(message))

  /**
    * The error of a stage as logs, the run's record, and its notifications may show it: an engine's
    * message may quote a secret of the statement
    */
  def shownError(e: Throwable): Throwable =
    if UrlRedaction.quotesSecret(e, shown) then
      val code =
        e match
          case w: WvletLangException =>
            w.statusCode
          case _ =>
            StatusCode.NON_RETRYABLE_INTERNAL_ERROR
      WvletLangException(code, shown(Option(e.getMessage).getOrElse(e.toString)))
    else
      e

  val stageNames: Set[String] = stages.map(_.name).toSet

  val stageConfigs: Map[String, StageExecutionConfig] =
    stages.map(ls => ls.name -> StageExecutionConfig.fromConfigItems(ls.stage.config)).toMap

  /** The run-scoped table of a stage, so that runs and real tables never collide */
  def tableOf(stage: String): String = FlowRunPlan.stageTableName(runId, stage)

  /** The successful stages of the run being resumed: they keep their tables and don't run again */
  def reusableStages(resumeFrom: Option[FlowRunRecord]): List[StageRunRecord] = resumeFrom
    .toList
    .flatMap(_.stages)
    .filter(s =>
      s.state == StageState.Success.stateName && s.table.isDefined && stageNames.contains(s.name)
    )

  private def flowTimeout: String = s"Flow ${flowName} timed out after "

  /** The error of the stages that the `timeout:` of the flow ended */
  def flowTimeoutMessage(timeoutMillis: Long): String =
    s"${flowTimeout}${timeoutMillis}ms (run: ${runId})"

  /**
    * The jumps of stages that succeeded in the last execution of the run being resumed, which ended
    * before it could jump: it was cancelled, timed out, or its process died. An execution that
    * ended by itself has jumped already
    */
  def openJumps(resumeFrom: Option[FlowRunRecord]): List[String] = resumeFrom
    .filter(
      _.stages
        .exists { s =>
          s.state == StageState.Cancelled.stateName ||
          !StageState.fromString(s.state).exists(_.isTerminal) ||
          s.error.exists(_.contains(flowTimeout))
        }
    )
    .toList
    .flatMap { record =>
      val succeeded =
        reusableStages(resumeFrom)
          .filter(_.startedAtMillis.exists(_ >= record.startedAtMillis))
          .map(_.name)
          .toSet
      stages.filter(ls => succeeded.contains(ls.name)).flatMap(_.jumpTargets)
    }

end FlowRunPlan

private[runner] object FlowRunPlan:
  /** The run-scoped table name holding the materialized result of a stage */
  def stageTableName(runId: String, stageName: String): String =
    s"${AccessCheck.FlowTablePrefix}${runId.toLowerCase}_${stageName}"

/**
  * How far a stage has come
  *
  * @param attempts
  *   The number of the last attempt that ended
  * @param startedAtMillis
  *   When the first attempt started, so retries and sensor polling count toward the stage's time
  * @param waitingSinceMillis
  *   Since when a `wait until` sensor of the running attempt has been polling
  * @param version
  *   The L-Store version that the stage's table was committed at, if later stages read it there
  * @param request
  *   The request id of the stage's write, if it goes to L-Store
  */
private[runner] case class StageProgress(
    state: StageState = StageState.Pending,
    attempts: Int = 0,
    error: Option[Throwable] = None,
    startedAtMillis: Option[Long] = None,
    finishedAtMillis: Option[Long] = None,
    rows: Option[Long] = None,
    waitingSinceMillis: Option[Long] = None,
    lastPollAtMillis: Option[Long] = None,
    version: Option[Long] = None,
    request: Option[String] = None
)

/** What a runner must do for a stage that [[FlowRunState.schedule]] decided on */
private[runner] enum StageDecision:
  case Start(stage: LoweredStage, attempt: Int)
  case Skip(stage: LoweredStage)

/** What the end of an attempt means for its stage */
private[runner] enum AttemptOutcome:
  case Succeeded
  case Failed(error: Throwable)
  case Cancelled

  /** Start `attempt` after the delay, if [[FlowRunState.retry]] still allows it then */
  case Retry(attempt: Int, delayMillis: Long)

  /** The stage had ended before its attempt did, or the attempt was reported before */
  case Ignored

/**
  * The rules of a flow run: which stages start, skip, retry, and end, and what the run's record
  * says. Every runner of flows asks it, and does the work itself. It starts nothing and reads no
  * clock: each change returns the next state
  *
  * @param jumps
  *   The flows that successful stages continue in, in the order the stages ended
  */
private[runner] case class FlowRunState(
    plan: FlowRunPlan,
    progress: Map[String, StageProgress],
    jumps: List[String] = Nil
):
  import AttemptOutcome.*

  def stateOf(stage: String): StageState = progress(stage).state

  /** Whether every stage has ended */
  def isDone: Boolean = progress.values.forall(_.state.isTerminal)

  def isAllSuccess: Boolean = progress.values.forall(_.state.isSuccess)

  /** Whether an attempt is running or will be retried, without which no stage can change */
  def hasWork: Boolean = progress
    .values
    .exists(p => p.state == StageState.Running || p.state == StageState.Retrying)

  private def update(stage: String)(f: StageProgress => StageProgress): FlowRunState = copy(
    progress = progress.updated(stage, f(progress(stage)))
  )

  private def updateOpen(f: (String, StageProgress) => StageProgress): FlowRunState = copy(
    progress = progress.map { (name, p) =>
      name -> (
        if p.state.isTerminal then
          p
        else
          f(name, p)
      )
    }
  )

  // ---- Scheduling

  // Upstream stages referenced via from/merge/depends on. Names that are no stage (e.g. real tables
  // or models) impose no dependency
  private def upstreamsOf(ls: LoweredStage): List[String] = ls
    .stage
    .upstreamRefs
    .map(_.fullName)
    .distinct
    .filter(plan.stageNames.contains)

  // An explicit trigger overrides the implicit success dependency
  private def schedulingRefsOf(ls: LoweredStage): List[String] =
    ls.stage.trigger match
      case Some(t) =>
        t.stageRefs.map(_.fullName).distinct.filter(plan.stageNames.contains)
      case None =>
        upstreamsOf(ls)

  private def evalTrigger(t: StageTrigger): Boolean =
    t match
      case StatePredicate(stage, "failed", _) =>
        progress.get(stage.fullName).exists(_.state == StageState.Failed)
      case StatePredicate(stage, "done", _) =>
        progress.get(stage.fullName).exists(_.state.isTerminal)
      case StatePredicate(_, _, _) =>
        false
      case TriggerAnd(left, right, _) =>
        evalTrigger(left) && evalTrigger(right)
      case TriggerOr(left, right, _) =>
        evalTrigger(left) || evalTrigger(right)

  private def isDecidable(ls: LoweredStage): Boolean = schedulingRefsOf(ls).forall(
    stateOf(_).isTerminal
  )

  private def isReady(ls: LoweredStage): Boolean =
    ls.stage.trigger match
      case Some(t) =>
        evalTrigger(t)
      case None =>
        upstreamsOf(ls).forall(stateOf(_).isSuccess)

  private def running(stage: String, nowMillis: Long): FlowRunState =
    update(stage)(p =>
      p.copy(
        state = StageState.Running,
        startedAtMillis = p.startedAtMillis.orElse(Some(nowMillis))
      )
    )

  /**
    * Decide on every pending stage whose upstream stages have ended: it starts, or is skipped. With
    * `limit`, stop after that many starts; the others stay pending
    */
  def schedule(nowMillis: Long, limit: Int = Int.MaxValue): (FlowRunState, List[StageDecision]) =
    var run       = this
    val decisions = List.newBuilder[StageDecision]
    var started   = 0
    // Skipping a stage can make earlier ones decidable
    var again = true
    while again do
      again = false
      plan
        .stages
        .foreach { ls =>
          if run.stateOf(ls.name) == StageState.Pending && run.isDecidable(ls) then
            if !run.isReady(ls) then
              run = run.update(ls.name)(_.copy(state = StageState.Skipped))
              decisions += StageDecision.Skip(ls)
              again = true
            else if started < limit then
              decisions += StageDecision.Start(ls, run.progress(ls.name).attempts + 1)
              run = run.running(ls.name, nowMillis)
              started += 1
        }
    (run, decisions.result())

  end schedule

  /** Start the next attempt of a stage whose retry is due. None when the stage has ended since */
  def retry(stage: String, nowMillis: Long): Option[FlowRunState] =
    Option.when(stateOf(stage) == StageState.Retrying)(running(stage, nowMillis))

  // ---- Attempts

  /** Whether the end of this attempt hasn't been reported yet: a timed-out attempt may end later */
  def isOpen(stage: String, attempt: Int): Boolean = attempt > progress(stage).attempts

  def attemptSucceeded(
      ls: LoweredStage,
      attempt: Int,
      finishedAtMillis: Long
  ): (FlowRunState, AttemptOutcome) =
    attemptEnded(ls, attempt) { run =>
      val next =
        run.update(ls.name)(
          // Without the error of an attempt that was retried
          _.copy(
            state = StageState.Success,
            error = None,
            finishedAtMillis = Some(finishedAtMillis)
          )
        )
      next.copy(jumps = next.jumps ++ ls.jumpTargets) -> Succeeded
    }

  /** `cancelled` tells that the run is being cancelled, which ends retries */
  def attemptFailed(
      ls: LoweredStage,
      attempt: Int,
      cause: Throwable,
      cancelled: Boolean = false,
      retriable: Boolean = true
  ): (FlowRunState, AttemptOutcome) =
    attemptEnded(ls, attempt) { run =>
      val error            = plan.shownError(cause)
      val config           = plan.stageConfigs(ls.name)
      val (state, outcome) =
        if cancelled then
          StageState.Cancelled -> Cancelled
        else if !retriable || FlowRunState.isPermanent(error) || attempt > config.retries then
          StageState.Failed -> Failed(error)
        else
          StageState.Retrying -> Retry(attempt + 1, config.retryDelayFor(attempt))
      run.update(ls.name)(_.copy(state = state, error = Some(error))) -> outcome
    }

  private def attemptEnded(ls: LoweredStage, attempt: Int)(
      next: FlowRunState => (FlowRunState, AttemptOutcome)
  ): (FlowRunState, AttemptOutcome) =
    if !isOpen(ls.name, attempt) then
      (this, Ignored)
    else
      val ended = sensorCleared(ls.name).update(ls.name)(_.copy(attempts = attempt))
      if stateOf(ls.name) == StageState.Running then
        next(ended)
      else
        (ended, Ignored)

  /**
    * A sensor of the running attempt has polled its condition, which doesn't hold yet. An event of
    * a flow that jumped to this one may arrive here, so an unknown stage is ignored
    */
  def sensorWaiting(stage: String, sinceMillis: Long, lastPollMillis: Long): FlowRunState =
    updateSensor(stage)(Some(sinceMillis), Some(lastPollMillis))

  def sensorCleared(stage: String): FlowRunState = updateSensor(stage)(None, None)

  private def updateSensor(stage: String)(since: Option[Long], lastPoll: Option[Long]) =
    if plan.stageNames.contains(stage) then
      update(stage)(_.copy(waitingSinceMillis = since, lastPollAtMillis = lastPoll))
    else
      this

  def rowsCounted(stage: String, rows: Option[Long]): FlowRunState =
    if rows.isEmpty then
      this
    else
      update(stage)(_.copy(rows = rows))

  /** The stage's table is read at `version` from now on */
  def committedAt(stage: String, version: Long): FlowRunState =
    update(stage)(_.copy(version = Some(version)))

  // ---- The end of a run

  /** Cancel the stages that haven't ended, `except` those whose attempts still wind down */
  def cancel(except: Set[String] = Set.empty): FlowRunState = updateOpen { (name, p) =>
    if except.contains(name) then
      p
    else
      p.copy(state = StageState.Cancelled)
  }

  /** Fail the stages that haven't ended, for a run past its flow's `timeout:` */
  def failOpenStages(error: Throwable): FlowRunState = updateOpen((_, p) =>
    p.copy(state = StageState.Failed, error = Some(error))
  )

  /** End all stages that haven't ended in `state` */
  def endOpenStages(state: StageState): FlowRunState = updateOpen((_, p) => p.copy(state = state))

  /** Cancel the stage that ended last, for a request that came too late to stop it */
  def cancelLastStage: FlowRunState =
    plan
      .stages
      .map(_.name)
      .maxByOption(progress(_).finishedAtMillis.getOrElse(0L))
      .fold(this)(update(_)(_.copy(state = StageState.Cancelled)))

  /** Stages that started and ended without a recorded time (failed, cancelled) ended now */
  def withEndTimes(nowMillis: Long): FlowRunState = copy(progress =
    progress.map { (name, p) =>
      name -> (
        if p.startedAtMillis.isDefined && p.finishedAtMillis.isEmpty && p.state.isTerminal then
          p.copy(finishedAtMillis = Some(nowMillis))
        else
          p
      )
    }
  )

  // ---- What the run reports

  private def record(state: String): FlowRunRecord = FlowRunRecord(
    plan.runId,
    plan.flowName,
    state,
    plan.startedAtMillis,
    stages = plan
      .stages
      .map { ls =>
        val p         = progress(ls.name)
        val isRunning = p.state == StageState.Running
        StageRunRecord(
          ls.name,
          p.state.stateName,
          p.attempts,
          p.error.map(_.getMessage),
          Option.when(p.state.isSuccess)(plan.tableOf(ls.name)),
          waitingSinceMillis = p.waitingSinceMillis.filter(_ => isRunning),
          lastPollAtMillis = p.lastPollAtMillis.filter(_ => isRunning),
          startedAtMillis = p.startedAtMillis,
          finishedAtMillis = p.finishedAtMillis,
          rows = p.rows,
          version = p.version,
          request = p.request
        )
      },
    args = plan.args,
    runTimeMillis = plan.runTimeMillis,
    project = plan.project,
    revision = plan.revision,
    owner = plan.owner
  )

  /** The record of the run while it executes */
  def runningRecord(leaseExpiresAtMillis: Long): FlowRunRecord = record(FlowRunRecord.STATE_RUNNING)
    .copy(leaseExpiresAtMillis = Some(leaseExpiresAtMillis))

  /** The record of the run after its last stage ended */
  def finishedRecord(finishedAtMillis: Long): FlowRunRecord = record(
    FlowRunRecord.flowStateOf(progress.values.map(_.state))
  ).copy(finishedAtMillis = Some(finishedAtMillis))

  /** The results in stage definition order */
  def result: FlowExecutionResult = FlowExecutionResult(
    plan.flowName,
    plan.runId,
    plan
      .stages
      .map { ls =>
        val p = progress(ls.name)
        StageResult(
          ls.name,
          p.state,
          p.attempts,
          p.error.filter(_ => p.state == StageState.Failed),
          Option.when(p.state.isSuccess)(plan.tableOf(ls.name)),
          rows = p.rows,
          elapsedMillis =
            for
              start <- p.startedAtMillis
              end   <- p.finishedAtMillis
            yield end - start
        )
      }
  )

end FlowRunState

private[runner] object FlowRunState:

  /**
    * The state before the first stage starts. The successful stages of `resumeFrom` keep what they
    * recorded, and the others get a fresh retry budget. Those of `withRequests` also keep their
    * request id, or get a new one. The record of this state must be saved before the first attempt
    *
    * @param seen
    *   the record that the run has, if any. A process that was lost in the first stages leaves one
    *   in which nothing has started, so its run isn't resumed but starts again, and may already
    *   have written
    */
  def start(
      plan: FlowRunPlan,
      resumeFrom: Option[FlowRunRecord] = None,
      withRequests: Set[String] = Set.empty,
      seen: Option[FlowRunRecord] = None
  ): FlowRunState =
    val requests =
      resumeFrom
        .orElse(seen)
        .toList
        .flatMap(_.stages)
        .flatMap(s => s.request.map(s.name -> _))
        .toMap
    def fresh(stage: String) = StageProgress(request =
      Option.when(withRequests(stage))(requests.getOrElse(stage, ULID.newULIDString))
    )
    val reused =
      plan
        .reusableStages(resumeFrom)
        .map { s =>
          s.name ->
            StageProgress(
              StageState.Success,
              s.attempts,
              startedAtMillis = s.startedAtMillis,
              finishedAtMillis = s.finishedAtMillis,
              rows = s.rows,
              version = s.version,
              request = s.request
            )
        }
        .toMap
    FlowRunState(
      plan,
      plan.stages.map(ls => ls.name -> reused.getOrElse(ls.name, fresh(ls.name))).toMap,
      jumps = plan.openJumps(resumeFrom)
    )

  end start

  /** Whether another attempt would fail the same way */
  private def isPermanent(e: Throwable): Boolean =
    e match
      case w: WvletLangException =>
        w.statusCode == StatusCode.NOT_IMPLEMENTED || w.statusCode == StatusCode.PERMISSION_DENIED
      case _ =>
        false

  /**
    * Why the cross-flow dependency of a flow (`depends on X` or `if X.failed/done`) doesn't let its
    * run start, if so. `depends on X` needs a success of X that no earlier run of the flow could
    * read, unless `rerunsOnSameUpstream`
    */
  def unmetDependency(
      flow: FlowDef,
      runId: String,
      project: Option[String],
      store: Option[FlowRunStore],
      rerunsOnSameUpstream: Boolean,
      nowMillis: Long
  ): Option[String] = flow
    .dependency
    .flatMap { dep =>
      store match
        case None =>
          Some("no run registry is available to look up its cross-flow dependency")
        case Some(runs) =>
          // The run of a dead process counts as failed, or its dependents would wait forever
          dep match
            case DependsOnFlow(flowName, _) =>
              val upstream = flowName.fullName
              runs.latestExecutedRunOf(upstream, project) match
                case None =>
                  Some(s"flow ${upstream} has not run")
                case Some(up) if up.effectiveStateAt(nowMillis) != FlowRunRecord.STATE_SUCCESS =>
                  Some(
                    s"the last run of flow ${upstream} (${up.runId}) is ${up.effectiveStateAt(
                        nowMillis
                      )}"
                  )
                case Some(up) if !rerunsOnSameUpstream =>
                  runs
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
              val state = runs
                .latestRunOf(flowName.fullName, project)
                .map(_.effectiveStateAt(nowMillis))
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
    }

end FlowRunState
