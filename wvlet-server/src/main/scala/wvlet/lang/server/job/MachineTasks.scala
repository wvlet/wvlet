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
package wvlet.lang.server.job

import wvlet.lang.access.AccessAudit
import wvlet.lang.access.AccessControl
import wvlet.lang.access.Principal
import wvlet.lang.access.Privilege
import wvlet.lang.access.SecurableObject
import wvlet.lang.api.StatusCode
import wvlet.lang.api.v1.job.*
import wvlet.lang.runner.activity.CommandRunner
import wvlet.lang.server.auth.ApiKeyAuthenticator
import wvlet.lang.server.monitor.PeriodicAudit
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ThreadUtil
import wvlet.uni.util.ULID

import java.security.MessageDigest
import java.security.SecureRandom
import java.time.Instant
import java.util.HexFormat
import java.util.concurrent.Executor
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.nio.charset.StandardCharsets.US_ASCII
import scala.collection.mutable
import scala.util.control.NonFatal

/** A caller that showed the code of a launch: it may claim that launch, and do nothing else */
case class LaunchCode(pool: String, attempt: TaskAttempt)

/** A process that claimed a launch: it speaks for that attempt of the pool, and no other */
case class LaunchedQuerier(pool: String, attempt: TaskAttempt)

/**
  * Runs tasks on the machines of [[MachineConfig]]: gives them to the machines' runners as
  * [[TaskPlacement]] decides, and records what the runners report.
  *
  *   - A runner has a task for as long as it sends heartbeats. When they stop, a task that hadn't
  *     started waits again under a new attempt, and one that had is LOST.
  *   - The store has every change before a runner is told of it, so a restarted server goes on with
  *     what it finds there.
  *   - Everyone needs `run_task` on a machine to run something there, and a runner needs `serve`.
  *     The owner's grant is checked again when its task is given to a runner and when it starts.
  *     Only the query stages of flows need no grant ([[submitStage]]).
  *   - A task of a pool gets a process of its own, the querier, through a [[QuerierLauncher]]. The
  *     first process that starts an attempt has it, and any other one is refused, so a launch that
  *     arrives late or twice never runs a command again. The rules are modeled in
  *     `formal/WvletFormal/JobQueue/Launch.lean`: change the model first.
  */
class MachineTasks(
    store: JobStore,
    val config: MachineConfig,
    access: AccessControl,
    audit: AccessAudit,
    clock: () => Long = () => System.currentTimeMillis(),
    launchers: Map[String, QuerierLauncher] = Map.empty,
    launchExecutor: Option[Executor] = None,
    archiveOf: String => Option[TaskLogArchive] = _ => None
) extends AutoCloseable
    with LogSupport:
  import MachineTasks.*

  // How long a silent runner keeps its tasks
  private val leaseMillis = config.leaseSeconds * 1000

  // The server waits for open calls when it stops
  private val maxPollMillis = (leaseMillis / 3).min(MaxPollMillis)

  /** How often runners should send heartbeats */
  val heartbeatMillis: Long = leaseMillis / 12

  private class Live(var job: JobInfo, val task: TaskSpec):
    val owner: Principal = Principal(
      job.ownerUser,
      job.spec.runAsGroups.toSet,
      job.ownerOrg,
      isAdmin = job.ownerAdmin
    )

    // Whether it needs no `run_task`. Kept in memory only, since who submits a command of the same
    // text must not get this
    var isStage = false

    // Whether a runner was given the task, and until when it has it without another heartbeat
    var isDelivered     = false
    var leaseUntil      = 0L
    var waitsForMachine = false

    // The process that started it, if this server knows it
    var holder = Option.empty[String]

    // Of a pool's task: how often this server launched it, why the last launch failed, and why its
    // querier is known to be gone
    var launches = 0
    var failure  = Option.empty[String]
    var isGone   = Option.empty[String]

    // Whether a second process showed the code of its launch, so that the first may be a stranger
    var isContested = false

    // Whether a second process showed the code, where that is no reason to end the task
    var isCodeReused = false

    def isRunning: Boolean = job.state == JobState.RUNNING

  end Live

  // Guards all below
  private val lock      = Object()
  private val placement = TaskPlacement(config.machines, PassMillis, clock)
  private val tasks     = mutable.LinkedHashMap.empty[String, Live]
  private val lastSeen  = mutable.HashMap.empty[String, Long]
  private val lockedAt  = mutable.HashMap.empty[String, Long]
  private val runners   = mutable.HashMap.empty[String, MachineRunner]
  private val pauses    = mutable.HashMap.empty[String, LaunchPause]
  private var lastTick  = clock()
  private var closed    = false

  private val logs = TaskLogs(
    s"${store.config.dir}/${LogFolder}",
    config.logs,
    archiveOf(LogFolder)
  )

  // What tasks wrote to $WVLET_OUTPUT. Flows read it once the task has ended
  private val outputs = TaskLogs(
    s"${store.config.dir}/${OutputFolder}",
    config.logs.copy(perTask = MaxOutputBytes),
    archiveOf(OutputFolder)
  )

  // Runners, and readers that follow a log, call every few seconds
  private val pollAudit = PeriodicAudit(audit, TimeUnit.HOURS.toMillis(1), clock)
  private val timer     = Executors.newSingleThreadScheduledExecutor(
    ThreadUtil.newDaemonThreadFactory("wvlet-machine-tasks")
  )

  // Apart from the timer, since a listing of the archive may take long
  private val archiveTimer =
    Option.when(archiveOf(LogFolder).isDefined)(
      Executors.newSingleThreadScheduledExecutor(
        ThreadUtil.newDaemonThreadFactory("wvlet-task-log-archive")
      )
    )

  // Launchers may wait for a network, so they are never called under the lock or by the timer
  private val launchThreads: Option[ExecutorService] =
    Option.when(launchers.nonEmpty && launchExecutor.isEmpty)(
      Executors.newVirtualThreadPerTaskExecutor()
    )

  // One look at a time for each pool, as a cloud service may be slow to answer
  private val isChecking = launchers.map((pool, _) => pool -> AtomicBoolean(false))
  private val random     = SecureRandom()

  /** Goes on with the tasks in the store, and starts to watch the runners */
  def start(): Unit =
    lock.synchronized {
      store
        .active()
        .filter(_.kind == JobKind.TASK)
        .sortBy(j => (j.createdAt, j.jobId))
        .filterNot(cancelWaitingStage)
        .foreach { j =>
          val live     = Live(j, j.spec.task.get)
          val launched = store.launchOf(j.jobId, j.attemptId)
          tasks += j.jobId -> live
          launched.foreach(l =>
            launchers.get(l.pool).foreach(_.resume(attemptOf(live), l.launchId, l.container))
          )
          if live.isRunning then
            placement.adopt(j.jobId, needsOf(live.task), j.target)
            live.isDelivered = true
            live.leaseUntil = clock() + leaseMillis
            launched.foreach { l =>
              live.holder = l.querier
              if l.isContested then
                contested(live)
            }
          else
            // A runner may have got it from the previous server, and must not start it
            val before = attemptOf(live)
            newAttempt(live)
            launched
              .flatMap(l => launchers.get(l.pool))
              .foreach(l => inBackground(l.stop(before, hasReported = false)))
            placement.submit(j.jobId, needsOf(live.task))
        }
    }
    timer.scheduleWithFixedDelay(() => tick(), TickMillis, TickMillis, TimeUnit.MILLISECONDS)
    timer.scheduleWithFixedDelay(() => sweepLogs(), 0, LogSweepMinutes, TimeUnit.MINUTES)
    archiveTimer.foreach(
      _.scheduleWithFixedDelay(
        () => sweepFiles(_.sweepArchive(isActive)),
        1,
        ArchiveSweepHours,
        TimeUnit.HOURS
      )
    )
    if launchers.nonEmpty then
      timer.scheduleWithFixedDelay(
        () =>
          isChecking.foreach { (pool, flag) =>
            if flag.compareAndSet(false, true) then
              inBackground {
                try checkQueriers(pool)
                finally flag.set(false)
              }
          },
        TickMillis,
        TickMillis,
        TimeUnit.MILLISECONDS
      )

  end start

  // The run that submitted the stage ended with the server, and submits it again when it resumes
  private def cancelWaitingStage(j: JobInfo): Boolean =
    val isWaiting =
      j.state == JobState.QUEUED && MachineStagePools.isStageCommand(j.spec.task.get.command)
    if isWaiting then
      val reason =
        "The server stopped before this flow stage started. It starts again when its run is resumed"
      store.write(
        Seq(JobWrite.Finish(j.jobId, j.attemptId, JobState.CANCELED, now, None, Some(reason)))
      )
      store
        .launchOf(j.jobId, j.attemptId)
        .foreach { l =>
          launchers
            .get(l.pool)
            .foreach { launcher =>
              val attempt = TaskAttempt(j.jobId, j.attemptId)
              launcher.resume(attempt, l.launchId, l.container)
              inBackground(launcher.stop(attempt, hasReported = false))
            }
        }
    isWaiting

  override def close(): Unit =
    timer.shutdownNow()
    archiveTimer.foreach(_.shutdownNow())
    lock.synchronized {
      closed = true
      lock.notifyAll()
    }
    launchThreads.foreach(_.shutdown())
    launchers.values.foreach(_.close())

  private[job] def tick(): Unit =
    try
      access.refresh()
      lock.synchronized {
        if !closed then
          expire()
          dispatch()
      }
    catch
      case NonFatal(e) =>
        warn(s"Could not check the tasks on machines: ${e.getMessage}")

  private[job] def sweepLogs(): Unit = sweepFiles(_.sweep(isActive))

  private def isActive(jobId: String): Option[Boolean] = store.get(jobId).map(!_.state.isFinished)

  private def sweepFiles(sweep: TaskLogs => Unit): Unit =
    for files <- Seq(logs, outputs) do
      try
        sweep(files)
      catch
        case NonFatal(e) =>
          warn(s"Could not delete old logs of tasks: ${e.getMessage}")

  private def isAllowed(p: Principal, machine: String, privilege: Privilege): Boolean =
    access.isAllowAll || access.check(p, SecurableObject.machine(machine), privilege)

  /** The commands of `sh"..."` stages, for runs of `owner`; None if the server has no machines */
  def commandsOf(owner: Principal, outlivesRun: Boolean): Option[CommandRunner] =
    Option.when(config.isEnabled)(MachineCommands(this, owner, outlivesRun))

  // The machines a task names. Its benchmark cores are part of a machine, with the same grants
  private def askedFor(task: TaskSpec): Seq[String] = machinesOf(task.machine)

  private def machinesOf(name: Option[String]): Seq[String] =
    name.fold(config.anyMachine)(t => Seq(config.resolve(t).fold(t)(_._1)))

  /** Whether `p` may run tasks on the machine, or on one of them all */
  def mayRun(p: Principal, machine: Option[String]): Boolean =
    access.refresh()
    machinesOf(machine).exists(m =>
      config.machines.contains(m) && isAllowed(p, m, Privilege.run_task)
    )

  /**
    * Fails unless `p` may run tasks on each of `machines`, and on all there are for None. Who
    * deploys a project chooses the commands that its runs start as another user
    */
  def requireDeploy(p: Principal, machines: Set[Option[String]]): Unit =
    if machines.nonEmpty && !access.isAllowAll && !access.isAdmin(p) then
      requireEnabled()
      machines.toSeq.flatMap(machinesOf).distinct.sorted.foreach(m => requireRunTask(p, Seq(m)))

  private def mayStartOn(t: Live, machine: String): Boolean =
    t.isStage || isAllowed(t.owner, machine, Privilege.run_task)

  private def isConnected(machine: String): Boolean = lastSeen
    .get(machine)
    .exists(clock() - _ < leaseMillis)

  // For the audit log: one decision per machine asked for
  private def report(
      p: Principal,
      machines: Seq[String],
      allowed: Boolean,
      to: AccessAudit = audit
  ): Unit = machines.foreach(m =>
    to.decided(p, SecurableObject.machine(m), Privilege.run_task, allowed)
  )

  private def isPool(machine: String): Boolean = config.isPool(machine)

  // Whether tasks can go there now. A pool needs no runner, but rests after a failed launch
  private def isOpen(machine: String): Boolean =
    if isPool(machine) then
      launchers.contains(machine) && !pauses.get(machine).exists(_.until > clock())
    else
      isConnected(machine)

  /** Fails unless `p` may run tasks on one of `machines`, and returns those */
  private def requireRunTask(
      p: Principal,
      machines: Seq[String],
      to: AccessAudit = audit
  ): Seq[String] =
    access.refresh()
    // A name that isn't configured answers like a forbidden one
    val known   = machines.filter(config.machines.contains)
    val allowed = known.filter(isAllowed(p, _, Privilege.run_task))
    if allowed.isEmpty then
      report(p, machines, allowed = false, to)
      throw StatusCode
        .PERMISSION_DENIED
        .newException(
          s"${p} needs ${Privilege.run_task} on ${machines
              .map(m => s"machine ${m}")
              .mkString(" or ")}"
        )
    report(p, allowed, allowed = true, to)
    allowed

  /** Whom the bearer token of a request stands for, if it is of a launch that isn't over */
  def launchedCaller(token: String): Option[LaunchedQuerier | LaunchCode] =
    token match
      case s"wvq_${jobId}_${attemptId}_${_}" =>
        store
          .launchOf(jobId, attemptId)
          .filter(l =>
            !l.isContested && l.tokenHash.exists(isHashOf(_, token)) &&
              isOpenAttempt(jobId, attemptId)
          )
          .map(l => LaunchedQuerier(l.pool, TaskAttempt(jobId, attemptId)))
      case s"wvc_${jobId}_${attemptId}_${_}" =>
        store
          .launchOf(jobId, attemptId)
          .filter(l => isHashOf(l.codeHash, token))
          .filter { l =>
            val isOpen = isOpenAttempt(jobId, attemptId)
            if !isOpen then
              warn(s"The code of a launch of task ${jobId} on ${l.pool} was used after it was over")
            isOpen
          }
          .map(l => LaunchCode(l.pool, TaskAttempt(jobId, attemptId)))
      case _ =>
        None

  private def isHashOf(hash: String, secret: String): Boolean = MessageDigest.isEqual(
    hash.getBytes(US_ASCII),
    ApiKeyAuthenticator.sha256Hex(secret).getBytes(US_ASCII)
  )

  private def isOpenAttempt(jobId: String, attemptId: String): Boolean = store
    .get(jobId)
    .exists(j => j.attemptId == attemptId && !j.state.isFinished)

  private def newCode(a: TaskAttempt): String =
    val secret = new Array[Byte](32)
    random.nextBytes(secret)
    s"wvc_${a.jobId}_${a.attemptId}_${HexFormat.of().formatHex(secret)}"

  /**
    * Gives a launch to the first process that shows its code, with the token that the process made.
    * That one may ask again, and any other is refused
    */
  def claim(code: LaunchCode, r: LaunchClaimRequest): LaunchClaimResponse =
    def refused(why: String) = LaunchClaimResponse(false, Some(why))
    requireEnabled()
    if !r.tokenHash.matches("[0-9a-f]{64}") then
      throw StatusCode.INVALID_ARGUMENT.newException("tokenHash must be a SHA-256 in hex")
    val a = code.attempt
    lock.synchronized {
      val found =
        for
          t <- held(code.pool, a)
          l <- store.launchOf(a.jobId, a.attemptId)
        yield (t, l)
      found match
        case Some((_, l)) if l.tokenHash.contains(r.tokenHash) =>
          LaunchClaimResponse(true)
        case Some((t, l)) if l.tokenHash.isDefined =>
          // Also if the pool is no longer configured
          if launchers.get(code.pool).forall(_.showsCode) then
            warn(s"Two processes showed the code of a launch of task ${a.jobId} on ${code.pool}")
            if t.isRunning then
              // Once, or repeated uses of the code would keep the task from ending
              if !t.isContested then
                store.write(Seq(JobWrite.Contest(a.jobId, a.attemptId)))
                contested(t)
            else
              launchFailed(code.pool, a, CodeTaken)
          else
            t.isCodeReused = true
          refused(CodeTaken)
        case Some((t, _)) if !t.isRunning && clock() <= t.leaseUntil =>
          store.write(Seq(JobWrite.Claim(a.jobId, a.attemptId, r.tokenHash)))
          LaunchClaimResponse(true)
        case _ =>
          refused("The launch is over: its querier had to start the task earlier")
    }

  end claim

  // The process that runs the task may be a stranger, whose token is refused from now on. If it is
  // the querier after all, it hears of it with its next heartbeat and stops its command, which
  // `expire` waits for
  private def contested(t: Live): Unit =
    t.isContested = true
    t.leaseUntil = clock() + heartbeatMillis + StopMillis

  // Fails unless `caller` may speak for a machine about these attempts. A pool's tasks are run only
  // by the processes that were launched for them, and each of those has one attempt
  private def requireRunner(
      caller: Principal | LaunchedQuerier,
      machine: String,
      attempts: Seq[TaskAttempt]
  ): Unit =
    caller match
      case q: LaunchedQuerier =>
        requireEnabled()
        if q.pool != machine || attempts.exists(_ != q.attempt) then
          throw StatusCode
            .PERMISSION_DENIED
            .newException(s"A querier of ${q.pool} may only run task ${q.attempt.jobId}")
      case p: Principal =>
        requireServe(p, machine)
        if isPool(machine) then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"${machine} is a pool: the server starts its queriers, one for each task"
            )

  private def requireServe(p: Principal, machine: String): Unit =
    requireEnabled()
    access.refresh()
    val isKnown = config.machines.contains(machine)
    val allowed = isKnown && isAllowed(p, machine, Privilege.serve)
    // Names a caller makes up would fill the audit log
    val audited =
      if isKnown then
        machine
      else
        "unknown"
    pollAudit.decided(p, SecurableObject.machine(audited), Privilege.serve, allowed)
    if !allowed then
      throw StatusCode
        .PERMISSION_DENIED
        .newException(s"${p} needs ${Privilege.serve} on machine ${machine}")

  private def requireEnabled(): Unit =
    if !config.isEnabled then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException("This server runs no tasks on machines. It needs a machines.jsonc")

  /**
    * Puts a task of `owner` in the line. The same `requestId` of the same owner starts one task,
    * also after a restart
    */
  def submit(task: TaskSpec, owner: Principal, requestId: ULID): JobActionResult =
    requireEnabled()
    if askedFor(task).isEmpty then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException("This server has no machine for tasks that name none. Name one")
    submit(task, owner, requestId, requireRunTask(owner, askedFor(task)), isStage = false)

  /**
    * [[submit]] of a query stage of a flow, for a pool that a queue of `owner` targets. That queue
    * is the permission instead of `run_task`, so the command must be the server's own, and the
    * stage checked against the grants of `owner`
    */
  private[job] def submitStage(task: TaskSpec, owner: Principal, requestId: ULID): JobActionResult =
    requireEnabled()
    submit(task, owner, requestId, askedFor(task), isStage = true)

  private def submit(
      task: TaskSpec,
      owner: Principal,
      requestId: ULID,
      machines: Seq[String],
      isStage: Boolean
  ): JobActionResult =
    check(task, machines)
    val id = requestId.toString
    lock.synchronized {
      store.get(id) match
        case Some(j)
            if j.kind == JobKind.TASK && j.spec.task.contains(task) && j.ownerUser == owner.user &&
              j.ownerOrg == owner.org && j.ownerAdmin == owner.isAdmin =>
          JobActionResult(id, j.state)
        case Some(_) =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"Request id ${id} was used for something else")
        case None =>
          if placement.waitingCount >= MaxWaiting then
            throw StatusCode
              .RESOURCE_EXHAUSTED
              .newException(s"${placement.waitingCount} tasks are waiting already")
          val job = JobInfo(
            jobId = id,
            kind = JobKind.TASK,
            state = JobState.QUEUED,
            queue = Queue,
            target = targetOf(task),
            attemptId = ULID.newULIDString,
            ownerUser = owner.user,
            ownerOrg = owner.org,
            ownerAdmin = owner.isAdmin,
            requestId = Some(id),
            spec = JobSpec(
              runAsUser = owner.user,
              runAsOrg = owner.org,
              runAsGroups = owner.groups.toSeq.sorted,
              task = Some(task)
            ),
            createdAt = now
          )
          store.tryWrite(Seq(JobWrite.Create(job)))
          val live = Live(job, task)
          live.isStage = isStage
          tasks += id -> live
          placement.submit(id, needsOf(task))
          dispatch()
          JobActionResult(id, JobState.QUEUED)
    }

  end submit

  private def check(task: TaskSpec, machines: Seq[String]): Unit =
    def refuse(why: String): Nothing = throw StatusCode.INVALID_ARGUMENT.newException(why)
    val texts                        = task.command +: task.folder.toSeq
    if task.command.isBlank then
      refuse("The task has no command")
    if texts.exists(_.length > MaxCommandLength) then
      refuse(s"A task's command and folder may have ${MaxCommandLength} characters at most")
    if texts.exists(_.contains('\u0000')) then
      refuse("A command can't hold a NUL character")
    // Without quoting it
    if texts.exists(CommandSecrets.isIn) then
      refuse(SecretInCommand)
    TaskLabels.problem(task.name, task.labels).foreach(refuse)
    if CommandSecrets.isInLabels(task.name, task.labels) then
      refuse("The name or a label seems to hold a secret, which the job history would keep")
    if task.cpus < 1 || task.memoryBytes < 1 then
      refuse("A task needs at least 1 CPU and some memory")
    if task.exclusive && machines.exists(isPool) && !machines.exists(!isPool(_)) then
      refuse(s"${machines.mkString(" and ")} is a pool, where no task can have a machine alone")
    if task.exclusive && needsOf(task).bench then
      refuse(
        s"${task
            .machine
            .get} is the part of a machine that others share. Name the machine itself " +
          "to have it alone"
      )
    if task.timeLimitSeconds < 1 || task.timeLimitSeconds > MaxTimeLimitSeconds then
      refuse(s"The time limit must be within 1 second and ${MaxTimeLimitSeconds / 86400} days")
    // Those without a limit of their own can run it
    val limits = machines.map(config.pools.get(_).flatMap(_.launcher.maxTaskSeconds))
    if limits.nonEmpty && limits.forall(_.exists(_ < task.timeLimitSeconds)) then
      refuse(
        s"${machines.mkString(" and ")} runs commands for ${limits
            .flatten
            .max} s at most, and the " +
          s"time limit of this one is ${task.timeLimitSeconds} s. Give it a shorter one"
      )
    if needsOf(task).bench && task.cpus > config.machines(machines.head).benchCores then
      refuse(
        s"${task.machine.get} has ${config.machines(machines.head).benchCores} CPUs, " +
          s"and the task needs ${task.cpus}"
      )
    if !machines.exists(m => needsOf(task).fitsIn(config.machines(m))) then
      refuse(
        s"No machine is large enough for ${task.cpus} CPUs and ${gigabytes(task.memoryBytes)}: " +
          machines
            .map { m =>
              val c = config.machines(m)
              s"${m} has ${c.cpus} CPUs and ${gigabytes(c.memoryBytes)}"
            }
            .mkString(", ")
      )

  end check

  /** Drops a waiting task, or asks the runner of a running one to stop it */
  def cancel(job: JobInfo, caller: Principal): Unit =
    val task = job.spec.task.get
    lock.synchronized {
      val asked =
        placement
          .machineOf(job.jobId)
          .fold(task.machine.fold(config.ownMachines)(_ => askedFor(task)))(Seq(_))
      // An admin can also end a task whose machines are no longer configured
      if !access.isAdmin(caller) then
        requireRunTask(caller, asked)
      else
        report(caller, asked, allowed = true)
      stop(job.jobId, s"Canceled by ${caller}")
    }

  private def stop(jobId: String, reason: String): Unit = tasks
    .get(jobId)
    .foreach { t =>
      if t.isRunning then
        store.write(Seq(JobWrite.RequestCancel(jobId, t.job.attemptId, now)))
        reload(t)
      else
        end(t, JobState.CANCELED, None, Some(reason))
        dispatch()
    }

  /**
    * Cancels a task with the run that submitted it, also when `owner` may not run tasks any more.
    * Returns the job as it is now
    */
  def withdraw(jobId: String, owner: Principal): Option[JobInfo] = lock.synchronized {
    stop(jobId, s"Canceled with the flow run of ${owner}")
    store.get(jobId)
  }

  /** The job of a task, if the store still has it */
  def find(jobId: String): Option[JobInfo] = store.get(jobId).filter(_.kind == JobKind.TASK)

  /**
    * Waits until a task has ended, and returns its job if the store still has it
    *
    * @throws InterruptedException
    *   if the server stops before
    */
  def awaitEnd(jobId: String): Option[JobInfo] =
    lock.synchronized {
      while tasks.contains(jobId) && !closed do
        lock.wait(TickMillis)
      if tasks.contains(jobId) then
        throw InterruptedException("The server stops")
    }
    find(jobId)

  /** Why each waiting task doesn't run yet */
  def waitingReasons: Map[String, String] = lock.synchronized {
    val waits = placement.waits(usableMachines())
    tasks
      .valuesIterator
      .filterNot(_.isRunning)
      .map { t =>
        val id = t.job.jobId
        id -> (
          placement.machineOf(id) match
            // Others can still share the machine
            case Some(m) if t.waitsForMachine && needsOf(t.task).bench =>
              s"other commands on ${m} have not left its benchmark cores"
            case Some(m) if t.waitsForMachine =>
              s"${m} is locked by a command that isn't in this queue"
            case Some(m) if isPool(m) =>
              s"a querier of ${m} is starting" +
                t.failure.fold("")(why => s", after one that failed: ${why}")
            case Some(m) =>
              s"it is starting on ${m}"
            case None =>
              describe(t, waits.getOrElse(id, TaskWait.Turn))
        )
      }
      .toMap
  }

  private def describe(t: Live, wait: TaskWait): String =
    wait match
      case TaskWait.NoRunner =>
        val asked   = askedFor(t.task)
        val allowed = asked.filter(m => config.machines.contains(m) && mayStartOn(t, m))
        val large   = allowed.filter(m => needsOf(t.task).fitsIn(config.machines(m)))
        if !config.isEnabled then
          "the server runs no tasks on machines now"
        else if asked.isEmpty then
          "it names no machine, and the server has none for such tasks now"
        else if allowed.isEmpty then
          s"${t.owner.user} may not run tasks on ${asked.mkString(" or ")} any more"
        else if large.isEmpty then
          s"${allowed.mkString(" and ")} can't hold a task of this size any more"
        else if large.exists(isPool) then
          s"the last launch on ${large.mkString(" or ")} failed, and the next one comes soon" +
            large.flatMap(pauses.get).headOption.fold("")(p => s": ${p.reason}")
        else
          s"no runner is connected on ${large.mkString(" or ")}"
      case TaskWait.Behind(m) =>
        s"an older task waits for ${m}"
      case TaskWait.NotAlone(m, 1) =>
        s"it needs ${m} alone, and another task runs there"
      case TaskWait.NotAlone(m, n) =>
        s"it needs ${m} alone, and ${n} other tasks run there"
      case TaskWait.Reserved(m) =>
        s"a task that needs ${m} alone has it"
      case TaskWait.BenchCores(m) =>
        s"another task has the benchmark cores of ${m}"
      case TaskWait.Cpus(m, free) =>
        s"it needs ${needsOf(t.task).cpusOn(config.machines(m))} CPUs, and ${m} has ${free} free"
      case TaskWait.Memory(m, free) =>
        s"it needs ${gigabytes(t.task.memoryBytes)} of memory, and ${m} has ${gigabytes(free)} free"
      case TaskWait.PoolFull(m, n) =>
        s"${m} runs ${n} tasks, its maximum"
      case TaskWait.Turn =>
        "it is about to start"

  /** The machines `viewer` may run tasks on or serve */
  def machines(viewer: Principal): Seq[MachineInfo] =
    access.refresh()
    lock.synchronized {
      config
        .names
        .filter(m => Seq(Privilege.run_task, Privilege.serve).exists(isAllowed(viewer, m, _)))
        .map { m =>
          val capacity   = config.machines(m)
          val (used, on) = placement.usageOf(m)
          val size       = capacity.queriers.max(1)
          MachineInfo(
            m,
            capacity.cpus * size,
            capacity.memoryBytes * size,
            isPool(m) || isConnected(m),
            lastSeen.get(m).map(Instant.ofEpochMilli),
            used.cpus,
            used.memoryBytes,
            on,
            config.benchCores.get(m),
            config.pools.get(m).map(_.launcher.kind),
            Option.when(capacity.isPool)(capacity.queriers),
            config.onlyNamed.contains(m)
          )
        }
    }

  /** Waits up to `waitMillis` for a task of a machine */
  def lease(runner: Principal, r: TaskLeaseRequest): TaskLeaseResponse =
    requireRunner(runner, r.machine, Nil)
    val until = System.nanoTime() + r.waitMillis.max(0).min(maxPollMillis) * 1000000L
    lock.synchronized {
      takeOver(r.machine, r.runnerId)
      def isCurrent            = runners.get(r.machine).exists(_.current == r.runnerId)
      def next(): Option[Live] =
        lastSeen(r.machine) = clock()
        dispatch()
        tasks
          .valuesIterator
          .find { t =>
            !t.isDelivered && placement.machineOf(t.job.jobId).contains(r.machine)
          }
      var found = Option.empty[Live]
      if isCurrent then
        found = next()
      while found.isEmpty && isCurrent && !closed && System.nanoTime() < until do
        lock.wait(((until - System.nanoTime()) / 1000000L).max(1L).min(TickMillis))
        // A runner that is gone must not keep the machine looking alive, or get a task
        if isCurrent then
          found = next()
      val leased = found.map { t =>
        t.isDelivered = true
        t.leaseUntil = clock() + leaseMillis
        LeasedTask(
          attemptOf(t),
          t.task,
          config.benchCores.get(r.machine),
          onBenchCores = needsOf(t.task).bench
        )
      }
      TaskLeaseResponse(leased, heartbeatMillis, config.logs.perTask, isReplaced = !isCurrent)
    }

  end lease

  /** The task that a querier was launched for, unless it runs already or the launch is given up */
  def fetch(runner: Principal | LaunchedQuerier, r: TaskFetchRequest): TaskLeaseResponse =
    requireRunner(runner, r.machine, Seq(r.attempt))
    if !isPool(r.machine) then
      throw StatusCode.INVALID_ARGUMENT.newException(s"${r.machine} is a machine, not a pool")
    lock.synchronized {
      TaskLeaseResponse(
        held(r.machine, r.attempt).filterNot(_.isRunning).map(t => LeasedTask(r.attempt, t.task)),
        heartbeatMillis,
        config.logs.perTask
      )
    }

  private def attemptOf(t: Live): TaskAttempt = TaskAttempt(t.job.jobId, t.job.attemptId)

  private def inBackground(body: => Unit): Unit =
    try
      launchExecutor
        .orElse(launchThreads)
        .foreach(
          _.execute { () =>
            try
              body
            catch
              case NonFatal(e) =>
                warn(s"Could not look after the queriers: ${e.getMessage}")
          }
        )
    catch
      case _: RejectedExecutionException =>
        // The server stops. The next one launches the task under another attempt
        ()

  // Under the lock, for a task that a pool has just got
  private def launch(t: Live, pool: String): Unit =
    val attempt = attemptOf(t)
    val seconds = config.pools(pool).launchSeconds
    t.launches += 1
    t.isDelivered = true
    t.leaseUntil = clock() + seconds * 1000
    inBackground {
      val launcher = launchers(pool)
      val request  = QuerierLaunch(attempt, ULID.newULIDString, newCode(attempt), seconds)
      val record   = TaskLaunch(
        attempt.jobId,
        attempt.attemptId,
        request.id,
        pool,
        ApiKeyAuthenticator.sha256Hex(request.code),
        now
      )
      try
        // Not once the attempt was given up
        if writeOpen(JobWrite.Launch(record)) then
          launcher
            .launch(request)
            .foreach(c => writeOpen(JobWrite.Launched(attempt.jobId, attempt.attemptId, c)))
          // Canceled meanwhile, when there was nothing to stop yet
          if lock.synchronized(!closed && held(pool, attempt).isEmpty) then
            launcher.stop(attempt, hasReported = false)
      catch
        case NonFatal(e) =>
          val runs = lock.synchronized {
            launchFailed(pool, attempt, e.getMessage)
            held(pool, attempt).exists(_.isRunning)
          }
          // Nobody else does it for one that was given up before. If only the answer was lost, the
          // querier may run the task by now
          if !runs then
            launcher.stop(attempt, hasReported = false)
    }

  end launch

  // For threads of launches, which may outlive the store
  private def writeOpen(w: JobWrite): Boolean = lock.synchronized(
    !closed && store.write(Seq(w)).head
  )

  // Its querier can't start the task any more: it is launched again, a few times at most
  private def launchFailed(pool: String, attempt: TaskAttempt, reason: String): Unit = held(
    pool,
    attempt
  ).filter(!_.isRunning && !closed)
    .foreach { t =>
      val why = cleaned(Option(reason).getOrElse("no reason was given").take(MaxErrorLength))
      warn(s"Launch ${t.launches} of task ${attempt.jobId} on ${pool} failed: ${why}")
      pause(pool, why)
      if t.launches >= MaxLaunches then
        end(
          t,
          JobState.FAILED,
          Some(StatusCode.LAUNCH_FAILED),
          Some(
            s"${pool} could not start a querier in ${MaxLaunches} launches. The last one: ${why}"
          )
        )
      else
        t.failure = Some(why)
        giveBack(t)
      dispatch()
    }

  // Longer after each failure, but once for launches that fail together
  private def pause(pool: String, why: String): Unit =
    val before = pauses.get(pool)
    if !before.exists(_.until > clock()) then
      val n = before.fold(0)(_.failures) + 1
      pauses(pool) = LaunchPause(n, clock() + (1000L << (n - 1).min(6)).min(MaxPauseMillis), why)

  /** Looks for queriers that ended without a word, and for those that should have */
  private[job] def checkQueriers(): Unit = launchers.keys.foreach(checkQueriers(_))

  private def checkQueriers(pool: String): Unit =
    val launcher = launchers(pool)
    val attempts = lock.synchronized {
      tasks
        .valuesIterator
        .filter(t => t.isDelivered && placement.machineOf(t.job.jobId).contains(pool))
        .map(attemptOf)
        .toSeq
    }
    if attempts.nonEmpty then
      val found = launcher.check(attempts)
      lock.synchronized {
        for
          (attempt, queriers) <- found
          t                   <- held(pool, attempt)
        do
          if !t.isRunning then
            if queriers.alive == 0 then
              queriers.ended.values.headOption.foreach(launchFailed(pool, attempt, _))
          else if t.isGone.isEmpty then
            // The end of one that was refused says nothing about the task
            t.holder
              .map(_.takeWhile(_ != '.'))
              .flatMap(queriers.ended.get)
              .foreach { why =>
                t.isGone = Some(cleaned(why.take(MaxErrorLength)))
                t.leaseUntil = t.leaseUntil.min(clock() + StopMillis)
              }
      }
    launcher.sweep((a, launchId) =>
      lock.synchronized(
        !closed && store.launchOf(a.jobId, a.attemptId).exists(_.launchId == launchId) &&
          !isOpenAttempt(a.jobId, a.attemptId)
      )
    )

  end checkQueriers

  // The first request of a new runner ends the wait of the one before, whose process may be gone,
  // and takes back what that one hasn't started. Tasks it runs stay with it until their lease ends
  private def takeOver(machine: String, runnerId: String): Unit =
    val before = runners.get(machine)
    if !before.exists(b => b.current == runnerId || b.replaced.contains(runnerId)) then
      runners(machine) = MachineRunner(
        runnerId,
        before.map(b => (b.current +: b.replaced).take(MaxReplaced)).getOrElse(Nil)
      )
      if before.isDefined then
        tasks
          .valuesIterator
          .filter { t =>
            t.isDelivered && !t.isRunning && placement.machineOf(t.job.jobId).contains(machine)
          }
          .toSeq
          .foreach(giveBack)
        lock.notifyAll()

  // The task of an attempt that a runner of `machine` has
  private def held(machine: String, a: TaskAttempt): Option[Live] = tasks
    .get(a.jobId)
    .filter { t =>
      t.isDelivered && t.job.attemptId == a.attemptId &&
      placement.machineOf(a.jobId).contains(machine)
    }

  // Whether a command outside the queue had the machine's lock when a runner last tried to take it
  private def isLocked(machine: String): Boolean = lockedAt
    .get(machine)
    .exists(clock() - _ < LockMemoryMillis)

  /**
    * Records that a runner starts a task; false if it must not
    *
    * @param runnerId
    *   an id of the runner's process, which a pool needs
    */
  def started(
      runner: Principal | LaunchedQuerier,
      machine: String,
      attempt: TaskAttempt,
      runnerId: Option[String] = None
  ): Boolean =
    requireRunner(runner, machine, Seq(attempt))
    if isPool(machine) && runnerId.isEmpty then
      throw StatusCode.INVALID_ARGUMENT.newException("A querier of a pool must tell its runnerId")
    lock.synchronized {
      lastSeen(machine) = clock()
      held(machine, attempt).exists { t =>
        if t.isRunning then
          // The answer to the first report was lost, or another process has the task. Of a machine,
          // one runner gets an attempt. Of a pool, several may
          t.holder.fold(!isPool(machine))(h => runnerId.forall(_ == h))
        else if !mayStartOn(t, machine) then
          report(t.owner, Seq(machine), allowed = false)
          giveBack(t)
          false
        else
          val applied =
            store
              .write(
                Seq(JobWrite.Start(attempt.jobId, attempt.attemptId, now, Some(machine), runnerId))
              )
              .head
          reload(t)
          t.waitsForMachine = false
          if applied then
            t.holder = runnerId
            pauses -= machine
          lockedAt -= machine
          t.leaseUntil = clock() + leaseMillis
          applied
      }
    }

  end started

  def heartbeat(
      runner: Principal | LaunchedQuerier,
      request: TaskHeartbeatRequest
  ): TaskHeartbeatResponse =
    requireRunner(runner, request.machine, request.attempts)
    lock.synchronized {
      lastSeen(request.machine) = clock()
      val (known, unknown) = request.attempts.partition(held(request.machine, _).isDefined)
      val live             = known.map(a => tasks(a.jobId))
      // A launch has a time of its own
      live
        .filter(t => !t.isContested && (t.isRunning || !isPool(request.machine)))
        .foreach { t =>
          t.leaseUntil = clock() + leaseMillis
          val waits = !t.isRunning && request.waitsForMachine.contains(t.job.jobId)
          // The first time it may just be taking the lock
          if waits && t.waitsForMachine && !needsOf(t.task).bench then
            lockedAt(request.machine) = clock()
          t.waitsForMachine = waits
        }
      val moved = moveFrom(request.machine, live)
      TaskHeartbeatResponse(
        cancel = known.filter(a => tasks(a.jobId).job.cancelRequestedAt.isDefined),
        unknown = unknown ++ known.filter(a => moved.contains(a.jobId))
      )
    }

  // Gives the tasks that wait for the lock of `machine` to others where they can start now, or puts
  // one that needs it alone back in the line while others can share the machine
  private def moveFrom(machine: String, candidates: Seq[Live]): Set[String] =
    if !isLocked(machine) then
      Set.empty
    else
      val usable = usableMachines()
      val moved  = candidates.filter(t =>
        t.waitsForMachine && (
          !usable(t.job.jobId).contains(machine) && placement.move(t.job.jobId, usable).isDefined ||
            placement.letPass(t.job.jobId, usable)
        )
      )
      moved.foreach { t =>
        newAttempt(t)
        t.leaseUntil = clock() + leaseMillis
      }
      if moved.nonEmpty then
        // It may have made room for an older one
        dispatch()
        lock.notifyAll()
      moved.map(_.job.jobId).toSet

  /** Adds output of a running task to its log */
  def appendLog(runner: Principal | LaunchedQuerier, r: TaskLogAppend): TaskLogAppended = append(
    logs,
    runner,
    r
  )

  /** Adds to what a running task wrote to `$WVLET_OUTPUT` */
  def appendOutput(runner: Principal | LaunchedQuerier, r: TaskLogAppend): TaskLogAppended = append(
    outputs,
    runner,
    r
  )

  /** The end of what a task printed, for the server itself */
  def logEndOf(jobId: String): String = logs.read(jobId, None, LogEndBytes).text

  /** The longest time limit that a task of a pool may have */
  def longestTimeLimitOf(pool: String): Long =
    config
      .pools
      .get(pool)
      .flatMap(_.launcher.maxTaskSeconds)
      .fold(MaxTimeLimitSeconds)(_.min(MaxTimeLimitSeconds))

  /** What one task may use on a machine or pool */
  def capacityOf(machine: String): MachineCapacity = config.machines(machine)

  /** What a task wrote to `$WVLET_OUTPUT` */
  def outputOf(jobId: String): Option[String] = Some(outputs.readAll(jobId)).filter(_.nonEmpty)

  private def append(
      files: TaskLogs,
      runner: Principal | LaunchedQuerier,
      r: TaskLogAppend
  ): TaskLogAppended =
    requireRunner(runner, r.machine, Seq(r.attempt))
    if lock.synchronized(held(r.machine, r.attempt).exists(_.isRunning)) then
      try
        TaskLogAppended(true, files.append(r.attempt.jobId, r.offset, r.text))
      catch
        case e: TaskLogArchiveException =>
          // The runner tries again
          throw e
        // The runner would send it again and again, and never report the end of the task
        case NonFatal(e) =>
          warn(s"Could not keep the output of ${r.attempt.jobId}: ${e.getMessage}")
          TaskLogAppended(false)
    else
      TaskLogAppended(false)

  /** Reads the log of a task that `caller` may see, and may run on its machine */
  def readLog(job: JobInfo, caller: Principal, r: TaskLogRequest): TaskLogPage =
    if job.kind != JobKind.TASK then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Job ${job.jobId} has no log: it is no task")
    // An admin can read it after its machine left the configuration
    if !access.isAdmin(caller) then
      val ranOn =
        if job.target == AnyMachine then
          config.ownMachines
        else
          Seq(job.target)
      requireRunTask(caller, ranOn, pollAudit)
    def state = store.get(job.jobId).map(_.state).getOrElse(JobState.LOST)
    r.offset
      .foreach { at =>
        logs.await(job.jobId, at, r.waitMillis.max(0).min(maxPollMillis))(state.isFinished)
      }
    // Before the log is read: the last output comes before the final state
    val stateBefore = state
    logs
      .read(job.jobId, r.offset, r.maxBytes.max(1024).min(TaskLogRequest.MaxBytes))
      .copy(state = Some(stateBefore))

  /** Records how a running task ended; false if it had ended, or was given up */
  def finished(runner: Principal | LaunchedQuerier, r: TaskFinishRequest): Boolean =
    requireRunner(runner, r.machine, Seq(r.attempt))
    // Outside the lock, as the runner chooses the text
    val said = r.error.map(e => cleaned(e.take(MaxErrorLength)))
    // Outside the lock too, as it may ask the archive
    val outputSize =
      if r.exitCode.contains(0) then
        outputs.sizeOf(r.attempt.jobId)
      else
        0L
    lock.synchronized {
      lastSeen(r.machine) = clock()
      held(r.machine, r.attempt)
        .filter(t => t.isRunning && !t.isContested)
        .exists { t =>
          val (state, code, error) =
            r.outcome match
              case TaskOutcome.EXITED if r.exitCode.contains(0) =>
                if outputSize == r.outputBytes then
                  (JobState.FINISHED, None, None)
                else
                  val text = "The server could not keep what the command wrote to $WVLET_OUTPUT"
                  (JobState.FAILED, Some(StatusCode.TASK_FAILED), Some(text))
              case TaskOutcome.EXITED =>
                val text = s"The command ended with exit code ${r.exitCode.getOrElse("unknown")}"
                (JobState.FAILED, Some(StatusCode.TASK_FAILED), said.orElse(Some(text)))
              case TaskOutcome.CANCELED =>
                (JobState.CANCELED, None, said)
              case TaskOutcome.TIMED_OUT =>
                val text = s"Stopped at its time limit of ${t.task.timeLimitSeconds} s"
                (JobState.FAILED, Some(StatusCode.OPERATION_TIMED_OUT), said.orElse(Some(text)))
              case TaskOutcome.NOT_STARTED =>
                val text = "The runner could not start the command"
                (JobState.FAILED, Some(StatusCode.TASK_FAILED), said.orElse(Some(text)))
          val applied = end(t, state, code, error, r.exitCode)
          dispatch()
          applied
        }
    }

  end finished

  // A runner's message may quote the command's output
  private def cleaned(error: String): String =
    if CommandSecrets.isIn(error) then
      "The runner's message is left out, since it seems to hold a secret"
    else
      error

  private def end(
      t: Live,
      state: JobState,
      code: Option[StatusCode],
      error: Option[String],
      exitCode: Option[Int] = None
  ): Boolean =
    val id      = t.job.jobId
    val applied =
      store
        .write(
          Seq(
            JobWrite.Finish(
              id,
              t.job.attemptId,
              state,
              now,
              code.map(_.name),
              error,
              exitCode = exitCode
            )
          )
        )
        .head
    stopQuerier(t, hasReported = state != JobState.LOST && t.isRunning)
    tasks -= id
    placement.remove(id)
    lock.notifyAll()
    logs.wakeUp()
    applied

  end end

  private def reload(t: Live): Unit = store.get(t.job.jobId).foreach(j => t.job = j)

  private def stopQuerier(t: Live, hasReported: Boolean): Unit =
    val attempt = attemptOf(t)
    placement
      .machineOf(attempt.jobId)
      .flatMap(launchers.get)
      .foreach(l => inBackground(l.stop(attempt, hasReported)))

  private def newAttempt(t: Live): Unit =
    stopQuerier(t, hasReported = false)
    val target = targetOf(t.task)
    store.write(
      Seq(JobWrite.Requeue(t.job.jobId, t.job.attemptId, ULID.newULIDString, t.job.queue, target))
    )
    reload(t)
    t.isDelivered = false
    t.waitsForMachine = false
    t.isCodeReused = false

  // The runner that had it can't start it any more
  private def giveBack(t: Live): Unit =
    newAttempt(t)
    placement.giveBack(t.job.jobId)

  private def expire(): Unit =
    val at = clock()
    // The server itself stood still, as on a laptop that slept: the runners couldn't reach it
    val pause = at - lastTick - TickMillis
    if pause > leaseMillis / 2 then
      tasks.valuesIterator.foreach(_.leaseUntil += pause)
    lastTick = at
    tasks
      .valuesIterator
      .filter(t => placement.machineOf(t.job.jobId).isDefined && t.leaseUntil < at)
      .toSeq
      .foreach { t =>
        val machine = placement.machineOf(t.job.jobId).get
        if t.isRunning then
          warn(s"Task ${t.job.jobId} is lost: the runner of ${machine} stopped answering")
          end(
            t,
            JobState.LOST,
            Some(StatusCode.RUNNER_LOST),
            Some(
              if t.isContested then
                s"${CodeTaken}, so its result can't be trusted"
              else
                t.isGone
                  .fold(
                    s"The runner of ${machine} stopped answering while the task ran${reuseOf(t)}"
                  )(why => s"The querier of ${machine} ended while the task ran: ${why}")
            )
          )
        else if isPool(machine) then
          val seconds = config.pools(machine).launchSeconds
          launchFailed(
            machine,
            attemptOf(t),
            s"it did not start the task within ${seconds} s${reuseOf(t)}"
          )
        else
          giveBack(t)
      }

  end expire

  private def reuseOf(t: Live): String =
    if t.isCodeReused then
      ". Another process also used its code, which can happen when a launch is delivered twice"
    else
      ""

  // The machines each task may use now, checking a grant once however many tasks need it
  private def usableMachines(): String => Seq[String] =
    val connected = config.names.filter(isOpen)
    val byOwner   = mutable.HashMap.empty[Principal, Seq[String]]
    jobId =>
      val t       = tasks(jobId)
      val allowed =
        if t.isStage then
          connected
        else
          byOwner.getOrElseUpdate(
            t.owner,
            connected.filter(isAllowed(t.owner, _, Privilege.run_task))
          )
      t.task.machine match
        case Some(_) =>
          allowed.filter(askedFor(t.task).contains)
        case None =>
          val all  = allowed.filter(config.anyMachine.contains)
          val open = all.filter(m => !isLocked(m) && needsOf(t.task).fitsIn(config.machines(m)))
          if open.isEmpty then
            all
          else
            open

  private def targetOf(t: TaskSpec): String = t.machine.fold(AnyMachine)(_ => askedFor(t).head)

  private def needsOf(t: TaskSpec): TaskNeeds = TaskNeeds(
    t.cpus,
    t.memoryBytes,
    t.exclusive,
    bench = t.machine.flatMap(config.resolve).exists(_._2)
  )

  private def dispatch(): Unit =
    if !closed then
      val usable    = usableMachines()
      val connected = config.names.filter(isOpen).toSet
      val started   = Iterator
        .continually(placement.startNext(usable, connected))
        .takeWhile(_.isDefined)
      started
        .flatten
        .foreach { (id, machine) =>
          val t = tasks(id)
          if isPool(machine) then
            launch(t, machine)
          else
            t.isDelivered = false
            t.leaseUntil = clock() + leaseMillis
            lock.notifyAll()
        }

  private def now: Instant = Instant.ofEpochMilli(clock())

end MachineTasks

object MachineTasks:
  /** The queue that tasks show. They wait in a line of their own, not in the tree of the queues */
  val Queue: String = "machines"

  /** The target of a task that may run on any machine, until it starts */
  val AnyMachine: String = "any"

  // From the first other task that passes one that needs its machine alone. A replay of a day's
  // tasks showed no gain from more
  private[job] val PassMillis = TimeUnit.MINUTES.toMillis(10)

  // How long a machine counts as locked after a task last waited for its lock
  private val LockMemoryMillis = TimeUnit.MINUTES.toMillis(5)

  private[job] val SecretInCommand: String =
    "The command seems to hold a secret, which the job history would keep. Have the command read " +
      "it from a file on the machine, or from a variable set there"

  private[job] val CodeTaken: String =
    "Two processes used the one-time code of this launch. Someone else may have read it"

  /** The longest time a call waits */
  val MaxPollMillis: Long = 5000L

  // The process that serves a machine, and those before it
  private case class MachineRunner(current: String, replaced: Seq[String])

  private val MaxReplaced = 100

  // How often launches of a pool failed in a row, and until when it starts no other one
  private case class LaunchPause(failures: Int, until: Long, reason: String)

  private val MaxPauseMillis = 60000L

  /** How often a task of a pool is launched until it fails */
  val MaxLaunches: Int = 3

  // How long a command may still run after its querier was killed: STOP_GRACE of runner.py, and
  // some time to spare. A task that is LOST may be run again by its user or its flow
  private val StopMillis = 15000L

  private val LogFolder    = "task-logs"
  private val OutputFolder = "task-outputs"

  // As in scripts/runner/runner.py. An item of a flow holds it, and a row of the stage's table
  private val MaxOutputBytes      = 1L << 20
  private val LogSweepMinutes     = 10L
  private val ArchiveSweepHours   = 6L
  private val TickMillis          = 1000L
  private val MaxWaiting          = 1000
  private val LogEndBytes         = 64 * 1024
  private val MaxCommandLength    = 16 * 1024
  private val MaxErrorLength      = 2000
  private val MaxTimeLimitSeconds = 7 * 86400L

  private def gigabytes(bytes: Long): String = f"${bytes.toDouble / (1L << 30)}%.1f GB".replace(
    ".0 GB",
    " GB"
  )

end MachineTasks
