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
package wvlet.lang.engine.distributed

import wvlet.lang.api.v1.frontend.ClusterWorkerStatus
import wvlet.lang.api.v1.frontend.WorkerScaling
import wvlet.uni.log.LogSupport

import scala.util.control.NonFatal

/**
  * Starts the workers of a [[WorkerScaler]], as processes on this host or elsewhere. The scaler
  * closes it after it stopped the workers
  */
trait WorkerStarter extends AutoCloseable:
  /** The task slots of each worker */
  def slots: Int

  /** The engine threads of each worker */
  def threads: Int

  /** About how long a worker takes to join, until the first one tells */
  def startMillis: Long = 3000

  /** Ask for a worker that joins the cluster under `id`, without waiting until it did */
  def start(id: String): StartedWorker

  override def close(): Unit = ()

/** A worker that a [[WorkerStarter]] started. Once the cluster releases it, it ends by itself */
trait StartedWorker:
  /** False once it ended or couldn't start */
  def isAlive: Boolean

  /**
    * End it, whatever it runs, and return when it ended, or for one on another host when its end
    * was asked for
    */
  def stop(): Unit

  /** How it ended and where its output is, for the server's log */
  def describe: String

/** The jobs that wait outside the cluster for its workers */
final case class WaitingJobs(withoutWorker: Int = 0, shortOfMemory: Int = 0)

/**
  * How a [[WorkerScaler]] watches its workers.
  *
  * @param startTimeoutMillis
  *   how long a worker may take to join
  * @param retryMillis
  *   the pause after a failed start, which doubles with each one up to `maxRetryMillis`
  * @param steadyMillis
  *   how long a worker runs before its end no longer looks like a wrong setup
  * @param forgetMillis
  *   how long after the last failed start one that nobody waits for counts
  * @param exitMillis
  *   how long a worker that left the cluster may take to end by itself before it is stopped
  */
final case class ScalerTimes(
    checkMillis: Long = 200,
    startTimeoutMillis: Long = 120_000,
    retryMillis: Long = 1_000,
    maxRetryMillis: Long = 30_000,
    steadyMillis: Long = 60_000,
    forgetMillis: Long = 30_000,
    exitMillis: Long = 30_000
):
  def withCheckMillis(ms: Long): ScalerTimes        = copy(checkMillis = ms)
  def withStartTimeoutMillis(ms: Long): ScalerTimes = copy(startTimeoutMillis = ms)
  def withRetryMillis(ms: Long): ScalerTimes        = copy(retryMillis = ms)
  def withMaxRetryMillis(ms: Long): ScalerTimes     = copy(maxRetryMillis = ms)
  def withSteadyMillis(ms: Long): ScalerTimes       = copy(steadyMillis = ms)
  def withForgetMillis(ms: Long): ScalerTimes       = copy(forgetMillis = ms)
  def withExitMillis(ms: Long): ScalerTimes         = copy(exitMillis = ms)

/**
  * Keeps as many workers in the cluster of `coordinator` as `policy` wants, starting them with
  * `starter`. Workers that others start are left alone, but the work they can take counts.
  *
  * @param waiting
  *   the jobs that wait outside the cluster, asked without a lock
  */
final class WorkerScaler(
    coordinator: ClusterCoordinator,
    policy: ScalingPolicy,
    starter: WorkerStarter,
    waiting: () => WaitingJobs = () => WaitingJobs(),
    times: ScalerTimes = ScalerTimes()
) extends WorkerSupply
    with AutoCloseable
    with LogSupport:
  import WorkerScaler.*

  private final class Owned(val id: String, val worker: StartedWorker, val startedMillis: Long):
    // When it was first seen in the cluster (None: not yet)
    var joinedMillis = Option.empty[Long]
    // When it was first seen to have left the cluster
    var goneMillis = Option.empty[Long]

    /** Whether it left and may still be about to end by itself */
    def isExiting(now: Long): Boolean =
      worker.isAlive && goneMillis.exists(now - _ <= times.exitMillis)

  // Only the scaler's thread uses these, until it ended
  private var owned   = Vector.empty[Owned]
  private var history = ScalingHistory()
  // Starts that failed, and workers that ended soon after they joined, in a row
  private var failedStarts = 0
  private var earlyEnds    = 0
  // Workers that started before it and failed too count as one failure with it
  private var lastFailureMillis = Long.MinValue
  private var seq               = 0L
  // Of its workers' ids, also of those it no longer owns
  private val prefix = s"auto-${java.lang.Long.toString(System.currentTimeMillis(), 36)}-"

  @volatile
  private var closed = false

  @volatile
  private var current = WorkerScaling(policy.minWorkers, policy.maxWorkers)

  // Of the last few, so that one slow start doesn't keep queries off the cluster
  @volatile
  private var starts = Vector(starter.startMillis)

  @volatile
  private var startingIds: Seq[String] = Nil

  def maxWorkers: Int         = policy.maxWorkers
  def slots: Int              = starter.slots
  def threads: Int            = starter.threads
  def startMillis: Long       = starts.sorted.apply((starts.size - 1) / 2)
  def failure: Option[String] = current.failure

  /** What it wants, and what it waits for */
  def status: WorkerScaling =
    // Some may have joined since the last check
    val members = coordinator.members
    current.copy(starting = startingIds.count(!members.contains(_)))

  private val thread = Thread(() => loop(), "wvlet-worker-scaler")
  thread.setDaemon(true)
  coordinator.supply = Some(this)
  thread.start()

  private def nowMillis: Long = System.nanoTime() / 1_000_000L

  private def loop(): Unit =
    try
      while !closed do
        try
          check(nowMillis)
        catch
          case NonFatal(e) =>
            warn(s"Checking the number of cluster workers failed: ${e}", e)
        Thread.sleep(times.checkMillis)
    catch
      case _: InterruptedException =>
        ()

  private def check(now: Long): Unit =
    // Asked first: the jobs' lock is taken before the coordinator's elsewhere
    val jobs = waiting()
    // Before the members, so that one that ended because it was released is seen as released
    val alive   = owned.map(_.worker.isAlive)
    val members = coordinator.members
    val found   = owned.zip(alive).map((w, a) => w -> stateOf(w, a, members, now))
    found.foreach {
      case (w, State.Failed(why)) =>
        failed(w, why, now)
      case (w, State.Gone) =>
        // It ends by itself. A signal while it does would make it exit at once, as a failure
        w.goneMillis = w.goneMillis.orElse(Some(now))
        if !w.isExiting(now) && w.worker.isAlive then
          inBackground(w.worker.stop())
      case (w, State.Live)
          if w.startedMillis > lastFailureMillis &&
            w.joinedMillis.exists(now - _ > times.steadyMillis) =>
        // Not one from before the failures, which would hide that all others end
        earlyEnds = 0
      case _ =>
    }
    owned = found.collect {
      case (w, State.Starting | State.Live | State.Leaving) =>
        w
      case (w, State.Gone) if w.isExiting(now) =>
        w
    }
    def count(s: State) = found.count(_._2 == s)
    val live            = count(State.Live)
    val starting        = count(State.Starting)
    val demand          = ScalingDemand(
      slots = coordinator.wantedSlots,
      slotsPerWorker = starter.slots,
      otherSlots =
        members
          .iterator
          .collect {
            case (id, (ClusterWorkerStatus.ACTIVE, n)) if !id.startsWith(prefix) =>
              n
          }
          .sum,
      jobsWithoutWorker = jobs.withoutWorker,
      isShortOfMemory = jobs.shortOfMemory > 0,
      live = live
    )
    if failures > 0 && now - lastFailureMillis > times.forgetMillis then
      val isIdle = policy.minWorkers == 0 && policy.needed(demand) == 0
      // Without those that joined just now, which may end like the others
      val steady = found.count((w, s) =>
        s == State.Live && w.joinedMillis.exists(now - _ > times.steadyMillis)
      )
      if isIdle || current.wanted <= steady then
        // The next query tries again, instead of failing for what went wrong long ago
        failedStarts = 0
        earlyEnds = 0
      if isIdle then
        history = ScalingHistory()
    val (wanted, next) = policy.decide(history, demand, now)
    history = next
    val leaving = count(State.Leaving)
    val step    = policy.step(wanted, live, starting, leaving)
    if wanted != current.wanted then
      info(s"The cluster wants ${wanted} workers (${live} live, ${starting} starting)")
    val recalled =
      if step.recall > 0 then
        coordinator.recall(step.recall)
      else
        Nil
    recalled.foreach(id => info(s"Worker ${id} stays: there is work"))
    // An operator's signal can't be taken back, so others replace the workers that got one
    val room    = policy.maxWorkers - live - starting - leaving
    val toStart = (step.start + step.recall - recalled.size).min(room).max(0)
    if step.retire > 0 then
      val mine =
        found
          .collect { case (w, State.Live) =>
            w.id
          }
          .toSet
      coordinator
        .retire(mine, step.retire)
        .foreach(id => info(s"Worker ${id} leaves once no query needs it"))
    val canStart = failures == 0 || now - lastFailureMillis >= pauseMillis
    if canStart then
      // After a failure, one at a time
      val n =
        if failures == 0 then
          toStart
        else
          toStart.min(1 - starting).max(0)
      Iterator.fill(n)(0).takeWhile(_ => startOne(now)).foreach(_ => ())
    startingIds = owned.filter(w => w.joinedMillis.isEmpty && w.goneMillis.isEmpty).map(_.id)
    current = current.copy(
      wanted = wanted,
      failure = Option.when(failures >= MaxFailures)(failureText)
    )

  end check

  private def failures: Int = failedStarts.max(earlyEnds)

  private def pauseMillis: Long = (times.retryMillis << (failures - 1).min(20)).min(
    times.maxRetryMillis
  )

  private def failureText: String =
    if failedStarts >= MaxFailures then
      s"the server couldn't start one, ${failedStarts} times in a row. Its log says why"
    else
      s"${earlyEnds} in a row ended soon after they started. The server's log says why"

  private def startOne(now: Long): Boolean =
    seq += 1
    val id = s"${prefix}${seq}"
    try
      owned :+= Owned(id, starter.start(id), now)
      info(s"Starting cluster worker ${id}")
      true
    catch
      case NonFatal(e) =>
        failedStarts += 1
        lastFailureMillis = now
        warn(s"Couldn't start cluster worker ${id}: ${e.getMessage}")
        false

  private def stateOf(
      w: Owned,
      alive: Boolean,
      members: Map[String, (ClusterWorkerStatus, Int)],
      now: Long
  ): State =
    members.get(w.id).map(_._1) match
      case Some(ClusterWorkerStatus.LEFT) =>
        State.Gone
      case Some(status) =>
        if w.joinedMillis.isEmpty then
          w.joinedMillis = Some(now)
          failedStarts = 0
          starts = (starts :+ (now - w.startedMillis)).takeRight(5)
          info(s"Cluster worker ${w.id} joined after ${now - w.startedMillis} ms")
        if !alive then
          State.Failed("ended")
        else if status == ClusterWorkerStatus.LOST then
          State.Failed("stopped answering")
        else if status == ClusterWorkerStatus.DRAINING then
          State.Leaving
        else
          State.Live
      case None if w.joinedMillis.isDefined =>
        State.Gone
      case None if !alive =>
        State.Failed("ended before it joined")
      case None if now - w.startedMillis > times.startTimeoutMillis =>
        State.Failed(s"didn't join within ${times.startTimeoutMillis} ms")
      case None =>
        State.Starting

  private def failed(w: Owned, why: String, now: Long): Unit =
    warn(s"Cluster worker ${w.id} ${why}: ${w.worker.describe}")
    if w.startedMillis > lastFailureMillis then
      if w.joinedMillis.isEmpty then
        failedStarts += 1
        lastFailureMillis = now
      else if w.joinedMillis.exists(now - _ < times.steadyMillis) then
        earlyEnds += 1
        lastFailureMillis = now
    if w.worker.isAlive then
      inBackground(w.worker.stop())

  private def inBackground(body: => Unit): Thread =
    val t = Thread(
      () =>
        try
          body
        catch
          case NonFatal(e) =>
            warn(s"Stopping a cluster worker failed: ${e.getMessage}")
      ,
      "wvlet-worker-stop"
    )
    t.setDaemon(true)
    t.start()
    t

  /** Stop scaling, and end the workers it started */
  def close(): Unit =
    closed = true
    thread.interrupt()
    thread.join()
    owned.map(w => inBackground(w.worker.stop())).foreach(_.join())
    owned = Vector.empty
    starter.close()

end WorkerScaler

object WorkerScaler:
  /** Failures in a row after which queries no longer wait for a worker */
  final val MaxFailures = 3

  private enum State:
    case Starting
    case Live
    case Leaving
    case Gone
    case Failed(why: String)
