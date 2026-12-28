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

import wvlet.uni.util.ULID

import java.util.concurrent.CountDownLatch
import scala.collection.mutable

/**
  * Admits the server's jobs through its queues, and starts each one once its queues, its session,
  * and the machine's memory have room. The caller of [[submit]] gives the action that starts the
  * job, and reports its end with [[finish]].
  *
  * @param serverLimits
  *   the limits of the whole server
  * @param shortage
  *   the resources in short supply, each with the reason that the jobs waiting for it show
  * @param stageEngine
  *   the engine that runs a flow's stage, by the queue of its run and the connector it names
  */
class JobAdmission(
    serverLimits: QueueLimits,
    val config: QueueConfig,
    shortage: () => Map[JobResource, String] = () => Map.empty,
    stageEngine: (QueuePath, Option[String]) => JobEngine = (_, _) => JobEngine.Local
):
  import JobAdmission.*

  /** Guards the queues; hold it to change them together with other state */
  val lock: Object = Object()

  // Guarded by `lock`, like all below. First, because creating the queues reads them
  private val flowLimits = mutable.HashMap.empty[QueuePath, Int]
  private var overrides  = Map.empty[QueuePath, QueueOverride]
  private val queues     = JobQueues(q => limitsOf(q))
  private val starts     = mutable.HashMap.empty[String, () => Unit]
  // The stage queries of running flow runs. In a tree of their own with the same limits: a run holds
  // its slot until its stages end, so a queue full of runs would never let a stage start,
  // and at least one, so that holding a queue doesn't stop the runs it has started
  private val stages = JobQueues { q =>
    val limits = limitsOf(q).noMaxQueued()
    limits.copy(maxRunning = limits.maxRunning.map(_.max(1)))
  }

  // The waiting stages, oldest first
  private val stageStarts = mutable.LinkedHashMap.empty[String, WaitingStage]
  // The queries that moved to another engine than their job was started for
  private val movedTo  = mutable.HashMap.empty[JobEngine, Int]
  private var keepsAll = false
  private var closed   = false

  /** The settings of a queue as configured; the root has the server's own limits */
  def configuredLimitsOf(queue: QueuePath): QueueLimits =
    if queue.isRoot then
      serverLimits
    else
      config.limitsOf(queue)

  /** The settings of a queue now */
  def limitsOf(queue: QueuePath): QueueLimits = lock.synchronized {
    flowLimits.get(queue) match
      case Some(n) =>
        QueueLimits().withMaxRunning(n)
      case None =>
        val limits = changesOf(queue).foldLeft(configuredLimitsOf(queue))((l, o) => o.applyTo(l))
        if keepsAll then
          limits.noMaxQueued()
        else
          limits
  }

  // The queue of one org or user has the changes of the queue it is created from, and its own
  private def changesOf(queue: QueuePath): Seq[QueueOverride] =
    (config.definitionOf(queue).filter(_ != queue).toSeq :+ queue).flatMap(overrides.get)

  /** Whether the settings of a queue were changed with [[setOverrides]] */
  def isChanged(queue: QueuePath): Boolean = lock.synchronized(changesOf(queue).nonEmpty)

  /** The queues whose settings were changed with [[setOverrides]] */
  def changedQueues: Set[QueuePath] = lock.synchronized(overrides.keySet)

  /** Replaces the changes to the configured settings, and starts the jobs they let run */
  def setOverrides(changes: Map[QueuePath, QueueOverride]): Unit = lock.synchronized {
    overrides = changes
    queues.reloadLimits()
    stages.reloadLimits()
    dispatch()
  }

  /** Runs `body` with no limit on waiting jobs, for those accepted before a restart */
  def acceptingAll[A](body: => A): A = lock.synchronized {
    def set(value: Boolean): Unit =
      keepsAll = value
      queues.reloadLimits()
    set(true)
    try body
    finally set(false)
  }

  /** Why a waiting job doesn't run yet, or a stage of a running flow; None for any other job */
  def waitingReason(jobId: String): Option[String] = lock.synchronized {
    lazy val short = shortage()
    queues
      .waitOf(jobId, capacityFor(stages, short))
      .map(describe(_, short))
      .orElse(
        stageStarts
          .collectFirst {
            case (id, s) if s.jobId.contains(jobId) =>
              id
          }
          .flatMap(stages.waitOf(_, capacityFor(queues, short)))
          .map(describeStage(_, short))
      )
  }

  /**
    * Why the job that has waited longest in each queue doesn't run yet, or the stage where no job
    * waits, leaving out the reasons that would name a queue that isn't `visible`
    */
  def waitingReasons(visible: QueuePath => Boolean): Map[QueuePath, String] = lock.synchronized {
    def isVisible(wait: JobWait): Boolean =
      wait match
        case JobWait.QueueAtLimit(q, _, _) =>
          // A flow's own queue isn't named, only the one it is in
          visible(
            if flowLimits.contains(q) then
              QueuePath(q.names.init)
            else
              q
          )
        case _ =>
          true
    val short = shortage()
    def reasons(
        from: JobQueues,
        other: JobQueues,
        text: (JobWait, Map[JobResource, String]) => String
    ) =
      val capacity = capacityFor(other, short)
      from
        .longestWaiting
        .flatMap((q, id) =>
          from.waitOf(id, capacity).filter(isVisible).map(w => q -> text(w, short))
        )
    reasons(stages, queues, describeStage) ++ reasons(queues, stages, describe)
  }

  /** The jobs and stages that could run if their engine didn't lack a resource, by the resource */
  def heldBack: Map[JobResource, Int] = lock.synchronized {
    if queues.hasWaiting || stages.hasWaiting then
      val short  = shortage()
      val jobs   = queues.heldBackBy(capacityFor(stages, short))
      val others = stages.heldBackBy(capacityFor(queues, short))
      (jobs.keySet ++ others.keySet)
        .map(r => r -> (jobs.getOrElse(r, 0) + others.getOrElse(r, 0)))
        .toMap
    else
      Map.empty
  }

  // What the engines can take, where `other` holds the jobs that share them
  private def capacityFor(other: JobQueues, short: Map[JobResource, String]): EngineCapacity =
    EngineCapacity(
      limitOf = {
        case JobEngine.Remote(connector) =>
          config.engines.get(connector)
        case _ =>
          None
      },
      lacks = short.keySet,
      othersOn = e => other.runningOn(e) + movedTo.getOrElse(e, 0)
    )

  private def describe(wait: JobWait, short: Map[JobResource, String]): String =
    wait match
      case JobWait.QueueAtLimit(q, running, max) =>
        q.names.lastOption match
          case None =>
            s"the server is at ${running}/${max} running"
          case Some(_) if flowLimits.contains(q) =>
            s"the flow is at ${running}/${max} running"
          case _ =>
            s"queue '${q}' is at ${running}/${max} running"
      case JobWait.SessionBusy =>
        "another job of its session is running"
      case JobWait.Lacks(resource) =>
        short(resource)
      case JobWait.EngineAtLimit(engine, running, max) =>
        val name =
          engine match
            case JobEngine.Remote(connector) =>
              s"engine '${connector}'"
            case _ =>
              "the engine"
        s"${name} is at ${running}/${max} running"
      case JobWait.Turn =>
        "it starts once a running job ends"

  private def describeStage(wait: JobWait, short: Map[JobResource, String]): String =
    s"a stage waits: ${describe(wait, short)}"

  /** The running and waiting jobs of every queue that holds any, those below it included */
  def usage: Map[QueuePath, (Int, Int)] = lock.synchronized {
    queues.usage.filterNot((q, _) => q.names.lastOption.contains(OtherJobs))
  }

  /**
    * Puts a job at the end of `queue`, or returns the queue that is full. It holds its place, but
    * starts only after [[ready]]: `start` then runs under [[lock]], so it must only hand the job to
    * a thread.
    *
    * @param session
    *   jobs of one session run one at a time
    * @param engine
    *   the engine that runs its queries
    * @param flow
    *   the flow the job runs and how many of its runs may run at once. They wait in a queue of
    *   their own below `queue`
    */
  def submit(
      jobId: String,
      queue: QueuePath,
      session: Any,
      flow: Option[(String, Int)] = None,
      engine: JobEngine = JobEngine.Local
  )(start: () => Unit): Option[QueueFull] = lock.synchronized {
    // Jobs wait in leaves only, so those without a flow limit share one beside the flows' queues
    val leaf   = queue / flow.map((name, _) => flowQueue(name)).getOrElse(OtherJobs)
    val before = flowLimits.get(leaf)
    // The queue reads its limit when its first job enters
    flow.foreach((_, limit) => flowLimits.getOrElseUpdate(leaf, limit))
    val full = queues.submit(jobId, leaf, session, engine)
    if full.isEmpty then
      starts += jobId -> start
      // The newest run has the limit of the newest revision
      flow
        .map(_._2)
        .filter(limit => before.exists(_ != limit))
        .foreach { limit =>
          flowLimits(leaf) = limit
          queues.reloadLimits()
        }
    forgetIdleFlows()
    full
  }

  /** Lets a submitted job start */
  def ready(jobId: String): Unit = lock.synchronized {
    queues.ready(jobId)
    dispatch()
  }

  /** Drops a waiting job that is [[ready]]; false for any other job */
  def cancel(jobId: String): Boolean = lock.synchronized {
    val dropped = queues.cancel(jobId)
    if dropped then
      starts -= jobId
      forgetIdleFlows()
    dropped
  }

  /**
    * Room for a query of a running job on another engine than its own, held until it is closed.
    * None if the engine is at its limit or lacks a resource; the query never waits for it, since it
    * holds the slot of its own engine
    */
  def roomOn(engine: JobEngine): Option[AutoCloseable] = lock.synchronized {
    val capacity = capacityFor(stages, shortage())
    val lacks    =
      engine match
        case JobEngine.Remote(_) =>
          false
        case _ =>
          capacity.lacks.nonEmpty
    val running = queues.runningOn(engine) + capacity.othersOn(engine)
    Option.when(!closed && !lacks && capacity.limitOf(engine).forall(running < _)) {
      movedTo(engine) = movedTo.getOrElse(engine, 0) + 1
      val isOpen = java.util.concurrent.atomic.AtomicBoolean(true)
      () =>
        if isOpen.compareAndSet(true, false) then
          lock.synchronized {
            movedTo(engine) -= 1
            dispatch()
          }
    }
  }

  /** Drops a job that isn't [[ready]] yet */
  def withdraw(jobId: String): Unit = lock.synchronized {
    queues.ready(jobId)
    cancel(jobId)
  }

  /** Frees the slots and the session of a running job, and starts the jobs that waited for them */
  def finish(jobId: String): Unit = lock.synchronized {
    queues.finish(jobId)
    forgetIdleFlows()
    dispatch()
  }

  /**
    * Waits until a stage of a flow run in `queue` may run its query, and returns what frees the
    * slot. An interrupt ends the wait
    *
    * @param jobId
    *   the job of the run, which shows why the stage waits
    */
  def acquireStage(
      queue: QueuePath,
      connector: Option[String] = None,
      jobId: Option[String] = None
  ): AutoCloseable =
    val engine  = stageEngine(queue, connector)
    val id      = ULID.newULIDString
    val started = CountDownLatch(1)
    lock.synchronized {
      stages.submit(id, queue, id, engine)
      stageStarts += id -> WaitingStage(jobId, started)
      stages.ready(id)
      dispatch()
    }
    try
      started.await()
      () => releaseStage(id)
    catch
      case e: InterruptedException =>
        releaseStage(id)
        throw e

  private def releaseStage(id: String): Unit = lock.synchronized {
    if stages.cancel(id) then
      stageStarts -= id
    else
      stages.finish(id)
    dispatch()
  }

  /** The running and waiting stage queries of every queue that holds any */
  def stageUsage: Map[QueuePath, (Int, Int)] = lock.synchronized(stages.usage)

  /** Starts the jobs that waited for the machine to have room, which no event tells of */
  def poll(): Unit = lock.synchronized {
    if queues.hasWaiting || stages.hasWaiting then
      dispatch()
  }

  /** Starts no more jobs. The stages of running ones go on */
  def close(): Unit = lock.synchronized {
    closed = true
  }

  private def dispatch(): Unit =
    def startAll(from: JobQueues, other: JobQueues)(start: String => Unit): Unit = Iterator
      .continually(from.startNext(capacityFor(other, shortage())))
      .takeWhile(_.isDefined)
      .flatten
      .foreach(start)
    // Stages first where they share an engine with other jobs: a run holds its slot until they end
    startAll(stages, queues)(id => stageStarts.remove(id).foreach(_.started.countDown()))
    if !closed then
      startAll(queues, stages)(jobId => starts.remove(jobId).foreach(_.apply()))

  private def forgetIdleFlows(): Unit =
    if flowLimits.nonEmpty then
      val used = queues.usage.keySet
      flowLimits.filterInPlace((q, _) => used.contains(q))

end JobAdmission

object JobAdmission:
  // The leaf of the jobs without a flow limit. A configured queue always has a name
  private val OtherJobs: String = ""

  private case class WaitingStage(jobId: Option[String], started: CountDownLatch)

  /** The name of the queue that holds the runs of a flow with a `concurrency:` limit */
  def flowQueue(flow: String): String = s"flow:${QueueConfig.nameOf(flow)}"
