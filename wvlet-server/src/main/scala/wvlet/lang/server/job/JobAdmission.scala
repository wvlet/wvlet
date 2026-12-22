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
  * @param hasMemory
  *   whether a job may start while others run
  */
class JobAdmission(
    serverLimits: QueueLimits,
    val config: QueueConfig,
    hasMemory: () => Boolean = () => true
):
  import JobAdmission.*

  /** Guards the queues; hold it to change them together with other state */
  val lock: Object = Object()

  // Guarded by `lock`
  private val queues = JobQueues(q => limitsOf(q))
  private val starts = mutable.HashMap.empty[String, () => Unit]
  // The stage queries of running flow runs. In a tree of their own with the same limits: a run holds
  // its slot until its stages end, so a queue full of runs would never let a stage start
  private val stages      = JobQueues(q => limitsOf(q).noMaxQueued())
  private val stageStarts = mutable.HashMap.empty[String, CountDownLatch]
  private val flowLimits  = mutable.HashMap.empty[QueuePath, Int]
  private var closed      = false

  /** The settings of a queue; the root has the server's own limits */
  def limitsOf(queue: QueuePath): QueueLimits =
    if queue.isRoot then
      serverLimits
    else
      lock
        .synchronized(flowLimits.get(queue))
        .map(n => QueueLimits().withMaxRunning(n))
        .getOrElse(config.limitsOf(queue))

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
    * @param flow
    *   the flow the job runs and how many of its runs may run at once. They wait in a queue of
    *   their own below `queue`
    */
  def submit(jobId: String, queue: QueuePath, session: Any, flow: Option[(String, Int)] = None)(
      start: () => Unit
  ): Option[QueueFull] = lock.synchronized {
    // Jobs wait in leaves only, so those without a flow limit share one beside the flows' queues
    val leaf   = queue / flow.map((name, _) => flowQueue(name)).getOrElse(OtherJobs)
    val before = flowLimits.get(leaf)
    // The queue reads its limit when its first job enters
    flow.foreach((_, limit) => flowLimits.getOrElseUpdate(leaf, limit))
    val full = queues.submit(jobId, leaf, session)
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
    */
  def acquireStage(queue: QueuePath): AutoCloseable =
    val id      = ULID.newULIDString
    val started = CountDownLatch(1)
    lock.synchronized {
      stages.submit(id, queue, id)
      stageStarts += id -> started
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

  /** Starts no more jobs. The stages of running ones go on */
  def close(): Unit = lock.synchronized {
    closed = true
  }

  private def dispatch(): Unit =
    if !closed then
      Iterator
        .continually(queues.startNext(hasResources = hasMemory()))
        .takeWhile(_.isDefined)
        .flatten
        .foreach(jobId => starts.remove(jobId).foreach(_.apply()))
    Iterator
      .continually(stages.startNext(hasResources = hasMemory()))
      .takeWhile(_.isDefined)
      .flatten
      .foreach(id => stageStarts.remove(id).foreach(_.countDown()))

  private def forgetIdleFlows(): Unit =
    if flowLimits.nonEmpty then
      val used = queues.usage.keySet
      flowLimits.filterInPlace((q, _) => used.contains(q))

end JobAdmission

object JobAdmission:
  // The leaf of the jobs without a flow limit. A configured queue always has a name
  private val OtherJobs: String = ""

  /** The name of the queue that holds the runs of a flow with a `concurrency:` limit */
  def flowQueue(flow: String): String = s"flow:${QueueConfig.nameOf(flow)}"
