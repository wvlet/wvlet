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

import wvlet.lang.api.v1.query.ClusterQuery
import wvlet.lang.api.v1.query.ClusterStage
import wvlet.lang.api.v1.query.ClusterTask
import wvlet.lang.api.v1.query.ClusterTaskStatus
import wvlet.lang.api.v1.query.ResourceUsage
import wvlet.lang.compiler.query.InputMeter
import wvlet.lang.compiler.query.QueryResources
import wvlet.lang.engine.exec.QueryToken

/**
  * The stages of one execution on a cluster, readable from any thread. Once the query ended it
  * holds only the last summary, so keeping it keeps no plan or statistics
  */
final class ClusterProgress:
  @volatile
  private var meter: InputMeter = InputMeter.none

  @volatile
  private var read: () => Option[ClusterQuery] = () => None

  /**
    * What the task attempts used, with those of runs that started over. Unknown once an attempt
    * ended without telling, as one that failed, was stopped, or was lost with its worker
    */
  val used: QueryResources = QueryResources(
    new InputMeter:
      override def read(bytes: Long): Unit = meter.read(bytes)
      override def check(): Unit           = meter.check()
  )

  /** Tell the meter of the current thread's query what each task read, as the task ends */
  private[distributed] def meterInput(): Unit = Option(QueryToken.current)
    .flatMap(t => Option(t.resources))
    .foreach(r => meter = r.meter)

  /**
    * Count what the cluster used for the current thread's query, which ended there: unknown for one
    * that failed, maybe before its tasks started
    */
  private[distributed] def countUsed(succeeded: Boolean): Unit = Option(QueryToken.current)
    .flatMap(t => Option(t.resources))
    .foreach(
      _.addMetered(
        if succeeded then
          used.usage
        else
          ResourceUsage.unknown
      )
    )

  /** The query as it is now, or as it ended; None before it starts */
  def current: Option[ClusterQuery] = read()

  private[distributed] def follow(query: () => ClusterQuery): Unit = read = () => Some(query())

  @volatile
  private var durable: String => Boolean = _ => false

  /**
    * Call `f` with the id of each durable run of the query that a restarted coordinator can resume,
    * once its plan is in the journal and before its tasks start. `f` says whether one will: the
    * exchanges of other runs are deleted when this coordinator stops
    */
  def onDurableStart(f: String => Boolean): Unit = durable = f

  @volatile
  private var awaitedWorker: Long => Unit = _ => ()

  /**
    * Call `f` with the milliseconds a run of the query waited for a worker when it found none, as
    * its first task starts
    */
  def onWorkerAwaited(f: Long => Unit): Unit = awaitedWorker = f

  private[distributed] def workerAwaited(millis: Long): Unit = awaitedWorker(millis)

  private[distributed] def startedDurable(query: String): Boolean = durable(query)

  private[distributed] def end(query: ClusterQuery): Unit =
    val last = Some(query)
    read = () => last

end ClusterProgress

/**
  * Memory and spool use a worker reports with each heartbeat. `queryBytes` is what each query's
  * tasks and buffered output pages hold there
  */
final case class WorkerLoad(
    heapUsedBytes: Long = 0,
    heapMaxBytes: Long = 0,
    exchangeBytes: Long = 0,
    spilledBytes: Long = 0,
    queryBytes: Map[String, Long] = Map.empty
):
  /** Whether queries hold more than a process can keep beside what the engine doesn't count */
  def isShortOfMemory: Boolean =
    heapMaxBytes > 0 && queryBytes.values.sum > heapMaxBytes * WorkerLoad.QueryShareOfHeap

object WorkerLoad:
  // As a server's default memory pool
  final val QueryShareOfHeap = 0.7

private[distributed] object ClusterProgress:
  /** Summarize a stage from its tasks; `queued`: its tasks were given to the queue */
  def stage(
      id: Int,
      label: String,
      inputs: Seq[Int],
      queued: Boolean,
      tasks: IndexedSeq[ClusterTask]
  ): ClusterStage =
    import ClusterTaskStatus.*
    val done    = tasks.filter(_.status == FINISHED)
    val running = tasks.count(_.status == RUNNING)
    val status  =
      if queued && done.size == tasks.size then
        FINISHED
      else if !queued then
        PLANNED
      else if running > 0 || done.nonEmpty then
        RUNNING
      else
        QUEUED
    ClusterStage(
      id,
      label,
      inputs,
      status,
      tasks = tasks.size,
      queuedTasks = tasks.count(_.status == QUEUED),
      runningTasks = running,
      finishedTasks = done.size,
      retries = tasks.map(t => math.max(t.attempts - 1, 0)).sum,
      outputRows = done.map(_.outputRows).sum,
      outputBytes = done.map(_.outputBytes).sum,
      medianTaskMillis = QueryTimings.median(done.map(_.runMillis)),
      maxTaskMillis = done.map(_.runMillis).maxOption.getOrElse(0L),
      medianInputBytes = QueryTimings.median(done.map(_.inputBytes)),
      maxInputBytes = done.map(_.inputBytes).maxOption.getOrElse(0L),
      notableTasks = tasks
        .filter(_.attempts > 0)
        .sortBy(t => (t.attempts <= 1, t.status != RUNNING, -t.runMillis, t.task))
        .take(ClusterStage.MaxNotableTasks)
    )

  end stage

end ClusterProgress
