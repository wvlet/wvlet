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

import wvlet.lang.api.v1.frontend.ClusterTaskSpan
import wvlet.lang.engine.SpooledResult
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.exec.SpillCompat
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.vector.*

/**
  * An in-process cluster (milestone D3 of `design/distributed.md`): a [[ClusterCoordinator]] and
  * `options.workers` [[ClusterWorker]]s in this process, which call the coordinator directly and
  * fetch pages from each other's buffers without copying them over a network.
  *
  * `engine` gives the optimizer toggles of the cut and of the workers' engines.
  */
class LocalCluster(engine: WvletEngine, clusterOptions: ClusterOptions = ClusterOptions())
    extends QueryCluster
    with AutoCloseable:

  private val transport: PageTransport =
    new PageTransport:
      private def workerOf(w: WorkerInfo) = workers(w.id.stripPrefix("w").toInt)

      def fetcher(
          worker: WorkerInfo,
          task: ProducerTask,
          attempt: Int,
          consumer: String
      ): PageFetcher = PageTransport.direct(
        workerOf(worker).output,
        AttemptId(task.query, task.stage, task.task, attempt),
        consumer,
        options.heartbeatMillis,
        1
      )

      override def probe(worker: WorkerInfo): WorkerProbe =
        if workerOf(worker).isAlive then
          WorkerProbe.Reachable
        else
          WorkerProbe.Refused

  val coordinator = ClusterCoordinator(engine, clusterOptions, transport)

  /** The options with slots, tasks, and buckets resolved */
  def options: ClusterOptions = coordinator.options

  // With distributed_exchange_spill, the workers' spools: a folder under the engine's spill folder
  private val spoolRoot: Option[java.io.File] =
    Option.when(engine.optimizer.isEnabled(Optimization.DistributedExchangeSpill)) {
      val base = java.io.File(engine.spillDirectory.getOrElse(SpillCompat.defaultDirectory))
      base.mkdirs()
      java.nio.file.Files.createTempDirectory(base.toPath, "wvlet-exchange-").toFile
    }

  private val workers =
    IndexedSeq.tabulate(options.workers) { i =>
      ClusterWorker(
        WorkerInfo(s"w${i}", s"local/w${i}"),
        engine.noAccelerator(),
        coordinator,
        transport,
        options,
        spoolRoot.map(java.io.File(_, s"w${i}")),
        // Workers in one process share its memory
        memoryShare = 1.0 / options.workers
      )
    }

  workers.foreach(_.start())

  def stats: ClusterStats = coordinator.stats

  def optimizer: OptimizerOptions = engine.optimizer

  // Workers without pools of their own share the process's
  override def threads: Int =
    options.workerThreads.fold(TaskRunner.default.parallelism)(_ * options.workers)

  /**
    * The coordinator's counters, the exchange store's requests under `durable`, and the workers'
    * summed; `exchange_peak_bytes` is the sum of each worker's peak, an upper bound of the
    * cluster's
    */
  override def counters: Seq[(String, Long)] =
    coordinator.stats.counters ++ options.exchangeStore.toSeq.flatMap(_.requests.counters) ++
      workers
        .map(_.stats.counters)
        .reduceOption((a, b) =>
          a.zip(b)
            .map { case ((k, x), (_, y)) =>
              k -> (x + y)
            }
        )
        .getOrElse(Nil)

  /** Reset the workers' peaks of exchange memory, to measure the next queries' */
  def resetPeaks(): Unit = workers.foreach(_.stats.exchangePeakBytes.set(0))

  def prepare(plan: RuntimePlan): ClusterPlan = coordinator.prepare(plan)

  def run(plan: ClusterPlan, cancel: ClusterCancel): SpooledResult = coordinator.run(plan, cancel)

  def write(plan: ClusterPlan, write: ClusterWrite, cancel: ClusterCancel): Unit = coordinator
    .write(plan, write, cancel)

  override def resumed(query: String): Option[WritingOperator] = Some(ResumedOp(coordinator, query))

  override def exchangeStore: Option[ExchangeStore] = options.exchangeStore

  /**
    * Stop the coordinator and every worker as if the process died: a `durable` query's objects stay
    * for another cluster to [[ClusterCoordinator.resume]] (for tests)
    */
  def crash(): Unit =
    workers.foreach(_.kill())
    coordinator.crash()

  /** Stop worker `i`'s heartbeats and task threads, as if its process died (for tests) */
  def killWorker(i: Int): Unit = workers(i).kill()

  /** Call `f(stage, task, attempt, worker)` on the task thread as each task attempt starts */
  def setOnTaskStart(f: (Int, Int, Int, Int) => Unit): Unit = workers
    .zipWithIndex
    .foreach((w, i) => w.onTaskStart = a => f(a.stage, a.task, a.attempt, i))

  /** Call `f(attempt, worker)` on the task thread as each task attempt starts */
  def setOnAttemptStart(f: (AttemptId, Int) => Unit): Unit = workers
    .zipWithIndex
    .foreach((w, i) => w.onTaskStart = a => f(a, i))

  /** The task attempts that ran between two times ([[ClusterCoordinator.taskSpans]]) */
  def taskSpans(fromMillis: Long, toMillis: Long): IndexedSeq[ClusterTaskSpan] = coordinator
    .taskSpans(fromMillis, toMillis)

  /** Task attempts running or holding output on any worker (for tests) */
  def liveAttempts: Int = workers.map(_.liveAttempts).sum

  /** Task attempts whose threads may still write, also after [[crash]] (for tests) */
  private[distributed] def runningTasks: Int = workers.map(_.runningTasks).sum

  /** Files in the workers' spools (for tests) */
  def spoolFiles: Int =
    spoolRoot.fold(0) { root =>
      val files = java.nio.file.Files.walk(root.toPath)
      try files.filter(java.nio.file.Files.isRegularFile(_)).count().toInt
      finally files.close()
    }

  /** The page bytes each worker spilled to its spool */
  def spilledBytes: Seq[Long] = workers.map(_.spilledBytes.get())

  def close(): Unit =
    coordinator.close()
    workers.foreach(_.close())
    spoolRoot.foreach(LocalCluster.deleteTree)

end LocalCluster

object LocalCluster:
  private def deleteTree(f: java.io.File): Unit =
    Option(f.listFiles()).foreach(_.foreach(deleteTree))
    f.delete()
