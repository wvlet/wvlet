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

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.SpooledResult
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.vector.*

import java.io.File

/**
  * The coordinator of a cluster whose workers run in other processes: a [[ClusterCoordinator]]
  * served over HTTP on `host:port` ([[CoordinatorServer]]), reading results from workers through
  * [[HttpPageTransport]]. Workers join with [[HttpClusterWorker]], sending the same `token`. A
  * query with a stage that can't leave this process ([[ClusterPlan.processBound]]) runs on the
  * local engine instead.
  */
class HttpCluster(
    engine: WvletEngine,
    val options: ClusterOptions,
    host: String,
    port: Int,
    token: ClusterToken,
    tls: Option[ClusterTls] = None
) extends QueryCluster
    with AutoCloseable:
  private val transport = HttpPageTransport(token, options.heartbeatMillis * 10, tls)
  val coordinator       = ClusterCoordinator(engine, options, transport)
  private val server    = CoordinatorServer(coordinator, host, port, token, tls)

  /** The port the coordinator listens on */
  def boundPort: Int = server.boundPort

  def stats: ClusterStats = coordinator.stats

  override def threads: Int =
    if options.liveSizing then
      coordinator.reachableThreads
    else
      super.threads

  def optimizer: wvlet.lang.engine.plan.OptimizerOptions = engine.optimizer

  def prepare(plan: RuntimePlan): ClusterPlan = coordinator.prepare(plan)

  override def accepts(plan: ClusterPlan): Boolean = plan.processBound.isEmpty

  def run(plan: ClusterPlan, cancel: ClusterCancel): SpooledResult = coordinator.run(plan, cancel)

  def write(plan: ClusterPlan, write: ClusterWrite, cancel: ClusterCancel): Unit = coordinator
    .write(plan, write, cancel)

  override def resumed(query: String): Option[WritingOperator] = Some(ResumedOp(coordinator, query))

  override def durableLocation: Option[String] = options.exchangeStore.map(_.root.toString)

  override def isGone(query: String): Boolean = options
    .exchangeStore
    .exists(!_.serverRecords.all().exists(_._1.query == query))

  def close(): Unit =
    coordinator.close()
    server.close()

end HttpCluster

/**
  * A worker process's side of an [[HttpCluster]]: a [[ClusterWorker]] that leases tasks from the
  * coordinator at `coordinatorUri`, serves its pages on `host:port` ([[WorkerServer]]) as
  * `advertisedHost`, and spills pages that consumers don't take in time under `spoolDir`
  */
class HttpClusterWorker(
    id: String,
    engine: WvletEngine,
    coordinatorUri: String,
    host: String,
    port: Int,
    advertisedHost: String,
    token: ClusterToken,
    options: ClusterOptions,
    spoolDir: Option[File],
    tls: Option[ClusterTls] = None
) extends AutoCloseable:
  if ClusterTls.isHttps(coordinatorUri) != tls.isDefined then
    throw StatusCode
      .INVALID_ARGUMENT
      .newException(
        if tls.isDefined then
          s"This worker has a TLS certificate, but its coordinator isn't an https URL: ${coordinatorUri}"
        else
          s"A worker of ${coordinatorUri} needs a certificate of its own: set ${ClusterTlsConfig
              .CertEnv} and ${ClusterTlsConfig.KeyEnv}"
      )

  @volatile
  private var worker: ClusterWorker = null

  private val pollMillis = options.heartbeatMillis * 10
  // Until the worker exists, every attempt is one it hasn't started yet
  private def outputs(a: AttemptId): Either[Boolean, AttemptOutput] =
    Option(worker).fold(Left(false))(_.output(a))

  private val server = WorkerServer(
    outputs,
    host,
    port,
    token,
    pollMillis,
    ready = () => Option(worker).exists(_.isConnected),
    metrics = () => Option(worker).fold(OpenMetrics().result)(_.metrics),
    tls = tls
  )

  val info: WorkerInfo =
    val scheme =
      if tls.isDefined then
        "https"
      else
        "http"
    WorkerInfo(id, s"${scheme}://${advertisedHost}:${server.boundPort}")

  private def localPages(http: PageTransport): PageTransport =
    if engine.optimizer.isEnabled(Optimization.DistributedLocalPageReads) then
      (w: WorkerInfo, task: ProducerTask, attempt: Int, consumer: String) =>
        if w.id == id then
          PageTransport.direct(
            outputs,
            AttemptId(task.query, task.stage, task.task, attempt),
            consumer,
            pollMillis,
            math.min(pollMillis, 100L)
          )
        else
          http.fetcher(w, task, attempt, consumer)
    else
      http

  try
    worker = ClusterWorker(
      info,
      engine,
      HttpCoordinatorClient(
        coordinatorUri,
        token,
        tls = tls,
        writesLarge = engine.optimizer.isEnabled(Optimization.DistributedLargeRequestWrites),
        packsBlooms = engine.optimizer.isEnabled(Optimization.DistributedPackedBlooms)
      ),
      localPages(
        HttpPageTransport(
          token,
          pollMillis,
          tls,
          blocking = engine.optimizer.isEnabled(Optimization.DistributedBlockingPageReads)
        )
      ),
      options,
      spoolDir
    )
    worker.start()
  catch
    case e: Throwable =>
      server.close()
      throw e

  /** Whether the coordinator answers its heartbeats */
  def isConnected: Boolean = worker.isConnected

  /** Page bytes spilled because consumers didn't take them in time */
  def spilledBytes: Long = worker.spilledBytes.get()

  /** Task attempts running here or holding output (for tests) */
  def liveAttempts: Int = worker.liveAttempts

  /** Call `f` on the task thread as each attempt starts (for tests) */
  def setOnTaskStart(f: AttemptId => Unit): Unit = worker.onTaskStart = f

  private[distributed] def setOnFilesWritten(f: (AttemptId, Seq[WrittenFile]) => Unit): Unit =
    worker.onFilesWritten = f

  /** Leave the cluster without disturbing its queries ([[ClusterWorker.drain]]) */
  def drain(timeoutMillis: Long): Boolean = worker.drain(timeoutMillis)

  /** Call `f` when the coordinator had this worker leave ([[ClusterCoordinator.retire]]) */
  def setOnReleased(f: () => Unit): Unit = worker.onReleased = f

  /** Stop leasing and serving, as if the process died (for tests) */
  def kill(): Unit =
    worker.kill()
    server.close()

  def close(): Unit = kill()

end HttpClusterWorker
