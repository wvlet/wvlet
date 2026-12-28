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
package wvlet.lang.server

import wvlet.lang.api.StatusCode
import wvlet.lang.api.v1.frontend.WorkerCluster
import wvlet.lang.compiler.QueryPlacement
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ObjectDatabase
import wvlet.lang.engine.distributed.ClusterAccelerator
import wvlet.lang.engine.distributed.ClusterOptions
import wvlet.lang.engine.distributed.ClusterTls
import wvlet.lang.engine.distributed.ClusterTlsConfig
import wvlet.lang.engine.distributed.ClusterToken
import wvlet.lang.engine.distributed.ClusterWorkerConfig
import wvlet.lang.engine.distributed.ExchangeStore
import wvlet.lang.engine.distributed.ExecutionMode
import wvlet.lang.engine.distributed.HttpCluster
import wvlet.lang.engine.distributed.LocalWorkerStarter
import wvlet.lang.engine.distributed.ModeLearning
import wvlet.lang.engine.distributed.ModeOptions
import wvlet.lang.engine.distributed.ScalerTimes
import wvlet.lang.engine.distributed.ScalingPolicy
import wvlet.lang.engine.distributed.WaitingJobs
import wvlet.lang.engine.distributed.WorkerScaler
import wvlet.lang.engine.distributed.WorkerStarter
import wvlet.lang.server.job.EcsWorkerConfig
import wvlet.lang.server.job.EcsWorkerStarter
import wvlet.lang.server.job.JobResource
import wvlet.lang.server.job.QueueConfig
import wvlet.lang.server.job.QueueTarget
import wvlet.uni.cloud.AwsCredentialsProvider
import wvlet.uni.log.LogSupport

import java.io.File
import java.net.InetAddress

import scala.concurrent.duration.FiniteDuration

/**
  * The workers that a server starts and stops by itself.
  *
  * @param dir
  *   the folder of the logs and spools of workers on this host
  * @param heapBytes
  *   the heap of each; None for its part of half the machine's memory
  * @param starter
  *   what starts them, for the port that the cluster listens on; None for processes on this host
  */
case class ServerWorkersConfig(
    policy: ScalingPolicy,
    dir: String,
    heapBytes: Option[Long] = None,
    starter: Option[Int => WorkerStarter] = None,
    times: ScalerTimes = ScalerTimes()
):
  def withPolicy(p: ScalingPolicy): ServerWorkersConfig         = copy(policy = p)
  def withDir(dir: String): ServerWorkersConfig                 = copy(dir = dir)
  def withHeapBytes(n: Long): ServerWorkersConfig               = copy(heapBytes = Some(n))
  def noHeapBytes(): ServerWorkersConfig                        = copy(heapBytes = None)
  def withStarter(f: Int => WorkerStarter): ServerWorkersConfig = copy(starter = Some(f))
  def noStarter(): ServerWorkersConfig                          = copy(starter = None)
  def withTimes(t: ScalerTimes): ServerWorkersConfig            = copy(times = t)

  /** Start them as containers on AWS ECS */
  def withEcs(
      c: EcsWorkerConfig,
      credentials: AwsCredentialsProvider = AwsCredentialsProvider.default
  ): ServerWorkersConfig = withStarter(_ => EcsWorkerStarter(c, credentials)).withTimes(
    times.withStartTimeoutMillis(c.launchSeconds * 1000L)
  )

end ServerWorkersConfig

/**
  * The cluster a server coordinates.
  *
  * @param token
  *   The secret workers and the coordinator send each other
  * @param tls
  *   The certificate files to encrypt the cluster's connections with; None for plain HTTP
  * @param mode
  *   Where wvlet-engine queries run; None chooses for each query by its input size
  * @param exchange
  *   A folder of an object store. With it, a query expected to run for `durableAfter` or longer
  *   keeps the output of its finished tasks there, so that it goes on after a worker is lost
  * @param durableAfter
  *   None for the engine's limit, [[ModeOptions.durableMillis]]. Only tests set it
  * @param workers
  *   The workers this server starts and stops; None if operators do
  * @param modes
  *   How the choice without a `mode` is made. Only tests change its estimates
  */
case class ServerClusterConfig(
    host: String,
    port: Int,
    token: ClusterToken,
    mode: Option[ExecutionMode] = None,
    options: ClusterOptions = ClusterOptions().withLiveSizing(true),
    tls: Option[ClusterTlsConfig] = None,
    exchange: Option[ObjectDatabase] = None,
    durableAfter: Option[FiniteDuration] = None,
    workers: Option[ServerWorkersConfig] = None,
    modes: ModeOptions = ModeOptions()
):
  def withHost(host: String): ServerClusterConfig               = copy(host = host)
  def withPort(port: Int): ServerClusterConfig                  = copy(port = port)
  def withToken(token: ClusterToken): ServerClusterConfig       = copy(token = token)
  def withMode(mode: ExecutionMode): ServerClusterConfig        = copy(mode = Some(mode))
  def noMode(): ServerClusterConfig                             = copy(mode = None)
  def withModes(m: ModeOptions): ServerClusterConfig            = copy(modes = m)
  def withOptions(options: ClusterOptions): ServerClusterConfig = copy(options = options)

  def withTls(tls: ClusterTlsConfig): ServerClusterConfig = copy(tls = Some(tls))
  def noTls(): ServerClusterConfig                        = copy(tls = None)

  def withExchange(d: ObjectDatabase): ServerClusterConfig     = copy(exchange = Some(d))
  def noExchange(): ServerClusterConfig                        = copy(exchange = None)
  def withDurableAfter(d: FiniteDuration): ServerClusterConfig = copy(durableAfter = Some(d))
  def noDurableAfter(): ServerClusterConfig                    = copy(durableAfter = None)

  def withWorkers(w: ServerWorkersConfig): ServerClusterConfig = copy(workers = Some(w))
  def noWorkers(): ServerClusterConfig                         = copy(workers = None)

  /** Where queries run, and from what expected time on they are durable */
  def modeOptions: ModeOptions =
    val m = mode.fold(modes)(modes.withMode)
    durableAfter.fold(m)(d => m.withDurableMillis(d.toMillis.toDouble))

  /** Limits of the memory queries hold on the workers ([[ClusterOptions]]); None for no limit */
  def withMemoryLimits(
      maxQueryMemory: Option[Long],
      lowMemoryKillerDelay: Option[FiniteDuration]
  ): ServerClusterConfig = withOptions(
    options.copy(
      queryMemoryBytes = maxQueryMemory,
      lowMemoryKillMillis = lowMemoryKillerDelay.map(_.toMillis)
    )
  )

  override def toString: String = s"ServerClusterConfig(${host}:${port}, mode: ${mode})"

end ServerClusterConfig

object ServerClusterConfig:
  /** The name of a mode as in `clusterMode` */
  def modeName(mode: ExecutionMode): String =
    mode match
      case ExecutionMode.Distributed =>
        "cluster"
      case other =>
        other.toString.toLowerCase

  /** Parse `clusterMode`; None for `auto` */
  def parseMode(s: String): Option[ExecutionMode] =
    val placement = QueryPlacement
      .of(s)
      .getOrElse {
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Invalid clusterMode: ${s} (use auto, local, or cluster)")
      }
    ModeOptions().withPlacement(placement).mode

  /** Parse `clusterLearning` */
  def parseLearning(s: String): ModeLearning = ModeLearning
    .values
    .find(_.toString.equalsIgnoreCase(s))
    .getOrElse {
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Invalid clusterLearning: ${s} (use on, off, or trials)")
    }

object ServerCluster:
  /** Whether only processes on this host reach `host` */
  def isLoopback(host: String): Boolean = InetAddress.getByName(host).isLoopbackAddress

/**
  * Hosts the coordinator that `wvlet cluster worker` processes join. Does nothing without a config
  */
class ServerCluster(config: Option[ServerClusterConfig]) extends AutoCloseable with LogSupport:
  // Written under this object's lock. Read without it, as job admission does under a lock of its own
  @volatile
  private var running: Option[(HttpCluster, ClusterAccelerator)] = None

  @volatile
  private var scaler: Option[WorkerScaler] = None

  @volatile
  private var waiting: () => WaitingJobs = () => WaitingJobs()

  /** Tell the cluster which jobs wait for its workers, so that it starts some */
  def watchWaiting(jobs: () => WaitingJobs): Unit = waiting = jobs

  // Workers on this host reach the cluster at the address it listens on
  private def localWorkers(
      c: ServerClusterConfig,
      w: ServerWorkersConfig,
      scheme: String,
      port: Int
  ): WorkerStarter =
    val address    = InetAddress.getByName(c.host)
    val isLoopback = address.isLoopbackAddress
    val host       =
      if address.isAnyLocalAddress then
        ClusterWorkerConfig.localHostName
      else if c.host.contains(":") then
        s"[${c.host}]"
      else
        c.host
    val base   = ClusterWorkerConfig(s"${scheme}://${host}:${port}").withHost(c.host)
    val config =
      if isLoopback then
        base.withAdvertisedHost(host)
      else
        base
    LocalWorkerStarter(config, c.token, File(w.dir), w.policy.maxWorkers, w.heapBytes)

  def start(): Unit = synchronized {
    if running.isEmpty then
      config.foreach { c =>
        val exchange = c.exchange.map(ExchangeStore.open)
        exchange.foreach(_.check("This server"))
        val cluster = HttpCluster(
          WvletEngine(),
          exchange.fold(c.options)(c.options.withExchangeStore(_).withStageByStage(true)),
          c.host,
          c.port,
          c.token,
          c.tls.map(ClusterTls(_))
        )
        val accelerator = ClusterAccelerator(cluster, c.modeOptions)
        running = Some((cluster, accelerator))
        val scheme =
          if c.tls.isDefined then
            "https"
          else
            "http"
        info(s"Cluster workers join at ${scheme}://${c.host}:${cluster.boundPort}")
        scaler = c
          .workers
          .map { w =>
            val port    = cluster.boundPort
            val starter = w.starter.fold(localWorkers(c, w, scheme, port))(_(port))
            info(
              s"The server keeps ${w.policy.minWorkers} to ${w
                  .policy
                  .maxWorkers} workers of ${starter.slots} slots, as its queries need them"
            )
            WorkerScaler(cluster.coordinator, w.policy, starter, () => waiting(), w.times)
          }
        exchange.foreach(e =>
          info(
            f"Queries expected to run for ${c.modeOptions.durableMillis /
                1000}%.0f s or longer keep " + s"their exchanges under ${e.root}"
          )
        )
      }
  }

  /** `queues`, unless one of them sends its jobs to a cluster that this server doesn't have */
  def checked(queues: QueueConfig): QueueConfig =
    queues
      .targets
      .collectFirst {
        case (queue, QueueTarget.Placement(QueryPlacement.Cluster)) if config.isEmpty =>
          queue
      }
      .foreach { queue =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"The target of queue '${queue}' is the cluster, but this server has none: start it " +
              "with --cluster-port"
          )
      }
    queues

  /** The running cluster */
  def cluster: Option[HttpCluster] = running.map(_._1)

  /** Whether queries of this server may be durable */
  def hasExchange: Boolean = config.exists(_.exchange.isDefined)

  /** The workers and tasks of the running cluster */
  def status: Option[WorkerCluster] = cluster.map(
    _.coordinator
      .status(config.flatMap(_.mode).fold("auto")(ServerClusterConfig.modeName))
      .copy(scaling = scaler.map(_.status))
  )

  /** What the workers lack for another job of the cluster, each with the reason to show for it */
  def shortage: Map[JobResource, String] =
    val coordinator = cluster.map(_.coordinator)
    if config.isEmpty then
      Map.empty
    // One that hasn't started yet has no worker either
    else if coordinator.forall(_.liveWorkers == 0) then
      config.flatMap(_.workers) match
        // Its jobs start, and fail with the reason
        case Some(_) if scaler.exists(_.failure.isDefined) =>
          Map.empty
        case Some(_) =>
          Map(JobResource.Workers -> "a cluster worker is starting")
        case None =>
          Map(JobResource.Workers -> "the cluster has no live worker")
    else if coordinator.exists(_.isShortOfMemory) then
      Map(JobResource.WorkerMemory -> "the cluster's workers are short of memory")
    else
      Map.empty

  /** What engine sessions offer their queries to; starts the cluster */
  def accelerator: Option[ClusterAccelerator] = synchronized {
    start()
    running.map(_._2)
  }

  override def close(): Unit = synchronized {
    // First, so that no query starts over as its workers end
    running.foreach(_._1.close())
    scaler.foreach(_.close())
    scaler = None
    running = None
  }

end ServerCluster
