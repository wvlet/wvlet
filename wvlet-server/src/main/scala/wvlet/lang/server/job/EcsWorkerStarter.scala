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

import wvlet.lang.engine.distributed.ClusterOptions
import wvlet.lang.engine.distributed.StartedWorker
import wvlet.lang.engine.distributed.WorkerStarter
import wvlet.lang.server.auth.ApiKeyAuthenticator
import wvlet.lang.server.job.AwsJsonApi.*
import wvlet.uni.cloud.AwsCredentialsProvider
import wvlet.uni.log.LogSupport

import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/**
  * Starts each cluster worker in a container of its own on AWS ECS.
  *
  *   - A worker that the cluster releases ends by itself, and its container with it. The `StopTask`
  *     that follows a release, a failure, or the stop of the server makes sure of it.
  *   - The requests show the coordinator's URL and the worker's id to whoever may describe the
  *     containers, and never the cluster token: the task definition has it as a secret.
  *   - `startedBy` names the coordinator's URL. The starter stops containers with it that it
  *     doesn't know, which a server before this one left behind, and never any other.
  *
  * @param pauseMillis
  *   the first pause between repeated calls
  * @param lookMillis
  *   how often to ask ECS about the containers
  * @param sweepMillis
  *   how often to look for those that nobody knows
  */
class EcsWorkerStarter(
    config: EcsWorkerConfig,
    credentials: AwsCredentialsProvider = AwsCredentialsProvider.default,
    pauseMillis: Long = 1_000,
    lookMillis: Long = 5_000,
    sweepMillis: Long = 300_000
) extends WorkerStarter
    with LogSupport:
  import EcsWorkerStarter.*

  val threads: Int = config.cpus
  val slots: Int   = ClusterOptions.sizedSlots(threads)

  // 18 to 24 seconds on Fargate
  override def startMillis: Long = 21000

  private val api       = EcsApi(config.ecs, credentials, pauseMillis)
  private val startedBy = startedByOf(config.ecs.server)

  private final class Worker(val id: String) extends StartedWorker:
    // Guarded by this object. None until ECS named the container
    private var arn      = Option.empty[String]
    private var ended    = Option.empty[String]
    private var isWanted = true
    // Since when ECS may show the container
    private var since = nowMillis

    def isAlive: Boolean = synchronized(ended.isEmpty)

    def describe: String = synchronized {
      val state = ended.getOrElse("ECS hasn't told why yet")
      s"${state}${arn.fold("")(a => s" (ECS task ${a})")}"
    }

    def running: Option[String] = synchronized(arn.filter(_ => ended.isEmpty))
    def isUnseen: Boolean       = synchronized(nowMillis - since < UnseenMillis)

    def end(why: String): Unit = synchronized {
      if ended.isEmpty then
        ended = Some(why)
    }

    def launch(): Unit =
      try
        val name       = api.start(UUID.randomUUID().toString, startedBy, arguments(config, id))
        val isUnwanted = synchronized {
          arn = Some(name)
          since = nowMillis
          !isWanted
        }
        if isUnwanted then
          api.stop(name, NotNeeded)
      catch
        case NonFatal(e) =>
          end(e.getMessage)
          e match
            case s: EcsStartException if s.isUnsure =>
              // It may run after all. ECS shows it after a while
              sweepBy(nowMillis + lookMillis * 3)
            case _ =>

    // Without a name yet, `launch` stops it
    def stop(): Unit =
      // So that the sweep repeats it if it fails
      workers.remove(id)
      val name = synchronized {
        isWanted = false
        arn.filter(_ => ended.isEmpty)
      }
      name.foreach(api.stop(_, NotNeeded))

  end Worker

  // Those that the scaler may need, by id
  private val workers = ConcurrentHashMap[String, Worker]()

  // A server that starts may have left some before
  private val nextSweep = AtomicLong(nowMillis)

  private def sweepBy(millis: Long): Unit = nextSweep.accumulateAndGet(millis, _ min _)

  private val calls = Executors.newFixedThreadPool(
    ConcurrentStarts,
    Thread.ofPlatform().daemon().name("wvlet-ecs-start-", 0).factory()
  )

  private val watcher = Executors.newSingleThreadScheduledExecutor(
    Thread.ofPlatform().daemon().name("wvlet-ecs-workers").factory()
  )

  watcher.scheduleWithFixedDelay(() => look(), 0, lookMillis, TimeUnit.MILLISECONDS)

  def start(id: String): StartedWorker =
    val w = Worker(id)
    workers.put(id, w)
    try
      calls.execute(() => w.launch())
    catch
      case _: RejectedExecutionException =>
        w.end("the server is stopping")
    w

  private def look(): Unit =
    try
      workers.values.removeIf(!_.isAlive)
      workers
        .values
        .asScala
        .toSeq
        .flatMap(w => w.running.map(_ -> w))
        .grouped(EcsApi.MaxDescribed)
        .foreach(page => check(page.toMap))
      val now = nowMillis
      if now >= nextSweep.get() then
        // First, as a start that fails meanwhile may ask for an earlier one
        nextSweep.set(now + sweepMillis)
        try
          sweep()
        catch
          case NonFatal(e) =>
            sweepBy(now)
            throw e
    catch
      case NonFatal(e) =>
        // It says nothing about the containers
        warn(s"Could not ask ECS about the cluster workers: ${e.getMessage}")

  private def check(byArn: Map[String, Worker]): Unit =
    val answer = api.describe(byArn.keys.toSeq)
    for
      t   <- answer.objects("tasks")
      arn <- t.string("taskArn")
      w   <- byArn.get(arn)
      if api.hasEnded(t)
    do
      w.end(api.reasonOf(t))
    for
      f <- answer.objects("failures")
      w <- f.string("arn").flatMap(byArn.get)
      // ECS may not show a container right after its start
      if f.string("reason").contains("MISSING") && !w.isUnseen
    do
      w.end("ECS doesn't know its container any more")

  private def sweep(): Unit =
    for
      page <- api.startedFor(startedBy).grouped(EcsApi.MaxDescribed)
      task <- api.describe(page).objects("tasks")
      arn  <- task.string("taskArn")
      id = idOf(api.commandOf(task))
      if !api.hasEnded(task) && !id.exists(workers.containsKey)
    do
      warn(s"Stopping cluster worker ${id.getOrElse("without id")}, which this server doesn't need")
      // The next sweep repeats what fails
      api.stop(arn, NotNeeded)

  /** Call it after each worker was stopped. Waits a while for starts that are on their way */
  override def close(): Unit =
    watcher.shutdownNow()
    calls.shutdown()
    if !calls.awaitTermination(CloseSeconds, TimeUnit.SECONDS) then
      warn("Some cluster workers may still start on ECS. They end by themselves")
      calls.shutdownNow()
    watcher.awaitTermination(CloseSeconds, TimeUnit.SECONDS)
    api.close()

end EcsWorkerStarter

object EcsWorkerStarter:
  private val NotNeeded = "The wvlet server doesn't need this worker"

  private val ConcurrentStarts = 4

  private val UnseenMillis = 120_000L

  private val CloseSeconds = 20L

  /** How long a worker stays without an answer of its coordinator, as when the server is gone */
  private val SilenceSeconds = 300

  private def nowMillis: Long = System.nanoTime() / 1_000_000L

  // At most 128 letters, digits, '-', '_', and '/'
  private[job] def startedByOf(coordinator: String): String =
    s"wvlet-worker/${ApiKeyAuthenticator.sha256Hex(coordinator).take(32)}"

  private def idOf(command: Seq[String]): Option[String] = command.dropWhile(_ != "--id").lift(1)

  /** The arguments of `wvlet`, which the image runs. Anyone may see them */
  private[server] def arguments(config: EcsWorkerConfig, id: String): Seq[String] = Seq(
    "cluster",
    "worker",
    "--coordinator",
    config.ecs.server,
    "--id",
    id,
    "--port",
    config.port.toString,
    "--slots",
    ClusterOptions.sizedSlots(config.cpus).toString,
    "--drain-seconds",
    config.drainSeconds.toString,
    "--max-silence-seconds",
    SilenceSeconds.toString
  )

end EcsWorkerStarter
