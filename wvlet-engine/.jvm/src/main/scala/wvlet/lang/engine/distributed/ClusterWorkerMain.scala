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
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.log.LogSupport

import sun.misc.Signal

import java.io.File
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicBoolean

/**
  * How to start a worker process (`wvlet cluster worker`, or [[ClusterWorkerMain]]): the
  * coordinator's URL, where to listen and the host name other processes reach it by, task slots,
  * and the spool directory. The cluster token comes from the environment
  * ([[ClusterToken.fromEnv]]), so it never appears in a process list. `haltOnTask`
  * (`<stage>.<task>`) makes the process exit as the first attempt of that task starts, or with
  * `<stage>.<task>:written` once it has written its files and before it reports them: a fault
  * injection for tests.
  */
final case class ClusterWorkerConfig(
    coordinator: String,
    // Unset: decided by the worker process on its own host (<host>-<pid>, its host name, its CPUs)
    id: Option[String] = None,
    host: String = "0.0.0.0",
    port: Int = 0,
    advertisedHost: Option[String] = None,
    slots: Option[Int] = None,
    spoolDir: Option[String] = None,
    heartbeatMillis: Long = ClusterOptions().heartbeatMillis,
    // How long a stopping worker may take to finish its tasks and hand over their output
    drainMillis: Long = 300_000,
    // How long to go on without an answer of the coordinator. Unset: forever
    maxSilenceMillis: Option[Long] = None,
    haltOnTask: Option[String] = None
):
  def withId(id: String): ClusterWorkerConfig                = copy(id = Some(id))
  def noId(): ClusterWorkerConfig                            = copy(id = None)
  def withHost(host: String): ClusterWorkerConfig            = copy(host = host)
  def withPort(port: Int): ClusterWorkerConfig               = copy(port = port)
  def withAdvertisedHost(host: String): ClusterWorkerConfig  = copy(advertisedHost = Some(host))
  def noAdvertisedHost(): ClusterWorkerConfig                = copy(advertisedHost = None)
  def withSlots(n: Int): ClusterWorkerConfig                 = copy(slots = Some(n))
  def noSlots(): ClusterWorkerConfig                         = copy(slots = None)
  def withSpoolDir(dir: String): ClusterWorkerConfig         = copy(spoolDir = Some(dir))
  def noSpoolDir(): ClusterWorkerConfig                      = copy(spoolDir = None)
  def withHeartbeatMillis(ms: Long): ClusterWorkerConfig     = copy(heartbeatMillis = ms)
  def withDrainMillis(ms: Long): ClusterWorkerConfig         = copy(drainMillis = ms)
  def withMaxSilenceMillis(ms: Long): ClusterWorkerConfig    = copy(maxSilenceMillis = Some(ms))
  def noMaxSilenceMillis(): ClusterWorkerConfig              = copy(maxSilenceMillis = None)
  def withHaltOnTask(stageTask: String): ClusterWorkerConfig = copy(haltOnTask = Some(stageTask))
  def noHaltOnTask(): ClusterWorkerConfig                    = copy(haltOnTask = None)

  /** The worker's id: the set one, or `<host>-<pid>` of this process */
  def resolvedId: String = id.getOrElse(ClusterWorkerConfig.defaultId)

  /** The command-line arguments of [[ClusterWorkerMain]] for this configuration */
  def args: Seq[String] =
    Seq("--coordinator", coordinator, "--host", host, "--port", port.toString) ++
      Seq(
        "--id"                 -> id,
        "--advertise"          -> advertisedHost,
        "--slots"              -> slots.map(_.toString),
        "--heartbeat-millis"   -> Some(heartbeatMillis.toString),
        "--drain-millis"       -> Some(drainMillis.toString),
        "--spool-dir"          -> spoolDir,
        "--max-silence-millis" -> maxSilenceMillis.map(_.toString),
        "--halt-on-task"       -> haltOnTask
      ).flatMap((k, v) => v.toSeq.flatMap(Seq(k, _)))

end ClusterWorkerConfig

object ClusterWorkerConfig:
  /** The flag that makes a worker read its token from stdin and exit when stdin closes */
  final val TokenFromStdin = "--token-from-stdin"

  def localHostName: String =
    try
      java.net.InetAddress.getLocalHost.getHostName
    catch
      case _: java.net.UnknownHostException =>
        "localhost"

  def defaultId: String = s"${localHostName}-${ProcessHandle.current().pid()}"

  /** Parse [[args]] */
  def parse(args: Seq[String]): ClusterWorkerConfig =
    def bad(msg: String): Nothing = throw StatusCode.INVALID_ARGUMENT.newException(msg)
    val kv                        =
      args
        .filter(_ != TokenFromStdin)
        .grouped(2)
        .map {
          case Seq(k, v) if k.startsWith("--") =>
            k.stripPrefix("--") -> v
          case other =>
            bad(s"Expected --<option> <value>: ${other.mkString(" ")}")
        }
        .toMap
    val coordinator = kv
      .get("coordinator")
      .filter(_.nonEmpty)
      .getOrElse(bad("--coordinator <url> is required"))
    val base = ClusterWorkerConfig(coordinator)
    kv.removed("coordinator")
      .foldLeft(base) { case (c, (k, v)) =>
        k match
          case "id" =>
            c.withId(v)
          case "host" =>
            c.withHost(v)
          case "port" =>
            c.withPort(v.toInt)
          case "advertise" =>
            c.withAdvertisedHost(v)
          case "slots" =>
            c.withSlots(v.toInt)
          case "spool-dir" =>
            c.withSpoolDir(v)
          case "heartbeat-millis" =>
            c.withHeartbeatMillis(v.toLong)
          case "drain-millis" =>
            c.withDrainMillis(v.toLong)
          case "max-silence-millis" =>
            c.withMaxSilenceMillis(v.toLong)
          case "halt-on-task" =>
            c.withHaltOnTask(v)
          case _ =>
            bad(s"Unknown option --${k}")
      }

  end parse

end ClusterWorkerConfig

/**
  * A worker process of an [[HttpCluster]]: joins the coordinator and runs tasks until it is
  * stopped. Prints `wvlet-worker <id> <url>` once it serves pages. SIGTERM and SIGINT drain it
  * ([[ClusterWorker.drain]]); a second one stops it at once.
  *
  * The token comes from the environment ([[ClusterToken.fromEnv]]), or with `--token-from-stdin`
  * from the first line of stdin; the process then exits when stdin closes (its launcher stopped, or
  * its ssh connection dropped).
  */
object ClusterWorkerMain extends LogSupport:
  def main(args: Array[String]): Unit =
    val config    = ClusterWorkerConfig.parse(args.toSeq)
    val fromStdin = args.contains(ClusterWorkerConfig.TokenFromStdin)
    val token     =
      if fromStdin then
        val in   = java.io.BufferedReader(java.io.InputStreamReader(System.in))
        val line = Option(in.readLine()).getOrElse("")
        // Exit once the launcher closes stdin
        val watcher = Thread(() => exitOnEof(in), "wvlet-worker-stdin")
        watcher.setDaemon(true)
        watcher.start()
        ClusterToken(line)
      else
        ClusterToken
          .fromEnv()
          .getOrElse {
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"Set the cluster token in ${ClusterToken.Env} or a file named by ${ClusterToken
                    .FileEnv}"
              )
          }
    WorkerHeap.keep()
    val spool  = newSpoolFolder(config.spoolDir)
    val worker =
      try
        start(config, token, spool, ClusterTlsConfig.fromEnv().map(ClusterTls(_)))
      catch
        case e: Throwable =>
          LocalWorkerStarter.delete(spool)
          throw e
    println(s"wvlet-worker ${worker.info.id} ${worker.info.address}")
    System.out.flush()
    sys.addShutdownHook {
      try worker.close()
      finally LocalWorkerStarter.delete(spool)
    }
    Seq("TERM", "INT").foreach(drainOn(_, worker, config))
    worker.setOnReleased { () =>
      if stopping.compareAndSet(false, true) then
        info(s"Worker ${worker.info.id} left the cluster, which needs fewer workers now")
        // Not on the heartbeat's thread, which the exit stops
        Thread(() => System.exit(0), "wvlet-worker-exit").start()
    }
    config.maxSilenceMillis.foreach(exitOnSilence(worker, _))
    Thread.currentThread().join()

  end main

  private val stopping = AtomicBoolean()

  // Shutdown hooks run all at once and delete the files running tasks spill to, so the drain comes
  // before the exit
  private def drainOn(
      signal: String,
      worker: HttpClusterWorker,
      config: ClusterWorkerConfig
  ): Unit = Signal.handle(
    Signal(signal),
    _ =>
      if !stopping.compareAndSet(false, true) then
        System.exit(1)
      val id = worker.info.id
      info(
        s"Worker ${id} is stopping: finishing its tasks for up to ${config.drainMillis /
            1000} s. Stop it again to exit at once"
      )
      if worker.drain(config.drainMillis) then
        info(s"Worker ${id} left the cluster")
        System.exit(0)
      else
        warn(s"Worker ${id} stopped before every query was done with it")
        System.exit(1)
  )

  // Nobody else ends a worker on another host whose server is gone
  private def exitOnSilence(worker: HttpClusterWorker, maxMillis: Long): Unit =
    val t = Thread(
      () =>
        var last = System.nanoTime()
        while (System.nanoTime() - last) / 1_000_000L <= maxMillis do
          Thread.sleep(math.min(1_000L, maxMillis))
          if worker.isConnected then
            last = System.nanoTime()
        // A drain has its own end
        if stopping.compareAndSet(false, true) then
          warn(
            s"Worker ${worker.info.id} ends: its coordinator hasn't answered for ${maxMillis /
                1000} s"
          )
          System.exit(1)
      ,
      "wvlet-worker-silence"
    )
    t.setDaemon(true)
    t.start()

  // Exit normally (the shutdown hook deletes the spools) once the launcher closes stdin
  private def exitOnEof(in: java.io.Reader): Unit =
    while in.read() >= 0 do
      (
    )
    System.exit(0)

  /**
    * Start a worker in this process. Without set slots, it takes the slots a coordinator plans for
    * (with `distributed_sized_tasks`, a slot per 2 threads), so no worker leases more than its
    * share of a stage's tasks
    */
  def start(
      config: ClusterWorkerConfig,
      token: ClusterToken,
      spool: File,
      tls: Option[ClusterTls]
  ): HttpClusterWorker =
    val id      = config.resolvedId
    val engine  = WvletEngine()
    val options = ClusterOptions()
      .withSlots(config.slots.getOrElse(defaultSlots(engine.optimizer)))
      .withHeartbeatMillis(config.heartbeatMillis)
    val worker = HttpClusterWorker(
      id,
      engine,
      config.coordinator,
      config.host,
      config.port,
      config
        .advertisedHost
        .orElse(EcsTaskAddress.find())
        .getOrElse(ClusterWorkerConfig.localHostName),
      token,
      options,
      Some(spool),
      tls
    )
    config
      .haltOnTask
      .foreach { t =>
        def haltAt(a: AttemptId, point: String, files: Seq[WrittenFile] = Nil): Unit =
          if s"${a.stage}.${a.task}${point}" == t && a.attempt == 1 then
            warn(s"Halting worker ${id} at task ${a} (--halt-on-task)")
            files.foreach(f => warn(s"Halted after writing ${f.path}"))
            Runtime.getRuntime.halt(3)
        worker.setOnTaskStart(haltAt(_, ""))
        worker.setOnFilesWritten(haltAt(_, ":written", _))
      }
    worker

  end start

  /**
    * A new folder in `parent`, or in the system's temporary folder, that only this user can read:
    * spilled pages hold rows of queries, and other users of the machine can guess a fixed name
    */
  private[distributed] def newSpoolFolder(parent: Option[String]): File =
    val dir = Path.of(parent.getOrElse(System.getProperty("java.io.tmpdir")))
    Files.createDirectories(dir)
    Files.createTempDirectory(dir, "wvlet-spool-").toFile

  /** A worker's slots when none are set: as a coordinator resolves them for this host */
  def defaultSlots(optimizer: OptimizerOptions): Int =
    val threads = TaskRunner.default.parallelism
    if optimizer.isEnabled(Optimization.DistributedSizedTasks) then
      ClusterOptions.sizedSlots(threads)
    else
      threads

end ClusterWorkerMain
