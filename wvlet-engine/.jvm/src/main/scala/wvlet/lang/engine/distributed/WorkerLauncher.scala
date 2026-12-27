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
import wvlet.uni.log.LogSupport

import java.io.File
import java.nio.charset.StandardCharsets

/**
  * A worker process started by a [[WorkerLauncher]]. The worker reads the cluster token from its
  * stdin and exits when its stdin closes, so stopping the launching process (or losing the ssh
  * connection) stops the worker too.
  */
final class LaunchedWorker(val config: ClusterWorkerConfig, val process: Process, val log: File):
  def isAlive: Boolean = process.isAlive

  /** Close the worker's stdin, so it exits, and wait for it */
  def stop(timeoutMillis: Long = 10_000): Unit =
    try
      process.getOutputStream.close()
    catch
      case _: java.io.IOException =>
        ()
    if !process.waitFor(timeoutMillis, java.util.concurrent.TimeUnit.MILLISECONDS) then
      process.destroyForcibly()

  /** Kill the process at once, as a crash would */
  def kill(): Unit = process.destroyForcibly().waitFor()

/** Starts worker processes */
trait WorkerLauncher:
  /** Start a worker with `config` that joins with `token`, logging to `log` */
  def launch(config: ClusterWorkerConfig, token: String, log: File): LaunchedWorker

  /** The command line that runs `ClusterWorkerMain` with `args` */
  protected def command(args: Seq[String]): Seq[String]

  /** Environment variables to add to the process's */
  protected def environment: Map[String, String] = Map.empty

  protected def start(config: ClusterWorkerConfig, token: String, log: File): LaunchedWorker =
    Option(log.getParentFile).foreach(_.mkdirs())
    val pb = ProcessBuilder(command(config.args :+ ClusterWorkerConfig.TokenFromStdin)*)
      .redirectErrorStream(true)
      .redirectOutput(ProcessBuilder.Redirect.appendTo(log))
    environment.foreach((k, v) => pb.environment().put(k, v))
    val p = pb.start()
    p.getOutputStream.write(s"${token}\n".getBytes(StandardCharsets.UTF_8))
    p.getOutputStream.flush()
    LaunchedWorker(config, p, log)

object WorkerLauncher:
  /** Workers as child JVMs of this process, on its own classpath (tests and single-host runs) */
  final class LocalProcess(
      classpath: String = LocalProcess.currentClasspath,
      jvmOptions: Seq[String] = Seq.empty,
      override protected val environment: Map[String, String] = Map.empty
  ) extends WorkerLauncher:
    private val java = ProcessHandle
      .current()
      .info()
      .command()
      .orElse(s"${System.getProperty("java.home")}/bin/java")

    def launch(config: ClusterWorkerConfig, token: String, log: File): LaunchedWorker = start(
      config,
      token,
      log
    )

    protected def command(args: Seq[String]): Seq[String] =
      (java +: jvmOptions) ++
        Seq("-cp", classpath, ClusterWorkerMain.getClass.getName.stripSuffix("$")) ++ args

  end LocalProcess

  object LocalProcess:
    /**
      * The classpath this process loaded the engine from: the jars of the URL class loaders that
      * loaded it (sbt's forked tests), then `java.class.path`
      */
    def currentClasspath: String =
      val urls =
        Iterator
          .iterate[ClassLoader](classOf[ClusterWorker].getClassLoader)(_.getParent)
          .takeWhile(_ != null)
          .collect { case u: java.net.URLClassLoader =>
            u.getURLs.toSeq
          }
          .flatten
          .filter(_.getProtocol == "file")
          .map(u => File(u.toURI).getPath)
          .toSeq
      (urls :+ System.getProperty("java.class.path")).distinct.mkString(File.pathSeparator)

  /**
    * Workers started over ssh on `host` with `remoteCommand` (by default the `wvlet` CLI on the
    * remote PATH); `sshOptions` go before the host (e.g. `-p 2222`). Batch mode: ssh never asks for
    * a password
    */
  final class Ssh(
      host: String,
      remoteCommand: Seq[String] = Seq("wvlet", "cluster", "worker"),
      sshOptions: Seq[String] = Seq.empty
  ) extends WorkerLauncher
      with LogSupport:
    def launch(config: ClusterWorkerConfig, token: String, log: File): LaunchedWorker = start(
      config,
      token,
      log
    )

    protected def command(args: Seq[String]): Seq[String] =
      Seq("ssh", "-o", "BatchMode=yes") ++ sshOptions ++
        Seq(host, (remoteCommand ++ args).map(quote).mkString(" "))

  end Ssh

  /** Quote `s` for a POSIX shell */
  def quote(s: String): String =
    if s.nonEmpty && s.forall(c => c.isLetterOrDigit || "-_./:=@,+".contains(c)) then
      s
    else
      s"'${s.replace("'", "'\"'\"'")}'"

  /**
    * Start a worker per `configs` with its launcher and wait until `cluster` has all of them, up to
    * `timeoutMillis`. Workers already started are stopped when one fails to join
    */
  def startAll(
      cluster: HttpCluster,
      workers: Seq[(WorkerLauncher, ClusterWorkerConfig)],
      token: String,
      logDir: File,
      timeoutMillis: Long = 60_000
  ): Seq[LaunchedWorker] =
    val launched = Seq.newBuilder[LaunchedWorker]
    val deadline = System.currentTimeMillis() + timeoutMillis
    try
      workers
        .zipWithIndex
        .foreach { case ((l, c), i) =>
          launched += l.launch(c, token, File(logDir, s"${c.id.getOrElse(s"worker-${i}")}.log"))
        }
      val all = launched.result()
      while cluster.coordinator.liveWorkers < all.size do
        all
          .find(!_.isAlive)
          .foreach { w =>
            throw StatusCode
              .QUERY_EXECUTION_FAILURE
              .newException(s"Worker ${w.config.id.getOrElse(w.log.getName)} exited; see ${w.log}")
          }
        if System.currentTimeMillis() > deadline then
          throw StatusCode
            .QUERY_EXECUTION_FAILURE
            .newException(
              s"Only ${cluster.coordinator.liveWorkers} of ${all
                  .size} workers joined in ${timeoutMillis} ms; see ${logDir}"
            )
        Thread.sleep(50)
      all
    catch
      case e: Throwable =>
        launched.result().foreach(_.stop())
        throw e

  end startAll

end WorkerLauncher
