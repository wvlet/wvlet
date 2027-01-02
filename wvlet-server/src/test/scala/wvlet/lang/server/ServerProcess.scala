package wvlet.lang.server

import wvlet.lang.compiler.WvletHome
import wvlet.lang.engine.distributed.WorkerLauncher

import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters.*

/**
  * `wvlet server start` in a process of its own, in the work folder, whose output goes to the log
  */
class ServerProcess private (val process: Process, log: Path) extends AutoCloseable:
  def output: String = Files.readString(log)

  /** The port, once the server answers. Fails if it doesn't start */
  def awaitPort(): Int =
    val started  = """Web UI: http://localhost:(\d+)""".r
    val deadline = System.currentTimeMillis() + 60_000
    def port     = started.findFirstMatchIn(output).map(_.group(1).toInt)
    while port.isEmpty && process.isAlive && System.currentTimeMillis() < deadline do
      Thread.sleep(50)
    port.getOrElse(throw IllegalStateException(s"The server didn't start:\n${output}"))

  /** Waits until the process has ended by itself, and returns its exit code */
  def awaitExit(): Int =
    if !process.waitFor(60, TimeUnit.SECONDS) then
      process.destroyForcibly()
      throw IllegalStateException(s"The server didn't end:\n${output}")
    process.exitValue()

  /** Stops the server, and waits until it has let go of its files */
  override def close(): Unit =
    process.destroy()
    if !process.waitFor(30, TimeUnit.SECONDS) then
      process.destroyForcibly()

object ServerProcess:
  /**
    * @param userHome
    *   the home folder of the user, where the logs go too
    * @param wvletHome
    *   `WVLET_HOME`
    */
  def start(userHome: Path, wvletHome: Path, work: Path, args: String*): ServerProcess = startWith(
    userHome,
    wvletHome,
    work,
    Map.empty,
    args*
  )

  /** [[start]] with more environment variables */
  def startWith(
      userHome: Path,
      wvletHome: Path,
      work: Path,
      environment: Map[String, String],
      args: String*
  ): ServerProcess =
    val log = Files.createTempFile(userHome, "server", ".log")
    val jvm = ProcessHandle.current().info().command().get()
    val cmd =
      Seq(
        jvm,
        "-Xmx512m",
        s"-Duser.home=${userHome}",
        "-cp",
        WorkerLauncher.LocalProcess.currentClasspath,
        "wvlet.lang.server.WvletServerMain"
      ) ++ args
    val pb = ProcessBuilder(cmd.asJava)
      .directory(work.toFile)
      .redirectErrorStream(true)
      .redirectOutput(log.toFile)
    environment.foreach((k, v) => pb.environment().put(k, v))
    pb.environment().put(WvletHome.EnvName, wvletHome.toString)
    pb.environment().remove("WVLET_SERVER_TOKEN")
    ServerProcess(pb.start(), log)

end ServerProcess
