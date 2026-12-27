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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.v1.job.TaskAttempt
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.PermSet
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID

import java.io.File
import java.io.IOException
import java.nio.charset.StandardCharsets
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters.*

/**
  * Starts queriers as child processes of the server.
  *
  *   - A querier gets the token as the first line of its stdin. A second line `stop` ends it: a
  *     signal wouldn't reach a process of another account. The end of stdin means nothing, since
  *     queriers go on when the server restarts.
  *   - What it prints goes to a file in `dir`, as a pipe would break with the server.
  */
class LocalQuerierLauncher(
    pool: String,
    config: LocalLauncherConfig,
    serverUrl: String,
    dir: String
) extends QuerierLauncher
    with LogSupport:
  import LocalQuerierLauncher.*

  private case class Child(id: String, process: Process, output: IOPath)

  private val folder   = IOPath.parse(dir)
  private val children = ConcurrentHashMap[TaskAttempt, Vector[Child]]()

  // Fails now rather than at the first launch
  readToken()
  if FileSystem.isDirectory(folder) then
    // Of queriers that an earlier server started
    FileSystem.list(folder).foreach(FileSystem.deleteIfExists)
  else
    FileSystem.createDirectoryIfNotExists(folder)

  // Queriers print the beginning of their command
  FileSystem.setPermissions(folder, PermSet("rwx------"))

  private def readToken(): String =
    val file = IOPath.parse(config.tokenFile)
    val text =
      if FileSystem.exists(file) then
        FileSystem.readString(file).trim
      else
        ""
    if text.isEmpty || text.exists(_.isWhitespace) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"The tokenFile of pool '${pool}' holds no token: ${config.tokenFile}")
    text

  override def launch(attempt: TaskAttempt, seconds: Long): Unit =
    val token   = readToken()
    val id      = ULID.newULIDString
    val output  = folder / s"${id}.log"
    val command =
      config.command ++
        Seq(
          "--server",
          config.server.getOrElse(serverUrl),
          "--machine",
          pool,
          "--attempt",
          s"${attempt.jobId}/${attempt.attemptId}",
          "--runner-id",
          id,
          "--account",
          config.account,
          "--launch-seconds",
          seconds.toString,
          "--folder",
          config.folder
        )
    val builder = ProcessBuilder(command.asJava)
      .directory(File("/"))
      .redirectErrorStream(true)
      .redirectOutput(File(output.path))
    // The server's may hold its credentials
    val env  = builder.environment()
    val kept = KeptVariables.flatMap(k => Option(env.get(k)).map(k -> _))
    env.clear()
    kept.foreach((k, v) => env.put(k, v))
    val process =
      try
        builder.start()
      catch
        case e: IOException =>
          FileSystem.deleteIfExists(output)
          throw e
    val child = Child(id, process, output)
    children.merge(attempt, Vector(child), _ ++ _)
    tell(child, token)

  end launch

  // One that has ended is found by `check`
  private def tell(child: Child, line: String): Unit =
    try
      val in = child.process.getOutputStream
      in.write(s"${line}\n".getBytes(StandardCharsets.UTF_8))
      in.flush()
    catch
      case _: IOException =>
        ()

  override def check(attempts: Seq[TaskAttempt]): Map[TaskAttempt, LaunchedQueriers] =
    attempts
      .flatMap(a => Option(children.get(a)).map(a -> _))
      .map { (a, cs) =>
        val (alive, ended) = cs.partition(_.process.isAlive)
        a -> LaunchedQueriers(alive.size, ended.map(c => c.id -> reasonOf(c)).toMap)
      }
      .toMap

  private def reasonOf(c: Child): String =
    val printed =
      if FileSystem.exists(c.output) then
        FileSystem.readString(c.output).trim.takeRight(MaxReason)
      else
        ""
    s"its process ended with exit code ${c.process.exitValue}" + (
      if printed.isEmpty then
        ""
      else
        s": ${printed}"
    )

  override def stop(attempt: TaskAttempt, hasReported: Boolean): Unit = Option(
    children.remove(attempt)
  ).foreach(
    _.foreach { c =>
      if !hasReported && c.process.isAlive then
        tell(c, "stop")
      c.process
        .onExit()
        .orTimeout(StopSeconds, TimeUnit.SECONDS)
        .whenComplete { (_, late) =>
          if late != null then
            c.process.destroyForcibly()
          FileSystem.deleteIfExists(c.output)
        }
    }
  )

end LocalQuerierLauncher

object LocalQuerierLauncher:
  private val KeptVariables = Seq("PATH", "LANG", "LC_ALL")

  // The end of what a querier printed, for the error of the task
  private val MaxReason = 1000

  // A command gets 10 s to end, and the querier its time to see that
  private val StopSeconds = 30L
