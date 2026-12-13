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
package wvlet.lang.engine.udf

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.udf.UdfPolicy
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.expr.Encoding
import wvlet.uni.log.LogSupport

import java.io.InputStream
import java.io.OutputStream
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.nio.file.Paths
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/**
  * A running process of a script function, which answers one line per input line on stdout. It is
  * used by one caller at a time
  */
private[udf] final class ScriptProcess private (
    val key: String,
    name: String,
    proc: Process,
    workDir: Path,
    policy: UdfPolicy
):
  import ScriptProcess.*

  // Lines of stdout, then one End
  private val lines  = LinkedBlockingQueue[Out]()
  private val stderr = StderrTail()
  private val stdin  = proc.getOutputStream

  daemon(s"wvlet-udf-${name}-out")(readLines(java.io.BufferedInputStream(proc.getInputStream)))
  daemon(s"wvlet-udf-${name}-err")(stderr.drain(proc.getErrorStream))

  private def readLines(in: InputStream): Unit =
    val max = policy.maxOutputBytes
    val buf = java.io.ByteArrayOutputStream()
    try
      var c = in.read()
      while c >= 0 do
        if c == '\n' then
          lines.put(Line(buf.toString(StandardCharsets.UTF_8), buf.size() + 1))
          buf.reset()
        else if buf.size() >= max then
          lines.put(End(s"wrote a line longer than ${max} bytes"))
          return
        else
          buf.write(c)
        c = in.read()
      lines.put(End(""))
    catch
      case NonFatal(e) =>
        lines.put(End(""))

  def isAlive: Boolean = proc.isAlive

  /** The output lines for `input`, one per input line */
  def call(input: IndexedSeq[String]): IndexedSeq[String] =
    // Lines past the last batch's answers would be read as this batch's
    if !lines.isEmpty then
      throw failure("wrote more lines than the rows it read")
    // Written from another thread, so that a script answering while it reads can't fill both pipes
    daemon(s"wvlet-udf-${name}-in") {
      try
        val b = StringBuilder()
        input.foreach(l => b.append(l).append('\n'))
        stdin.write(b.toString.getBytes(StandardCharsets.UTF_8))
        stdin.flush()
      catch
        // The script stopped reading: the read below reports how it ended
        case NonFatal(_) =>
    }
    val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(policy.timeoutMillis)
    val out      = IndexedSeq.newBuilder[String]
    var count    = 0
    var bytes    = 0L
    while count < input.size do
      QueryToken.check()
      val wait = deadline - System.nanoTime()
      if wait <= 0 then
        throw failure(
          s"took longer than ${policy.timeoutMillis} ms for ${input.size} rows (udf timeout)"
        )
      lines.poll(wait.min(TimeUnit.MILLISECONDS.toNanos(100)), TimeUnit.NANOSECONDS) match
        case null       =>
        case Line(l, n) =>
          bytes += n
          if bytes > policy.maxOutputBytes then
            throw failure(s"wrote more than ${policy.maxOutputBytes} bytes for one batch")
          out += l
          count += 1
        case End(why) =>
          val reason =
            if why.nonEmpty then
              why
            else
              exitText
          throw failure(s"${reason} after answering ${count} of ${input.size} rows")
    out.result()

  end call

  private def exitText: String =
    if proc.waitFor(200, TimeUnit.MILLISECONDS) then
      s"exited with code ${proc.exitValue()}"
    else
      "closed its output"

  private def failure(msg: String): WvletLangException =
    val tail = stderr.last
    val hint =
      if tail.isEmpty then
        ""
      else
        s": ${tail}"
    StatusCode.UDF_ERROR.newException(s"Script function ${name} ${msg}${hint}")

  /** Stop the process and what it started, and delete its working folder */
  def kill(): Unit =
    running.remove(this)
    ProcessTree.kill(proc)
    try
      stdin.close()
    catch
      case NonFatal(_) =>
    deleteTree(workDir)

end ScriptProcess

private[udf] object ScriptProcess extends LogSupport:
  private sealed trait Out
  private case class Line(text: String, bytes: Int) extends Out
  private case class End(why: String)               extends Out

  /** The last line a script wrote to stderr, for error messages */
  private class StderrTail:
    @volatile
    private var lastLine = ""

    def last: String = lastLine

    def drain(in: InputStream): Unit =
      try
        val r = java.io.BufferedReader(java.io.InputStreamReader(in, StandardCharsets.UTF_8))
        var l = r.readLine()
        while l != null do
          if l.trim.nonEmpty then
            lastLine = l.trim.take(500)
          l = r.readLine()
      catch
        case NonFatal(_) =>

  private def daemon(name: String)(body: => Unit): Unit =
    val t = Thread(() => body, name)
    t.setDaemon(true)
    t.start()

  /** A script to start: its real path, which is also the key of its processes */
  case class Launch(name: String, key: String, path: Path)

  /**
    * The real path of the script `path` of function `name`, after checking that it's an executable
    * file in a folder of `policy.allowedDirs`
    */
  def resolve(name: String, path: String, policy: UdfPolicy): Launch =
    val real =
      try
        Paths.get(path).toAbsolutePath.toRealPath()
      catch
        case _: NoSuchFileException =>
          throw StatusCode
            .FILE_NOT_FOUND
            .newException(s"Script ${path} of function ${name} is not found")
    val dir = allowedDirs(policy)
      .find(d => real.startsWith(d) && real != d)
      .getOrElse {
        throw StatusCode
          .PERMISSION_DENIED
          .newException(
            s"Script ${real} of function ${name} is not in a folder allowed with " +
              s"--allow-udf-dir (${policy.allowedDirs.mkString(", ")})"
          )
      }
    if !Files.isRegularFile(real) || !Files.isExecutable(real) then
      throw StatusCode
        .PERMISSION_DENIED
        .newException(s"Script ${real} of function ${name} is not an executable file (chmod +x)")
    if policy.readOnlyScripts then
      // The script and each folder down to it: a writable folder lets a file be replaced
      Iterator
        .iterate(real)(_.getParent)
        .takeWhile(p => p != null && p.startsWith(dir))
        .find(Files.isWritable(_))
        .foreach { w =>
          throw StatusCode
            .PERMISSION_DENIED
            .newException(
              s"Script ${real} of function ${name} is not run: ${w} is writable by this " +
                "server's user, so a query could change it. Make it read-only for this user"
            )
        }
    Launch(name, real.toString, real)

  end resolve

  // The real paths of the allowed folders that exist
  private def allowedDirs(policy: UdfPolicy): Seq[Path] = policy
    .allowedDirs
    .flatMap { d =>
      try
        Some(Paths.get(d).toAbsolutePath.toRealPath())
      catch
        case NonFatal(_) =>
          None
    }

  /** See [[ScriptFunctionsCompat.checkSaveTarget]] */
  def checkSaveTarget(path: String, policy: UdfPolicy): Unit =
    if policy.allowedDirs.nonEmpty then
      val real = writtenPath(Paths.get(path).toAbsolutePath, 0)
      if allowedDirs(policy).exists(d => real.startsWith(d)) then
        throw StatusCode
          .PERMISSION_DENIED
          .newException(
            s"Can't write ${path}: it is in a folder that script functions run from " +
              "(--allow-udf-dir)"
          )

  // The file a write to `p` reaches: its nearest existing part after symlinks (before `..`
  // collapses, as the OS reads it), then the rest; a dangling link is followed to its target
  private def writtenPath(p: Path, depth: Int): Path =
    val parts    = (0 until p.getNameCount).map(i => p.getName(i))
    val prefixes = parts.indices.reverse.map(i => p.getRoot.resolve(p.subpath(0, i + 1)))
    prefixes.find(Files.exists(_, java.nio.file.LinkOption.NOFOLLOW_LINKS)) match
      case None =>
        p.normalize()
      case Some(e) =>
        val rest = e.relativize(p)
        if Files.exists(e) then
          e.toRealPath().resolve(rest).normalize()
        else if depth < 40 then
          // A link whose target doesn't exist yet: the write creates the target
          writtenPath(e.getParent.resolve(Files.readSymbolicLink(e)).resolve(rest), depth + 1)
        else
          p.normalize()

  // Processes not stopped yet, stopped at exit too, as a host may exit without ending a statement
  private val running = java.util.concurrent.ConcurrentHashMap.newKeySet[ScriptProcess]()

  private lazy val hook: Unit = Runtime
    .getRuntime
    .addShutdownHook(Thread(() => running.asScala.toList.foreach(_.kill())))

  /** Variables every script sees; others only through `udf.env` */
  private val baseEnv = Map("PATH" -> "/usr/local/bin:/usr/bin:/bin", "LANG" -> "C.UTF-8")

  /** Start the script of `l`, for the query `label` names (such as a server's query id), if any */
  def start(l: Launch, policy: UdfPolicy, label: Option[String] = None): ScriptProcess =
    val sha     = Encoding.sha256(Files.readAllBytes(l.path))
    val workDir = Files.createTempDirectory("wvlet-udf-")
    try
      val pb = ProcessBuilder((policy.launcher :+ l.key).asJava)
      pb.directory(workDir.toFile)
      val env = pb.environment()
      env.clear()
      baseEnv.foreach((k, v) => env.put(k, v))
      policy.env.foreach(k => sys.env.get(k).foreach(v => env.put(k, v)))
      val forQuery = label.map(q => s" for ${q}").getOrElse("")
      info(s"Starting script function ${l.name}${forQuery}: ${l.key} (sha256 ${sha})")
      hook
      val p = ScriptProcess(l.key, l.name, pb.start(), workDir, policy)
      running.add(p)
      p
    catch
      case e: java.io.IOException =>
        deleteTree(workDir)
        throw StatusCode
          .UDF_ERROR
          .newException(s"Script function ${l.name} failed to start ${l.key}: ${e.getMessage}", e)

  private def deleteTree(p: Path): Unit =
    try
      // Not following links: a script may leave a link to a folder that isn't its own
      if Files.isDirectory(p, java.nio.file.LinkOption.NOFOLLOW_LINKS) then
        val s = Files.list(p)
        try s.iterator().asScala.toList.foreach(deleteTree)
        finally s.close()
      Files.deleteIfExists(p)
    catch
      case NonFatal(_) =>

end ScriptProcess
