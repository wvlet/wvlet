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
import java.util.concurrent.CountDownLatch
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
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
  private val lines = LinkedBlockingQueue[Out]()
  // Bytes of the lines not taken yet, each with its cost in the queue
  private val waiting = AtomicLong()
  private val stderr  = StderrTail()
  private val stdin   = proc.getOutputStream

  daemon(s"wvlet-udf-${name}-out")(readLines(proc.getInputStream))
  daemon(s"wvlet-udf-${name}-err")(stderr.drain(proc.getErrorStream))

  // Not a BufferedInputStream, which Scala Native fills to the end of `chunk` before it returns
  private def readLines(in: InputStream): Unit =
    val max   = policy.maxOutputBytes
    val chunk = new Array[Byte](8192)
    val buf   = java.io.ByteArrayOutputStream()

    /** Queue the line in `buf`, or the reason why reading ends */
    def add(isLine: Boolean, more: Boolean): Boolean =
      if buf.size() > max then
        lines.put(End(s"wrote a line longer than ${max} bytes"))
        false
      else if !isLine then
        true
      else if waiting.addAndGet(buf.size() + LineCost) > max + WaitingBytes then
        // Not read any further, so the full pipe holds the script back
        lines.put(End("wrote lines that no row asked for"))
        false
      else
        lines.put(Line(buf.toString(StandardCharsets.UTF_8), buf.size() + 1, more))
        buf.reset()
        true

    try
      var n    = in.read(chunk)
      var open = true
      while open && n >= 0 do
        var from = 0
        var i    = 0
        while open && i < n do
          if chunk(i) == '\n' then
            buf.write(chunk, from, i - from)
            from = i + 1
            open = add(isLine = true, more = from < n)
          i += 1
        if open then
          buf.write(chunk, from, n - from)
          open = add(isLine = false, more = false)
        if open then
          n = in.read(chunk)
      if open then
        lines.put(End(""))
    catch
      case NonFatal(e) =>
        lines.put(End(""))

  end readLines

  /** The number of output lines that no call has taken yet */
  private[udf] def waitingLines: Int = lines.size

  def isAlive: Boolean = proc.isAlive

  /** The output lines for `input`, one per input line */
  def call(input: IndexedSeq[String]): IndexedSeq[String] =
    // Lines past the last batch's answers would be read as this batch's
    lines.peek() match
      case _: Line =>
        throw failure(MoreLines)
      case _ =>
      // Nothing yet, or the script has ended, which the read below reports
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
        case null             =>
        case Line(l, n, more) =>
          waiting.addAndGet(-(n - 1L + LineCost))
          bytes += n
          if bytes > policy.maxOutputBytes then
            throw failure(s"wrote more than ${policy.maxOutputBytes} bytes for one batch")
          out += l
          count += 1
          // The next batch's check is too late for a script whose last batch this is
          if more && count == input.size then
            throw failure(MoreLines)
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
    // Its last words may still be in the pipe. A child of the script can keep the pipe open
    if !proc.isAlive then
      stderr.awaitEnd(1000)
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

  /** `more`: the script wrote on after this line, in the same read */
  private case class Line(text: String, bytes: Int, more: Boolean) extends Out
  private case class End(why: String)                              extends Out

  private val MoreLines = "wrote more lines than the rows it read"

  // The heap that a queued line takes beside its text, and what may wait beyond one batch's output
  private val LineCost     = 128
  private val WaitingBytes = 1024 * 1024

  /** The last line a script wrote to stderr, for error messages */
  private class StderrTail:
    @volatile
    private var lastLine = ""

    private val ended = CountDownLatch(1)

    def last: String = lastLine

    /** Waits until all of stderr is read, at most `millis` */
    def awaitEnd(millis: Long): Unit = ended.await(millis, TimeUnit.MILLISECONDS)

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
      finally
        ended.countDown()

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
    val dirs = policy
      .allowedDirs
      .flatMap { d =>
        try
          Some(Paths.get(d).toAbsolutePath.toRealPath())
        catch
          case NonFatal(_) =>
            None
      }
    if !dirs.exists(d => real.startsWith(d) && real != d) then
      throw StatusCode
        .PERMISSION_DENIED
        .newException(
          s"Script ${real} of function ${name} is not in a folder allowed with --allow-udf-dir " +
            s"(${policy.allowedDirs.mkString(", ")})"
        )
    if !Files.isRegularFile(real) || !Files.isExecutable(real) then
      throw StatusCode
        .PERMISSION_DENIED
        .newException(s"Script ${real} of function ${name} is not an executable file (chmod +x)")
    Launch(name, real.toString, real)

  end resolve

  // Processes not stopped yet, stopped at exit too, as a host may exit without ending a statement
  private val running = java.util.concurrent.ConcurrentHashMap.newKeySet[ScriptProcess]()

  private lazy val hook: Unit = Runtime
    .getRuntime
    .addShutdownHook(Thread(() => running.asScala.toList.foreach(_.kill())))

  /** Variables every script sees; others only through `udf.env` */
  private val baseEnv = Map("PATH" -> "/usr/local/bin:/usr/bin:/bin", "LANG" -> "C.UTF-8")

  def start(l: Launch, policy: UdfPolicy): ScriptProcess =
    val sha     = Encoding.sha256(Files.readAllBytes(l.path))
    val workDir = Files.createTempDirectory("wvlet-udf-")
    try
      val pb = ProcessBuilder((policy.launcher :+ l.key).asJava)
      pb.directory(workDir.toFile)
      val env = pb.environment()
      env.clear()
      baseEnv.foreach((k, v) => env.put(k, v))
      policy.env.foreach(k => sys.env.get(k).foreach(v => env.put(k, v)))
      info(s"Starting script function ${l.name}: ${l.key} (sha256 ${sha})")
      hook
      val proc = pb.start()
      val p    =
        try
          ScriptProcess(l.key, l.name, proc, workDir, policy)
        catch
          // Its threads didn't start, for lack of memory
          case e: Throwable =>
            ProcessTree.kill(proc)
            deleteTree(workDir)
            throw e
      running.add(p)
      p
    catch
      case e: java.io.IOException =>
        deleteTree(workDir)
        throw StatusCode
          .UDF_ERROR
          .newException(s"Script function ${l.name} failed to start ${l.key}: ${e.getMessage}", e)

  end start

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
