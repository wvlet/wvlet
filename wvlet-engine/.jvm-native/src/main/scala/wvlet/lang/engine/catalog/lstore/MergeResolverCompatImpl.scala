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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.udf.ProcessTree

import java.io.ByteArrayOutputStream
import java.io.InputStream
import java.nio.charset.StandardCharsets
import java.util.concurrent.TimeUnit
import scala.collection.mutable

/** Starts the resolver as `sh -c <command>` */
trait MergeResolverCompatImpl extends MergeResolverCompat:
  /** The most standard output a resolver may write */
  private val MaxOutputBytes: Int = 64 * 1024 * 1024

  private val ChunkBytes: Int = 64 * 1024

  // Reads a stream on a daemon thread, and keeps up to `max` bytes. Past them it stops, or reads on
  // without keeping more. The bytes are in small arrays, since Scala Native may have no room for a
  // large one even when most of its heap is free
  private final class Capture(in: InputStream, max: Int, name: String, stopsAtMax: Boolean):
    private val chunks = mutable.ArrayBuffer.empty[Array[Byte]]
    private var size   = 0
    @volatile
    var overflowed = false

    /** What ended the reading early, such as an OutOfMemoryError */
    @volatile
    var failure: Option[Throwable] = None

    val thread =
      daemon(name) {
        try
          val b = new Array[Byte](8192)
          var n = in.read(b)
          while n >= 0 do
            if overflowed || size + n > max then
              overflowed = true
            else
              append(b, n)
            n =
              if overflowed && stopsAtMax then
                -1
              else
                in.read(b)
        catch
          case e: java.io.IOException =>
            throw e
          case e: Throwable =>
            failure = Some(e)
        finally
          in.close()
      }

    private def append(b: Array[Byte], n: Int): Unit = synchronized {
      var from = 0
      while from < n do
        val at = size % ChunkBytes
        if at == 0 then
          chunks += new Array[Byte](ChunkBytes)
        val len = math.min(n - from, ChunkBytes - at)
        System.arraycopy(b, from, chunks.last, at, len)
        from += len
        size += len
    }

    /** The lines, without the empty ones at the end */
    def lines: Seq[String] = synchronized {
      val out  = mutable.ArrayBuffer.empty[String]
      val line = ByteArrayOutputStream()
      for (c, i) <- chunks.iterator.zipWithIndex do
        val end  = math.min(ChunkBytes, size - i * ChunkBytes)
        var from = 0
        while from < end do
          var to = from
          while to < end && c(to) != '\n' do
            to += 1
          line.write(c, from, to - from)
          if to < end then
            out += line.toString(StandardCharsets.UTF_8)
            line.reset()
          from = to + 1
      out += line.toString(StandardCharsets.UTF_8)
      out.take(out.lastIndexWhere(_.nonEmpty) + 1).toSeq
    }

  end Capture

  private def daemon(name: String)(body: => Unit): Thread =
    val t = Thread(() =>
      try
        body
      catch
        case _: java.io.IOException =>
          ()
    )
    t.setName(name)
    t.setDaemon(true)
    t.start()
    t

  def runCommand(command: String, input: Seq[String], timeoutMillis: Long): Seq[String] =
    val shell    = ProcessTree.shell(command)
    val proc     = shell.process
    val deadline = System.currentTimeMillis() + timeoutMillis
    def timedOut = StatusCode
      .OPERATION_TIMED_OUT
      .newException(s"The merge resolver ran over ${timeoutMillis / 1000} seconds: ${command}")
    try
      val out = Capture(shell.output, MaxOutputBytes, "wvlet-merge-resolver-out", stopsAtMax = true)
      val err = Capture(
        proc.getErrorStream,
        64 * 1024,
        "wvlet-merge-resolver-err",
        stopsAtMax = false
      )
      // A resolver may read its input slowly, or not at all
      daemon("wvlet-merge-resolver-in") {
        val stdin = proc.getOutputStream
        try input.foreach(l => stdin.write(s"${l}\n".getBytes(StandardCharsets.UTF_8)))
        finally stdin.close()
      }
      def left = (deadline - System.currentTimeMillis()).max(1L)
      while proc.isAlive && !out.overflowed && out.failure.isEmpty &&
        System.currentTimeMillis() < deadline
      do
        proc.waitFor(left.min(100L), TimeUnit.MILLISECONDS)
      out.failure.foreach(throw _)
      if out.overflowed then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"The merge resolver wrote over ${MaxOutputBytes} bytes: ${command}")
      if proc.isAlive then
        throw timedOut
      // A process it started may still hold the output open
      out.thread.join(left)
      err.thread.join(left.min(1000L))
      if out.thread.isAlive then
        throw timedOut
      out.failure.foreach(throw _)
      if proc.exitValue() != 0 then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"The merge resolver exited with ${proc.exitValue()}: ${command}" +
              Option(err.lines.mkString("\n").trim)
                .filter(_.nonEmpty)
                .fold("")(e => s"\n${e.takeRight(2000)}")
          )
      out.lines
    finally
      ProcessTree.kill(proc)
    end try

  end runCommand

end MergeResolverCompatImpl
