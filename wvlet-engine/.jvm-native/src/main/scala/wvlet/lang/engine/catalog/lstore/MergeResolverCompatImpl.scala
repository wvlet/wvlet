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

import java.io.InputStream
import java.nio.charset.StandardCharsets
import java.util.concurrent.TimeUnit

/** Starts the resolver as `sh -c <command>` */
trait MergeResolverCompatImpl extends MergeResolverCompat:
  /** The most standard output a resolver may write */
  private val MaxOutputBytes: Int = 64 * 1024 * 1024

  // Reads a stream on a daemon thread, up to `max` bytes
  private final class Capture(in: InputStream, max: Int, name: String):
    private val buf = java.io.ByteArrayOutputStream()
    @volatile
    var overflowed = false

    val thread =
      daemon(name) {
        val b = new Array[Byte](8192)
        var n = in.read(b)
        while n >= 0 && !overflowed do
          if buf.size() + n > max then
            overflowed = true
          else
            buf.write(b, 0, n)
            n = in.read(b)
      }

    def text: String = buf.toString("UTF-8")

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
    val proc     = ProcessBuilder("sh", "-c", command).start()
    val deadline = System.currentTimeMillis() + timeoutMillis
    def timedOut = StatusCode
      .OPERATION_TIMED_OUT
      .newException(s"The merge resolver ran over ${timeoutMillis / 1000} seconds: ${command}")
    try
      val out = Capture(proc.getInputStream, MaxOutputBytes, "wvlet-merge-resolver-out")
      val err = Capture(proc.getErrorStream, 64 * 1024, "wvlet-merge-resolver-err")
      // A resolver may read its input slowly, or not at all
      daemon("wvlet-merge-resolver-in") {
        val stdin = proc.getOutputStream
        try input.foreach(l => stdin.write(s"${l}\n".getBytes(StandardCharsets.UTF_8)))
        finally stdin.close()
      }
      def left = (deadline - System.currentTimeMillis()).max(1L)
      while proc.isAlive && !out.overflowed && System.currentTimeMillis() < deadline do
        proc.waitFor(left.min(100L), TimeUnit.MILLISECONDS)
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
      if proc.exitValue() != 0 then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"The merge resolver exited with ${proc.exitValue()}: ${command}" +
              Option(err.text.trim).filter(_.nonEmpty).fold("")(e => s"\n${e.takeRight(2000)}")
          )
      out.text.split("\n").toSeq
    finally
      ProcessTree.kill(proc)
    end try

  end runCommand

end MergeResolverCompatImpl
