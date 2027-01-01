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

import java.io.FileInputStream
import java.io.IOException
import java.nio.file.Files
import scala.scalanative.meta.LinktimeInfo
import scala.scalanative.posix.fcntl
import scala.scalanative.posix.sys.stat.mkfifo
import scala.scalanative.posix.unistd
import scala.scalanative.unsafe.Zone
import scala.scalanative.unsafe.toCString
import scala.scalanative.unsigned.*

/** Stops a process. Scala Native can't list a process's children, so only the script stops */
private[engine] object ProcessTree:
  /**
    * Runs `command` with a shell. No process may stand between them, since `kill` wouldn't reach it
    */
  def shell(command: String): ShellProcess =
    val b = ProcessBuilder("sh", "-c", command)
    // Only a link-time condition leaves the call of mkfifo out, which Windows doesn't have
    if LinktimeInfo.isWindows then
      val p = b.start()
      ShellProcess(p, p.getInputStream)
    else
      startWithNamedPipe(b)

  /**
    * Scala Native closes its own pipe to a process that ended, and what the children of the process
    * write later is lost. A named pipe stays open as long as one of them holds it
    */
  private def startWithNamedPipe(b: ProcessBuilder): ShellProcess =
    val dir  = Files.createTempDirectory("wvlet-sh-")
    val pipe = dir.resolve("out")
    try
      val path = pipe.toString
      if Zone(mkfifo(toCString(path), Integer.parseInt("600", 8).toUInt)) != 0 then
        throw IOException(s"Failed to create a pipe: ${path}")
      // An open of one end waits for the other, so this holds both until they are open. The process
      // must not inherit it, or the output wouldn't end
      val both = Zone(fcntl.open(toCString(path), fcntl.O_RDWR | fcntl.O_CLOEXEC, 0.toUInt))
      if both < 0 then
        throw IOException(s"Failed to open a pipe: ${path}")
      try
        val p = b.redirectOutput(pipe.toFile).start()
        try
          ShellProcess(p, FileInputStream(pipe.toFile))
        catch
          case e: IOException =>
            kill(p)
            throw e
      finally
        unistd.close(both)
    finally
      Files.deleteIfExists(pipe)
      Files.deleteIfExists(dir)

  end startWithNamedPipe

  def kill(p: Process): Unit = p.destroyForcibly()

end ProcessTree
