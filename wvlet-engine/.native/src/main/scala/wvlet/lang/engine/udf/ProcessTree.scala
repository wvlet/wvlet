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
import scala.scalanative.posix.sys.stat.mkfifo
import scala.scalanative.unsafe.Zone
import scala.scalanative.unsafe.toCString
import scala.scalanative.unsigned.*

/** Stops a process. Scala Native can't list a process's children, so only the script stops */
private[engine] object ProcessTree:
  /**
    * Runs `command` with a shell. No process may stand between them, since `kill` wouldn't reach
    * it. The output goes through a named pipe, since Scala Native closes the pipe of a process that
    * ended, and what its children write later would be lost
    */
  def shell(command: String): ShellProcess =
    val dir  = Files.createTempDirectory("wvlet-sh-")
    val pipe = dir.resolve("out")
    try
      if Zone(mkfifo(toCString(pipe.toString), Integer.parseInt("600", 8).toUInt)) != 0 then
        throw IOException(s"Failed to create a pipe: ${pipe}")
      val p = ProcessBuilder("sh", "-c", """exec sh -c "$1" > "$2"""", "sh", command, pipe.toString)
        .start()
      // Waits until the shell opens the pipe. Its name isn't needed after that
      ShellProcess(p, FileInputStream(pipe.toFile))
    finally
      Files.deleteIfExists(pipe)
      Files.deleteIfExists(dir)

  def kill(p: Process): Unit = p.destroyForcibly()
