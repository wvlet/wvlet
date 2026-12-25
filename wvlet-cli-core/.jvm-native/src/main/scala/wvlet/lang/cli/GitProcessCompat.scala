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
package wvlet.lang.cli

import java.io.File
import java.nio.file.Files

/** Runs the `git` command, through `ProcessBuilder` on the JVM and Native */
object GitProcessCompat:
  /** `path` made absolute against the current folder */
  def absolutePath(path: String): String = File(path).getAbsolutePath

  /** Waits `millis` milliseconds */
  def sleep(millis: Long): Unit = Thread.sleep(millis)

  /**
    * The streams git's remote helper protocol runs on: standard input and output. Anything else
    * this process prints goes to standard error from now on, so it can't corrupt the protocol
    */
  def protocolStreams(): (java.io.InputStream, java.io.OutputStream) =
    val out = System.out
    System.setOut(System.err)
    (System.in, out)

  /** Whether a `git` binary runs here */
  lazy val isAvailable: Boolean =
    try
      run(Seq("--version"), None, Array.emptyByteArray).exitCode == 0
    catch
      case _: wvlet.lang.api.WvletLangException =>
        false

  /**
    * Runs `git args` in folder `cwd` with `stdin` as its input, waiting for it to exit. Returns the
    * exit code, standard output, and standard error. Prompts for credentials are off
    */
  def run(args: Seq[String], cwd: Option[String], stdin: Array[Byte]): GitProcessOutput =
    val in  = File.createTempFile("wvlet-git-in", ".bin")
    val out = File.createTempFile("wvlet-git-out", ".bin")
    val err = File.createTempFile("wvlet-git-err", ".txt")
    try
      Files.write(in.toPath, stdin)
      val pb = ProcessBuilder(("git" +: args)*)
      cwd.foreach(d => pb.directory(File(d)))
      val env = pb.environment()
      env.put("GIT_TERMINAL_PROMPT", "0")
      env.put("LC_ALL", "C")
      pb.redirectInput(in)
      pb.redirectOutput(out)
      pb.redirectError(err)
      val code =
        try
          pb.start().waitFor()
        catch
          case e: java.io.IOException =>
            throw wvlet
              .lang
              .api
              .StatusCode
              .NOT_IMPLEMENTED
              .newException(s"Can't run git, which wvlet workspace sync needs: ${e.getMessage}", e)
      GitProcessOutput(
        code,
        Files.readAllBytes(out.toPath),
        String(Files.readAllBytes(err.toPath), java.nio.charset.StandardCharsets.UTF_8)
      )
    finally
      in.delete()
      out.delete()
      err.delete()
    end try

  end run

end GitProcessCompat
