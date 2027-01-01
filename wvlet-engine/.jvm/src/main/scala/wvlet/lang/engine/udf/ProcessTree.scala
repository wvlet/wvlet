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

/** Stops a process together with the processes it started */
private[engine] object ProcessTree:
  /**
    * Runs `command` with a shell, and ends with its exit code once nothing holds its output open.
    * If the process ended earlier, Java could close the pipe before a child's later output is read
    */
  def shell(command: String): ShellProcess =
    val p = ProcessBuilder(
      "sh",
      "-c",
      """exec 4>&1; s=$({ { sh -c "$1" 3>&- 4>&-; echo $? >&3; } | cat >&4 3>&-; } 3>&1); exit "$s"""",
      "sh",
      command
    ).start()
    ShellProcess(p, p.getInputStream)

  def kill(p: Process): Unit =
    p.descendants().forEach(d => d.destroyForcibly())
    p.destroyForcibly()
