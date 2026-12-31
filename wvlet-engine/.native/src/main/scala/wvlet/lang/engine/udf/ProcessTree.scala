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

/** Stops a process. Scala Native can't list a process's children, so only the script stops */
private[engine] object ProcessTree:
  /**
    * Runs `command` with a shell. No process may stand between them, since `kill` wouldn't reach it
    */
  def shell(command: String): ProcessBuilder = ProcessBuilder("sh", "-c", command)

  def kill(p: Process): Unit = p.destroyForcibly()
