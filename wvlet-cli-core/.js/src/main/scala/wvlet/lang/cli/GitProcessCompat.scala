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

import wvlet.lang.api.StatusCode

/** Node has no `git` process here: sync runs on the JVM and Native CLIs */
object GitProcessCompat:
  def absolutePath(path: String): String = path

  def sleep(millis: Long): Unit = ()

  def protocolStreams(): (java.io.InputStream, java.io.OutputStream) =
    throw StatusCode.NOT_IMPLEMENTED.newException("git-remote-wvlet needs the JVM or Native wvlet")

  /** Node runs no `git` here, so sync goes through the GitHub API */
  def isAvailable: Boolean = false

  def run(args: Seq[String], cwd: Option[String], stdin: Array[Byte]): GitProcessOutput =
    throw StatusCode
      .NOT_IMPLEMENTED
      .newException("wvlet workspace sync needs the JVM or Native wvlet, which run git")
