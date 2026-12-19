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

import scala.scalajs.js
import scala.scalajs.js.typedarray.*

/** Writes raw bytes to standard output: Node's stream, since System.out goes through console.log */
object WvletWorkspaceCompat:
  def writeStdout(bytes: Array[Byte]): Unit =
    val b = js.Dynamic.global.Buffer.from(bytes.toTypedArray.buffer)
    js.Dynamic.global.process.stdout.write(b)

  /** A mount's loop blocks, which Node's single thread can't: use the JVM or native CLI */
  def runMount(
      m: wvlet.lang.engine.catalog.lstore.WorkspaceMount,
      report: wvlet.lang.engine.catalog.lstore.WorkingCopy.Checkpoint => Unit
  ): Unit =
    m.stop()
    throw wvlet
      .lang
      .api
      .StatusCode
      .NOT_IMPLEMENTED
      .newException("wvlet workspace mount needs the JVM or native CLI")
