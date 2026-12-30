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
package wvlet.lang.compiler

/** Runs code on a stack as small as that of a server's thread */
object SmallStack:
  /** What `body` fails with, or null. `text` names it in the error of a hang */
  def errorOf(text: String)(body: => Unit): Throwable =
    var error: Throwable = null
    val run: Runnable    =
      () =>
        try
          body
        catch
          case e: Throwable =>
            error = e
    val thread = Thread(null, run, "deep-text", 1024 * 1024)
    thread.setDaemon(true)
    thread.start()
    // Scala Native is about 10 times slower in CI
    thread.join(200000)
    if thread.isAlive then
      throw AssertionError(s"No result within 200 seconds for ${text.take(100)}...")
    error

end SmallStack
