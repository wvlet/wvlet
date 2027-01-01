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
  def errorOf(text: String, stackBytes: Long = 1024 * 1024)(body: => Unit): Throwable =
    var error: Throwable = null
    val run: Runnable    =
      () =>
        try
          body
        catch
          case e: Throwable =>
            error = e
    val thread = Thread(null, run, "deep-text", stackBytes)
    thread.setDaemon(true)
    thread.start()
    thread.join(20000)
    if thread.isAlive then
      // Where the thread hangs, as the caller's own stack doesn't tell
      val frames = thread.getStackTrace.take(40).mkString("\n  ")
      throw AssertionError(
        s"No result within 20 seconds for ${text.take(100)}...: ${thread.getState} at\n  ${frames}"
      )
    error

end SmallStack
