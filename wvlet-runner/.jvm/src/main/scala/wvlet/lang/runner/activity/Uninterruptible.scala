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
package wvlet.lang.runner.activity

import java.util.concurrent.ExecutionException
import java.util.concurrent.FutureTask

object Uninterruptible:
  /**
    * Runs `body` to its end on a thread of its own when the caller is interrupted, or was before. A
    * store may write what it was asked to although its caller was interrupted, so a change of two
    * steps would stop halfway. The caller is interrupted again afterwards
    */
  def apply[A](body: => A): A =
    val task   = FutureTask[A](() => body)
    val thread = Thread(task, "wvlet-uninterruptible")
    thread.setDaemon(true)
    thread.start()
    var interrupted = false
    try
      var result = Option.empty[A]
      while result.isEmpty do
        try
          result = Some(task.get())
        catch
          case _: InterruptedException =>
            interrupted = true
          case e: ExecutionException =>
            throw e.getCause
      result.get
    finally
      if interrupted then
        Thread.currentThread().interrupt()

end Uninterruptible
