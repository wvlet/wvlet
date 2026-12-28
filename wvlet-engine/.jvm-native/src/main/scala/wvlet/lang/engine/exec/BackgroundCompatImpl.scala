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
package wvlet.lang.engine.exec

import wvlet.uni.log.LogSupport

import scala.util.control.NonFatal

trait BackgroundCompatImpl extends BackgroundCompat with LogSupport:
  def every(millis: Long, name: String)(f: => Unit): AutoCloseable =
    // Held while `f` runs
    val lock   = Object()
    var closed = false
    val thread = Thread(
      () =>
        try
          while true do
            Thread.sleep(millis)
            try
              lock.synchronized {
                if !closed then
                  f
              }
            catch
              case NonFatal(e) =>
                debug(s"${name} failed: ${e}")
        catch
          case _: InterruptedException =>
            ()
      ,
      name
    )
    thread.setDaemon(true)
    thread.start()
    () =>
      lock.synchronized {
        closed = true
      }
      thread.interrupt()

  end every

end BackgroundCompatImpl
