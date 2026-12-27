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
package wvlet.lang.runner.compat

private[runner] trait HeartbeatCompatImpl extends HeartbeatCompat:
  override def isSupported: Boolean = true

  override def start(periodMillis: Long)(task: => Unit): AutoCloseable =
    val lock   = Object()
    var closed = false
    val thread = Thread(() =>
      lock.synchronized {
        while !closed do
          lock.wait(periodMillis)
          if !closed then
            task
      }
    )
    thread.setDaemon(true)
    thread.setName("wvlet-heartbeat")
    thread.start()
    () =>
      lock.synchronized {
        closed = true
        lock.notifyAll()
      }
