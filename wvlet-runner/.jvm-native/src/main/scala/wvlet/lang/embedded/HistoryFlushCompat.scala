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
package wvlet.lang.embedded

/** Writes the query history from a daemon thread, which runs only while there are records */
private[embedded] object HistoryFlushCompat:
  private val DelayMillis = 1000L

  def flusher(write: () => Unit): HistoryFlusher = ThreadFlusher(write)

  private class ThreadFlusher(write: () => Unit) extends HistoryFlusher:
    private var scheduled = false

    private def start(body: => Unit): Thread =
      val t = Thread(() => body, "wvlet-query-history")
      t.setDaemon(true)
      t.start()
      t

    override def added(pending: Int): Unit =
      val first = synchronized {
        val s = !scheduled
        scheduled = true
        s
      }
      if first then
        start {
          Thread.sleep(DelayMillis)
          synchronized {
            scheduled = false
          }
          write()
        }

    // On a thread of its own, so that an interrupt of the caller doesn't stop a write
    override def flush(timeoutMillis: Long): Unit =
      try
        start(write()).join(timeoutMillis)
      catch
        case _: InterruptedException =>
          Thread.currentThread().interrupt()

  end ThreadFlusher

end HistoryFlushCompat
