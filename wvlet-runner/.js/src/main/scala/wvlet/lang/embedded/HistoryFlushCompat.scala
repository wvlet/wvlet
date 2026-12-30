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

/** Writes the query history on the only thread: rarely while queries run, and at close */
private[embedded] object HistoryFlushCompat:
  private val BatchSize      = 100
  private val IntervalMillis = 10000L

  def flusher(write: () => Unit): HistoryFlusher =
    new HistoryFlusher:
      private var writtenAt = System.currentTimeMillis()

      private def writeNow(): Unit =
        write()
        writtenAt = System.currentTimeMillis()

      override def added(pending: Int): Unit =
        if pending >= BatchSize || System.currentTimeMillis() - writtenAt > IntervalMillis then
          writeNow()

      override def flush(timeoutMillis: Long): Unit = writeNow()
