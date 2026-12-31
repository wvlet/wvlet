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
package wvlet.lang.oltp

import wvlet.uni.log.LogSupport

import java.util.concurrent.TimeUnit
import scala.util.control.NonFatal

/**
  * Tells a standby when it may try to take over a replicated log: once a majority of the log nodes
  * hasn't heard from the writer for `takeoverMillis`. A writer that so many nodes don't hear can't
  * commit either. A standby that reaches too few nodes itself never tries.
  *
  * It only decides when to try. That a wrong guess loses nothing is up to the epochs: the writer is
  * then fenced (`Epoch.lean`).
  *
  * @param askMillis
  *   how long to wait between two questions to a node
  */
class WriterWatch(nodes: IndexedSeq[LogNodeClient], takeoverMillis: Long, askMillis: Long = 500)
    extends AutoCloseable
    with LogSupport:
  // Which nodes said last that the writer has been silent for long enough. Guarded by `this`
  private val isSilent = Array.fill(nodes.size)(false)
  // The epoch that each node promised, as it said last
  private val promises = Array.fill(nodes.size)(0L)
  private var closed   = false

  // A node that doesn't answer must not hold up the others
  private val threads = nodes
    .indices
    .map { i =>
      val t = Thread(() => ask(i), s"oltp-writer-watch-${nodes(i).id}")
      t.setDaemon(true)
      t.start()
      t
    }

  private def ask(i: Int): Unit =
    var running = true
    while running do
      val silent =
        try
          // Also of a node without a log: a new log needs its first writer
          val info = nodes(i).info()
          synchronized {
            promises(i) = info.promised
          }
          info.silentMillis >= takeoverMillis
        catch
          case NonFatal(e) =>
            debug(s"Log node ${nodes(i).id} didn't answer: ${e.getMessage}")
            false
      synchronized {
        isSilent(i) = silent
        notifyAll()
        if !closed then
          wait(askMillis)
        running = !closed
      }

  /**
    * Waits up to `millis` until the writer is gone. False when it isn't, or when this is closed
    */
  def awaitSilence(millis: Long): Boolean = synchronized {
    val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis)
    def left     = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())
    def isGone   = 2 * isSilent.count(identity) > nodes.size
    while !closed && !isGone && left > 0 do
      wait(left)
    !closed && isGone
  }

  /** The epoch of the last writer that reached a node, as far as the nodes said */
  def promised: Long = synchronized(promises.max)

  override def close(): Unit = synchronized {
    closed = true
    notifyAll()
  }

end WriterWatch
