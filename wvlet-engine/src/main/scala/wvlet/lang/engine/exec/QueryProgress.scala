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

import wvlet.lang.compiler.connector.QueryState
import wvlet.lang.compiler.connector.QueryStats
import wvlet.lang.compiler.query.QueryProgressMonitor

import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.LongAdder

/**
  * Tells `monitor` how far a query is, from the threads running it: about every `intervalMillis`,
  * at one of the points where they check for a cancel
  */
final class QueryProgress(monitor: QueryProgressMonitor, intervalMillis: Long):
  private val start    = System.nanoTime()
  private val reported = AtomicLong(start)
  private val rows     = LongAdder()

  private[exec] def reportIfDue(): Unit =
    val now  = System.nanoTime()
    val last = reported.get()
    if now - last >= intervalMillis * 1000000 && reported.compareAndSet(last, now) then
      monitor.reportProgress(
        QueryStats(
          QueryState.Running,
          rowsProcessed = Some(rows.sum()),
          elapsedMs = Some((now - start) / 1000000)
        )
      )

  private def add(n: Int): Unit = rows.add(n.toLong)

object QueryProgress:
  /** Count `n` rows that a scan of the current thread's query returned */
  private[exec] def scanned(n: Int): Unit =
    val t = QueryToken.current
    if t != null && t.progress != null then
      t.progress.add(n)
