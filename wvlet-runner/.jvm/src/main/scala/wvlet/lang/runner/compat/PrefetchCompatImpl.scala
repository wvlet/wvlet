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

import java.util.concurrent.Callable
import java.util.concurrent.ExecutionException
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger

private[runner] trait PrefetchCompatImpl:
  /** The most bytes of one response */
  def maxResponseBytes: Int = Int.MaxValue

  /** Tasks run on `parallelism` daemon threads, dropped by [[Prefetcher.close]] */
  def newPrefetcher(parallelism: Int): Prefetcher =
    if parallelism <= 1 then
      NoPrefetcher
    else
      ThreadPrefetcher(parallelism)

private class ThreadPrefetcher(parallelism: Int) extends Prefetcher:
  private val pool: ExecutorService = Executors.newFixedThreadPool(
    parallelism,
    r =>
      val t = Thread(r, s"wvlet-prefetch-${ThreadPrefetcher.counter.incrementAndGet()}")
      t.setDaemon(true)
      t
  )

  def start[A](task: () => A): Pending[A] =
    val f = pool.submit((() => task()): Callable[A])
    new Pending[A]:
      def get(): A =
        try
          f.get()
        catch
          case e: ExecutionException if e.getCause != null =>
            throw e.getCause

  override def close(): Unit = pool.shutdownNow()

private object ThreadPrefetcher:
  private val counter = AtomicInteger()
