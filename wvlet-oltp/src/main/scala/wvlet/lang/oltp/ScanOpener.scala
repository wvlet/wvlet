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

import java.util.concurrent.ExecutionException
import java.util.concurrent.FutureTask
import java.util.concurrent.SynchronousQueue
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit

/**
  * Starts the scans of a merge. Each run whose first block isn't in memory costs a random read
  * before the merge can return a row, so those reads go on at the same time.
  */
private[oltp] object ScanOpener:
  private val maxThreads = 64

  // With all threads busy, the caller reads by itself
  private lazy val pool = ThreadPoolExecutor(
    0,
    maxThreads,
    10,
    TimeUnit.SECONDS,
    SynchronousQueue[Runnable](),
    { (r: Runnable) =>
      val t = Thread(r, "oltp-scan-open")
      t.setDaemon(true)
      t
    },
    ThreadPoolExecutor.CallerRunsPolicy()
  )

  /**
    * The scans of `sources`, in their order. No read goes on when this returns or throws, so the
    * caller may then let go of the runs' files
    */
  def open(
      sources: Seq[VersionedSource],
      from: Bytes,
      until: Option[Bytes],
      v: Long
  ): Seq[Iterator[Versioned]] =
    val tasks = sources.map(s =>
      Option.when(s.readsToScan(from, until))(
        FutureTask[Iterator[Versioned]] { () =>
          val it = s.scan(from, until, v)
          // Reads the first block
          it.hasNext
          it
        }
      )
    )
    val reads = tasks.flatten
    if reads.size < 2 then
      sources.map(_.scan(from, until, v))
    else
      var started = 0
      try
        reads
          .init
          .foreach { t =>
            pool.execute(t)
            started += 1
          }
        reads.last.run()
      finally
        awaitAll(reads.take(started))
      sources
        .zip(tasks)
        .map {
          case (_, Some(t)) =>
            try
              t.get()
            catch
              case e: ExecutionException =>
                throw e.getCause
          case (s, None) =>
            s.scan(from, until, v)
        }

  end open

  private def awaitAll(tasks: Seq[FutureTask[?]]): Unit =
    var interrupted = false
    tasks.foreach { t =>
      while !t.isDone do
        try
          t.get()
        catch
          case _: InterruptedException =>
            interrupted = true
          case _: ExecutionException =>
    }
    if interrupted then
      Thread.currentThread().interrupt()

end ScanOpener
