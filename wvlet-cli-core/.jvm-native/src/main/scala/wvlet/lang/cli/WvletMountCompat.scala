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
package wvlet.lang.cli

import wvlet.lang.engine.catalog.lstore.WorkingCopy
import wvlet.lang.engine.catalog.lstore.WorkspaceMount

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import scala.util.control.NonFatal

/** Runs a mount's loop, which needs threads: the JVM and native CLIs */
object WvletMountCompat:
  val supported: Boolean = true

  /**
    * Runs a mount until `wvlet workspace unmount` or Ctrl-C: ticks it every 200 ms, reporting each
    * checkpoint, and stops it with a last checkpoint
    */
  def run(m: WorkspaceMount, report: WorkingCopy.Checkpoint => Unit): Unit =
    val done = CountDownLatch(1)
    val hook = Thread(() =>
      m.requestStop()
      done.await(60, TimeUnit.SECONDS)
      ()
    )
    Runtime.getRuntime.addShutdownHook(hook)
    try
      try
        while !m.stopRequested do
          try
            m.tick()
              .foreach(c =>
                if c.commit.version.isDefined || c.parked.nonEmpty then
                  report(c)
              )
          catch
            case NonFatal(e) =>
              // A failed checkpoint (the store unreachable) retries at the next one
              System.err.println(s"Checkpoint failed: ${e.getMessage}")
          Thread.sleep(200)
      finally m.stop().foreach(report)
    finally
      done.countDown()
      try
        Runtime.getRuntime.removeShutdownHook(hook)
      catch
        case _: IllegalStateException =>
          ()

  end run

end WvletMountCompat
