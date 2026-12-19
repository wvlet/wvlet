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

/** Writes raw bytes to standard output */
object WvletWorkspaceCompat:
  def writeStdout(bytes: Array[Byte]): Unit =
    System.out.write(bytes)
    System.out.flush()

  /**
    * Runs a mount until `wvlet workspace unmount` or Ctrl-C: ticks it every 200 ms, reporting each
    * checkpoint, and stops it with a last checkpoint
    */
  def runMount(
      m: wvlet.lang.engine.catalog.lstore.WorkspaceMount,
      report: wvlet.lang.engine.catalog.lstore.WorkingCopy.Checkpoint => Unit
  ): Unit =
    val done = java.util.concurrent.CountDownLatch(1)
    val hook = Thread(() =>
      m.requestStop()
      done.await(60, java.util.concurrent.TimeUnit.SECONDS)
      ()
    )
    Runtime.getRuntime.addShutdownHook(hook)
    try
      while !m.stopRequested do
        try
          m.tick()
            .foreach(c =>
              if c.commit.version.isDefined || c.parked.nonEmpty then
                report(c)
            )
        catch
          case e: wvlet.lang.api.WvletLangException =>
            // A failed checkpoint (the store unreachable) retries at the next one
            System.err.println(s"Checkpoint failed: ${e.getMessage}")
        Thread.sleep(200)
      m.stop().foreach(report)
    finally
      done.countDown()
      try
        Runtime.getRuntime.removeShutdownHook(hook)
      catch
        case _: IllegalStateException =>
          ()

  end runMount

end WvletWorkspaceCompat
