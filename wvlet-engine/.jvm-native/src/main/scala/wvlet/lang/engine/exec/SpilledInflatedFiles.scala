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

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.Gunzip

import java.io.FileInputStream
import java.io.FileOutputStream
import java.io.IOException
import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.ReentrantLock
import scala.collection.mutable

/**
  * [[InflatedFiles]] in spill folders under `directory`. A file is deleted once nothing has read it
  * for `idleMillis`, or as the process exits. Both passes over a file, a task per part, and the
  * next query thus read one copy, and none of them has to tell that it is done
  */
private[engine] final class SpilledInflatedFiles(directory: => String, idleMillis: Long = 60000L)
    extends InflatedFiles:
  private final class Entry:
    // Held while the file is inflated
    val inflating         = ReentrantLock()
    var space: SpillSpace = null
    var file: String      = null
    // Guarded by the entries
    var readers = 0
    var usedAt  = 0L

  private val entries         = mutable.HashMap.empty[Any, Entry]
  private var sweeper: Thread = null

  /** The number of files kept (for tests) */
  private[engine] def size: Int = entries.synchronized(entries.size)

  def reading[A](path: String, key: Any, checked: (=> Unit) => Unit)(body: String => A): A =
    val e = entries.synchronized {
      val e = entries.getOrElseUpdate(key, Entry())
      e.readers += 1
      e
    }
    try
      awaitTurn(e.inflating)
      try
        if e.file == null then
          checked(inflate(path, e))
      catch
        case ex: Throwable =>
          discard(e)
          throw ex
      finally
        e.inflating.unlock()
      body(e.file)
    finally
      entries.synchronized {
        e.readers -= 1
        e.usedAt = System.nanoTime()
        if e.file == null && e.readers == 0 then
          entries.remove(key)
        else if e.file != null && sweeper == null then
          sweeper = Thread(() => sweep(), "wvlet-inflated-files")
          sweeper.setDaemon(true)
          sweeper.start()
      }

  end reading

  private def awaitTurn(lock: ReentrantLock): Unit =
    try
      while !QueryToken.awaiting(() => lock.tryLock(100, TimeUnit.MILLISECONDS)) do
        QueryToken.check()
    catch
      case _: InterruptedException =>
        TaskRunner.restoreInterrupt()
        throw StatusCode.QUERY_CANCELLED.newException("The query was cancelled")

  private def discard(e: Entry): Unit =
    e.file = null
    if e.space != null then
      e.space.close()
      e.space = null

  private def inflate(path: String, e: Entry): Unit =
    val space = SpillCompat.newSpace(directory)
    e.space = space
    val file = space.newTextFile()
    val in   = FileInputStream(path)
    try
      val out = FileOutputStream(file)
      try Gunzip.run(
          in.read(_),
          (buffer, n) =>
            QueryToken.check()
            try
              out.write(buffer, 0, n)
            catch
              case ex: IOException =>
                throw StatusCode
                  .RESOURCE_EXHAUSTED
                  .newException(s"Can't write the inflated text of ${path} to ${file}", ex)
        )
      finally out.close()
    finally
      in.close()
    e.file = file

  // Runs while there are files
  private def sweep(): Unit =
    var done = false
    while !done do
      Thread.sleep(math.max(1L, idleMillis / 4))
      val now  = System.nanoTime()
      val idle = entries.synchronized {
        val found =
          entries.filter((_, e) => e.readers == 0 && now - e.usedAt >= idleMillis * 1000000L).toSeq
        found.foreach((k, _) => entries.remove(k))
        if entries.isEmpty then
          sweeper = null
          done = true
        found.map(_._2)
      }
      idle.foreach(discard)

end SpilledInflatedFiles
