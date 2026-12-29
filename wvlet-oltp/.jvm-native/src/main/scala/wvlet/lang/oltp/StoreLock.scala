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

import wvlet.lang.api.StatusCode
import wvlet.uni.io.FileLock
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.log.LogSupport

/**
  * The lock on an OLTP store folder (its `LOCK` file), held while one process has the store open: a
  * second process, such as a second Wvlet process, would run a second sequencer over the same log.
  */
class StoreLock private (path: String, lock: FileLock) extends LogSupport:
  /** Releases the lock and closes its file */
  def release(): Unit = lock.close()

  /**
    * Releases the lock once `stopped` holds, which says that nothing in this process writes to the
    * folder any more: now, or later on a thread of its own. The end of the process releases it too
    */
  def releaseWhen(stopped: => Boolean): Unit =
    if stopped then
      release()
    else
      warn(s"The OLTP store at ${path} still writes its files. Its folder stays locked until then")
      val t = Thread(
        () =>
          while !stopped do
            Thread.sleep(100)
          release()
        ,
        "oltp-unlock"
      )
      t.setDaemon(true)
      t.start()

object StoreLock:

  /**
    * Locks the store folder at `path`, creating it when missing
    *
    * @throws wvlet.lang.api.WvletLangException
    *   INVALID_ARGUMENT when the folder is already open in this or another process
    */
  def acquire(path: String): StoreLock =
    val lock =
      try
        FileSystem.tryLock(IOPath.parse(path) / "LOCK")
      catch
        case e: java.io.IOException =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"Can't lock the OLTP store at ${path}: ${e.getMessage}", e)
    lock match
      case Some(l) =>
        StoreLock(path, l)
      case None =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"The OLTP store at ${path} is already open in this or another process")

  /** Runs `body` with the lock on `path` held, releasing it when `body` fails */
  def openWith[A](path: String)(body: => A): (A, StoreLock) =
    val lock = acquire(path)
    try
      (body, lock)
    catch
      case e: Throwable =>
        lock.release()
        throw e

end StoreLock
