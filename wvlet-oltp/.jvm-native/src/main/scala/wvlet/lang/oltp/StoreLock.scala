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

import java.nio.channels.FileChannel
import java.nio.channels.FileLock
import java.nio.channels.OverlappingFileLockException
import java.nio.file.Files
import java.nio.file.Paths
import java.nio.file.StandardOpenOption

/**
  * The lock on an OLTP store folder (its `LOCK` file), held while one process has the store open: a
  * second process, such as a `PgServerMain` next to a Wvlet process, would run a second sequencer
  * over the same log. Uses java.nio file locks, which the JVM and Scala Native's javalib both
  * provide; uni has no file lock yet.
  */
class StoreLock private (lock: FileLock):
  /** Releases the lock and closes its file */
  def release(): Unit =
    try
      if lock.isValid then
        lock.release()
    finally lock.channel().close()

object StoreLock:
  /**
    * Locks the store folder at `path`, creating it when missing
    *
    * @throws wvlet.lang.api.WvletLangException
    *   INVALID_ARGUMENT when the folder is already open in this or another process
    */
  def acquire(path: String): StoreLock =
    val dir = Paths.get(path)
    Files.createDirectories(dir)
    val channel = FileChannel.open(
      dir.resolve("LOCK"),
      StandardOpenOption.CREATE,
      StandardOpenOption.WRITE
    )
    def fail(msg: String, cause: Throwable = null): Nothing =
      channel.close()
      throw StatusCode.INVALID_ARGUMENT.newException(msg, cause)
    val lock =
      try
        channel.tryLock()
      catch
        case e: OverlappingFileLockException =>
          fail(s"The OLTP store at ${path} is already open in this process", e)
        case e: java.io.IOException =>
          fail(s"Can't lock the OLTP store at ${path}: ${e.getMessage}", e)
    if lock == null then
      fail(s"The OLTP store at ${path} is open in another process")
    StoreLock(lock)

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
