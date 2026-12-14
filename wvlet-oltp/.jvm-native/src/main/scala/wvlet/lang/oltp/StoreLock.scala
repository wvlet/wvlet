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
  *
  * Folders held in this process are also tracked here, checked before any file is opened: on Scala
  * Native the lock is a POSIX record lock, which a second lock in the same process doesn't conflict
  * with, and which closing any descriptor of the file drops.
  */
class StoreLock private (key: String, lock: FileLock):
  private var released = false

  /** Releases the lock and closes its file */
  def release(): Unit = StoreLock.synchronized {
    if !released then
      released = true
      try
        if lock.isValid then
          lock.release()
      finally
        try lock.channel().close()
        finally StoreLock.held -= key
  }

object StoreLock:
  // Store folders this process holds, by real path
  private val held = scala.collection.mutable.Set.empty[String]

  /**
    * Locks the store folder at `path`, creating it when missing
    *
    * @throws wvlet.lang.api.WvletLangException
    *   INVALID_ARGUMENT when the folder is already open in this or another process
    */
  def acquire(path: String): StoreLock =
    val dir = Paths.get(path)
    Files.createDirectories(dir)
    val key = dir.toRealPath().toString
    synchronized {
      if !held.add(key) then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"The OLTP store at ${path} is already open in this process")
    }
    try
      lockFile(dir, path, key)
    catch
      case e: Throwable =>
        synchronized(held -= key)
        throw e

  private def lockFile(dir: java.nio.file.Path, path: String, key: String): StoreLock =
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
    StoreLock(key, lock)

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
