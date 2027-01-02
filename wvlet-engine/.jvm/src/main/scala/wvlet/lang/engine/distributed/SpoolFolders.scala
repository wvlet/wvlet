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
package wvlet.lang.engine.distributed

import wvlet.uni.log.LogSupport

import java.io.File
import java.io.IOException
import java.nio.channels.FileChannel
import java.nio.file.DirectoryIteratorException
import java.nio.file.Files
import java.nio.file.LinkOption.NOFOLLOW_LINKS
import java.nio.file.Path
import java.nio.file.StandardOpenOption.CREATE_NEW
import java.nio.file.StandardOpenOption.WRITE
import java.nio.file.attribute.UserPrincipal
import scala.jdk.CollectionConverters.*
import scala.util.Using

/**
  * The spool folders of worker processes. A worker holds a lock on its folder for as long as it
  * lives, so the folders of workers that were killed can be told from those in use
  */
private[distributed] object SpoolFolders extends LogSupport:
  private val Prefix   = "wvlet-spool-"
  private val LockFile = "lock"

  // Held until the process ends. Closing any channel of a file ends this process's locks on it, so
  // deleteLeftOvers never opens these
  private val own = scala.collection.mutable.Map.empty[Path, FileChannel]

  /** A new folder in `parent` that only this user can read, locked by this process */
  def create(parent: Path): File = synchronized {
    Files.createDirectories(parent)
    val dir     = Files.createTempDirectory(parent, Prefix).toRealPath()
    val pending = dir.resolve(s"${LockFile}.new")
    val channel = FileChannel.open(pending, CREATE_NEW, WRITE)
    own(dir) = channel
    try
      // Named once it is locked: another worker may look at the folder in between
      if channel.tryLock() != null then
        Files.move(pending, dir.resolve(LockFile))
    catch
      case e: IOException =>
        debug(s"No file locks in ${parent}, so ${dir} stays if this worker is killed: ${e}")
    parent.resolve(dir.getFileName).toFile
  }

  /**
    * Delete the spool folders beside `spool`, a folder of this process, whose workers are gone. The
    * place may be shared with other users: only this user's folders count, and links aren't
    * followed
    */
  def deleteLeftOvers(spool: File): Unit = synchronized {
    try
      val dir      = spool.toPath.toRealPath()
      val user     = Files.getOwner(dir)
      val siblings = entriesOf(dir.getParent, s"${Prefix}*")
      siblings.filterNot(own.contains).foreach(deleteLeftOver(_, user))
    catch
      case e: IOException =>
        warn(s"Can't look for spool folders of ended workers beside ${spool}: ${e}")
  }

  private def deleteLeftOver(dir: Path, user: UserPrincipal): Unit =
    try
      val lock = dir.resolve(LockFile)
      if Files.isDirectory(dir, NOFOLLOW_LINKS) && Files.getOwner(dir, NOFOLLOW_LINKS) == user &&
        Files.isRegularFile(lock, NOFOLLOW_LINKS)
      then
        Using.resource(FileChannel.open(lock, WRITE, NOFOLLOW_LINKS)) { channel =>
          if channel.tryLock() != null then
            info(s"Deleting ${dir}, the spool folder of a worker that is gone")
            delete(dir)
        }
    catch
      case e: IOException =>
        debug(s"Keeping ${dir}: ${e}")

  /** Delete a worker's spool folder at its end */
  def delete(spool: File): Unit =
    try
      delete(spool.toPath)
    catch
      case e: IOException =>
        warn(s"Failed to delete ${spool}: ${e}")

  private def entriesOf(dir: Path, glob: String): List[Path] =
    try
      Using.resource(Files.newDirectoryStream(dir, glob))(_.asScala.toList)
    catch
      // Not an IOException, which the callers expect
      case e: DirectoryIteratorException =>
        throw e.getCause

  // The lock file goes last, so that the rest is still found if this process is killed meanwhile
  private def delete(dir: Path): Unit =
    entriesOf(dir, "*")
      .sortBy(_.getFileName.toString == LockFile)
      .foreach { f =>
        if Files.isDirectory(f, NOFOLLOW_LINKS) then
          delete(f)
        else
          Files.deleteIfExists(f)
      }
    Files.deleteIfExists(dir)

end SpoolFolders
