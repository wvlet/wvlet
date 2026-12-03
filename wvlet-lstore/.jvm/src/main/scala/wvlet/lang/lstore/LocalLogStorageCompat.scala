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
package wvlet.lang.lstore

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.FileAlreadyExistsException
import java.nio.file.FileVisitResult
import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.nio.file.SimpleFileVisitor
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption
import java.nio.file.attribute.BasicFileAttributes
import java.util.UUID
import scala.jdk.CollectionConverters.*
import scala.util.Using

private[lstore] object LocalLogStorageCompat:
  def open(root: String): LogStorage = JvmLocalLogStorage(Path.of(root))

/** [[LocalLogStorage]] on the JVM */
class JvmLocalLogStorage(val root: Path) extends LogStorage:
  private val tmpDir       = root.resolve(JvmLocalLogStorage.tmpFolder)
  private val syncsFolders = !sys.props.get("os.name").exists(_.startsWith("Windows"))

  override def read(path: String): Option[Array[Byte]] =
    LogStorage.checkPath(path)
    try
      Some(Files.readAllBytes(resolve(path)))
    catch
      case _: NoSuchFileException =>
        None

  override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
    LogStorage.checkPath(path)
    val target = resolve(path)
    val tmp    = writeTemp(bytes)
    try
      makeFolder(target.getParent)
      val created =
        try
          Files.createLink(target, tmp)
          true
        catch
          case _: FileAlreadyExistsException =>
            false
      // Also when another process took the name: it may have crashed before syncing, and the
      // caller acts on what is there
      syncFolder(target.getParent)
      created
    finally
      Files.deleteIfExists(tmp)

  override def put(path: String, bytes: Array[Byte]): Unit =
    LogStorage.checkPath(path)
    val target = resolve(path)
    val tmp    = writeTemp(bytes)
    try
      makeFolder(target.getParent)
      Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
      syncFolder(target.getParent)
    finally
      Files.deleteIfExists(tmp)

  override def delete(path: String): Unit =
    LogStorage.checkPath(path)
    val target = resolve(path)
    if Files.deleteIfExists(target) then
      syncFolder(target.getParent)

  override def list(prefix: String, after: Option[String], limit: Int): Seq[String] =
    LogStorage.checkPrefix(prefix)
    val slash = prefix.lastIndexOf('/')
    val dir   =
      if slash < 0 then
        root
      else
        resolve(prefix.substring(0, slash))
    val found = Vector.newBuilder[String]
    if Files.isDirectory(dir) then
      Files.walkFileTree(
        dir,
        new SimpleFileVisitor[Path]:
          override def preVisitDirectory(d: Path, attrs: BasicFileAttributes): FileVisitResult =
            if d == tmpDir then
              FileVisitResult.SKIP_SUBTREE
            else
              FileVisitResult.CONTINUE

          override def visitFile(f: Path, attrs: BasicFileAttributes): FileVisitResult =
            if attrs.isRegularFile && !f.getFileName.toString.startsWith(".") then
              val p = root.relativize(f).iterator().asScala.mkString("/")
              if p.startsWith(prefix) && after.forall(p > _) then
                found += p
            FileVisitResult.CONTINUE

          // A file another process removed while this one walks the folder
          override def visitFileFailed(f: Path, e: IOException): FileVisitResult =
            e match
              case _: NoSuchFileException =>
                FileVisitResult.CONTINUE
              case _ =>
                throw e
      )
    found.result().sorted.take(limit)

  end list

  private def resolve(path: String): Path = root.resolve(path)

  private def writeTemp(bytes: Array[Byte]): Path =
    Files.createDirectories(tmpDir)
    val tmp = tmpDir.resolve(UUID.randomUUID().toString)
    try
      Using.resource(
        FileChannel.open(tmp, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)
      ) { ch =>
        val buf = ByteBuffer.wrap(bytes)
        while buf.hasRemaining do
          ch.write(buf)
        ch.force(true)
      }
      tmp
    catch
      case e: Throwable =>
        Files.deleteIfExists(tmp)
        throw e

  /** Creates `dir` and its missing parents, syncing the parent of each folder it creates */
  private def makeFolder(dir: Path): Unit =
    if !Files.isDirectory(dir) then
      makeFolder(dir.getParent)
      try
        Files.createDirectory(dir)
        syncFolder(dir.getParent)
      catch
        case _: FileAlreadyExistsException =>
          ()

  // A new name is durable only after its folder is synced. Windows can't open a folder as a file
  private def syncFolder(dir: Path): Unit =
    if syncsFolders then
      Using.resource(FileChannel.open(dir, StandardOpenOption.READ))(_.force(true))

end JvmLocalLogStorage

object JvmLocalLogStorage:
  /** Temporary files live here until they are linked or moved to their names */
  val tmpFolder = ".tmp"
