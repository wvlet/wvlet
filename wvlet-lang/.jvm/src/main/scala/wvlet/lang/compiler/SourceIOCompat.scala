package wvlet.lang.compiler

import wvlet.uni.io.FileSystemInit
import wvlet.uni.io.Gzip
import wvlet.uni.io.IO
import wvlet.uni.io.IOPath
import wvlet.uni.io.ListOptions
import wvlet.uni.io.WriteMode

import java.io.IOException
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes

trait SourceIOCompat:
  // Bind uni's JVM FileSystem impl once at class-load time so callers don't need to know about
  // FileSystemInit. The Native folder has the same trait body except lastUpdatedAt — uni's `IO`
  // API works identically on both backends, but cross-project layout doesn't natively let JVM
  // and Native share a single source folder.
  FileSystemInit.init()

  def readAsString(filePath: String): String = IO.readString(IOPath.parse(filePath))

  def readGzipAsString(filePath: String): String =
    new String(readGzipAsBytes(filePath), StandardCharsets.UTF_8)

  def readAsBytes(filePath: String): Array[Byte] = IO.readBytes(IOPath.parse(filePath))

  def readGzipAsBytes(filePath: String): Array[Byte] = Gzip.decompress(readAsBytes(filePath))

  /** The first `bytes` bytes of the inflated text of a file, or all of them if it has fewer */
  def readGzipPrefix(filePath: String, bytes: Int): Array[Byte] = Gunzip.prefixOf(filePath, bytes)

  def existsFile(path: String): Boolean = IO.exists(IOPath.parse(path))

  def isDirectory(path: String): Boolean = IO.isDirectory(IOPath.parse(path))

  def listFiles(path: String): List[String] =
    val p = IOPath.parse(path)
    if IO.isDirectory(p) then
      IO.list(p, ListOptions.default).map(_.path).toList
    else
      Nil

  // Every compile checks every source file, and IO.info also resolves the owner, group, and
  // access flags: about 20x the cost of this one stat
  def lastUpdatedAt(path: String): Long =
    try
      val p     = Path.of(IOPath.parse(path).path)
      val attrs = Files.readAttributes(p, classOf[BasicFileAttributes], LinkOption.NOFOLLOW_LINKS)
      val time  = attrs.lastModifiedTime.toMillis
      // An edit of the linked file and a link to another file are both changes
      if attrs.isSymbolicLink then
        time max Files.getLastModifiedTime(p).toMillis
      else
        time
    catch
      case _: IOException =>
        0L

  /** The time of the last change of the entries of a folder, also of one that `path` links to */
  def folderUpdatedAt(path: String): Option[Long] =
    try
      Some(Files.getLastModifiedTime(Path.of(IOPath.parse(path).path)).toMillis)
    catch
      case _: IOException =>
        None

  def fileName(path: String): String = path.split("/").lastOption.getOrElse(path)

  def writeString(path: String, content: String): Unit =
    val target = IOPath.parse(path)
    target.parent.foreach(IO.createDirectoryIfNotExists)
    IO.writeString(target, content, WriteMode.Create)

  def deleteFile(path: String): Unit = IO.deleteIfExists(IOPath.parse(path))

end SourceIOCompat
