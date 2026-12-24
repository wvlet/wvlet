package wvlet.lang.compiler

import wvlet.uni.io.FileSystemInit
import wvlet.uni.io.Gzip
import wvlet.uni.io.IO
import wvlet.uni.io.IOPath
import wvlet.uni.io.ListOptions
import wvlet.uni.io.WriteMode

import java.nio.charset.StandardCharsets

trait SourceIOCompat:
  // Bind uni's JS FileSystem impl (Node.js fs/path/os/zlib) once at class-load time. Same
  // body lives in `.jvm` and `.native` — uni's `IO` API is identical across backends, but the
  // crossProject layout doesn't natively share a single source folder. wvlet-lang.js targets
  // Node only; browser embedding (e.g. the legacy playground) is out of scope.
  FileSystemInit.init()

  def readAsString(filePath: String): String = IO.readString(IOPath.parse(filePath))

  def readGzipAsString(filePath: String): String =
    new String(readGzipAsBytes(filePath), StandardCharsets.UTF_8)

  def readAsBytes(filePath: String): Array[Byte] = IO.readBytes(IOPath.parse(filePath))

  def readGzipAsBytes(filePath: String): Array[Byte] = Gzip.decompress(readAsBytes(filePath))

  def readGzipPrefix(filePath: String, bytes: Int): Array[Byte] = readGzipAsBytes(filePath).take(
    bytes
  )

  def existsFile(path: String): Boolean = IO.exists(IOPath.parse(path))

  def isDirectory(path: String): Boolean = IO.isDirectory(IOPath.parse(path))

  def listFiles(path: String): List[String] =
    val p = IOPath.parse(path)
    if IO.isDirectory(p) then
      IO.list(p, ListOptions.default).map(_.path).toList
    else
      Nil

  def lastUpdatedAt(path: String): Long =
    val p = IOPath.parse(path)
    if IO.exists(p) then
      IO.info(p).lastModified.map(_.toEpochMilli).getOrElse(0L)
    else
      0L

  /**
    * The time of the last change of the entries of a folder. None for a link, whose own time says
    * nothing about the folder it leads to
    */
  def folderUpdatedAt(path: String): Option[Long] =
    val info = IO.info(IOPath.parse(path))
    if info.isSymbolicLink then
      None
    else
      info.lastModified.map(_.toEpochMilli)

  def fileName(path: String): String = path.split("/").lastOption.getOrElse(path)

  def writeString(path: String, content: String): Unit =
    val target = IOPath.parse(path)
    target.parent.foreach(IO.createDirectoryIfNotExists)
    IO.writeString(target, content, WriteMode.Create)

  def deleteFile(path: String): Unit = IO.deleteIfExists(IOPath.parse(path))

end SourceIOCompat
