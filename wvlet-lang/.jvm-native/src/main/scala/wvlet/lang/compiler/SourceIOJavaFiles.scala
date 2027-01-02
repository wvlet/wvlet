package wvlet.lang.compiler

import wvlet.uni.io.IOPath

import java.io.IOException
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes

/** The file access of the JVM and Scala Native through Java's file API */
private[compiler] trait SourceIOJavaFiles extends SourceIOCompat:
  override def readGzipPrefix(filePath: String, bytes: Int): Array[Byte] = Gunzip.prefixOf(
    IOPath.parse(filePath).path,
    bytes
  )

  // Every compile checks every source file, and IO.info also resolves the owner, group, and
  // access flags: about 20x the cost of this one stat
  override def lastUpdatedAt(path: String): Long =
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
  override def folderUpdatedAt(path: String): Option[Long] =
    try
      Some(Files.getLastModifiedTime(Path.of(IOPath.parse(path).path)).toMillis)
    catch
      case _: IOException =>
        None

end SourceIOJavaFiles
