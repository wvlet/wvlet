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

import wvlet.lang.api.StatusCode
import wvlet.uni.io.FileSystem
import wvlet.uni.io.FileType
import wvlet.uni.io.IOOperationException
import wvlet.uni.io.IOPath
import wvlet.uni.io.ListOptions
import wvlet.uni.io.NoSuchFileException
import wvlet.uni.io.WriteMode
import wvlet.uni.io.WriteOptions
import wvlet.uni.util.ULID

/**
  * A [[LogStorage]] in a local folder. `putIfAbsent` writes a temporary file, syncs it, and
  * hard-links it to its name, which fails when the name is taken; then it syncs the folder. A
  * reader therefore never sees a partial file.
  *
  * One implementation over uni's [[FileSystem]] serves the JVM, Native, and Node.js, so the CLIs
  * share databases. Browsers have none.
  */
object LocalLogStorage:
  /** Temporary files live here until they are linked or moved to their names */
  val tmpFolder = ".tmp"

  /** The storage in folder `root`, which is created on the first write */
  def apply(root: String): LogStorage =
    if FileSystem.isBrowser then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(s"Local log storage needs a file system; browsers have none: ${root}")
    new LocalLogStorage(IOPath.parse(root))

/** [[LocalLogStorage]] in folder `root` */
class LocalLogStorage(val root: IOPath) extends LogStorage:
  private val fs      = FileSystem
  private val tmpDir  = root / LocalLogStorage.tmpFolder
  private val durable = WriteOptions.default.withMode(WriteMode.CreateNew).withSync(true)

  override def read(path: String): Option[Array[Byte]] =
    LogStorage.checkPath(path)
    val target = resolve(path)
    try
      Some(fs.readBytes(target))
    catch
      case _: NoSuchFileException =>
        None
      case _: IOOperationException if fs.isFile(target) =>
        // Scala Native's uni names a failed open by checking the file afterwards, so a batch
        // committed in between reads as another error
        Some(fs.readBytes(target))

  override def readRange(path: String, offset: Long, length: Long): Option[Array[Byte]] =
    LogStorage.checkPath(path)
    val target = resolve(path)
    if !fs.isFile(target) then
      None
    else
      val in = fs.readStream(target)
      try
        // skip() may stop short; reading advances until the offset or the end of the file
        var skipped = 0L
        var eof     = false
        val scratch = Array.ofDim[Byte](8192)
        while skipped < offset && !eof do
          val n = in.skip(offset - skipped)
          if n > 0 then
            skipped += n
          else
            val r = in.read(scratch, 0, (offset - skipped).min(scratch.length).toInt)
            if r < 0 then
              eof = true
            else
              skipped += r
        val buf  = Array.ofDim[Byte](length.min(Int.MaxValue).toInt)
        var read = 0
        var n    = 0
        while read < buf.length && {
            n = in.read(buf, read, buf.length - read)
            n > 0
          }
        do
          read += n
        Some(
          if read == buf.length then
            buf
          else
            java.util.Arrays.copyOf(buf, read)
        )
      finally
        in.close()
      end try
    end if

  end readRange

  override def readChunks(path: String, chunkSize: Int): Option[Iterator[Array[Byte]]] =
    LogStorage.checkPath(path)
    val target = resolve(path)
    Option.when(fs.isFile(target)) {
      // The reader allocates a whole chunk first, even for a file of a few bytes. The size of a
      // symbolic link isn't that of its file
      val info = fs.info(target)
      val size =
        if info.fileType == FileType.File then
          info.size.max(1L).min(chunkSize.toLong).toInt
        else
          chunkSize
      fs.readChunks(target, size)
    }

  override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
    LogStorage.checkPath(path)
    val target = resolve(path)
    val tmp    = writeTemp(bytes)
    try
      makeFolder(parentOf(target))
      val created = fs.moveIfAbsent(tmp, target)
      // Also when another process took the name: it may have crashed before syncing, and the
      // caller acts on what is there
      fs.syncDirectory(parentOf(target))
      created
    finally
      fs.deleteIfExists(tmp)

  override def put(path: String, bytes: Array[Byte]): Unit =
    LogStorage.checkPath(path)
    val target = resolve(path)
    val tmp    = writeTemp(bytes)
    try
      makeFolder(parentOf(target))
      fs.atomicReplace(tmp, target)
      fs.syncDirectory(parentOf(target))
    finally
      fs.deleteIfExists(tmp)

  // Streams to a synced temporary file, then moves it into place as put does
  override def putStream(path: String)(write: java.io.OutputStream => Unit): Unit =
    LogStorage.checkPath(path)
    val target = resolve(path)
    val tmp    = tmpDir / ULID.newULIDString
    try
      makeFolder(tmpDir)
      // Writers may close the stream themselves; it syncs and closes once
      val out = CloseOnce(fs.writeStream(tmp, durable))
      try write(out)
      finally out.close()
      makeFolder(parentOf(target))
      fs.atomicReplace(tmp, target)
      fs.syncDirectory(parentOf(target))
    finally
      fs.deleteIfExists(tmp)

  override def delete(path: String): Unit =
    LogStorage.checkPath(path)
    val target = resolve(path)
    if fs.delete(target) then
      fs.syncDirectory(parentOf(target))

  // Syncs each folder once, not once per file
  override def deleteAll(paths: Seq[String]): Unit =
    paths.foreach(LogStorage.checkPath)
    paths.map(resolve).filter(fs.delete).map(parentOf).distinct.foreach(fs.syncDirectory)

  override def info(path: String): Option[LogFileInfo] =
    LogStorage.checkPath(path)
    val target = resolve(path)
    try
      Option
        .when(fs.isFile(target))(fs.info(target))
        .flatMap(i => i.lastModified.map(t => LogFileInfo(i.size, t.toEpochMilli)))
    catch
      // Removed by another process since the check
      case _: NoSuchFileException =>
        None

  override def list(prefix: String, after: Option[String], limit: Int): Seq[String] =
    LogStorage.checkPrefix(prefix)
    val slash = prefix.lastIndexOf('/')
    val dir   =
      if slash < 0 then
        root
      else
        resolve(prefix.substring(0, slash))
    // A recursive listing skips files another process removes while it walks the folder
    def isLogFile(p: IOPath, segments: Seq[String], rel: String): Boolean =
      segments.head != LocalLogStorage.tmpFolder && !segments.last.startsWith(".") &&
        rel.startsWith(prefix) && after.forall(rel > _) && fs.isFile(p)

    fs.list(dir, ListOptions.default.withIncludeHidden(true).withRecursive(true))
      .flatMap { p =>
        val segments = p.relativeTo(root).segments
        val rel      = segments.mkString("/")
        Option.when(segments.nonEmpty && isLogFile(p, segments, rel))(rel)
      }
      .sorted
      .take(limit)

  end list

  // A write that goes on keeps the time of its file fresh
  override def removeTemporary(cutoffMillis: Long): Seq[(String, Long)] =
    if !fs.isDirectory(tmpDir) then
      Nil
    else
      fs.list(tmpDir, ListOptions.default.withIncludeHidden(true))
        .flatMap { p =>
          try
            val i = fs.info(p)
            Option.when(
              i.fileType == FileType.File && i.lastModified.exists(_.toEpochMilli < cutoffMillis) &&
                fs.deleteIfExists(p)
            )(s"${LocalLogStorage.tmpFolder}/${p.fileName}" -> i.size)
          catch
            // Its write ended meanwhile
            case _: NoSuchFileException =>
              None
        }

  private def resolve(path: String): IOPath = root / path

  // A one-folder relative path has no IOPath.parent, but its folder is the current one
  private def parentOf(path: IOPath): IOPath = path.parent.getOrElse(IOPath.parse("."))

  private def writeTemp(bytes: Array[Byte]): IOPath =
    val tmp = tmpDir / ULID.newULIDString
    try
      fs.writeBytes(tmp, bytes, durable)
      tmp
    catch
      case e: Throwable =>
        fs.deleteIfExists(tmp)
        throw e

  /** Creates `dir` and its missing parents, syncing the parent of each folder it creates */
  private def makeFolder(dir: IOPath): Unit =
    if !fs.isDirectory(dir) then
      makeFolder(parentOf(dir))
      fs.createDirectory(dir)
      fs.syncDirectory(parentOf(dir))

end LocalLogStorage

/** `out`, closed at most once however often [[close]] is called */
private class CloseOnce(out: java.io.OutputStream) extends java.io.OutputStream:
  private var closed = false

  override def write(b: Int): Unit                             = out.write(b)
  override def write(b: Array[Byte], off: Int, len: Int): Unit = out.write(b, off, len)
  override def flush(): Unit                                   = out.flush()

  override def close(): Unit =
    if !closed then
      closed = true
      out.close()
