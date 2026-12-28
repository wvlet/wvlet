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

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.catalog.lstore.LogProtocol
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.ListOptions

/**
  * A folder of Parquet files on a local or shared file system, as the target of one write
  * (`design/distributed.md`, Parquet folders). The files are written in a hidden folder next to it,
  * and one directory rename publishes them: onto the new or empty folder, or, for an `append` to a
  * folder with files, as a sub-folder of it. `writeEmpty` writes a file without rows, which keeps
  * the columns of an empty result
  */
final class FolderTarget(
    folder: String,
    writeId: String,
    append: Boolean,
    writeEmpty: String => Unit
) extends WriteTarget:
  import FolderTarget.*

  /** Where the folder really is, as neither a rename nor a listing follows a link */
  val root: String    = resolved(folder)
  private val staging =
    val i = root.lastIndexOf('/')
    s"${root.substring(0, i + 1)}.${root.substring(i + 1)}.${writeId}"

  // A late attempt may still have a file open in `attempts`, so the folder that is renamed gets only
  // the committed files
  private val staged = s"${staging}/commit"

  /** Where the attempts write */
  val attempts: String = s"${staging}/attempts"

  /** Whether the files join those of the folder, whose columns they must have */
  val adds: Boolean = append && !isEmpty(root)

  override def prepare(): Unit =
    FileSystem.createDirectoryIfNotExists(attempts)
    if FileSystem.isDirectory(root) then
      // Now, not after the query
      val probe = s"${staging}/probe"
      val moved = IOPath.parse(s"${root}/.probe-${writeId}")
      FileSystem.createDirectoryIfNotExists(probe)
      try
        FileSystem.atomicReplace(IOPath.parse(probe), moved)
        FileSystem.delete(moved)
      catch
        case e: Exception =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"Cannot write to ${folder}: files next to it can't be moved into it (${e
                  .getMessage}). If it is a mount point, write to a folder in it",
              e
            )

  // The names of the hidden folder and of the published files come from the write id
  override def isResumable: Boolean = true

  override def targetId: String = s"folder ${root}, append=${append}"

  private def partName(i: Int): String = f"part-${i}%05d-${writeId}.parquet"

  /** Fail unless this write can go to the folder as it is now */
  def check(): Unit =
    if FileSystem.exists(root) && !FileSystem.isDirectory(root) then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Not a folder: ${folder}")
    if !isEmpty(root) then
      if adds then
        checkParquetFolder(root)
      else
        throw notEmpty

  private def notEmpty = StatusCode
    .COMMIT_CONFLICT
    .newException(
      if append then
        s"Cannot append to ${folder}: another writer created it since the statement started. Run it again"
      else
        s"Cannot save to ${folder}: the folder has files. Save to a new folder, add rows with append to, or use an Iceberg table (format: 'iceberg') to replace rows"
    )

  def version(): Long =
    if !adds && !isEmpty(root) then
      throw notEmpty
    0L

  def publish(base: Long, files: Seq[WrittenFile]): PublishResult =
    if adds && files.isEmpty then
      PublishResult.Committed
    else
      // Nothing is visible before the last rename, so an error until then is an answer
      val ready =
        try
          stage(files)
          None
        catch
          case e: Exception =>
            Some(
              StatusCode
                .QUERY_EXECUTION_FAILURE
                .newException(s"Failed to collect the files of ${folder}: ${e.getMessage}", e)
            )
      ready match
        case Some(e) =>
          PublishResult.Refused(e)
        case None =>
          rename()

  // Again after an earlier call, some files are there already
  private def stage(files: Seq[WrittenFile]): Unit =
    FileSystem.createDirectoryIfNotExists(staged)
    if files.isEmpty then
      writeEmpty(s"${staged}/${partName(0)}")
    files
      .zipWithIndex
      .foreach { (f, i) =>
        val to = s"${staged}/${partName(i)}"
        if !FileSystem.exists(to) then
          try
            move(f, to)
          catch
            // Another coordinator of the write moved it meanwhile
            case _: Exception if FileSystem.exists(to) =>
              ()
      }

  private def move(f: WrittenFile, to: String): Unit =
    val size = FileSystem.info(f.path).size
    if size != f.bytes then
      throw java.io.IOException(s"${f.path} has ${size} bytes, but its task wrote ${f.bytes}")
    FileSystem.atomicReplace(IOPath.parse(f.path), IOPath.parse(to))

  private def rename(): PublishResult =
    val to =
      if adds then
        s"${root}/${appended}"
      else
        root
    try
      // Windows can't rename onto a folder. This fails if it isn't empty anymore
      if IOPath.isWindows && !adds && FileSystem.isDirectory(root) then
        FileSystem.delete(root)
      FileSystem.atomicReplace(IOPath.parse(staged), IOPath.parse(to))
      PublishResult.Committed
    catch
      case e: Exception =>
        if landed() then
          PublishResult.Committed
        else if !adds && !isEmpty(root) then
          PublishResult.Refused(notEmpty)
        else if FileSystem.isDirectory(staged) then
          PublishResult.Refused(
            StatusCode
              .QUERY_EXECUTION_FAILURE
              .newException(s"Failed to write ${folder}: ${e.getMessage}", e)
          )
        else
          PublishResult.Unknown(e.toString)

  // The sub-folder of an append
  private def appended: String = s"append-${writeId}"

  def landed(): Boolean =
    FileSystem.exists(s"${root}/${partName(0)}") || FileSystem.isDirectory(s"${root}/${appended}")

  def files(): Seq[String] =
    if FileSystem.isDirectory(attempts) then
      FileSystem.list(attempts).map(_.posixPath)
    else
      Nil

  def delete(paths: Seq[String]): Unit = paths.foreach(FileSystem.deleteIfExists(_))

  /** Remove the hidden folder, once the write ended */
  override def close(): Unit =
    if FileSystem.exists(staging) then
      FileSystem.deleteRecursively(staging)

end FolderTarget

object FolderTarget:
  private val all = ListOptions.default.withIncludeHidden(true)

  /** Whether `folder` has nothing in it, or doesn't exist */
  def isEmpty(folder: String): Boolean =
    !FileSystem.isDirectory(folder) || FileSystem.list(folder, all).isEmpty

  // `folder` as an absolute path, after the links that its last name leads through
  private def resolved(folder: String): String =
    def clean(p: IOPath): IOPath =
      if p.segments.lastOption.contains("..") then
        p.normalize
      else
        IOPath(p.segments.filter(_ != "."), p.isAbsolute)
    var path  = clean(IOPath.currentDir.resolve(folder.stripSuffix("/")))
    var links = 0
    var link  = linkOf(path)
    while link.isDefined && links < 40 do
      path = clean(path.parent.fold(link.get)(_.resolve(link.get)))
      link = linkOf(path)
      links += 1
    path.posixPath

  private def linkOf(p: IOPath): Option[IOPath] =
    try
      Some(FileSystem.readSymlink(p))
    catch
      // Not a link, or nothing there
      case _: Exception =>
        None

  /** Fail unless files can be added to `folder` as they are: Parquet files without partitions */
  private def checkParquetFolder(folder: String): Unit =
    def refuse(why: String) = StatusCode
      .NOT_IMPLEMENTED
      .newException(s"Cannot append to ${folder}: ${why}")
    if FileSystem.isDirectory(s"${folder.stripSuffix("/")}/_delta_log") then
      throw refuse("it is a Delta table")
    if FileSystem.exists(s"${folder.stripSuffix("/")}/${LogProtocol.path(1)}") then
      throw refuse("it is an L-Store database")
    val files = FileSystem.list(folder, ListOptions.default.withRecursive(true)).map(_.posixPath)
    val base  = IOPath.parse(folder.stripSuffix("/")).posixPath
    if files.exists(f => f.stripPrefix(base).split('/').dropRight(1).exists(_.contains('='))) then
      throw refuse("it is partitioned by its sub-folders")
    if !files.exists(_.endsWith(".parquet")) then
      throw refuse("it has no Parquet files")

end FolderTarget
