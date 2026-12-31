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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.engine.catalog.ExternalObjects
import wvlet.lang.engine.catalog.ObjectDatabases
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.uni.cloud.parquet.ByteSource
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.ListOptions

import scala.util.control.NonFatal

/**
  * The data files that an L-Store database reads where they are, outside its folder: local files,
  * and objects on S3. The database never writes or deletes one. They are named by absolute paths,
  * which stay the same in every branch, clone, and copy of the database
  */
object ExternalFiles:

  /** Whether `path` names a file outside a database rather than one by its path in the database */
  def isExternal(path: String): Boolean = path.startsWith("/") || path.contains("://")

  /** Why `path` can't name a file outside the database */
  def checkPath(path: String): Option[String] =
    val scheme = path.indexOf("://")
    val rest   =
      if scheme > 0 then
        path.substring(scheme + 3)
      else
        path.stripPrefix("/")
    val segments = rest.split("/", -1)
    if !isExternal(path) || path.contains('\\') ||
      segments.exists(s => s.isEmpty || s == "." || s == "..") || scheme > 0 && segments.size < 2
    then
      Some(
        s"invalid data file path '${path}': a file outside the database needs an absolute path " +
          "without empty, '.', or '..' parts"
      )
    else
      None

  /**
    * The bytes of the file at `path` of a table at `location`. On S3, it is read with the settings
    * of the table's database when that is on S3 too, and else with this process's own
    */
  def open(path: String, location: String): ByteSource =
    checkReadable(path, location)
    ObjectDatabases.storeOf(path) match
      case Some((store, uri)) =>
        ByteSource.ofObject(store, uri)
      case None if RemoteAccess.isRemote(path) =>
        ExternalObjects.open(path, settingsOf(location))
      case None =>
        ByteSource.ofFile(path)

  // A database on an object store may come from someone else, who must not choose files of this
  // host, or of another storage location
  private def checkReadable(path: String, location: String): Unit =
    if RemoteAccess.isRemote(location) && !RemoteAccess.isRemote(path) then
      throw StatusCode
        .PERMISSION_DENIED
        .newException(
          s"The database of ${location} is on an object store, so it can't read the local file " +
            path
        )
    if RemoteAccess.isRemote(path) then
      RemoteAccess.check(RemoteAccess.check(path), RemoteAccess.within(location))

  private def settingsOf(location: String): S3Settings =
    ObjectDatabases
      .databaseOf(s"${location.stripSuffix("/")}/")
      .fold(S3Settings.default)(_.access.s3)

  /** Fails with CORRUPTED_DATA_FILE unless `source` has the size that the entry `f` records */
  def checkSize(source: ByteSource, f: DataFile): Unit =
    if source.size != f.bytes then
      throw StatusCode
        .CORRUPTED_DATA_FILE
        .newException(
          s"Data file ${f.path} is ${source.size} bytes, but its catalog entry records " +
            s"${f.bytes}: it was replaced after it was added"
        )

  /**
    * Runs `body` on the file of the entry `f`, whose path is absolute. A file that is gone or
    * replaced fails with what to do about it
    */
  def reading[A](f: DataFile, location: String)(body: ByteSource => A): A =
    def gone(e: Exception): Boolean =
      e match
        case w: WvletLangException =>
          w.statusCode == StatusCode.FILE_NOT_FOUND
        case _ =>
          try
            !exists(f.path, location)
          catch
            case NonFatal(_) =>
              false
    val source =
      try
        val s = open(f.path, location)
        try
          // The first request to an object store
          s.size
          s
        catch
          case NonFatal(e) =>
            s.close()
            throw e
      catch
        case e: Exception if gone(e) =>
          throw StatusCode
            .CORRUPTED_DATA_FILE
            .newException(
              s"Can't read data file ${f.path}, which the table reads outside its database: ${e
                  .getMessage}. If it is gone for good, take it out with remove_files",
              e
            )
    try
      checkSize(source, f)
      body(source)
    finally
      source.close()

  end reading

  /** The bytes of `source` in order, by chunks */
  def chunks(source: ByteSource): Iterator[Array[Byte]] =
    val size = source.size
    Iterator
      .iterate(0L)(_ + ChunkBytes)
      .takeWhile(_ < size)
      .map(at => source.read(at, math.min(ChunkBytes, size - at).toInt))

  private val ChunkBytes = 8L << 20

  /**
    * The files that `pattern` names, sorted: an absolute path of one file, of a folder (the files
    * directly in it), or with `*` in its last part. Hidden files (`.`, `_`) are left out unless
    * named in full
    */
  def find(pattern: String, location: String): Seq[String] =
    checkReadable(pattern, location)
    val slash          = pattern.lastIndexOf('/')
    val (folder, last) = (pattern.substring(0, slash), pattern.substring(slash + 1))
    if folder.contains('*') then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Only the last part of a path of files can have a *: ${pattern}")
    if last.contains('*') then
      val name = globOf(last)
      list(folder, location).filter(p => name.matches(nameOf(p)))
    else if last.isEmpty then
      list(folder, location)
    else if !RemoteAccess.isRemote(pattern) && FileSystem.isDirectory(IOPath.parse(pattern)) then
      list(pattern, location)
    else if RemoteAccess.isRemote(pattern) && !exists(pattern, location) then
      list(pattern, location)
    else
      Seq(pattern)

  /**
    * `pattern` as an absolute path of [[find]] and [[matches]], in the form that entries record: a
    * lower-case scheme, and no symbolic links, which would give one file two names
    */
  def canonical(pattern: String): String =
    val scheme = pattern.indexOf("://")
    if scheme >= 0 then
      pattern.substring(0, scheme).toLowerCase + pattern.substring(scheme)
    else
      val full  = IOPath.parse(SourceDescriptor.absolute(pattern)).normalize.posixPath
      val slash = full.lastIndexOf('/')
      if full.indexOf('*') > slash then
        s"${RealPath.of(full.substring(0, slash.max(1))).stripSuffix("/")}${full.substring(slash)}"
      else if pattern.endsWith("/") then
        s"${RealPath.of(full).stripSuffix("/")}/"
      else
        RealPath.of(full)

  /** Whether `path` is in the folder `root`, both as [[canonical]] gives them */
  def isIn(path: String, root: String): Boolean = s"${path.stripSuffix("/")}/".startsWith(
    s"${root.stripSuffix("/")}/"
  )

  private def exists(path: String, location: String): Boolean =
    ObjectDatabases.storeOf(path) match
      case Some((store, uri)) =>
        store.head(uri).isDefined
      case None if !RemoteAccess.isRemote(path) =>
        FileSystem.exists(IOPath.parse(path))
      case None =>
        try
          ExternalObjects.open(path, settingsOf(location)).close()
          true
        catch
          case e: WvletLangException if e.statusCode == StatusCode.FILE_NOT_FOUND =>
            false

  /** Whether `pattern`, as [[find]] reads it, names `path`, without looking at storage */
  def matches(pattern: String, path: String): Boolean =
    val slash          = pattern.lastIndexOf('/')
    val (folder, last) = (pattern.substring(0, slash), pattern.substring(slash + 1))
    val parent         = path.substring(0, path.lastIndexOf('/'))
    path == pattern ||
    !isHidden(path) && (
      parent == pattern.stripSuffix("/") ||
        last.contains('*') && parent == folder && globOf(last).matches(nameOf(path))
    )

  private def globOf(name: String) =
    name.split("\\*", -1).map(java.util.regex.Pattern.quote).mkString(".*").r

  // Files such as _SUCCESS, which a folder or a glob leaves out
  private def isHidden(path: String): Boolean =
    val name = nameOf(path)
    name.startsWith(".") || name.startsWith("_")

  private def nameOf(path: String): String = path.substring(path.lastIndexOf('/') + 1)

  private def list(folder: String, location: String): Seq[String] =
    val files =
      if RemoteAccess.isRemote(folder) then
        val names =
          ObjectDatabases.storeOf(s"${folder}/x") match
            case Some((store, uri)) =>
              store.list(uri.copy(key = uri.key.stripSuffix("x")), false).map(_.uri.toString)
            case None =>
              ExternalObjects.list(folder, settingsOf(location))
        names.filter(p => p.stripPrefix(s"${folder}/").nonEmpty && !p.endsWith("/"))
      else
        FileSystem
          .list(IOPath.parse(folder), ListOptions())
          .filter(p => FileSystem.isFile(p))
          .map(p => s"${folder}/${p.fileName}")
    files.filterNot(isHidden).sorted

end ExternalFiles
