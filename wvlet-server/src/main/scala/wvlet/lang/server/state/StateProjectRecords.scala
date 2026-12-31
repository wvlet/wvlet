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
package wvlet.lang.server.state

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.expr.Encoding
import wvlet.lang.runner.FlowRunStore
import wvlet.lang.runner.LogFlowRunStore
import wvlet.lang.server.ActiveRevision
import wvlet.lang.server.ProjectRecords
import wvlet.lang.server.RevisionSummary
import wvlet.lang.server.StoredRevision
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID
import wvlet.uni.weaver.Weaver
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption.ATOMIC_MOVE
import java.util.zip.ZipEntry
import java.util.zip.ZipInputStream
import java.util.zip.ZipOutputStream
import scala.jdk.CollectionConverters.*
import scala.util.Using
import scala.util.control.NonFatal

/**
  * A revision as the state log holds it
  *
  * @param revision
  *   without its files, which `revision.json` in the archive lists
  * @param archive
  *   the path in the folder of archives of a zip file with everything of the revision
  * @param sha256
  *   of the archive
  */
case class RevisionRow(
    revision: StoredRevision,
    fileCount: Int,
    totalBytes: Long,
    archive: String,
    sha256: String
)

/**
  * [[ProjectRecords]] in the state log. The files of each revision are one zip file on the object
  * store, written before the log names it, so a revision is there with all its files or not at all.
  * `cacheDir` has unpacked copies, which can be deleted while the server is down
  */
class StateProjectRecords(state: StateStore, cacheDir: String)
    extends ProjectRecords
    with LogSupport:
  import StateProjectRecords.*

  private lazy val archives = state.storage(ArchiveFolder)

  // Copies of one log only: another log may have other files under the same names
  private def cache: Path = Path.of(cacheDir, state.id)

  private def rowKey(project: String, revision: Int): String =
    s"${StateStore.RevisionPrefix}${project}/${revision}"

  override def projects: List[String] =
    state.list(StateStore.RevisionPrefix).map(_._1.takeWhile(_ != '/')).distinct.sorted.toList

  override def revisions(project: String): List[Int] =
    state.list(s"${StateStore.RevisionPrefix}${project}/").flatMap(_._1.toIntOption).toList

  private def row(project: String, revision: Int): RevisionRow = state
    .get(rowKey(project, revision))
    .map(rowWeaver.fromJson(_))
    .getOrElse(
      throw StatusCode
        .FILE_NOT_FOUND
        .newException(s"Project '${project}' has no revision ${revision}")
    )

  override def summary(project: String, revision: Int): RevisionSummary =
    val r = row(project, revision)
    RevisionSummary(r.revision, r.fileCount, r.totalBytes)

  override def active(project: String): Option[ActiveRevision] = state
    .get(s"${StateStore.ActivePrefix}${project}")
    .map(activeWeaver.fromJson(_))

  override def add(revision: StoredRevision, staged: IOPath): Unit =
    val bytes = zip(Path.of(staged.path))
    val name  = s"${revision.project}/${revision.revision}-${ULID.newULIDString}"
    val path  = s"${name}.zip"
    if !archives.putOwnIfAbsent(path, bytes) then
      throw StatusCode.UNEXPECTED_STATE.newException(s"${ArchiveFolder}/${path} exists already")
    val r = RevisionRow(
      revision.copy(files = Nil),
      revision.files.size,
      revision.totalBytes,
      path,
      Encoding.sha256(bytes)
    )
    state.write(Seq(rowKey(revision.project, revision.revision) -> Some(rowWeaver.toJson(r))))
    // The revision is stored. Its files at hand only save a download
    try
      val local = cache.resolve(name)
      Files.createDirectories(local.getParent)
      Files.move(Path.of(staged.path), local)
    catch
      case NonFatal(e) =>
        warn(s"The files of ${revision.project} revision ${revision.revision} aren't cached: ${e}")
        FileSystem.deleteRecursively(staged)

  override def activate(project: String, revision: ActiveRevision): Unit = state.write(
    Seq(s"${StateStore.ActivePrefix}${project}" -> Some(activeWeaver.toJson(revision)))
  )

  /** Fetches the files unless they are in the cache */
  override def folder(project: String, revision: Int): IOPath = synchronized {
    state.get(rowKey(project, revision)).map(rowWeaver.fromJson(_)) match
      case None =>
        // As a folder that isn't there
        IOPath.parse(cache.resolve(s"${project}/${revision}-none").toString)
      case Some(r) =>
        val local = cache.resolve(r.archive.stripSuffix(".zip"))
        if !Files.isDirectory(local) then
          fetch(r, local)
        IOPath.parse(local.toString)
  }

  private def fetch(r: RevisionRow, local: Path): Unit =
    def broken(why: String) = StatusCode
      .CORRUPTED_DATA_FILE
      .newException(
        s"The files of ${r.revision.project} revision ${r.revision.revision}, ${ArchiveFolder}/${r
            .archive}, ${why}"
      )
    val bytes = archives.read(r.archive).getOrElse(throw broken("are missing"))
    if Encoding.sha256(bytes) != r.sha256 then
      throw broken("aren't the ones that were deployed")
    Files.createDirectories(local.getParent)
    val tmp = Files.createTempDirectory(local.getParent, ".fetch")
    try
      unzip(bytes, tmp)
      Files.move(tmp, local, ATOMIC_MOVE)
    finally
      FileSystem.deleteRecursively(IOPath.parse(tmp.toString))
    info(s"Fetched ${r.revision.project} revision ${r.revision.revision} (${bytes.length} bytes)")

  override def openRuns(): FlowRunStore = LogFlowRunStore(state.storage(RunsFolder))

end StateProjectRecords

object StateProjectRecords:
  /** The folder of the revisions' zip files in the state store */
  val ArchiveFolder: String = "projects"

  /** The folder of the runs of projects in the state store */
  val RunsFolder: String = "flow-runs"

  private val rowWeaver    = Weaver.of[RevisionRow]
  private val activeWeaver = Weaver.of[ActiveRevision]

  private def zip(folder: Path): Array[Byte] =
    val files =
      Using.resource(Files.walk(folder))(_.iterator().asScala.filter(Files.isRegularFile(_)).toList)
    val out = ByteArrayOutputStream()
    Using.resource(ZipOutputStream(out)) { z =>
      files
        .map(f => folder.relativize(f).iterator().asScala.mkString("/") -> f)
        .sortBy(_._1)
        .foreach { (name, f) =>
          z.putNextEntry(ZipEntry(name))
          Files.copy(f, z)
          z.closeEntry()
        }
    }
    out.toByteArray

  private def unzip(bytes: Array[Byte], folder: Path): Unit =
    Using.resource(ZipInputStream(ByteArrayInputStream(bytes))) { z =>
      Iterator
        .continually(z.getNextEntry)
        .takeWhile(_ != null)
        .filterNot(_.isDirectory)
        .foreach { e =>
          val f = folder.resolve(e.getName).normalize
          if !f.startsWith(folder) then
            throw StatusCode
              .CORRUPTED_DATA_FILE
              .newException(s"${e.getName} is outside of its revision")
          Files.createDirectories(f.getParent)
          Files.copy(z, f)
        }
    }

end StateProjectRecords
