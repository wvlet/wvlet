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
package wvlet.lang.server

import wvlet.lang.compiler.WvletProject
import wvlet.lang.runner.FlowRunStore
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.WriteMode
import wvlet.uni.util.ULID
import wvlet.uni.weaver.Weaver

import java.nio.file.Path

/** A revision without its file list, which may be long */
case class RevisionSummary(revision: StoredRevision, fileCount: Int, totalBytes: Long)

/**
  * Where a [[ProjectStore]] keeps the revisions of projects, which of them is active, and the runs
  * of their flows. The store serializes the changes
  */
trait ProjectRecords:
  def projects: List[String]

  /** The numbers of a project's revisions, in any order */
  def revisions(project: String): List[Int]
  def summary(project: String, revision: Int): RevisionSummary
  def active(project: String): Option[ActiveRevision]

  /** Stores a new revision whose files, `wvlet.json`, and `revision.json` are in `staged` */
  def add(revision: StoredRevision, staged: IOPath): Unit
  def activate(project: String, revision: ActiveRevision): Unit

  /** A local folder with the files of a revision. Nobody writes to it */
  def folder(project: String, revision: Int): IOPath

  /** Opens the store of the runs of all projects */
  def openRuns(): FlowRunStore

/** [[ProjectRecords]] in the folder `dir`, as described in [[ProjectStore]] */
class FileProjectRecords(dir: String) extends ProjectRecords:
  import FileProjectRecords.*

  private def projectDir(project: String): IOPath   = IOPath.of(dir, project)
  private def revisionsDir(project: String): IOPath = IOPath.of(dir, project, "revisions")
  private def activePath(project: String): IOPath   = IOPath.of(dir, project, "active.json")

  override def projects: List[String] =
    if FileSystem.isDirectory(dir) then
      FileSystem
        .list(IOPath.parse(dir))
        .map(_.fileName)
        .filter(n => WvletProject.isValidName(n))
        .sorted
        .toList
    else
      Nil

  override def revisions(project: String): List[Int] =
    val d = revisionsDir(project)
    if FileSystem.isDirectory(d) then
      FileSystem.list(d).flatMap(_.fileName.toIntOption).toList
    else
      Nil

  override def summary(project: String, revision: Int): RevisionSummary =
    val r = ProjectStore
      .revisionWeaver
      .fromJson(
        FileSystem.readString(folder(project, revision).resolve(ProjectStore.RevisionFileName))
      )
    RevisionSummary(r, r.files.size, r.totalBytes)

  override def active(project: String): Option[ActiveRevision] =
    val path = activePath(project)
    if FileSystem.exists(path) then
      Some(ProjectStore.activeWeaver.fromJson(FileSystem.readString(path)))
    else
      None

  override def add(revision: StoredRevision, staged: IOPath): Unit =
    FileSystem.createDirectory(revisionsDir(revision.project))
    FileSystem.move(staged, folder(revision.project, revision.revision))

  override def activate(project: String, revision: ActiveRevision): Unit =
    val tmp = projectDir(project).resolve(s".active-${ULID.newULIDString}.json")
    FileSystem.writeString(tmp, ProjectStore.activeWeaver.toJson(revision), WriteMode.CreateNew)
    FileSystem.atomicReplace(tmp, activePath(project))

  override def folder(project: String, revision: Int): IOPath = revisionsDir(project).resolve(
    revision.toString
  )

  override def openRuns(): FlowRunStore = FlowRunStore.inFolder(Path.of(dir, RunsFolder))

end FileProjectRecords

object FileProjectRecords:
  /** The run store folder; hidden, so it is never a project name */
  val RunsFolder: String = ".runs"
