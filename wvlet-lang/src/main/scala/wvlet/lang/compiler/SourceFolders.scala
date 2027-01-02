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
package wvlet.lang.compiler

import wvlet.uni.log.LogSupport

import java.util.concurrent.ConcurrentHashMap

/**
  * Lists the source files of folders, and keeps the entries of each folder while its modified time
  * stands: adding, removing, or renaming an entry changes that time, and editing a file doesn't.
  * Listing an unchanged folder again reads one time per folder and none per file.
  */
class SourceFolders extends LogSupport:
  import SourceFolders.*

  private val kept    = ConcurrentHashMap[String, Entries]()
  private val skipped = ConcurrentHashMap[String, String]()

  /** The files that [[SourceIO.listSourceFiles]] lists, in no particular order */
  def listSourceFiles(path: String): Seq[VirtualFile] = list(path, descendAlways = false)

  /** The files that [[SourceIO.listSourceFilesRecursively]] lists, in no particular order */
  def listSourceFilesRecursively(path: String): Seq[VirtualFile] = list(path, descendAlways = true)

  /**
    * The source files of a work folder: every one of a project, whose root holds `wvlet.json`. A
    * folder without it may be large and hold no project, so there only a folder with a source file
    * is searched, starting from the work folder or its `models/`. The `models/` of a dbt project
    * holds SQL templates, which are no Wvlet sources, so that folder needs a `.wv` file
    */
  def listWorkFolder(path: String): Seq[VirtualFile] =
    if WvletProject.isRoot(path) then
      listSourceFilesRecursively(path)
    else
      val files  = listSourceFiles(path)
      val models = s"${path}/${SourceIO.modelsFolder}"
      if files.isEmpty && SourceIO.holdsWvletFile(models) then
        listSourceFiles(models)
      else
        files

  private def list(path: String, descendAlways: Boolean): Seq[VirtualFile] =
    val files = Seq.newBuilder[VirtualFile]

    def visit(folder: String, level: Int): Unit =
      val name = SourceIO.fileName(folder)
      if level >= SourceIO.maxScanDepth then
        if skipped.putIfAbsent(folder, folder) == null then
          warn(s"Skipping ${folder}: folder nesting exceeds ${SourceIO.maxScanDepth} levels")
      else if !SourceIO.ignoredFolders.contains(name) &&
        !(descendAlways && level > 0 && SourceIO.isToolFolder(name))
      then
        val e = entriesOf(folder)
        if descendAlways && !(level > 0 && e.isProject) || !descendAlways && e.hasSourceName then
          files ++= e.files
          e.folders.foreach(visit(_, level + 1))

    val root = LocalFile(path)
    if root.isDirectory then
      visit(path, 0)
    else if root.isSourceFile then
      files += root
    files.result()

  end list

  private def entriesOf(folder: String): Entries =
    // Read before listing, so that a change during the listing shows up as another time
    val time = SourceIO.folderUpdatedAt(folder)
    val old  = kept.get(folder)
    if old != null && time.contains(old.time) then
      old
    else
      val now              = System.currentTimeMillis()
      val children         = LocalFile(folder).listFiles
      val (folders, files) = children.partition(_.isDirectory)
      val entries          = Entries(
        time.getOrElse(0L),
        files.filter(_.isSourceFile),
        folders.map(_.path),
        children.exists(_.isSourceFile),
        children.exists(_.name == WvletProject.ManifestFileName)
      )
      // A link to nothing may become a folder without a change in this one
      if time.exists(now - _ >= SettledMillis) && files.forall(_.exists) then
        kept.put(folder, entries)
      else
        kept.remove(folder)
      entries

end SourceFolders

object SourceFolders:
  /**
    * A folder changed this recently is listed again: a second change could leave it with the same
    * time on a file system with coarse times
    */
  val SettledMillis: Long = 10000

  private case class Entries(
      time: Long,
      files: List[VirtualFile],
      folders: List[String],
      hasSourceName: Boolean,
      isProject: Boolean
  )
