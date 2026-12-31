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

import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.ListOptions

import scala.collection.mutable

/**
  * The names in the folders under `dir`, as they were when first asked for. A file system that
  * ignores case, as those of macOS and Windows do, opens `docs/b.md` in a folder `Docs`, so that
  * the file is later listed under another path than the workspace's
  */
private[lstore] class LocalNames(dir: IOPath):
  private val names = mutable.Map.empty[String, mutable.Set[String]]

  private def namesIn(folder: String): mutable.Set[String] = names.getOrElseUpdate(
    folder, {
      val f = dir / folder
      if FileSystem.isDirectory(f) then
        FileSystem.list(f, ListOptions(includeHidden = true)).map(_.fileName).to(mutable.Set)
      else
        mutable.Set.empty
    }
  )

  // Each segment of `path` with the folder that it is in, the outermost first
  private def segments(path: String): Iterator[(String, String)] =
    val parts = path.split('/')
    parts.indices.iterator.map(i => (parts.take(i).mkString("/"), parts(i)))

  /** Whether `path`, or a folder that it is in, exists only under another name */
  def hasOther(path: String): Boolean = segments(path).exists { (folder, name) =>
    !namesIn(folder)(name) && FileSystem.exists(dir / folder / name)
  }

  /** Records that `path` was written */
  def add(path: String): Unit = segments(path).foreach((folder, name) => namesIn(folder) += name)

end LocalNames

private[lstore] object LocalNames:

  /**
    * The pairs of `paths` that a file system that ignores case can't hold together: two names of a
    * file or folder that differ only in case, each with the first path that has it
    */
  def clashes(paths: Iterable[String]): Seq[(String, String)] =
    // By folded name: the name first seen, and its path
    val seen  = mutable.Map.empty[String, (String, String)]
    val found = mutable.LinkedHashSet.empty[(String, String)]
    paths.foreach { path =>
      val ends = path.indices.iterator.filter(path(_) == '/') ++ Iterator(path.length)
      ends
        .map(path.take)
        .find { name =>
          seen.getOrElseUpdate(fold(name), (name, path))._1 != name
        }
        .foreach(name => found += seen(fold(name))._2 -> path)
    }
    found.toSeq

  // As String.equalsIgnoreCase compares
  private def fold(s: String): String = s.map(c => c.toUpper.toLower)

  /** Whether the file system ignores case in `dir`, an empty folder or one that doesn't exist */
  def ignoresCaseAt(dir: IOPath): Boolean =
    val created =
      Iterator
        .iterate(Option(dir))(_.flatMap(_.parent))
        .takeWhile(_.exists(!FileSystem.exists(_)))
        .flatten
        .toList
    FileSystem.createDirectoryIfNotExists(dir)
    val probe = dir / ".wvlet-case"
    try
      FileSystem.writeString(probe, "")
      FileSystem.exists(dir / ".WVLET-CASE")
    finally
      FileSystem.deleteIfExists(probe)
      created.foreach(FileSystem.deleteIfExists)

end LocalNames
