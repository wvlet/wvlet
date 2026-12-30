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

import wvlet.lang.lstore.LogStorage

/** What the URIs of `files`, which one write made, start with: no other write's files do */
case class WritePrefix(uri: String, files: Seq[String])

/**
  * The data files of the database at `root`, by the write that made them. A table's folder isn't
  * enough to tell what a file belongs to: it also has uncommitted files, those of the table on
  * other branches, and even those of another table that a branch created at the same version. But a
  * write puts all of its files before it commits, so what a committed one made never grows. On a
  * cluster this holds for the attempt of a task whose files were committed, not for the write:
  * another attempt may still put files after the commit
  */
class WritePrefixes(root: String, storage: LogStorage):
  import WritePrefixes.*

  private val base = s"${root.stripSuffix("/")}/"

  /** The writes that made two or more of `files`, the URIs of live files of one version */
  def of(files: Seq[String]): Seq[WritePrefix] = files
    .distinct
    .filter(_.startsWith(base))
    .groupBy(f => closedPrefixOf(f.drop(base.length)))
    .collect {
      case (Some(name), fs) if fs.size > 1 =>
        WritePrefix(base + name, fs)
    }
    .toSeq
    .sortBy(_.uri)

  /**
    * Whether the storage has nothing else that starts with the prefix, such as a file with rows
    * deleted since, or one that its own transaction replaced before it committed
    */
  def holdsOnlyItsFiles(p: WritePrefix): Boolean =
    val known = p.files.toSet
    storage
      .list(p.uri.drop(base.length), limit = known.size + 1)
      .forall(f => known.contains(base + f))

end WritePrefixes

object WritePrefixes:
  // `<attempt id>-<operation>-<n>`, written by the process that commits (`LogWarehouse`)
  private val OfProcess = "(data/[^/]+/[0-9A-Za-z]{26}-)[0-9]+-[0-9]+\\.parquet".r
  // `<write id>-<task>-<attempt>-<n>` (`WriteFiles.prefix`)
  private val OfTask = "(data/[^/]+/[0-9A-Za-z]{26}-[0-9]+-[0-9]+-)[0-9]+\\.parquet".r

  // What only files start with that were put before the one at `path` was committed
  private def closedPrefixOf(path: String): Option[String] =
    path match
      case OfProcess(p) =>
        Some(p)
      case OfTask(p) =>
        Some(p)
      case _ =>
        None

end WritePrefixes
