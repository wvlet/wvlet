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

import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LogValue
import wvlet.lang.compiler.remote.RemoteAccess

/** A delete file (at an absolute path) and the table's current columns it holds keys of */
case class LogDeleteFile(file: DataFile, keyColumns: Seq[LogColumn])

/**
  * A data file (at an absolute path) of a table version. `older` tells that it was written at a
  * schema version with other columns, so it is read by column id. `deletes` are the delete files
  * that apply to it
  */
case class LogDataFile(file: DataFile, older: Boolean, deletes: Seq[LogDeleteFile] = Nil)

/**
  * The files of one version of an L-Store table as values, from which another process reads exactly
  * that version without opening the catalog: a commit, compaction, or schema change after the query
  * was planned changes none of them. `tableFiles` counts the version's data files before pruning.
  * With `deletable`, the table has delete files, and is read as a [[DeletedLogTable]]
  */
case class LogTableFiles(
    name: String,
    location: String,
    columns: Seq[LogColumn],
    keys: Seq[Seq[String]],
    files: IndexedSeq[LogDataFile],
    tableFiles: Int,
    catalogStats: Boolean,
    deletable: Boolean
):
  /**
    * A new source that reads these files. It checks their sizes before it first reads one, so a
    * file missing or replaced since the query was planned fails the read. With `parallelFooters`,
    * it reads the files' footers in parallel as it opens them
    */
  def open(parallelFooters: Boolean = false): TableSource =
    if deletable then
      val cache = DeleteKeyCache()
      val parts = files.map { f =>
        val base = LogTableFiles.part(name, location, f.file, f.older, columns)
        DeletedLogPart(base, FileDeletes(location, cache, () => f.deletes))
      }
      DeletedLogTable(
        name,
        location,
        LogTableFiles.schemaOf(columns),
        keys,
        Map.empty,
        parts,
        columns,
        Some(
          LogTable.SizeCheck(
            name,
            files.map(_.file) ++ files.flatMap(_.deletes).map(_.file).distinct
          )
        )
      )
    else
      LogTable(
        name,
        location,
        files.map(_.file),
        columns,
        keys,
        Map.empty,
        catalogStats,
        olderFiles = files.filter(_.older).map(_.file.path).toSet,
        tableFiles = Some(tableFiles),
        parallelOpen = parallelFooters
      )

end LogTableFiles

object LogTableFiles:
  /** The schema of a table with these columns */
  def schemaOf(columns: Seq[LogColumn]): Schema = Schema(
    columns.map(c => Field(c.name, c.ptype)).toIndexedSeq
  )

  /** The source of data file `file`, by column id when it is `older` than the table's columns */
  def part(
      name: String,
      location: String,
      file: DataFile,
      older: Boolean,
      columns: => Seq[LogColumn]
  ): LogPart | MappedLogPart =
    if older then
      MappedLogPart(name, location, file, columns)
    else
      LogPart(name, file)

  private def bound(v: LogValue): LogValue =
    v match
      case l: LogValue.LongValue =>
        l
      case _ =>
        LogValue.NullValue

  /**
    * The descriptor of the files `t` with absolute paths and only the statistics that a
    * [[LogTable]] plans from (null counts, and integer and date bounds), since every task decodes
    * them; None for a database on an object store, which a worker has no credentials for
    */
  private[lstore] def descriptor(t: LogTableFiles): Option[SourceDescriptor] =
    Option.when(!RemoteAccess.isRemote(t.location)) {
      def absolute(f: DataFile): DataFile = f.copy(
        path = SourceDescriptor.absolute(f.path),
        stats =
          if t.catalogStats then
            f.stats.map(s => s.copy(min = bound(s.min), max = bound(s.max)))
          else
            Nil
      )
      SourceDescriptor.LStore(
        t.copy(
          location = SourceDescriptor.absolute(t.location),
          files = t
            .files
            .map(f =>
              f.copy(
                file = absolute(f.file),
                deletes = f.deletes.map(d => d.copy(file = absolute(d.file)))
              )
            )
        )
      )
    }

end LogTableFiles
