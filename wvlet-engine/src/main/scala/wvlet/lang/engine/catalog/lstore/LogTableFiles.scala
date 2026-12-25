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

import wvlet.lang.engine.catalog.ObjectDatabase
import wvlet.lang.engine.catalog.ObjectDatabases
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
  * that apply to it. `written` are the columns it was added with ([[LogPart.written]])
  */
case class LogDataFile(
    file: DataFile,
    older: Boolean,
    deletes: Seq[LogDeleteFile] = Nil,
    written: Seq[LogColumn] = Nil
)

/**
  * The files of one version of an L-Store table as values, from which another process reads exactly
  * that version without opening the catalog: a commit, compaction, or schema change after the query
  * was planned changes none of them. `database` is the database when it is on an object store.
  * `tableFiles` counts the version's data files before pruning. With `deletable`, the table has
  * delete files, and is read as a [[DeletedLogTable]], with its `fileScans` and `mergedKeys`.
  * `indexes` holds the table properties that declare indexes, for a task that searches them
  */
case class LogTableFiles(
    name: String,
    location: String,
    columns: Seq[LogColumn],
    keys: Seq[Seq[String]],
    files: IndexedSeq[LogDataFile],
    tableFiles: Int,
    catalogStats: Boolean,
    deletable: Boolean,
    database: Option[ObjectDatabase] = None,
    fileScans: Boolean = false,
    mergedKeys: Boolean = false,
    indexes: Map[String, String] = Map.empty
):
  /**
    * A new source that reads these files. It checks their sizes before it first reads one, so a
    * file missing or replaced since the query was planned fails the read. With `parallelFooters`,
    * it reads the files' footers in parallel as it opens them
    */
  def open(parallelFooters: Boolean = false): TableSource =
    database.foreach(LogDatabases.attach)
    if deletable then
      val cache = DeleteKeyCache()
      val parts = files.map { f =>
        val base = LogTableFiles.part(name, location, f.file, f.older, columns, f.written)
        DeletedLogPart(base, FileDeletes(location, cache, () => f.deletes))
      }
      DeletedLogTable(
        name,
        location,
        LogTableFiles.schemaOf(columns),
        keys,
        indexes,
        parts,
        columns,
        Some(
          LogTable.SizeCheck(
            name,
            files.map(_.file) ++ files.flatMap(_.deletes).map(_.file).distinct
          )
        ),
        fileScans = fileScans,
        catalogStats = catalogStats,
        parallelOpen = parallelFooters,
        mergedKeys = mergedKeys,
        // The cache lives only as long as this source
        hiddenRows = false
      )
    else
      LogTable(
        LogTableVersion(
          name,
          location,
          files.map(_.file),
          columns,
          keys,
          indexes,
          catalogStats,
          olderFiles = files.filter(_.older).map(_.file.path).toSet,
          tableFiles = Some(tableFiles),
          parallelOpen = parallelFooters,
          written = files.filter(_.written.nonEmpty).map(f => f.file.path -> f.written).toMap
        )
      )
    end if

  end open

end LogTableFiles

object LogTableFiles:
  /** The schema of a table with these columns */
  def schemaOf(columns: Seq[LogColumn]): Schema = Schema(
    columns.map(c => Field(c.name, c.ptype)).toIndexedSeq
  )

  /**
    * The source of data file `file`, by column id when it is `older` than the table's columns, or
    * by the names in `written` when it is outside the database
    */
  def part(
      name: String,
      location: String,
      file: DataFile,
      older: Boolean,
      columns: => Seq[LogColumn],
      written: Seq[LogColumn] = Nil
  ): LogPart =
    if file.isExternal then
      Mpc1LogPart(name, location, file, columns, written)
    else if older then
      LogFileFormat.default.olderPart(name, location, file, columns)
    else
      LogFileFormat.default.part(name, file, columns)

  /** The properties of a table that declare indexes */
  private[lstore] def indexesOf(properties: Map[String, String]): Map[String, String] =
    val declarations = TableIndex.all.map(_.property).toSet
    properties.filter((k, v) => v.nonEmpty && declarations.contains(k))

  private def bound(v: LogValue): LogValue =
    v match
      case l: LogValue.LongValue =>
        l
      case _ =>
        LogValue.NullValue

  /**
    * The descriptor of the files `t` with absolute paths and only the statistics that a
    * [[LogTable]] plans from (null counts, and integer and date bounds), since every task decodes
    * them; None for a database on an object store that this process didn't open
    */
  private[lstore] def descriptor(t: LogTableFiles): Option[SourceDescriptor] =
    val database = ObjectDatabases.databaseOf(t.location).map(LogDatabases.resolved)
    Option.when(database.isDefined || !RemoteAccess.isRemote(t.location)) {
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
          database = database,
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

  end descriptor

end LogTableFiles
