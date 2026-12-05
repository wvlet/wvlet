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
import wvlet.lang.lstore.LogRelation

/**
  * Reads the rows of entry files. Entry files never change, so a source may cache them; replay and
  * commit validation never call it
  */
trait EntrySource:
  /**
    * The rows of the entry file that can hold a row in `predicate`, with their row numbers: all of
    * them for an empty predicate
    */
  def rows(entries: EntryFileRow, predicate: Seq[ColumnRange]): IndexedSeq[(Int, PartitionRow)]

object EntrySource:
  /** For a catalog that has no entry files to read */
  val none: EntrySource =
    new EntrySource:
      override def rows(e: EntryFileRow, p: Seq[ColumnRange]): IndexedSeq[(Int, PartitionRow)] =
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(s"No source to read entry file ${e.entries.path}")

/**
  * How a live file is held: an inline row, a row of an own entry file, or inherited from a parent
  */
enum FileHold:
  case Inline,
    Entry,
    Inherited

/**
  * The catalog's relations. `names` and `changes` are indexes for validation; the others are the
  * `system.*` relations. `entrySource` reads entry files for reads that list files
  */
class CatalogRelations(val entrySource: EntrySource = EntrySource.none):
  val names      = LogRelation[String, LogId]("names")
  val tables     = LogRelation[LogId, TableRow]("system.tables")
  val columns    = LogRelation[(LogId, Int, Int), ColumnRow]("system.columns")
  val partitions = LogRelation[(LogId, FileId), PartitionRow]("system.partitions")
  val entryFiles = LogRelation[(LogId, LogId), EntryFileRow]("system.entry_files")
  // Removal rows: inherited files a clone retired and files of the table's own entry files
  val tombstones = LogRelation[(LogId, FileId), Boolean]("tombstones")
  // Entry files a clone inherited and retired as a whole
  val entryTombstones = LogRelation[(LogId, LogId), Boolean]("entry_tombstones")
  val changes         = LogRelation[LogId, TableChange]("changes")
  val snapshots       = LogRelation[String, SnapshotRow]("system.snapshots")
  val commits         = LogRelation[String, CommitRow]("system.commits")

/**
  * Reads the catalog's state. The primitives are per-table lookups; [[files]] and [[columns]] add
  * what a clone inherits from its parent at `forkSeq`
  */
trait CatalogReader:
  def tableId(name: String): Option[LogId]
  def table(id: LogId): Option[TableRow]

  /** The columns of the table's own schema `version`, by column id */
  def ownColumns(id: LogId, version: Int): Seq[(Int, ColumnRow)]

  def change(id: LogId): Option[TableChange]

  /** The table's own live files with an id at or after `from`, in id order */
  def ownFiles(id: LogId, from: FileId = FileId.min): Iterator[(FileId, PartitionRow)]

  /** The table's own entry files with a pointer id at or after `from`, in id order */
  def ownEntries(id: LogId, from: LogId = LogId.min): Iterator[(LogId, EntryFileRow)]

  def tombstoned(id: LogId, file: FileId): Boolean

  /** Whether the clone retired its inherited entry file `pointer` as a whole */
  def entriesRetired(id: LogId, pointer: LogId): Boolean

  /** Reads the rows of entry files */
  def entrySource: EntrySource

  def snapshot(name: String): Option[SnapshotRow]
  def committed(txId: String): Boolean

  /** The catalog at an earlier, committed seq */
  def past(seq: Long): CatalogView

  /** The table named `name` with its id */
  def tableNamed(name: String): Option[(LogId, TableRow)] = tableId(name).flatMap(id =>
    table(id).map(id -> _)
  )

  /** Columns of schema `version`, from the parent when a clone has no rows of its own for it */
  def columns(id: LogId, version: Int): Seq[(Int, ColumnRow)] =
    val own = ownColumns(id, version)
    if own.nonEmpty then
      own
    else
      table(id) match
        case Some(TableRow(_, _, _, Some(parent), Some(forkSeq), _, _)) =>
          past(forkSeq).columns(parent, version)
        case _ =>
          Seq.empty

  /** The table's current schema */
  def schema(id: LogId): Seq[(Int, ColumnRow)] = table(id)
    .map(t => columns(id, t.schemaVersion))
    .getOrElse(Seq.empty)

  // A clone's parent and the catalog at its fork version
  private def parentOf(id: LogId): Option[(LogId, CatalogReader)] =
    table(id) match
      case Some(TableRow(_, _, _, Some(parent), Some(forkSeq), _, _)) =>
        Some(parent -> past(forkSeq))
      case _ =>
        None

  /**
    * Files a clone inherits and hasn't retired that can hold a row in `predicate` (all for an empty
    * one)
    */
  def inheritedFiles(id: LogId, predicate: Seq[ColumnRange] = Nil): Seq[(FileId, PartitionRow)] =
    parentOf(id)
      .map((parent, view) =>
        view
          .files(parent, predicate)
          .filterNot((f, _) => tombstoned(id, f) || entriesRetired(id, f.opId))
      )
      .getOrElse(Seq.empty)

  /**
    * The live files of the table's own entry files that can hold a row in `predicate`: entry files
    * whose merged statistics can't match are not read
    */
  def entryFiles(id: LogId, predicate: Seq[ColumnRange] = Nil): Seq[(FileId, PartitionRow)] =
    ownEntries(id)
      .filter((_, e) => CatalogSemantics.mayMatch(e.entries.asDataFile, predicate))
      .toSeq
      .flatMap { (ptr, e) =>
        entrySource
          .rows(e, predicate)
          .map((n, p) => FileId(ptr.seq, ptr.tx, ptr.ord, n) -> p)
          .filterNot((f, _) => tombstoned(id, f))
      }

  /**
    * Every live file of the table that can hold a row in `predicate` (all for an empty one),
    * inherited ones first, then the table's own in id order whether inline or in an entry file.
    * Pruning is this query: entry files by their merged statistics, then their rows and the inline
    * ones by [[CatalogSemantics.mayMatch]]
    */
  def files(id: LogId, predicate: Seq[ColumnRange] = Nil): Seq[(FileId, PartitionRow)] =
    if table(id).isEmpty then
      Seq.empty
    else
      val inlined =
        ownFiles(id).filter((_, p) => CatalogSemantics.mayMatch(p.file, predicate)).toSeq
      val held = entryFiles(id, predicate)
      val own  =
        if held.isEmpty then
          inlined
        else
          (inlined ++ held).sortBy(_._1)
      inheritedFiles(id, predicate) ++ own

  /** How file `f` is live in the table, read from the catalog only; None when it isn't live */
  def liveFile(id: LogId, f: FileId): Option[FileHold] =
    if ownFiles(id, f).nextOption().exists(_._1 == f) then
      Some(FileHold.Inline)
    else if tombstoned(id, f) then
      None
    else if ownEntries(id, f.opId)
        .nextOption()
        .exists((p, e) => p == f.opId && f.n >= 0 && f.n < e.entries.count)
    then
      Some(FileHold.Entry)
    else
      parentOf(id).flatMap((parent, view) =>
        Option.when(!entriesRetired(id, f.opId) && view.liveFile(parent, f).isDefined)(
          FileHold.Inherited
        )
      )

  /**
    * The inline files and entry files of the table, inherited ones included, read from the catalog
    * only: what retiring all files retires
    */
  def liveItems(id: LogId): (Seq[FileId], Seq[LogId]) =
    val (files, pointers) = inheritedItems(id)
    (files ++ ownFiles(id).map(_._1), pointers ++ ownEntries(id).map(_._1))

  /** The inline files and entry files a clone inherits and hasn't retired */
  def inheritedItems(id: LogId): (Seq[FileId], Seq[LogId]) = parentOf(id)
    .map { (parent, view) =>
      val (files, pointers) = view.liveItems(parent)
      (files.filterNot(tombstoned(id, _)), pointers.filterNot(entriesRetired(id, _)))
    }
    .getOrElse((Nil, Nil))

end CatalogReader

/**
  * The catalog as of `seq`. Reads take no lock and see nothing committed after `seq`; `seq` must
  * not be ahead of the catalog's applied seq.
  */
class CatalogView(relations: CatalogRelations, val seq: Long) extends CatalogReader:
  override def tableId(name: String): Option[LogId] = relations.names.at(seq).lookup(name)
  override def table(id: LogId): Option[TableRow]   = relations.tables.at(seq).lookup(id)

  override def ownColumns(id: LogId, version: Int): Seq[(Int, ColumnRow)] =
    relations
      .columns
      .at(seq)
      .scanFrom((id, version, Int.MinValue))
      .takeWhile((k, _) => k._1 == id && k._2 == version)
      .map((k, c) => k._3 -> c)
      .toSeq

  override def change(id: LogId): Option[TableChange] = relations.changes.at(seq).lookup(id)

  override def ownFiles(id: LogId, from: FileId): Iterator[(FileId, PartitionRow)] = relations
    .partitions
    .at(seq)
    .scanFrom((id, from))
    .takeWhile((k, _) => k._1 == id)
    .map((k, p) => k._2 -> p)

  override def ownEntries(id: LogId, from: LogId): Iterator[(LogId, EntryFileRow)] = relations
    .entryFiles
    .at(seq)
    .scanFrom((id, from))
    .takeWhile((k, _) => k._1 == id)
    .map((k, e) => k._2 -> e)

  override def tombstoned(id: LogId, file: FileId): Boolean =
    relations.tombstones.at(seq).lookup((id, file)).isDefined

  override def entriesRetired(id: LogId, pointer: LogId): Boolean =
    relations.entryTombstones.at(seq).lookup((id, pointer)).isDefined

  override def entrySource: EntrySource = relations.entrySource

  override def snapshot(name: String): Option[SnapshotRow] = relations
    .snapshots
    .at(seq)
    .lookup(name)

  override def committed(txId: String): Boolean = commit(txId).isDefined

  /** The `system.commits` row of transaction `txId` */
  def commit(txId: String): Option[CommitRow] = relations.commits.at(seq).lookup(txId)
  override def past(s: Long): CatalogView     = CatalogView(relations, s)

  /** `system.tables`: every visible table */
  def tables: Iterator[(LogId, TableRow)] = relations.tables.at(seq).scan()

  /** `system.columns`: every column of every schema version, by (table, version, column id) */
  def allColumns: Iterator[((LogId, Int, Int), ColumnRow)] = relations.columns.at(seq).scan()

  /**
    * `system.partitions`: every live file of a table's own, inline or in an entry file, including
    * files of dropped tables
    */
  def partitions: Iterator[((LogId, FileId), PartitionRow)] =
    relations.partitions.at(seq).scan() ++
      entries.flatMap { case ((t, ptr), e) =>
        entrySource
          .rows(e, Nil)
          .iterator
          .map((n, p) => (t, FileId(ptr.seq, ptr.tx, ptr.ord, n)) -> p)
          .filterNot { case ((t, f), _) =>
            tombstoned(t, f)
          }
      }

  /** `system.entry_files`: every entry file of a table's own, including those of dropped tables */
  def entries: Iterator[((LogId, LogId), EntryFileRow)] = relations.entryFiles.at(seq).scan()

  /** `system.snapshots` */
  def snapshots: Iterator[(String, SnapshotRow)] = relations.snapshots.at(seq).scan()

  /** `system.commits` */
  def commits: Iterator[(String, CommitRow)] = relations.commits.at(seq).scan()

end CatalogView
