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

import wvlet.lang.lstore.LogRelation

/**
  * The catalog's relations. `names` and `changes` are indexes for validation; the others are the
  * `system.*` relations
  */
class CatalogRelations:
  val names      = LogRelation[String, LogId]("names")
  val tables     = LogRelation[LogId, TableRow]("system.tables")
  val columns    = LogRelation[(LogId, Int, Int), ColumnRow]("system.columns")
  val partitions = LogRelation[(LogId, FileId), PartitionRow]("system.partitions")
  // Inherited files a clone retired, keyed by the clone
  val tombstones = LogRelation[(LogId, FileId), Boolean]("tombstones")
  val changes    = LogRelation[LogId, TableChange]("changes")
  val snapshots  = LogRelation[String, SnapshotRow]("system.snapshots")
  val commits    = LogRelation[String, CommitRow]("system.commits")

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

  def tombstoned(id: LogId, file: FileId): Boolean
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

  /** Files a clone inherits and hasn't retired */
  def inheritedFiles(id: LogId): Seq[(FileId, PartitionRow)] =
    table(id) match
      case Some(TableRow(_, _, _, Some(parent), Some(forkSeq), _, _)) =>
        past(forkSeq).files(parent).filterNot((f, _) => tombstoned(id, f))
      case _ =>
        Seq.empty

  /** Every live file of the table, inherited ones first */
  def files(id: LogId): Seq[(FileId, PartitionRow)] =
    if table(id).isEmpty then
      Seq.empty
    else
      inheritedFiles(id) ++ ownFiles(id)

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

  override def tombstoned(id: LogId, file: FileId): Boolean =
    relations.tombstones.at(seq).lookup((id, file)).isDefined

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

  /** `system.partitions`: every live file, including files of dropped tables */
  def partitions: Iterator[((LogId, FileId), PartitionRow)] = relations.partitions.at(seq).scan()

  /** `system.snapshots` */
  def snapshots: Iterator[(String, SnapshotRow)] = relations.snapshots.at(seq).scan()

  /** `system.commits` */
  def commits: Iterator[(String, CommitRow)] = relations.commits.at(seq).scan()

end CatalogView
