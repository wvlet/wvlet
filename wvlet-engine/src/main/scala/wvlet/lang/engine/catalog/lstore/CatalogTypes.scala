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

import wvlet.lang.lstore.LogValue

/**
  * The id of a table or a transaction's operation: `(seq, transaction, ordinal)`, fixed by its
  * position in the log. `seq = 0` refers to operation `ord` of the transaction that names it, so a
  * transaction can write to a table it creates before it knows its seq.
  */
case class LogId(seq: Long, tx: Int, ord: Int):
  def isRelative: Boolean       = seq == 0
  override def toString: String = s"${seq}.${tx}.${ord}"

object LogId:
  given Ordering[LogId] = Ordering.by(i => (i.seq, i.tx, i.ord))

  /** The table created by operation `ord` of the same transaction */
  def created(ord: Int): LogId = LogId(0, 0, ord)

  val min: LogId = LogId(Long.MinValue, Int.MinValue, Int.MinValue)

  /** The id [[LogId.toString]] spells as `seq.tx.ord`, or None */
  def parse(s: String): Option[LogId] =
    s.split("\\.") match
      case Array(seq, tx, ord) =>
        for
          q <- seq.toLongOption
          t <- tx.toIntOption
          o <- ord.toIntOption
        yield LogId(q, t, o)
      case _ =>
        None

  /** The smallest id of an operation after `seq` */
  def after(seq: Long): LogId = LogId(seq + 1, 0, 0)

/**
  * The id of a data file: file `n` of the `AddFiles` operation `op` of a transaction, or row `n` of
  * the partition set that the `AttachPartitionSet` operation `op` points at
  */
case class FileId(seq: Long, tx: Int, op: Int, n: Int):
  override def toString: String = s"${seq}.${tx}.${op}.${n}"

  /** The id of the operation that added the file */
  def opId: LogId = LogId(seq, tx, op)

object FileId:
  given Ordering[FileId] = Ordering.by(f => (f.seq, f.tx, f.op, f.n))

  /** The smallest id of a file added after `seq` */
  def after(seq: Long): FileId = FileId(seq + 1, 0, 0, 0)

  val min: FileId = FileId(Long.MinValue, Int.MinValue, Int.MinValue, Int.MinValue)

/** A column of a new table */
case class ColumnDef(name: String, dataType: String)

/** A column of a new schema: `id` keeps an existing column, None adds one */
case class SchemaColumn(id: Option[Int], name: String, dataType: String)

/**
  * Statistics of one column of a data file. NullValue for min or max means unknown, and a file with
  * unknown statistics can match any predicate
  */
case class ColumnStats(columnId: Int, min: LogValue, max: LogValue, nulls: Long)

/**
  * A data file: its rows, its size in bytes, column statistics, and the CRC32 of its bytes (None in
  * entries written before checksums). A Parquet file has no `format` and a path relative to the
  * catalog root. A file of another format ([[DataFile.Mpc1]]) stays where it is, outside the
  * database, at an absolute path, and is never deleted ([[ExternalFiles]])
  */
case class DataFile(
    path: String,
    rows: Long,
    bytes: Long,
    stats: Seq[ColumnStats] = Seq.empty,
    checksum: Option[Long] = None,
    format: Option[String] = None
):
  /** Whether the file is outside the database, which reads it but doesn't own it */
  def isExternal: Boolean = format.isDefined

  /** The bytes that deleting the file would free: none outside the database */
  def storedBytes: Long =
    if isExternal then
      0L
    else
      bytes

object DataFile:
  /** The format of Plazma's MPC1 files */
  val Mpc1 = "mpc1"

/**
  * A Parquet file of data file entries of one table, under `partition_sets/`, as an
  * `AttachPartitionSet` pointer names it: `count` files of `rows` rows in all, the CRC32 of the
  * file, and statistics of each column merged over its files (the least min, the greatest max, and
  * the sum of nulls)
  */
case class PartitionSet(
    path: String,
    count: Int,
    rows: Long,
    checksum: Long,
    stats: Seq[ColumnStats] = Seq.empty
):
  /**
    * The partition set as one data file holding every row of its files, which pruning checks first
    */
  def asDataFile: DataFile = DataFile(path, rows, 0L, stats)

/**
  * Values of one column between `lo` and `hi`, both inclusive; NullValue leaves that side open. A
  * predicate is a conjunction of ranges
  */
case class ColumnRange(columnId: Int, lo: LogValue, hi: LogValue)

/**
  * A file of a workspace, at a logical path: its bytes are the object at `objectPath` (relative to
  * the database root, under `workspaces/`), or `bytes` bytes at `offset` of that object when it is
  * a pack. `crc32` and `sha256` (hex) are of the file's own bytes. `mode` is `file` or
  * `executable`, and `metadata` holds small user pairs, sorted by key
  */
case class WorkspaceEntry(
    objectPath: String,
    bytes: Long,
    crc32: Long,
    sha256: String,
    contentType: Option[String] = None,
    mode: String = WorkspaceEntry.FileMode,
    metadata: Seq[(String, String)] = Seq.empty,
    offset: Option[Long] = None
)

object WorkspaceEntry:
  val FileMode       = "file"
  val ExecutableMode = "executable"

/** A row of `system.workspaces`: a versioned tree of files, named like a table in its schema */
case class WorkspaceRow(
    name: String,
    properties: Map[String, String] = Map.empty,
    schema: Option[LogId] = None
)

/** A catalog operation: a change to the catalog's relations, validated at commit */
enum CatalogOp:
  /** A new table named `name` in `schema` (`None`: the implicit `main`), with schema version 1 */
  case CreateTable(name: String, columns: Seq[ColumnDef], schema: Option[LogId] = None)
  case DropTable(table: LogId)

  /** Names the table `name` in `schema`, which may move it to another schema */
  case RenameTable(table: LogId, name: String, schema: Option[LogId] = None)

  /**
    * A new schema version, when the table is still at `baseVersion`. Kept columns keep their id and
    * may only widen their type; column ids are never reused
    */
  case SetSchema(table: LogId, baseVersion: Int, columns: Seq[SchemaColumn])

  /** Data files written with the table's schema version `schemaVersion` */
  case AddFiles(table: LogId, schemaVersion: Int, files: Seq[DataFile])

  /**
    * Data files written with the table's schema version `schemaVersion`, listed in a partition set
    * instead of inline: file `n` is its row `n`
    */
  case AttachPartitionSet(table: LogId, schemaVersion: Int, set: PartitionSet)

  /** Removes live files of the table, its own or inherited from a clone's parent */
  case RetireFiles(table: LogId, files: Seq[FileId])

  /** Removes every live file of the table */
  case RetireAll(table: LogId)

  /** Names `seq` of the whole catalog, or of one table */
  case CreateSnapshot(name: String, table: Option[LogId], seq: Long)

  /**
    * A new table `name` whose files are the parent's at `forkSeq`. Later changes to either are not
    * visible in the other
    */
  case CloneTable(name: String, parent: LogId, forkSeq: Long, schema: Option[LogId] = None)

  /** Sets the table's properties named in `properties`, keeping the others */
  case SetProperties(table: LogId, properties: Map[String, String])

  /**
    * Makes table `table` (dropped, or live) table `name` of `schema` again, with its row and schema
    * as of `seq`. Its files stay as they are: a restore that changes them retires and re-adds them
    * in the same transaction
    */
  case RestoreTable(table: LogId, name: String, seq: Long, schema: Option[LogId] = None)

  /** A new schema named `name`: a group of tables, identified by this operation's id */
  case CreateSchema(name: String)

  /** Drops a schema that has no table */
  case DropSchema(schema: LogId)

  /** Renames a schema; its tables stay in it */
  case RenameSchema(schema: LogId, name: String)

  /**
    * Retires live files of the table, its own or inherited, as `RetireFiles` does, and states that
    * the files that operation `added` of the same transaction (an earlier `AddFiles` or
    * `AttachPartitionSet` of the table) adds hold exactly their rows after the table's delete files
    * at the writer's base: a data compaction. `since` is the newest seq of the delete files it
    * applied, so the added files date their rows from it when it is newer than every source's.
    * `files` may name delete files, which retire when no live data file is dated before them after
    * the commit. With `added` -1 it adds no file: its delete files hide every row of the data files
    * it retires
    */
  case RewriteFiles(table: LogId, files: Seq[FileId], added: Int, since: Option[Long] = None)

  /**
    * An equality delete file of the table, written with schema version `schemaVersion`: a Parquet
    * file of the key columns `keys` (column ids). It hides every row of a data file dated before
    * this commit (its `since`, else the seq that added it) whose key columns equal one of its rows;
    * a null key matches nothing. A transaction lists it before its `AddFiles` of the table
    */
  case AddDeletes(table: LogId, schemaVersion: Int, keys: Seq[Int], file: DataFile)

  /** A new workspace named `name` in `schema`, sharing the namespace of the schema's tables */
  case CreateWorkspace(name: String, properties: Map[String, String], schema: Option[LogId] = None)

  /** Puts files at logical paths of the workspace, replacing the entries already there */
  case PutFiles(workspace: LogId, files: Seq[(String, WorkspaceEntry)])

  /**
    * Deletes the entries at logical paths of the workspace; a path ending in `/` deletes a folder
    */
  case DeleteFiles(workspace: LogId, paths: Seq[String])

  /** The transaction's commit message */
  case CommitMessage(message: String)

  /**
    * What the writer says about the transaction, such as its task's name, run, and attempt. It
    * changes no state, and no commit rule reads it ([[LogProtocol.TransactionMetadata]])
    */
  case TransactionMetadata(entries: Map[String, String])

  /**
    * The transaction merges version `seq` of branch `branch` (its id, empty for `main`; `name` is
    * its name then): the merge is an ancestor of the commit. `base` is the merge base, None when
    * the heads share only the empty version 0. `relations` pairs each relation of the source the
    * merge created in the target, as the branch and id it was first created with, with its id here.
    * `ancestors` is the source's clock ([[LogMerges]]) where it exceeds the target's, so a head's
    * clock comes from its own log. `targetSeq` is the version of the target the merge read: no
    * other merge may have committed after it, since that could move the base
    */
  case MergeFrom(
      name: String,
      branch: String,
      seq: Long,
      base: Option[(String, Long)],
      relations: Seq[MergedRelation],
      ancestors: Seq[(String, Long)],
      targetSeq: Long
  )

  /**
    * Moves the log's horizon to `horizon`: no read of a version below it may start, unless the
    * version is a snapshot's. Roots prune what only such reads see, and log batches below it can be
    * deleted (`design/lstore-format.md`, Log truncation)
    */
  case SetHorizon(horizon: Long)

  def opName: String =
    this match
      case _: CreateTable =>
        "create_table"
      case _: DropTable =>
        "drop_table"
      case _: RenameTable =>
        "rename_table"
      case _: SetSchema =>
        "set_schema"
      case _: AddFiles =>
        "add_files"
      case _: AttachPartitionSet =>
        "attach_partition_set"
      case _: RetireFiles =>
        "retire_files"
      case _: RetireAll =>
        "retire_all"
      case _: CreateSnapshot =>
        "create_snapshot"
      case _: CloneTable =>
        "clone_table"
      case _: SetProperties =>
        "set_properties"
      case _: RestoreTable =>
        "restore_table"
      case _: RewriteFiles =>
        "rewrite_files"
      case _: SetHorizon =>
        "horizon"
      case _: CreateSchema =>
        "create_schema"
      case _: DropSchema =>
        "drop_schema"
      case _: RenameSchema =>
        "rename_schema"
      case _: AddDeletes =>
        "add_deletes"
      case _: CreateWorkspace =>
        "create_workspace"
      case _: PutFiles =>
        "put_files"
      case _: DeleteFiles =>
        "delete_files"
      case _: CommitMessage =>
        "commit_message"
      case _: TransactionMetadata =>
        "transaction_metadata"
      case _: MergeFrom =>
        "merge_from"

end CatalogOp

/**
  * A condition on what a transaction read at `base`, checked against the state just before the
  * transaction. Each is as narrow as the operation it protects (see "Conflicts and retry" in
  * plans/2026-12-01-log-structured-catalog.md)
  */
enum CatalogCondition:
  /** No file of the table was added or retired after `base` (`save to`) */
  case NoFileChangeSince(table: LogId, base: Long)

  /**
    * No file added to the table after `base` can hold a row in `predicate` (a copy-on-write
    * `delete`)
    */
  case NoMatchingFileSince(table: LogId, base: Long, predicate: Seq[ColumnRange])

  /**
    * No entry of the workspace at `paths` (a path ending in `/`: under that folder) was put or
    * deleted after `base`: the compare-and-swap of working copies and agents
    */
  case NoPathChangeSince(workspace: LogId, base: Long, paths: Seq[String])

  /**
    * The transaction's entries name `objects`, which it didn't upload: at `sourceTimeMillis` by its
    * clock, the writer found them named by version `sourceSeq` of branch `sourceBranch`, which was
    * retained then, however old. Validation rejects a read older than
    * [[CatalogSemantics.reuseWindowMillis]], so two-phase deletion never sweeps an object a later
    * commit names
    */
  case ReusesObjects(
      sourceBranch: String,
      sourceSeq: Long,
      sourceTimeMillis: Long,
      objects: Seq[String]
  )

/**
  * A relation a merge created in the target: the branch (its id, empty for `main`) and id it was
  * first created with, which every branch's copy shares, and its id in the target
  */
case class MergedRelation(originBranch: String, origin: LogId, id: LogId)

/** A row of the `merges` relation: what a [[CatalogOp.MergeFrom]] recorded */
case class MergeRow(
    name: String,
    branch: String,
    seq: Long,
    base: Option[(String, Long)],
    relations: Seq[MergedRelation],
    ancestors: Seq[(String, Long)]
)

/** A row of `system.tables` */
case class TableRow(
    name: String,
    schemaVersion: Int,
    nextColumnId: Int,
    parent: Option[LogId] = None,
    forkSeq: Option[Long] = None,
    depth: Int = 0,
    properties: Map[String, String] = Map.empty,
    schema: Option[LogId] = None
)

/** A row of `system.columns` */
case class ColumnRow(name: String, dataType: String)

/**
  * A row of `system.partitions`. `since`, for a file that a `RewriteFiles` added, is the newest seq
  * its rows date from (a rewritten source's own `since`, else the seq that added the source);
  * commit validation uses it, roots' segments keep it, and the log and the state hash never hold
  * it. `keys`, non-empty for a delete file, are the column ids of its key columns
  */
case class PartitionRow(
    file: DataFile,
    schemaVersion: Int,
    since: Option[Long] = None,
    keys: Seq[Int] = Seq.empty
):
  /** Whether the file is a delete file (`AddDeletes`) of the key columns `keys` */
  def isDelete: Boolean = keys.nonEmpty

  /** The seq the rows of data file `f` (this row's id) date from */
  def sinceOf(f: FileId): Long = since.getOrElse(f.seq)

/** A data file of a root partition set, and the seq that removed it (`Long.MaxValue`: live) */
case class RootFile(id: FileId, row: PartitionRow, removed: Long = Long.MaxValue):
  /** Whether the file is live at `seq`, before removals after the root */
  def visibleAt(seq: Long): Boolean = id.seq <= seq && seq < removed

/**
  * A row of `system.partition_sets`: a pointer to a partition set of the table, with `since` as in
  * [[PartitionRow]]
  */
case class PartitionSetRow(set: PartitionSet, schemaVersion: Int, since: Option[Long] = None)

/** A row of `system.snapshots` */
case class SnapshotRow(table: Option[LogId], seq: Long)

/** A row of `system.commits` */
case class CommitRow(seq: Long, author: String, kind: String, timeMillis: Long)

/** The seq of a table's last change of any kind, and of its last file-set change */
case class TableChange(lastChangeSeq: Long, lastFileChangeSeq: Long)
