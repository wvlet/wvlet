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
import wvlet.lang.engine.catalog.lstore.CatalogCondition.*
import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.lstore.CommitRules
import wvlet.lang.lstore.LogApplier
import wvlet.lang.lstore.LogBatch
import wvlet.lang.lstore.LogBatchCodec
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogTransaction
import wvlet.lang.lstore.LogValue
import wvlet.lang.lstore.LogValue.*

import java.io.IOException
import java.nio.charset.StandardCharsets
import scala.collection.immutable.TreeMap
import scala.collection.immutable.TreeSet

/** A catalog state that operations write: the relations at a seq, or a commit's overlay */
private[lstore] trait CatalogStore extends CatalogReader:
  def setName(key: (Option[LogId], String), id: Option[LogId]): Unit
  def setTable(id: LogId, row: Option[TableRow]): Unit
  def setSchema(id: LogId, name: Option[String]): Unit
  def setColumns(id: LogId, version: Int, columns: Seq[(Int, ColumnRow)]): Unit
  def setChange(id: LogId, change: TableChange): Unit
  def setFile(id: LogId, file: FileId, row: Option[PartitionRow]): Unit
  def addTombstone(id: LogId, file: FileId): Unit
  def setRetiredAll(id: LogId, op: LogId): Unit
  def setPartitionSet(id: LogId, pointer: LogId, row: Option[PartitionSetRow]): Unit
  def setSnapshot(name: String, row: SnapshotRow): Unit
  def addCommit(txId: String, row: CommitRow): Unit
  def setHorizon(h: Long): Unit
  def setWorkspace(id: LogId, row: Option[WorkspaceRow]): Unit
  def setEntry(id: LogId, path: String, entry: Option[WorkspaceEntry], at: Long): Unit
  def addMerge(id: LogId, row: MergeRow): Unit

/** Writes the relations at `seq` while the applier replays its batch; reads see those writes */
private class RelationStore(relations: CatalogRelations, seq: Long)
    extends CatalogView(relations, seq)
    with CatalogStore:
  override def setName(key: (Option[LogId], String), id: Option[LogId]): Unit =
    id match
      case Some(i) =>
        relations.names.upsert(key, i, seq)
      case None =>
        relations.names.remove(key, seq)

  override def setSchema(id: LogId, name: Option[String]): Unit =
    name match
      case Some(n) =>
        relations.schemas.upsert(id, n, seq)
      case None =>
        relations.schemas.remove(id, seq)

  override def setTable(id: LogId, row: Option[TableRow]): Unit =
    row match
      case Some(r) =>
        relations.tables.upsert(id, r, seq)
      case None =>
        relations.tables.remove(id, seq)

  override def setColumns(id: LogId, version: Int, columns: Seq[(Int, ColumnRow)]): Unit = columns
    .foreach((c, row) => relations.columns.upsert((id, version, c), row, seq))

  override def setChange(id: LogId, change: TableChange): Unit = relations
    .changes
    .upsert(id, change, seq)

  override def setFile(id: LogId, file: FileId, row: Option[PartitionRow]): Unit =
    row match
      case Some(r) =>
        relations.partitions.upsert((id, file), r, seq)
      case None =>
        relations.partitions.remove((id, file), seq)

  override def addTombstone(id: LogId, file: FileId): Unit = relations
    .tombstones
    .upsert((id, file), true, seq)

  override def setRetiredAll(id: LogId, op: LogId): Unit = relations.retiredAll.upsert(id, op, seq)

  override def setPartitionSet(id: LogId, pointer: LogId, row: Option[PartitionSetRow]): Unit =
    row match
      case Some(r) =>
        relations.partitionSets.upsert((id, pointer), r, seq)
      case None =>
        relations.partitionSets.remove((id, pointer), seq)

  override def setSnapshot(name: String, row: SnapshotRow): Unit = relations
    .snapshots
    .upsert(name, row, seq)

  override def addCommit(txId: String, row: CommitRow): Unit = relations
    .commits
    .upsert(txId, row, seq)

  override def setHorizon(h: Long): Unit = relations
    .horizons
    .upsert(CatalogRelations.horizonKey, h, seq)

  override def setWorkspace(id: LogId, row: Option[WorkspaceRow]): Unit =
    row match
      case Some(r) =>
        relations.workspaces.upsert(id, r, seq)
      case None =>
        relations.workspaces.remove(id, seq)

  override def setEntry(id: LogId, path: String, entry: Option[WorkspaceEntry], at: Long): Unit =
    entry match
      case Some(e) =>
        relations.workspaceFiles.upsert((id, path), e, seq)
      case None =>
        relations.workspaceFiles.remove((id, path), seq)
    relations.pathChanges.upsert((id, path), at, seq)

  override def addMerge(id: LogId, row: MergeRow): Unit = relations.merges.upsert(id, row, seq)

end RelationStore

/**
  * The state a commit validates against: a view at the base seq plus the changes of the
  * transactions accepted before, kept as small immutable deltas so that a trial is cheap to fork
  */
private object Overlay:
  /**
    * Merges a sorted base with a sorted delta of the same keys, where a delta value replaces the
    * base's and `None` removes it
    */
  def merge[V](
      base: Iterator[(String, V)],
      delta: Iterator[(String, Option[V])]
  ): Iterator[(String, V)] =
    val b = base.buffered
    val d = delta.buffered
    Iterator
      .continually {
        if !b.hasNext && !d.hasNext then
          None
        else if !d.hasNext || b.hasNext && b.head._1 < d.head._1 then
          Some(Some(b.next()))
        else
          if b.hasNext && b.head._1 == d.head._1 then
            b.next()
          val (k, v) = d.next()
          Some(v.map(k -> _))
      }
      .takeWhile(_.isDefined)
      .flatMap(_.get)

private class Overlay(base: CatalogView) extends CatalogStore:
  private var names     = Map.empty[(Option[LogId], String), Option[LogId]]
  private var tables    = Map.empty[LogId, Option[TableRow]]
  private var schemas   = Map.empty[LogId, Option[String]]
  private var columns   = Map.empty[(LogId, Int), Seq[(Int, ColumnRow)]]
  private var changes   = Map.empty[LogId, TableChange]
  private var files     = Map.empty[LogId, Map[FileId, Option[PartitionRow]]]
  private var tombs     = Set.empty[(LogId, FileId)]
  private var sets      = Map.empty[LogId, Map[LogId, Option[PartitionSetRow]]]
  private var allGone   = Map.empty[LogId, LogId]
  private var snapshots = Map.empty[String, SnapshotRow]
  private var txIds     = Set.empty[String]
  private var horizon_  = Option.empty[Long]
  private var wss       = Map.empty[LogId, Option[WorkspaceRow]]
  // Per workspace: the entry (None: deleted) and the seq of each path changed
  private var paths = Map.empty[LogId, TreeMap[String, (Option[WorkspaceEntry], Long)]]
  // The seq of the newest merge the transactions added
  private var merged = Option.empty[Long]

  def fork(): Overlay =
    val o = Overlay(base)
    o.names = names
    o.tables = tables
    o.schemas = schemas
    o.columns = columns
    o.changes = changes
    o.files = files
    o.tombs = tombs
    o.sets = sets
    o.allGone = allGone
    o.snapshots = snapshots
    o.txIds = txIds
    o.horizon_ = horizon_
    o.wss = wss
    o.paths = paths
    o.merged = merged
    o

  override def tableId(schema: Option[LogId], name: String): Option[LogId] = names.getOrElse(
    (schema, name),
    base.tableId(schema, name)
  )

  override def table(id: LogId): Option[TableRow] = tables.getOrElse(id, base.table(id))

  override def schemaName(id: LogId): Option[String] = schemas.getOrElse(id, base.schemaName(id))

  override def schemaRows: Seq[(LogId, String)] =
    base.schemaRows.filterNot((id, _) => schemas.contains(id)) ++
      schemas.collect { case (id, Some(n)) =>
        id -> n
      }

  /** Every visible table: the base's, as staged, and those the staged operations created */
  def visibleTables: Seq[(LogId, TableRow)] =
    base.tables.filterNot((t, _) => tables.contains(t)).toSeq ++
      tables
        .toSeq
        .collect { case (t, Some(row)) =>
          t -> row
        }

  override def hasTables(id: LogId): Boolean =
    tables.exists((_, row) => row.exists(_.schema.contains(id))) ||
      base.tables.exists((t, row) => row.schema.contains(id) && !tables.contains(t)) ||
      wss.exists((_, row) => row.exists(_.schema.contains(id))) ||
      base.workspaces.exists((w, row) => row.schema.contains(id) && !wss.contains(w))

  override def workspace(id: LogId): Option[WorkspaceRow] = wss.getOrElse(id, base.workspace(id))

  /** Every visible workspace: the base's, as staged, and those the staged operations created */
  def visibleWorkspaces: Seq[(LogId, WorkspaceRow)] =
    base.workspaces.filterNot((w, _) => wss.contains(w)).toSeq ++
      wss
        .toSeq
        .collect { case (w, Some(row)) =>
          w -> row
        }

  override def entries(id: LogId, from: String): Iterator[(String, WorkspaceEntry)] =
    paths.get(id) match
      case None =>
        base.entries(id, from)
      case Some(delta) =>
        Overlay.merge(base.entries(id, from), delta.iteratorFrom(from).map((p, c) => p -> c._1))

  override def pathChanges(id: LogId, from: String): Iterator[(String, Long)] =
    paths.get(id) match
      case None =>
        base.pathChanges(id, from)
      case Some(delta) =>
        Overlay.merge(
          base.pathChanges(id, from),
          delta.iteratorFrom(from).map((p, c) => p -> Some(c._2))
        )

  override def entry(id: LogId, path: String): Option[WorkspaceEntry] =
    paths.get(id).flatMap(_.get(path)).fold(base.entry(id, path))(_._1)

  override def entriesUnder(id: LogId, folder: String): Iterator[(String, WorkspaceEntry)] =
    paths.get(id) match
      case None =>
        base.entriesUnder(id, folder)
      case Some(delta) =>
        Overlay.merge(
          base.entriesUnder(id, folder),
          delta.iteratorFrom(folder).takeWhile(_._1.startsWith(folder)).map((p, c) => p -> c._1)
        )

  override def pathChange(id: LogId, path: String): Option[Long] = paths
    .get(id)
    .flatMap(_.get(path))
    .map(_._2)
    .orElse(base.pathChange(id, path))

  override def pathChangesUnder(id: LogId, folder: String): Iterator[(String, Long)] =
    paths.get(id) match
      case None =>
        base.pathChangesUnder(id, folder)
      case Some(delta) =>
        Overlay.merge(
          base.pathChangesUnder(id, folder),
          delta
            .iteratorFrom(folder)
            .takeWhile(_._1.startsWith(folder))
            .map((p, c) => p -> Some(c._2))
        )

  override def lastMergeSeq: Long                       = merged.getOrElse(base.lastMergeSeq)
  override def addMerge(id: LogId, row: MergeRow): Unit = merged = Some(id.seq)

  override def ownColumns(id: LogId, version: Int): Seq[(Int, ColumnRow)] = columns.getOrElse(
    (id, version),
    base.ownColumns(id, version)
  )

  override def change(id: LogId): Option[TableChange] = changes.get(id).orElse(base.change(id))

  protected override def heldFiles(id: LogId, from: FileId): Iterator[(FileId, PartitionRow)] =
    files.get(id) match
      case None =>
        base.ownFiles(id, from)
      case Some(delta) =>
        val kept  = base.ownFiles(id, from).filterNot((f, _) => delta.contains(f))
        val added = delta
          .iterator
          .collect {
            case (f, Some(p)) if summon[Ordering[FileId]].gteq(f, from) =>
              f -> p
          }
        kept ++ added.toSeq.sortBy(_._1)

  override def ownSets(id: LogId, from: LogId): Iterator[(LogId, PartitionSetRow)] =
    sets.get(id) match
      case None =>
        base.ownSets(id, from)
      case Some(delta) =>
        val kept  = base.ownSets(id, from).filterNot((p, _) => delta.contains(p))
        val added = delta
          .iterator
          .collect {
            case (p, Some(e)) if summon[Ordering[LogId]].gteq(p, from) =>
              p -> e
          }
        (kept ++ added).toSeq.sortBy(_._1).iterator

  override def tombstoned(id: LogId, file: FileId): Boolean =
    // An inline file retired here may since have moved into a root adopted on another thread
    tombs.contains((id, file)) || files.get(id).flatMap(_.get(file)).contains(None) ||
      base.tombstoned(id, file)

  override def setRetired(id: LogId, pointer: LogId): Boolean = base.setRetired(id, pointer)

  override def retiredAll(id: LogId): Option[LogId] = allGone.get(id).orElse(base.retiredAll(id))

  private[lstore] override def stable[A](read: => A): A = base.stable(read)

  override def setSource: PartitionSetSource = base.setSource
  override def root: Option[CatalogRoot]     = base.root
  override def seq: Long                     = base.seq

  override def snapshot(name: String): Option[SnapshotRow] = snapshots
    .get(name)
    .orElse(base.snapshot(name))

  override def committed(txId: String): Boolean =
    txIds.contains(txId) || base.commit(txId).exists(_.seq >= horizon)

  override def pinned(at: Long): Boolean = snapshots.values.exists(_.seq == at) || base.pinned(at)

  override def horizon: Long                = horizon_.getOrElse(base.horizon)
  override def setHorizon(h: Long): Unit    = horizon_ = Some(h)
  override def past(seq: Long): CatalogView = base.past(seq)

  override def setName(key: (Option[LogId], String), id: Option[LogId]): Unit = names += key -> id
  override def setSchema(id: LogId, name: Option[String]): Unit  = schemas += id     -> name
  override def setTable(id: LogId, row: Option[TableRow]): Unit  = tables += id      -> row
  override def setChange(id: LogId, change: TableChange): Unit   = changes += id     -> change
  override def addTombstone(id: LogId, file: FileId): Unit       = tombs += ((id, file))
  override def setRetiredAll(id: LogId, op: LogId): Unit         = allGone += id     -> op
  override def setSnapshot(name: String, row: SnapshotRow): Unit = snapshots += name -> row
  override def addCommit(txId: String, row: CommitRow): Unit     = txIds += txId
  override def setColumns(id: LogId, v: Int, cs: Seq[(Int, ColumnRow)]) = columns += (id, v) -> cs

  override def setFile(id: LogId, file: FileId, row: Option[PartitionRow]): Unit =
    files += id -> (files.getOrElse(id, Map.empty) + (file -> row))

  override def setPartitionSet(id: LogId, pointer: LogId, row: Option[PartitionSetRow]): Unit =
    sets += id -> (sets.getOrElse(id, Map.empty) + (pointer -> row))

  override def setWorkspace(id: LogId, row: Option[WorkspaceRow]): Unit = wss += id -> row

  override def setEntry(id: LogId, path: String, entry: Option[WorkspaceEntry], at: Long): Unit =
    paths += id -> (
      paths.getOrElse(id, TreeMap.empty[String, (Option[WorkspaceEntry], Long)]) +
        (path -> (entry, at))
    )

end Overlay

/**
  * What catalog operations and conditions mean. Commit-time validation and replay run the same
  * code, on an [[Overlay]] and on the relations, so a follower's state equals the committer's.
  */
object CatalogSemantics:
  /** The deepest chain of clones; a deeper clone has to copy its ancestor's files */
  val maxCloneDepth = 8

  /** The `commits` kind of a transaction: its operations' names, in order and without repeats */
  private def kind(ops: Seq[CatalogOp]): String = ops.map(_.opName).distinct.mkString(",")

  /**
    * Applies transaction `txIndex` of the batch at `seq` to `store` operation by operation, each
    * validated against the state the earlier ones left. Returns why it can't commit; `store` may
    * then hold part of it.
    */
  def applyTx(
      store: CatalogStore,
      seq: Long,
      txIndex: Int,
      tx: LogTransaction,
      timeMillis: Long
  ): Option[String] =
    val ops    = tx.operations.map(CatalogCodec.decode)
    val failed = applyOps(store, seq, txIndex, ops, 0)
    if failed.isEmpty then
      store.addCommit(tx.txId, CommitRow(seq, tx.author, kind(ops), timeMillis))
    failed

  /**
    * Applies `ops` as operations `from`, `from + 1`, ... of transaction `txIndex`, stopping at the
    * first that fails
    */
  def applyOps(
      store: CatalogStore,
      seq: Long,
      txIndex: Int,
      ops: Seq[CatalogOp],
      from: Int
  ): Option[String] = ops
    .zipWithIndex
    .iterator
    .flatMap((op, i) => applyOp(store, seq, txIndex, from + i, op).map(r => s"${op.opName}: ${r}"))
    .nextOption()

  /** Why a condition of `tx` fails on `store`, the state just before the transaction */
  def checkConditions(
      store: CatalogReader,
      tx: LogTransaction,
      now: Long = System.currentTimeMillis()
  ): Option[String] =
    if store.committed(tx.txId) then
      Some(s"transaction ${tx.txId} is already committed")
    else
      val conditions = tx.conditions.map(CatalogCodec.decode)
      conditions
        .iterator
        .flatMap(check(store, _, tx, now))
        .nextOption()
        .orElse(checkWorkspaceTx(tx, conditions))
        .orElse(checkMergedRows(store, tx))
        .orElse(OltpMirror.check(store, tx))

  /** Why `entries` can't be a transaction's metadata, if they can't */
  def checkMetadata(entries: Map[String, String]): Option[String] =
    if entries.exists(_._1.isEmpty) then
      Some("a metadata key is empty")
    else if entries.iterator.map((k, v) => utf8Bytes(k).toLong + utf8Bytes(v)).sum > maxMessageBytes
    then
      Some(s"the transaction metadata is over ${maxMessageBytes} bytes")
    else
      None

  /**
    * The transaction-wide rules: at most one `CommitMessage`, of at most [[maxMessageBytes]], at
    * most one valid `TransactionMetadata`, and every object an entry names that the transaction
    * didn't upload (its name doesn't start with the transaction id) listed in a `ReusesObjects`
    */
  private def checkWorkspaceTx(
      tx: LogTransaction,
      conditions: Seq[CatalogCondition]
  ): Option[String] =
    val merges   = tx.operations.count(CatalogCodec.isMergeFrom)
    val ops      = tx.operations.filter(CatalogCodec.isTransactionRuleOp).map(CatalogCodec.decode)
    val messages = ops.collect { case CommitMessage(m) =>
      m
    }
    val metadata = ops.collect { case TransactionMetadata(m) =>
      m
    }
    val reused =
      conditions
        .flatMap {
          case r: ReusesObjects =>
            r.objects
          case _ =>
            Nil
        }
        .toSet
    val properties = tx
      .operations
      .filter(CatalogCodec.setsProperties)
      .map(CatalogCodec.decode)
      .flatMap {
        case SetProperties(_, props) =>
          LogMerges.checkProperties(props)
        case CreateWorkspace(_, props, _) =>
          LogMerges.checkProperties(props)
        case _ =>
          None
      }
    if properties.nonEmpty then
      properties.headOption
    else if merges > 1 then
      Some("a transaction has at most one merge")
    else if messages.size > 1 then
      Some("a transaction has at most one commit message")
    else if messages.exists(m => utf8Bytes(m) > maxMessageBytes) then
      Some(s"the commit message is over ${maxMessageBytes} bytes")
    else if metadata.size > 1 then
      Some("a transaction has at most one metadata operation")
    else if metadata.flatMap(checkMetadata).nonEmpty then
      metadata.flatMap(checkMetadata).headOption
    else
      ops
        .iterator
        .flatMap {
          case PutFiles(_, files) =>
            files.map(_._2.objectPath)
          case _ =>
            Nil
        }
        .find(o => !o.split("/").last.startsWith(s"${tx.txId}-") && !reused.contains(o))
        .map(o => s"object '${o}' isn't uploaded by transaction ${tx.txId} nor listed as reused")

  end checkWorkspaceTx

  /**
    * A merge that drops, renames, or sets properties of a workspace computed that from the version
    * it read: nothing may have changed the workspace since. No condition covers a relation's row
    */
  private def checkMergedRows(store: CatalogReader, tx: LogTransaction): Option[String] = tx
    .operations
    .find(CatalogCodec.isMergeFrom)
    .map(CatalogCodec.decode)
    .flatMap {
      case m: MergeFrom =>
        tx.operations
          .iterator
          .map(CatalogCodec.decode)
          .collect {
            case DropTable(t) =>
              t
            case RenameTable(t, _, _) =>
              t
            case SetProperties(t, _) =>
              t
          }
          .filter(t => store.change(t).exists(_.lastChangeSeq > m.targetSeq))
          .map(t => s"${t} changed after the merge read it at seq ${m.targetSeq}")
          .nextOption()
      case _ =>
        None
    }

  /**
    * The rule of `workspace.main_commits: merges`, which the committer of `main` checks: the
    * entries of such a workspace change only in a transaction with a `MergeFrom`, or in the one
    * that creates the workspace. A workspace that isn't live `before` the transaction but is named
    * by its id is one it restores, so its properties are those `after` it
    */
  def checkMainCommits(
      before: CatalogReader,
      after: CatalogReader,
      tx: LogTransaction
  ): Option[String] =
    if tx.operations.exists(CatalogCodec.isMergeFrom) then
      None
    else
      tx.operations
        .iterator
        .filter(CatalogCodec.changesPaths)
        .map(CatalogCodec.decode)
        .collect {
          case PutFiles(w, _) =>
            w
          case DeleteFiles(w, _) =>
            w
        }
        .filterNot(_.isRelative)
        .flatMap(w => before.workspace(w).orElse(after.workspace(w)))
        .find(w => LogMerges.mainTakesMergesOnly(w.properties))
        .map(w =>
          s"main takes changes of workspace ${w.name} only by merges " +
            s"(${LogMerges.MainCommitsProperty}: ${LogMerges.MergesOnly}): commit to a branch, " +
            "then merge it"
        )

  private def check(
      store: CatalogReader,
      c: CatalogCondition,
      tx: LogTransaction,
      now: Long
  ): Option[String] =
    c match
      case NoPathChangeSince(w, base, paths) =>
        if store.workspace(w).isEmpty then
          Some(s"workspace ${w} doesn't exist")
        else
          paths
            .iterator
            .flatMap { p =>
              val changes =
                if p == "/" then
                  store.pathChangesUnder(w, "")
                else if p.endsWith("/") then
                  store.pathChangesUnder(w, p)
                else
                  store.pathChange(w, p).map(p -> _).iterator
              changes.find(_._2 > base)
            }
            .nextOption()
            .map((p, s) =>
              s"the entry at '${p}' of workspace ${w} changed at seq ${s}, after ${base}"
            )
      case ReusesObjects(_, _, time, _) =>
        if now - time > reuseWindowMillis then
          Some(
            s"the reused objects were read at ${time}, over ${reuseWindowMillis} ms before ${now}"
          )
        else if time - now > maxClockSkewMillis then
          Some(s"the reused objects were read at ${time}, after the committer's clock ${now}")
        else
          None
      case NoFileChangeSince(t, base) =>
        lost(store, t).orElse(
          fileChangeSince(store, t, base).map(s =>
            s"the files of table ${t} changed at seq ${s}, after its base ${base}"
          )
        )
      case NoMatchingFileSince(t, base, predicate) =>
        lost(store, t).orElse(
          fileChangeSince(store, t, base).flatMap { _ =>
            // A file whose rows date from `base` or before holds only rows of files live at
            // `base`, which the delete read; if one matched, the delete retires its file and
            // fails on liveness (`WvletFormal/LogCatalog/Rewrite.lean`, `delete_after_rewrites`)
            val (deletes, added) = store
              .ownFiles(t, FileId.after(base))
              .toSeq
              .partition(_._2.isDelete)
            // A file the root covers is checked by its root partition set's merged statistics:
            // never fewer conflicts than its own would give (`Roots.lean`, `delete_after_root`)
            store
              .coveredMayMatch(t, base, predicate)
              .orElse(
                added
                  .find((_, p) => !p.since.exists(_ <= base) && mayMatch(p.file, predicate))
                  .map(_._1)
              )
              .map(f =>
                s"file ${f} added to table ${t} at seq ${f.seq}, after its base ${base}, may match"
              )
              .orElse(deleteMayHide(store, t, base, deletes, predicate, tx))
              .orElse(
                // A partition set is checked by its merged statistics, without reading it
                store
                  .ownSets(t, LogId.after(base))
                  .find((p, e) =>
                    !store.root.exists(_.absorbs(t, p)) && !e.since.exists(_ <= base) &&
                      mayMatch(e.set.asDataFile, predicate)
                  )
                  .map((p, e) =>
                    s"partition set ${e.set.path} added to table ${t} at seq ${p.seq}, after " +
                      s"its base ${base}, may match"
                  )
              )
          }
        )

  /**
    * Why a delete file added after `base` conflicts with a transaction that read at `base`: its
    * keys may match `predicate`, or may hide a row of a data file the transaction retires, whose
    * kept rows it writes again dated after the delete (`DeleteFiles.lean`, `cond_dels` and
    * `cond_kept`)
    */
  private def deleteMayHide(
      store: CatalogReader,
      t: LogId,
      base: Long,
      deletes: Seq[(FileId, PartitionRow)],
      predicate: Seq[ColumnRange],
      tx: LogTransaction
  ): Option[String] =
    lazy val retired =
      val ids =
        tx.operations
          .map(CatalogCodec.decode)
          .collect { case RetireFiles(`t`, fs) =>
            fs
          }
          .flatten
          .toSet
      store.filesOf(t, ids).map(_._2.file)
    deletes
      .find((_, d) => mayMatch(d.file, predicate) || retired.exists(mayHide(d, _)))
      .map((f, _) =>
        s"delete file ${f} added to table ${t} at seq ${f.seq}, after its base ${base}, may " +
          "match"
      )

  /** Whether delete file `d` may hide a row of data file `f`, by their key column statistics */
  def mayHide(d: PartitionRow, f: DataFile): Boolean = mayMatch(
    d.file,
    d.keys
      .flatMap(k => f.stats.find(_.columnId == k))
      .map(s => ColumnRange(s.columnId, s.min, s.max))
  )

  private def lost(store: CatalogReader, t: LogId): Option[String] =
    if t.isRelative || store.table(t).isEmpty then
      Some(s"table ${t} doesn't exist")
    else
      None

  /** The seq of the table's last file change, when it is after `base` */
  private def fileChangeSince(store: CatalogReader, t: LogId, base: Long): Option[Long] = store
    .change(t)
    .map(_.lastFileChangeSeq)
    .filter(_ > base)

  /** Whether a file can hold a row in every range of `predicate`; unknown statistics can */
  def mayMatch(file: DataFile, predicate: Seq[ColumnRange]): Boolean = predicate.forall { r =>
    file.stats.find(_.columnId == r.columnId) match
      case None =>
        true
      case Some(s) if file.rows > 0 && s.nulls >= file.rows =>
        false
      case Some(s) =>
        !(below(s.max, r.lo) || below(r.hi, s.min))
  }

  /** Whether a < b is known; an open or unknown side is never below */
  def below(a: LogValue, b: LogValue): Boolean =
    (a, b) match
      case (LongValue(x), LongValue(y)) =>
        x < y
      case (DoubleValue(x), DoubleValue(y)) =>
        x < y
      case (LongValue(x), DoubleValue(y)) =>
        x.toDouble < y
      case (DoubleValue(x), LongValue(y)) =>
        x < y.toDouble
      case (StringValue(x), StringValue(y)) =>
        x < y
      case (BoolValue(x), BoolValue(y)) =>
        !x && y
      case _ =>
        false

  private val widenings: Set[(String, String)] = Set(
    "int"     -> "long",
    "int"     -> "bigint",
    "integer" -> "long",
    "integer" -> "bigint",
    "int"     -> "double",
    "integer" -> "double",
    "long"    -> "double",
    "bigint"  -> "double",
    "float"   -> "double",
    "real"    -> "double"
  )

  /** Whether a column of type `from` can be read as `to` */
  def widens(from: String, to: String): Boolean =
    // The field names of a struct are case-sensitive
    if NestedTypeNames.isNested(from) || NestedTypeNames.isNested(to) then
      from == to
    else
      val (f, t) = (from.toLowerCase, to.toLowerCase)
      f == t || widenings.contains(f -> t)

  /**
    * Why data file `f` can't be in the catalog: a Parquet file must be in the catalog's folder, and
    * a file of another format outside it
    */
  def checkDataFile(f: DataFile): Option[String] =
    if f.isExternal then
      ExternalFiles.checkPath(f.path)
    else
      checkFilePath(f.path)

  /** Why a data file path can't be in the catalog: it must stay inside the catalog's folder */
  def checkFilePath(path: String): Option[String] =
    val segments = path.split("/", -1)
    if path.isEmpty || path.startsWith("/") || path.contains('\\') || path.contains(':') ||
      segments.exists(s => s.isEmpty || s == "." || s == "..")
    then
      Some(s"invalid data file path '${path}': it must be relative to the catalog")
    else
      None

  /** The longest logical path of a workspace entry, in UTF-8 bytes: the S3 key limit */
  val maxLogicalPathBytes = 1024

  /** The longest commit message, in UTF-8 bytes */
  val maxMessageBytes = 64 * 1024

  /** The most bytes of an entry's user metadata, keys and values in UTF-8 */
  val maxMetadataBytes = 2048

  /**
    * How old a `ReusesObjects` source may be at validation: half the grace period, so a reuse
    * commits long before a sweep a grace period after the mark (`Workspace.lean`, `swept_unnamed`)
    */
  val reuseWindowMillis: Long = LogStorage.GraceMillis / 2

  /** How far a `ReusesObjects` source time may be ahead of the committer's clock */
  val maxClockSkewMillis: Long = 60 * 1000L

  private def utf8Bytes(s: String): Int = s.getBytes(StandardCharsets.UTF_8).length

  /**
    * Why a logical path can't name a workspace entry: `/`-separated segments, none empty, `.`, or
    * `..`, with no NUL or backslash, at most [[maxLogicalPathBytes]]
    */
  def checkLogicalPath(path: String): Option[String] =
    val segments = path.split("/", -1)
    if path.isEmpty || utf8Bytes(path) > maxLogicalPathBytes || path.contains('\u0000') ||
      path.contains('\\') || segments.exists(s => s.isEmpty || s == "." || s == "..")
    then
      Some(s"invalid workspace path '${path}'")
    else
      None

  private def checkEntry(path: String, e: WorkspaceEntry): Option[String] = checkLogicalPath(path)
    .orElse(checkFilePath(e.objectPath))
    .orElse(
      Option.when(!e.objectPath.startsWith("workspaces/"))(
        s"invalid object path '${e.objectPath}': it must be under workspaces/"
      )
    )
    .orElse(
      Option.when(e.bytes < 0 || e.offset.exists(_ < 0))(
        s"the entry at '${path}' has a negative size"
      )
    )
    .orElse(
      Option.when(e.crc32 < 0 || e.crc32 > 0xffffffffL)(
        s"the entry at '${path}' has an invalid CRC32"
      )
    )
    .orElse(
      Option.when(
        e.sha256.length != 64 || !e.sha256.forall(c => c >= '0' && c <= '9' || c >= 'a' && c <= 'f')
      )(s"the entry at '${path}' has an invalid SHA-256")
    )
    .orElse(
      Option.when(e.mode != WorkspaceEntry.FileMode && e.mode != WorkspaceEntry.ExecutableMode)(
        s"the entry at '${path}' has an unknown mode '${e.mode}'"
      )
    )
    .orElse(
      Option.when(
        e.metadata.map(_._1).distinct.size != e.metadata.size ||
          e.metadata.map((k, v) => utf8Bytes(k) + utf8Bytes(v)).sum > maxMetadataBytes
      )(s"the entry at '${path}' has repeated or over ${maxMetadataBytes} bytes of metadata")
    )

  private def distinctPaths(paths: Seq[String]): Either[String, Unit] = paths
    .diff(paths.distinct)
    .headOption
    .map(p => s"the path '${p}' repeats")
    .toLeft(())

  // The folders `path` is under: `a` and `a/b` for `a/b/c`
  private def folders(path: String): Seq[String] =
    val segments = path.split("/").toSeq
    (1 until segments.size).map(n => segments.take(n).mkString("/"))

  private def under(store: CatalogReader, id: LogId, folder: String): Iterator[String] = store
    .entriesUnder(id, folder)
    .map(_._1)

  // A path is never also a folder of another entry, live or put by the same operation
  private def folderClash(
      store: CatalogReader,
      id: LogId,
      path: String,
      put: TreeSet[String]
  ): Option[String] =
    val folder = path + "/"
    folders(path)
      .find(f => put.contains(f) || store.entry(id, f).isDefined)
      .map(f => s"'${f}' is a file, so '${path}' can't be under it")
      .orElse(
        (
          put.iteratorFrom(folder).take(1).filter(_.startsWith(folder)) ++
            under(store, id, folder).take(1)
        ).nextOption().map(q => s"'${path}' is a folder of '${q}', so it can't be a file")
      )

  // The live paths a `DeleteFiles` path matches: the path, or every path under a folder `p/`
  private def matchedPaths(store: CatalogReader, id: LogId, p: String): Seq[String] =
    if p == "/" then
      store.entries(id).map(_._1).toSeq
    else if p.endsWith("/") then
      under(store, id, p).toSeq
    else
      store.entry(id, p).map(_ => p).toSeq

  /**
    * Why a partition set path can't be in the catalog: it must be a Parquet file under
    * `partition_sets/`
    */
  def checkPartitionSetPath(path: String): Option[String] = checkFilePath(path).orElse(
    Option.when(!path.startsWith("partition_sets/") || !path.endsWith(".parquet"))(
      s"invalid partition set path '${path}': it must be a Parquet file under partition_sets/"
    )
  )

  private def applyOp(
      store: CatalogStore,
      seq: Long,
      tx: Int,
      ord: Int,
      op: CatalogOp
  ): Option[String] =
    def resolve(t: LogId): Either[String, LogId] =
      if !t.isRelative then
        Right(t)
      else if t.ord < ord then
        Right(LogId(seq, tx, t.ord))
      else
        Left(s"operation ${t.ord} is not before operation ${ord}")

    def live(t: LogId): Either[String, (LogId, TableRow)] = resolve(t).flatMap(id =>
      store.table(id).map(id -> _).toRight(s"table ${id} doesn't exist")
    )

    // Retires live files of table `id`: an inline file's row goes, others get a removal row
    def retire(id: LogId, fileIds: Seq[FileId]): Either[String, Unit] =
      var retired = Set.empty[FileId]
      fileIds
        .iterator
        .map { f =>
          val fid =
            if f.seq == 0 then
              FileId(seq, tx, f.op, f.n)
            else
              f
          if retired.contains(fid) then
            Left(s"file ${fid} is retired twice")
          else
            store.liveFile(id, fid) match
              case Some(FileHold.Inline) =>
                retired += fid
                store.setFile(id, fid, None)
                Right(())
              case Some(_) =>
                // A file of a partition set, of the root, or inherited: a removal row
                retired += fid
                store.addTombstone(id, fid)
                Right(())
              case None =>
                Left(s"file ${fid} isn't live in table ${id}")
        }
        .collectFirst { case Left(e) =>
          e
        }
        .toLeft(())
    end retire

    // The inline files and the partition set that operation `op` added to table `id`
    def addedItems(
        id: LogId,
        op: LogId
    ): (Seq[(FileId, PartitionRow)], Seq[(LogId, PartitionSetRow)]) = (
      store.ownFiles(id, FileId(op.seq, op.tx, op.ord, 0)).takeWhile(_._1.opId == op).toSeq,
      store.ownSets(id, op).takeWhile(_._1 == op).toSeq
    )

    // The newest seq the rows of a live file date from: a rewritten file's `since`, else its seq.
    // An inherited file counts its seq, which is never older than its rows
    def sinceOf(id: LogId, f: FileId): Long = store.sinceOf(id, f).getOrElse(f.seq)

    // Retired delete files must hide nothing a live data file holds: every one is dated from them
    // or later (`Mirror.lean`, `appliedB` and `retire_view`)
    def stillHiding(id: LogId, deletes: Seq[FileId]): Either[String, Unit] =
      if deletes.isEmpty then
        Right(())
      else
        val newest = deletes.maxBy(_.seq)
        store
          .liveBefore(id, newest.seq)
          .map(f => s"delete file ${newest} still applies to file ${f}")
          .toLeft(())

    // The horizon commit rule (`WvletFormal/LogCatalog/Horizon.lean`, `pastOk`)
    def readable(at: Long): Either[String, Unit] = Either.cond(
      store.readable(at),
      (),
      s"seq ${at} is below the log's horizon ${store.horizon}"
    )

    def free(schema: Option[LogId], name: String): Either[String, Unit] =
      if name.isEmpty then
        Left("the name is empty")
      else
        store
          .tableId(schema, name)
          .map { id =>
            val kind =
              if store.workspace(id).isDefined then
                "workspace"
              else
                "table"
            s"${kind} ${id} has the name '${name}'"
          }
          .toLeft(())

    // A visible workspace, which the relation operations take in place of a table
    def liveWorkspace(t: LogId): Option[(LogId, WorkspaceRow)] = resolve(t)
      .toOption
      .flatMap(id => store.workspace(id).map(id -> _))

    def schemaOf(schema: Option[LogId]): Either[String, Option[LogId]] =
      schema match
        case None =>
          Right(None)
        case Some(s) =>
          resolve(s).flatMap(id =>
            store.schemaName(id).map(_ => Some(id)).toRight(s"schema ${id} doesn't exist")
          )

    def schemaFree(name: String): Either[String, Unit] =
      if CatalogSemantics.reservedSchemaName(name) then
        Left(s"the schema name '${name}' is reserved")
      else
        store
          .schemaRows
          .collectFirst {
            case (id, n) if CatalogSemantics.foldCase(n) == CatalogSemantics.foldCase(name) =>
              s"schema ${id} has the name '${n}'"
          }
          .toLeft(())

    def liveSchema(s: LogId): Either[String, LogId] = resolve(s).flatMap(id =>
      store.schemaName(id).map(_ => id).toRight(s"schema ${id} doesn't exist")
    )

    def touch(id: LogId, files: Boolean): Unit =
      val last = store.change(id).map(_.lastFileChangeSeq).getOrElse(seq)
      store.setChange(
        id,
        TableChange(
          seq,
          if files then
            seq
          else
            last
        )
      )

    val result: Either[String, Unit] =
      op match
        case CreateTable(name, cols, schema) =>
          for
            sch <- schemaOf(schema)
            _   <- free(sch, name)
            _   <- distinctNames(cols.map(_.name))
          yield
            val id = LogId(seq, tx, ord)
            store.setName((sch, name), Some(id))
            store.setTable(id, Some(TableRow(name, 1, cols.size, schema = sch)))
            store.setColumns(
              id,
              1,
              cols.zipWithIndex.map((c, i) => i -> ColumnRow(c.name, c.dataType))
            )
            touch(id, files = true)
        case DropTable(t) if liveWorkspace(t).isDefined =>
          val (id, row) = liveWorkspace(t).get
          store.setWorkspace(id, None)
          store.setName((row.schema, row.name), None)
          touch(id, files = false)
          Right(())
        case DropTable(t) =>
          live(t).map { (id, row) =>
            store.setTable(id, None)
            store.setName((row.schema, row.name), None)
            touch(id, files = false)
          }
        case RenameTable(t, name, schema) if liveWorkspace(t).isDefined =>
          val (id, row) = liveWorkspace(t).get
          for
            sch <- schemaOf(schema)
            _   <- free(sch, name)
          yield
            store.setName((row.schema, row.name), None)
            store.setName((sch, name), Some(id))
            store.setWorkspace(id, Some(row.copy(name = name, schema = sch)))
            touch(id, files = false)
        case RenameTable(t, name, schema) =>
          for
            (id, row) <- live(t)
            sch       <- schemaOf(schema)
            _         <- free(sch, name)
          yield
            store.setName((row.schema, row.name), None)
            store.setName((sch, name), Some(id))
            store.setTable(id, Some(row.copy(name = name, schema = sch)))
            touch(id, files = false)
        case SetSchema(t, baseVersion, cols) =>
          for
            (id, row) <- live(t)
            _         <- Either.cond(
              row.schemaVersion == baseVersion,
              (),
              s"table ${id} is at schema version ${row.schemaVersion}, not ${baseVersion}"
            )
            _       <- distinctNames(cols.map(_.name))
            columns <-
              val current = store.columns(id, row.schemaVersion).toMap
              var next    = row.nextColumnId
              val out     = cols.map {
                case SchemaColumn(None, name, tpe) =>
                  next += 1
                  Right((next - 1) -> ColumnRow(name, tpe))
                case SchemaColumn(Some(c), name, tpe) =>
                  current.get(c) match
                    case None =>
                      Left(s"column ${c} isn't in schema version ${row.schemaVersion}")
                    case Some(old) if !widens(old.dataType, tpe) =>
                      Left(s"column ${c} can't change from ${old.dataType} to ${tpe}")
                    case Some(_) =>
                      Right(c -> ColumnRow(name, tpe))
              }
              out
                .collectFirst { case Left(e) =>
                  e
                }
                .toLeft(
                  (
                    out.collect { case Right(c) =>
                      c
                    },
                    next
                  )
                )
          yield
            val version = row.schemaVersion + 1
            store.setColumns(id, version, columns._1)
            store.setTable(id, Some(row.copy(schemaVersion = version, nextColumnId = columns._2)))
            touch(id, files = false)
        case AddFiles(t, version, files) =>
          for
            (id, row) <- live(t)
            _         <- Either.cond(
              version >= 1 && version <= row.schemaVersion,
              (),
              s"table ${id} has no schema version ${version}"
            )
            _ <- files.iterator.flatMap(checkDataFile).nextOption().toLeft(())
            _ <- Either.cond(
              files.forall(f => f.rows >= 0 && f.bytes >= 0),
              (),
              "a file has a negative size"
            )
          yield
            files
              .zipWithIndex
              .foreach((f, n) =>
                store.setFile(id, FileId(seq, tx, ord, n), Some(PartitionRow(f, version)))
              )
            touch(id, files = true)
        case AttachPartitionSet(t, version, e) =>
          for
            (id, row) <- live(t)
            _         <- Either.cond(
              version >= 1 && version <= row.schemaVersion,
              (),
              s"table ${id} has no schema version ${version}"
            )
            _ <- checkPartitionSetPath(e.path).toLeft(())
            _ <- Either.cond(
              e.count >= 0 && e.rows >= 0,
              (),
              "the partition set has a negative count"
            )
          yield
            store.setPartitionSet(id, LogId(seq, tx, ord), Some(PartitionSetRow(e, version)))
            touch(id, files = true)
        case RetireFiles(t, fileIds) =>
          live(t).flatMap { (id, _) =>
            val deletes = store.deleteFiles(id).map(_._1).toSet
            for
              _ <- retire(id, fileIds)
              // A retired delete file must not un-hide rows, as for `RewriteFiles`: a compaction
              // that read before the retire would drop them (`DeleteFiles.lean`, `retire`)
              _ <- stillHiding(
                id,
                fileIds
                  .map(f =>
                    if f.seq == 0 then
                      FileId(seq, tx, f.op, f.n)
                    else
                      f
                  )
                  .filter(deletes.contains)
              )
            yield touch(id, files = true)
          }
        case RewriteFiles(t, fileIds, added, applied) =>
          for
            (id, _) <- live(t)
            deletes = store.deleteFiles(id).map(_._1).toSet
            // Without added files, the retired data files hold no row their delete files leave
            _ <- Either.cond(
              if added == -1 then
                applied.isEmpty
              else
                added >= 0 && added < ord
              ,
              (),
              if added == -1 then
                "a rewrite without added files dates no rows"
              else
                s"operation ${added} is not before operation ${ord}"
            )
            _ <- Either.cond(fileIds.nonEmpty, (), "a rewrite retires at least one file")
            _ <- Either.cond(
              fileIds.forall(_.seq != 0),
              (),
              "a rewrite retires only files of earlier commits"
            )
            _ <- Either.cond(
              applied.forall(s => s >= 0 && s < seq),
              (),
              s"a rewrite at seq ${seq} can't date its rows from seq ${applied.getOrElse(0L)}"
            )
            (files, sets) =
              if added == -1 then
                (Seq.empty, Seq.empty)
              else
                addedItems(id, LogId(seq, tx, added))
            _ <- Either.cond(
              added == -1 || files.nonEmpty || sets.nonEmpty,
              (),
              s"operation ${added} added no files to table ${id}"
            )
            _ <- Either.cond(
              files.forall(_._2.since.isEmpty) && sets.forall(_._2.since.isEmpty),
              (),
              s"the files of operation ${added} are already a rewrite's"
            )
            since = (fileIds.filterNot(deletes.contains).map(sinceOf(id, _)) ++ applied)
              .maxOption
              .getOrElse(0L)
            _ <- retire(id, fileIds)
            _ =
              files.foreach((f, p) => store.setFile(id, f, Some(p.copy(since = Some(since)))))
              sets.foreach((p, e) =>
                store.setPartitionSet(id, p, Some(e.copy(since = Some(since))))
              )
            _ <- stillHiding(id, fileIds.filter(deletes.contains))
          yield touch(id, files = true)
        case AddDeletes(t, version, keys, file) =>
          for
            (id, row) <- live(t)
            _         <- Either.cond(
              version >= 1 && version <= row.schemaVersion,
              (),
              s"table ${id} has no schema version ${version}"
            )
            _ <- Either.cond(
              keys.nonEmpty && keys.distinct.size == keys.size,
              (),
              "a delete file needs distinct key columns"
            )
            _ <-
              val columns = store.columns(id, version).map(_._1).toSet
              keys
                .find(k => !columns.contains(k))
                .map(k => s"column ${k} isn't in schema version ${version}")
                .toLeft(())
            _ <- checkFilePath(file.path).toLeft(())
            _ <- Either.cond(!file.isExternal, (), "a delete file must be Parquet")
            _ <- Either.cond(file.rows >= 0 && file.bytes >= 0, (), "a file has a negative size")
            // Files added at this seq date their rows from it, so a delete file at the same seq
            // can't hide them: no transaction of the batch adds data files before it
            _ <- Either.cond(
              !store.ownFiles(id, FileId(seq, 0, 0, 0)).exists(!_._2.isDelete) &&
                store.ownSets(id, LogId(seq, 0, 0)).isEmpty,
              (),
              s"data files of table ${id} are added at seq ${seq} before its delete file"
            )
          yield
            store.setFile(
              id,
              FileId(seq, tx, ord, 0),
              Some(PartitionRow(file, version, keys = keys))
            )
            touch(id, files = true)
        case RetireAll(t) =>
          live(t).map { (id, _) =>
            store.setRetiredAll(id, LogId(seq, tx, ord))
            store.ownFiles(id).toSeq.foreach((f, _) => store.setFile(id, f, None))
            store.ownSets(id).toSeq.foreach((p, _) => store.setPartitionSet(id, p, None))
            touch(id, files = true)
          }
        case CreateSnapshot(name, t, at) =>
          for
            _ <- Either.cond(name.nonEmpty, (), "the name is empty")
            _ <- store.snapshot(name).map(_ => s"snapshot '${name}' exists").toLeft(())
            _ <- Either.cond(at >= 0 && at < seq, (), s"seq ${at} isn't committed")
            _ <- readable(at)
            _ <-
              t match
                case Some(id)
                    if id.isRelative ||
                      store.past(at).table(id).isEmpty && store.past(at).workspace(id).isEmpty =>
                  Left(s"table ${id} doesn't exist at seq ${at}")
                case _ =>
                  Right(())
          yield store.setSnapshot(name, SnapshotRow(t, at))
        case CloneTable(name, parent, forkSeq, schema) =>
          for
            sch <- schemaOf(schema)
            _   <- free(sch, name)
            _   <- Either.cond(forkSeq >= 1 && forkSeq < seq, (), s"seq ${forkSeq} isn't committed")
            _   <- readable(forkSeq)
            p   <- Option
              .when(!parent.isRelative)(store.past(forkSeq).table(parent))
              .flatten
              .toRight(s"table ${parent} doesn't exist at seq ${forkSeq}")
            _ <- Either.cond(
              p.depth < maxCloneDepth,
              (),
              s"a clone chain is at most ${maxCloneDepth} deep"
            )
          yield
            val id = LogId(seq, tx, ord)
            store.setName((sch, name), Some(id))
            store.setTable(
              id,
              Some(
                TableRow(
                  name,
                  p.schemaVersion,
                  p.nextColumnId,
                  Some(parent),
                  Some(forkSeq),
                  p.depth + 1,
                  p.properties,
                  sch
                )
              )
            )
            store.setColumns(id, p.schemaVersion, store.past(forkSeq).schema(parent))
            touch(id, files = true)
        case SetProperties(t, props) if liveWorkspace(t).isDefined =>
          val (id, row) = liveWorkspace(t).get
          store.setWorkspace(id, Some(row.copy(properties = row.properties ++ props)))
          touch(id, files = false)
          Right(())
        case SetProperties(t, props) =>
          live(t).map { (id, row) =>
            store.setTable(id, Some(row.copy(properties = row.properties ++ props)))
            touch(id, files = false)
          }
        case RestoreTable(t, name, at, schema)
            if resolve(t)
              .toOption
              .exists(id => at >= 1 && store.past(at).workspace(id).isDefined) =>
          // A workspace's entries stay through a drop, so a restore changes only its row
          for
            id  <- resolve(t)
            sch <- schemaOf(schema)
            _   <- Either.cond(at < seq, (), s"seq ${at} isn't committed")
            _   <- readable(at)
            p <- store.past(at).workspace(id).toRight(s"workspace ${id} doesn't exist at seq ${at}")
            cur = store.workspace(id)
            _ <-
              if cur.isDefined then
                Right(())
              else
                store.change(id).fold(Right(()))(c => readable(c.lastChangeSeq - 1))
            _ <-
              if cur.exists(c => c.name == name && c.schema == sch) then
                Right(())
              else
                free(sch, name)
          yield
            cur.foreach(c => store.setName((c.schema, c.name), None))
            store.setName((sch, name), Some(id))
            store.setWorkspace(id, Some(p.copy(name = name, schema = sch)))
            touch(id, files = false)
        case RestoreTable(t, name, at, schema) =>
          for
            id  <- resolve(t)
            sch <- schemaOf(schema)
            _   <- Either.cond(at >= 1 && at < seq, (), s"seq ${at} isn't committed")
            _   <- readable(at)
            p   <- store.past(at).table(id).toRight(s"table ${id} doesn't exist at seq ${at}")
            cur = store.table(id)
            _ <-
              if cur.isDefined then
                Right(())
              else
                store.change(id).fold(Right(()))(c => readable(c.lastChangeSeq - 1))
            _ <-
              if cur.exists(c => c.name == name && c.schema == sch) then
                Right(())
              else
                free(sch, name)
            // A dropped table's last row is the one before its drop, the table's last change
            last <- cur
              .orElse(store.change(id).flatMap(c => store.past(c.lastChangeSeq - 1).table(id)))
              .toRight(s"table ${id} doesn't exist")
          yield
            // Schema versions only move forward, so an older schema comes back as a new version
            val version =
              if p.schemaVersion == last.schemaVersion then
                last.schemaVersion
              else
                store.setColumns(id, last.schemaVersion + 1, store.past(at).schema(id))
                last.schemaVersion + 1
            cur.foreach(c => store.setName((c.schema, c.name), None))
            store.setName((sch, name), Some(id))
            store.setTable(
              id,
              Some(
                p.copy(
                  name = name,
                  schema = sch,
                  schemaVersion = version,
                  nextColumnId = p.nextColumnId.max(last.nextColumnId)
                )
              )
            )
            touch(id, files = false)
        case CreateWorkspace(name, props, schema) =>
          for
            sch <- schemaOf(schema)
            _   <- free(sch, name)
          yield
            val id = LogId(seq, tx, ord)
            store.setName((sch, name), Some(id))
            store.setWorkspace(id, Some(WorkspaceRow(name, props, sch)))
            touch(id, files = true)
        case PutFiles(w, files) =>
          for
            id <- resolve(w).flatMap(id =>
              store.workspace(id).map(_ => id).toRight(s"workspace ${id} doesn't exist")
            )
            _ <- files.iterator.flatMap((p, e) => checkEntry(p, e)).nextOption().toLeft(())
            _ <- distinctPaths(files.map(_._1))
            put = TreeSet.from(files.map(_._1))
            _ <- files
              .iterator
              .flatMap((p, _) => folderClash(store, id, p, put))
              .nextOption()
              .toLeft(())
          yield
            files.foreach((p, e) => store.setEntry(id, p, Some(e), seq))
            touch(id, files = true)
        case DeleteFiles(w, paths) =>
          for
            id <- resolve(w).flatMap(id =>
              store.workspace(id).map(_ => id).toRight(s"workspace ${id} doesn't exist")
            )
            _ <- paths
              .iterator
              .flatMap(p => checkLogicalPath(p.stripSuffix("/")).filter(_ => p != "/"))
              .nextOption()
              .toLeft(())
            // Every path matches against the state before the operation, as in
            // `WvletFormal/LogCatalog/Workspace.lean`
            matched <-
              val each = paths.map(p => p -> matchedPaths(store, id, p))
              each
                .collectFirst {
                  case (p, m) if m.isEmpty =>
                    s"workspace ${id} has no entry at '${p}'"
                }
                .toLeft(each.flatMap(_._2).distinct)
          yield
            matched.foreach(p => store.setEntry(id, p, None, seq))
            touch(id, files = true)
        case CommitMessage(_) | TransactionMetadata(_) =>
          Right(())
        case m: MergeFrom =>
          val versions = m.ancestors
          for
            _ <- Either.cond(
              m.targetSeq >= 0 && m.targetSeq < seq,
              (),
              s"seq ${m.targetSeq} isn't committed"
            )
            _ <- Either.cond(
              store.lastMergeSeq <= m.targetSeq,
              (),
              s"another merge committed at seq ${store.lastMergeSeq}, after ${m.targetSeq}"
            )
            _ <- Either.cond(
              versions.contains(m.branch -> m.seq) && versions.forall(_._2 >= 1) &&
                versions.map(_._1).distinct.size == versions.size && m.base.forall(_._2 >= 1),
              (),
              "a merge's ancestors must hold its source version, and one version per branch"
            )
            relations <-
              m.relations
                .foldLeft[Either[String, Seq[MergedRelation]]](Right(Nil)) { (acc, r) =>
                  for
                    rs <- acc
                    id <- resolve(r.id)
                    _  <- Either.cond(
                      !r.origin.isRelative && store.workspace(id).isDefined,
                      (),
                      s"workspace ${id} doesn't exist"
                    )
                  yield rs :+ r.copy(id = id)
                }
          yield store.addMerge(
            LogId(seq, tx, ord),
            MergeRow(m.name, m.branch, m.seq, m.base, relations, versions)
          )
          end for
        case SetHorizon(h) =>
          for
            _ <- Either.cond(
              h >= store.horizon,
              (),
              s"the horizon can't move back from ${store.horizon} to ${h}"
            )
            _ <- Either.cond(h < seq, (), s"seq ${h} isn't committed")
          yield store.setHorizon(h)
        case CreateSchema(name) =>
          schemaFree(name).map(_ => store.setSchema(LogId(seq, tx, ord), Some(name)))
        case DropSchema(s) =>
          for
            id <- liveSchema(s)
            _  <- Either.cond(!store.hasTables(id), (), s"schema ${id} has tables")
          yield store.setSchema(id, None)
        case RenameSchema(s, name) =>
          for
            id <- liveSchema(s)
            _  <- schemaFree(name)
          yield store.setSchema(id, Some(name))
    result.left.toOption

  end applyOp

  /**
    * Schema names a database can't create: empty, `$`-prefixed, or, ignoring ASCII case, `main`
    * (the implicit schema), `system`, or `information_schema`
    */
  def reservedSchemaName(name: String): Boolean =
    name.isEmpty || name.startsWith("$") ||
      Set("main", "system", "information_schema").contains(foldCase(name))

  /** ASCII lower case: schema names compare the same on every platform and in any locale */
  def foldCase(name: String): String = name.map(c =>
    if c >= 'A' && c <= 'Z' then
      (c + 32).toChar
    else
      c
  )

  private def distinctNames(names: Seq[String]): Either[String, Unit] = names
    .diff(names.distinct)
    .headOption
    .map(n => s"column '${n}' appears twice")
    .toLeft(())

end CatalogSemantics

/** Replays committed batches into the relations */
private[lstore] class CatalogApplier(relations: CatalogRelations) extends LogApplier:
  // The newest protocol revision a committed transaction was checked under
  @volatile
  private var revision = 1L

  def protocolRevision: Long = revision

  /** Starts from the revision a root recorded, before any batch is applied */
  private[lstore] def restoreRevision(r: Long): Unit = revision = r

  override def apply(tx: LogTransaction, seq: Long): Unit =
    throw StatusCode.UNEXPECTED_STATE.newException("The catalog applies whole batches")

  // Loads the unread workspace chunks and file indexes the batch reads: a read that fails here
  // leaves the batch to apply again, one that fails while applying doesn't
  override def prepare(batch: LogBatch, seq: Long): Unit =
    if relations.root.exists(_.columnar) then
      def preload(t: LogId, fs: Seq[FileId], at: Long): Unit =
        val before = CatalogView(relations, at)
        fs.filter(_.seq > 0).foreach(before.liveFile(t, _))
        // Retiring a delete file checks the dates of the files it may hide rows of
        val named = fs.toSet
        before
          .deleteFiles(t)
          .map(_._1)
          .filter(named.contains)
          .maxOption
          .foreach(d => before.preloadBefore(t, d.seq))
      batch
        .transactions
        .foreach { tx =>
          // A clone of the same transaction reads its parent's files at the fork
          def preloadAll(t: LogId, fs: Seq[FileId]): Unit =
            if t.isRelative then
              tx.operations
                .lift(t.ord)
                .map(CatalogCodec.decode)
                .foreach {
                  case CloneTable(_, parent, forkSeq, _) if !parent.isRelative =>
                    preload(parent, fs, forkSeq)
                  case _ =>
                }
            else
              preload(t, fs, seq - 1)
          tx.operations
            .filter(CatalogCodec.isRetire)
            .map(CatalogCodec.decode)
            .foreach {
              case RetireFiles(t, fs) =>
                preloadAll(t, fs)
              case RewriteFiles(t, fs, _, _) =>
                preloadAll(t, fs)
              case _ =>
            }
        }
    end if
    if relations.workspaceFiles.unloadedRanges.hasNext then
      batch
        .transactions
        .foreach { tx =>
          tx.operations
            .filter(CatalogCodec.changesPaths)
            .map(CatalogCodec.decode)
            .foreach {
              case PutFiles(w, files) if !w.isRelative =>
                files.foreach((p, _) => relations.preloadPut(w, p))
              case DeleteFiles(w, paths) if !w.isRelative =>
                paths.foreach(relations.preloadMatched(w, _))
              case _ =>
            }
          tx.conditions
            .map(CatalogCodec.decode)
            .foreach {
              case NoPathChangeSince(w, _, paths) if !w.isRelative =>
                paths.foreach(relations.preloadMatched(w, _))
              case _ =>
            }
        }

  end prepare

  override def applyBatch(batch: LogBatch, seq: Long): Unit =
    val store          = RelationStore(relations, seq)
    val (bytes, files) = retired(batch, seq)
    relations.addRetired(bytes, files)
    batch
      .transactions
      .zipWithIndex
      .foreach { (tx, i) =>
        revision = revision max LogProtocol.revisionOf(tx)
        CatalogSemantics
          .applyTx(store, seq, i, tx, batch.timeMillis)
          .foreach { reason =>
            throw StatusCode
              .UNEXPECTED_STATE
              .newException(s"Committed transaction ${tx.txId} at seq ${seq} fails: ${reason}")
          }
      }
    // Once per batch, since the marks of the inline bytes lie between batches
    if !relations.root.exists(_.seq >= seq) then
      relations.addInlineBytes(
        batch
          .transactions
          .flatMap(_.operations)
          .filter(op => CatalogCodec.isAddFiles(op) || CatalogCodec.changesPaths(op))
          .map(LogBatchCodec.encodedSize(_).toLong)
          .sum,
        seq
      )

  // The bytes and number of the data files that the batch's retires and drops make unreadable at
  // `seq`; a file of a partition set or an inherited one counts as `retiredFileBytes`
  private def retired(batch: LogBatch, seq: Long): (Long, Long) =
    lazy val before = CatalogView(relations, seq - 1)
    batch
      .transactions
      .iterator
      .flatMap(_.operations)
      .filter(CatalogCodec.isRetire)
      .map(CatalogCodec.decode)
      .map {
        case RetireAll(t) if !t.isRelative =>
          before.fileEstimate(t).swap
        case DropTable(t) if !t.isRelative =>
          before.fileEstimate(t).swap
        case RetireFiles(t, fs) if !t.isRelative =>
          (retiredFileBytes(before, t, fs), fs.size.toLong)
        case RewriteFiles(t, fs, _, _) if !t.isRelative =>
          (retiredFileBytes(before, t, fs), fs.size.toLong)
        case _ =>
          (0L, 0L)
      }
      .foldLeft((0L, 0L))((a, b) => (a._1 + b._1, a._2 + b._2))

  end retired

  private def retiredFileBytes(before: CatalogView, t: LogId, fs: Seq[FileId]): Long =
    fs.map(before.bytesOf(t, _)).sum

end CatalogApplier

private[lstore] object CatalogApplier:
  /** The bytes counted for a retired file whose size the catalog doesn't hold inline */
  val retiredFileBytes: Long = 1024L * 1024

/**
  * Validates each transaction against the state at the committer's base seq plus the transactions
  * accepted before it in the batch. The committer calls it with a growing list of earlier
  * transactions, so it keeps the overlay of the last call and applies only what is new. `writable`
  * rejects a transaction this build may not commit under the protocol the log has reached, and
  * `guarded` one whose writer no longer wants it on this state.
  */
private[lstore] class CatalogRules(
    relations: CatalogRelations,
    writable: LogTransaction => Option[String] = _ => None,
    guarded: (LogTransaction, CatalogReader) => Option[String] = (_, _) => None,
    // Whether the log is that of `main`, whose workspaces may take merges only
    isMain: Boolean = false,
    // The time `ReusesObjects` sources are checked against
    clock: () => Long = () => System.currentTimeMillis()
) extends CommitRules:
  private var cachedBase = -1L
  private var cachedTxs  = Vector.empty[LogTransaction]
  private var cached     = Option.empty[Overlay]

  override def validate(
      baseSeq: Long,
      earlier: Seq[LogTransaction],
      tx: LogTransaction
  ): Option[String] = synchronized {
    // A failure to re-apply an accepted transaction is a broken invariant: it stops the committer
    val overlay = overlayFor(baseSeq, earlier)
    try
      writable(tx)
        .orElse(CatalogSemantics.checkConditions(overlay, tx, clock()))
        .orElse(guarded(tx, overlay)) match
        case Some(reason) =>
          Some(reason)
        case None =>
          val trial = overlay.fork()
          val r     = CatalogSemantics
            .applyTx(trial, baseSeq + 1, earlier.size, tx, 0L)
            .orElse(
              Option.when(isMain)(tx).flatMap(CatalogSemantics.checkMainCommits(overlay, trial, _))
            )
          if r.isEmpty then
            remember(baseSeq, earlier.toVector :+ tx, trial)
          r
    catch
      // Says nothing of the transaction: the committer checks it again
      case e @ (_: IOException | _: InterruptedException) =>
        throw e
      case e: Exception =>
        Some(s"invalid transaction ${tx.txId}: ${e.getMessage}")
  }

  /**
    * A transaction that adds delete files to a table waits for the next batch when an earlier one
    * of this batch adds data files to it: files of one seq date their rows from it, so the delete
    * files couldn't hide them
    */
  override def defers(earlier: Seq[LogTransaction], tx: LogTransaction): Boolean =
    earlier.nonEmpty && {
      val deletes = CatalogCodec.deleteTables(tx)
      deletes.nonEmpty && earlier.exists(e => CatalogCodec.dataTables(e).exists(deletes.contains))
    }

  private def remember(base: Long, txs: Vector[LogTransaction], o: Overlay): Unit =
    cachedBase = base
    cachedTxs = txs
    cached = Some(o)

  private def overlayFor(baseSeq: Long, earlier: Seq[LogTransaction]): Overlay =
    val reuse =
      cached.isDefined && cachedBase == baseSeq && cachedTxs.size <= earlier.size &&
        cachedTxs.indices.forall(i => cachedTxs(i) eq earlier(i))
    val (start, overlay) =
      if reuse then
        (cachedTxs.size, cached.get.fork())
      else
        (0, Overlay(CatalogView(relations, baseSeq)))
    (start until earlier.size).foreach { i =>
      CatalogSemantics
        .applyTx(overlay, baseSeq + 1, i, earlier(i), 0L)
        .foreach(reason =>
          throw StatusCode
            .UNEXPECTED_STATE
            .newException(s"An accepted transaction fails again: ${reason}")
        )
    }
    remember(baseSeq, earlier.toVector, overlay)
    overlay

end CatalogRules
