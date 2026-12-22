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
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.lstore.CatalogCondition.*
import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogBatch
import wvlet.lang.lstore.LogBatchCodec
import wvlet.lang.lstore.LogTransaction
import wvlet.uni.util.ULID

/**
  * Catalog changes staged on top of version `base` and committed together at one version, or not at
  * all (plan: "Multi-table commits: stage, then commit").
  *
  * Each [[stage]] validates its operations against the [[overlay]] (the base plus what is staged)
  * and rewrites `staging/<txId>`, so another process can [[StagedChanges.resume]] the changeset.
  * Nothing in the log points at staged changes, so readers never see them before [[commit]].
  *
  * Tables a changeset creates have no id until it commits: the overlay shows them with a
  * provisional id, and [[ref]] turns that into the reference staged operations use.
  */
class StagedChanges private (
    catalog: LogCatalog,
    val txId: String,
    val branch: String,
    val base: Long,
    val author: String,
    trial: Boolean = false
):
  private var overlayState       = Overlay(catalog.at(base))
  private var ops                = Vector.empty[CatalogOp]
  private var conditions         = Vector.empty[CatalogCondition]
  private var recorded           = Map.empty[String, Long]
  private var closed             = false
  private def provisionalSeq     = base + 1
  private def stagingPath        = StagedChanges.stagingPath(txId)
  def operations: Seq[CatalogOp] = ops

  /** The base version plus the staged operations: reads and audits inside the changeset see this */
  def overlay: CatalogReader = overlayState

  /** The reference staged operations use for a table or file id read from the overlay */
  def ref(id: LogId): LogId =
    if id.seq == provisionalSeq then
      LogId.created(id.ord)
    else
      id

  def ref(file: FileId): FileId =
    if file.seq == provisionalSeq then
      FileId(0, 0, file.op, file.n)
    else
      file

  /** The overlay's id of a table that staged operations refer to as `ref` */
  def overlayId(ref: LogId): LogId =
    if ref.isRelative then
      LogId(provisionalSeq, 0, ref.ord)
    else
      ref

  /**
    * The table named `name` of `schema` (a reference; `None`: `main`) in the overlay, as a
    * reference for staged operations
    */
  def tableRef(name: String, schema: Option[LogId] = None): Option[LogId] = overlayState
    .tableId(schema.map(overlayId), name)
    .map(ref)

  /**
    * Validates `newOps` against the overlay and stages them with their conditions, then persists
    * the changeset. Returns the index of the first new operation, which [[LogId.created]] refers
    * to. A failing operation stages nothing and throws.
    */
  def stage(newOps: Seq[CatalogOp], newConditions: Seq[CatalogCondition] = Seq.empty): Int =
    checkOpen()
    val from   = ops.size
    val staged = newOps.map(refs)
    val trial  = overlayState.fork()
    applyChecked(trial, staged, from) match
      case Some(reason) =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"Can't stage: ${reason}")
      case None =>
        val nextOps   = ops ++ staged
        val nextConds = (conditions ++ newConditions.map(refs).filterNot(isRelative)).distinct
        checkNotDiscarded()
        // Staged only once it is durable
        persist(nextOps, nextConds)
        ops = nextOps
        conditions = nextConds
        overlayState = trial
        from

  private def refs(op: CatalogOp): CatalogOp =
    op match
      case CreateTable(name, cols, schema) =>
        CreateTable(name, cols, schema.map(ref))
      case DropTable(t) =>
        DropTable(ref(t))
      case RenameTable(t, name, schema) =>
        RenameTable(ref(t), name, schema.map(ref))
      case SetSchema(t, v, cols) =>
        SetSchema(ref(t), v, cols)
      case AddFiles(t, v, files) =>
        AddFiles(ref(t), v, files)
      case AttachPartitionSet(t, v, e) =>
        AttachPartitionSet(ref(t), v, e)
      case RetireFiles(t, files) =>
        RetireFiles(ref(t), files.map(ref))
      case RetireAll(t) =>
        RetireAll(ref(t))
      case CreateSnapshot(name, t, seq) =>
        CreateSnapshot(name, t.map(ref), seq)
      case CloneTable(name, parent, forkSeq, schema) =>
        CloneTable(name, ref(parent), forkSeq, schema.map(ref))
      case SetProperties(t, props) =>
        SetProperties(ref(t), props)
      case RestoreTable(t, name, seq, schema) =>
        RestoreTable(ref(t), name, seq, schema.map(ref))
      case RewriteFiles(t, files, added, since) =>
        RewriteFiles(ref(t), files.map(ref), added, since)
      case AddDeletes(t, v, keys, file) =>
        AddDeletes(ref(t), v, keys, file)
      case SetHorizon(_) | CreateSchema(_) | CommitMessage(_) =>
        op
      case CreateWorkspace(name, props, schema) =>
        CreateWorkspace(name, props, schema.map(ref))
      case PutFiles(w, files) =>
        PutFiles(ref(w), files)
      case DeleteFiles(w, paths) =>
        DeleteFiles(ref(w), paths)
      case m: MergeFrom =>
        m.copy(relations = m.relations.map(r => r.copy(id = ref(r.id))))
      case DropSchema(s) =>
        DropSchema(ref(s))
      case RenameSchema(s, name) =>
        RenameSchema(ref(s), name)

  /**
    * The folder name of table `t` (a reference) under `data/` and `partition_sets/`, which a
    * partition set also records: its id, or `<tx_id>.<op>` for a table this changeset creates
    */
  def tableFolder(t: LogId): String =
    if t.isRelative then
      s"${txId}.${t.ord}"
    else
      t.toString

  // Reads the partition set of an AttachPartitionSet at submit: its checksum and footer must match the
  // pointer. Commit and replay check only what needs no read
  private def checkPartitionSets(store: CatalogReader, op: CatalogOp): Unit =
    op match
      case AttachPartitionSet(t, version, e) =>
        val columns = store
          .columns(overlayId(t), version)
          .map((id, c) => id -> LogWarehouse.ptypeOf(c.dataType))
        val bytes = catalog
          .database
          .read(e.path)
          .getOrElse(
            throw StatusCode.INVALID_ARGUMENT.newException(s"Partition set ${e.path} doesn't exist")
          )
        PartitionSets
          .check(bytes, e, tableFolder(t), version, columns)
          .foreach(reason =>
            throw StatusCode.INVALID_ARGUMENT.newException(s"Can't stage: ${reason}")
          )
      case _ =>
        ()

  // Applies `staged` as operations `from`, ... in turn, reading a partition set against the state the
  // operations before it left
  private def applyChecked(store: Overlay, staged: Seq[CatalogOp], from: Int): Option[String] =
    staged
      .zipWithIndex
      .iterator
      .map { (op, i) =>
        checkPartitionSets(store, op)
        CatalogSemantics.applyOps(store, provisionalSeq, 0, Seq(op), from + i)
      }
      .collectFirst { case Some(reason) =>
        reason
      }

  private def refs(c: CatalogCondition): CatalogCondition =
    c match
      case NoFileChangeSince(t, b) =>
        NoFileChangeSince(ref(t), b)
      case NoMatchingFileSince(t, b, p) =>
        NoMatchingFileSince(ref(t), b, p)
      case NoPathChangeSince(w, b, p) =>
        NoPathChangeSince(ref(w), b, p)
      case r: ReusesObjects =>
        r

  /**
    * Adds files: an `append to`, which survives every concurrent change but a drop. `files` is the
    * [[CatalogOp.AddFiles]] or [[CatalogOp.AttachPartitionSet]] holding them
    */
  def append(files: CatalogOp): Unit = stage(Seq(files))

  /** Replaces every file: a `save to`, which fails if the table's files changed after `since` */
  def replace(table: LogId, files: CatalogOp, since: Long = base): Unit = stage(
    Seq(RetireAll(table), files),
    Seq(NoFileChangeSince(table, since))
  )

  /**
    * Replaces some files: a copy-on-write `delete` or update of the rows in `predicate`. It fails
    * only if a file added after `since` can hold such a row
    */
  def rewrite(
      table: LogId,
      retire: Seq[FileId],
      files: CatalogOp,
      predicate: Seq[ColumnRange],
      since: Long = base
  ): Unit = stage(
    Seq(RetireFiles(table, retire), files),
    Seq(NoMatchingFileSince(table, since, predicate))
  )

  /** The transaction [[commit]] submits */
  def toTransaction: LogTransaction = transactionOf(ops, conditions)

  private def transactionOf(o: Seq[CatalogOp], c: Seq[CatalogCondition]): LogTransaction = catalog
    .transaction(o, c, author, txId, recorded)

  /** The `reads` entries the transaction records, such as an OLTP source's version */
  def reads: Map[String, Long] = recorded

  /** Records `entries` in the transaction's `reads`, replacing earlier values of their keys */
  def recordReads(entries: Map[String, Long]): Unit =
    checkOpen()
    recorded = recorded ++ entries
    persist(ops, conditions)

  /**
    * Commits the changeset at one version. A lost race is retried by the committer; a real conflict
    * returns Conflict. The changeset commits at most once: if it is already in the log, as after a
    * crash between the commit and removing `staging/<txId>`, this returns its version. Unknown
    * keeps the staged file, so a later [[StagedChanges.resume]] can finish.
    */
  def commit(): CommitResult =
    checkOpen()
    if trial then
      throw StatusCode.UNEXPECTED_STATE.newException(s"Trial changes ${txId} can't commit")
    val result = committedSeq
      .map(CommitResult.Committed(_))
      .getOrElse {
        checkNotDiscarded()
        catalog.commitAll(Seq(toTransaction)).head match
          case CommitResult.Conflict(reason) =>
            committedSeq.map(CommitResult.Committed(_)).getOrElse(CommitResult.Conflict(reason))
          case u: CommitResult.Unknown =>
            // The batch may have landed though its write timed out
            try
              committedSeq.map(CommitResult.Committed(_)).getOrElse(u)
            catch
              case _: java.io.IOException =>
                u
          case other =>
            other
      }
    result match
      case _: CommitResult.Unknown =>
        ()
      case _ =>
        close()
    result

  /** Drops the changeset, if still open. Its data files become orphans */
  def discard(): Unit =
    if !closed then
      close()

  private def restore(staged: Seq[CatalogOp], conds: Seq[CatalogCondition]): Unit =
    def broken(reason: String) = StatusCode
      .UNEXPECTED_STATE
      .newException(s"Staged changes ${txId} fail: ${reason}")
    try
      applyChecked(overlayState, staged, 0).foreach(reason => throw broken(reason))
    catch
      case e: WvletLangException if e.statusCode == StatusCode.INVALID_ARGUMENT =>
        throw broken(e.getMessage)
    ops = staged.toVector
    conditions = conds.toVector

  private def committedSeq: Option[Long] = catalog.latest.commit(txId).map(_.seq)

  private def close(): Unit =
    closed = true
    if !trial then
      catalog.storage.delete(stagingPath)

  // Garbage collection discards a changeset untouched for its grace period, and its files with it
  private def checkNotDiscarded(): Unit =
    if !trial && ops.nonEmpty && catalog.storage.read(stagingPath).isEmpty then
      closed = true
      throw StatusCode
        .UNEXPECTED_STATE
        .newException(
          s"Staged changes ${txId} were discarded: they were left open longer than " +
            "the garbage collection grace period"
        )

  private def checkOpen(): Unit =
    if closed then
      throw StatusCode.UNEXPECTED_STATE.newException(s"Staged changes ${txId} are closed")

  private def isRelative(c: CatalogCondition): Boolean =
    c match
      case NoFileChangeSince(t, _) =>
        t.isRelative
      case NoMatchingFileSince(t, _, _) =>
        t.isRelative
      case NoPathChangeSince(w, _, _) =>
        w.isRelative
      case _: ReusesObjects =>
        false

  // The staged changeset as a one-transaction batch: the batch id holds the branch, and its time
  // the base version
  private def persist(o: Seq[CatalogOp], c: Seq[CatalogCondition]): Unit =
    if !trial then
      catalog
        .storage
        .put(
          stagingPath,
          LogBatchCodec.encode(LogBatch(branch, txId, base, Seq(transactionOf(o, c))))
        )

end StagedChanges

object StagedChanges:
  def stagingPath(txId: String): String = s"staging/${txId}"

  /** New staged changes on the latest version of `branch`, the catalog's own */
  def begin(catalog: LogCatalog, branch: String, author: String = "wvlet"): StagedChanges =
    if branch != catalog.branch then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Stage changes of branch ${branch} on that branch, not ${catalog.branch}")
    StagedChanges(catalog, ULID.newULIDString, branch, catalog.head, author)

  /** New staged changes of transaction `txId` on version `base`, which the catalog has applied */
  private[lstore] def at(catalog: LogCatalog, txId: String, base: Long): StagedChanges =
    StagedChanges(catalog, txId, catalog.branch, base, "wvlet")

  /**
    * Changes that only show what transaction `txId` would do to the latest version: they are never
    * stored, and can't commit
    */
  private[lstore] def trial(catalog: LogCatalog, txId: String): StagedChanges = StagedChanges(
    catalog,
    txId,
    catalog.branch,
    catalog.head,
    "wvlet",
    trial = true
  )

  /** The transaction ids of changesets staged and neither committed nor discarded */
  def pending(catalog: LogCatalog): Seq[String] = catalog
    .storage
    .list("staging/", limit = Int.MaxValue)
    .map(_.stripPrefix("staging/"))

  /** Re-opens the changeset `txId` staged by this or another process */
  def resume(catalog: LogCatalog, txId: String): StagedChanges =
    val bytes = catalog
      .storage
      .read(stagingPath(txId))
      .getOrElse(throw StatusCode.INVALID_ARGUMENT.newException(s"No staged changes ${txId}"))
    val batch = LogBatchCodec.decode(bytes)
    if batch.batchId != catalog.branch then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Staged changes ${txId} are for branch ${batch.batchId}; resume them on that branch"
        )
    val tx = batch.transactions.head
    val s  = StagedChanges(catalog, txId, batch.batchId, batch.timeMillis, tx.author)
    s.recorded = tx.reads
    s.restore(tx.operations.map(CatalogCodec.decode), tx.conditions.map(CatalogCodec.decode))
    s

end StagedChanges
