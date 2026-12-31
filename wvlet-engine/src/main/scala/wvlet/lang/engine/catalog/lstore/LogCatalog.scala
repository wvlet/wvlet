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
import wvlet.lang.engine.exec.RemoteCall
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.lstore.CommitBackoff
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.Committer
import wvlet.lang.lstore.Follower
import wvlet.lang.lstore.LogBatch
import wvlet.lang.lstore.LogBatchCodec
import wvlet.lang.lstore.LogBranch
import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.LogRootCodec
import wvlet.lang.lstore.LogState
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogTransaction
import wvlet.lang.lstore.ParallelCalls
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID

import java.util.concurrent.atomic.AtomicReference
import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * A catalog stored in an L-Store log: tables, their schemas and data files, snapshots, and
  * commits, as relations replayed from the log. Any version still in the log can be read with
  * [[at]], and every commit is one log append through a group committer.
  *
  * Several processes may open one catalog: each follows the log, and put-if-absent orders their
  * commits.
  *
  * A catalog is one branch of its database ([[LogBranches]]): `main`, or a branch that reads its
  * parent's log up to its fork version and has its own log after it. `database` is the storage of
  * the whole database, and `storage` that of this branch.
  */
class LogCatalog private (
    val database: LogStorage,
    val branch: String,
    val id: String,
    committerId: String,
    maxBatch: Int,
    backoff: CommitBackoff,
    // The opened catalogs of the database's branches, shared by all of them
    family: mutable.Map[String, LogCatalog],
    // Roots after this seq are ignored; 0 ignores every root
    maxRootSeq: Long,
    // The features this build supports
    support: LogProtocol.Support,
    // What opening already read: the protocol, and `roots/latest` with its root
    openedProtocol: Option[LogProtocol] = None,
    rootHint: Option[CatalogRoots.RootHint] = None,
    // Branches the opener already read, so their `branch.json` isn't read again
    known: Seq[LogBranch] = Seq.empty
) extends LogSupport:
  // This branch and its parents, each read once
  private val lookup: String => Option[LogBranch] =
    val read = mutable.Map.from(known.map(b => b.name -> Option(b)))
    name => read.getOrElseUpdate(name, LogBranches.read(database, name))

  /** The storage of this branch: its log, and the database's other files */
  val storage: LogStorage = LogBranches.storage(database, branch, lookup)

  /** The metadata of this branch as it opened; None for main */
  private[lstore] val branchInfo: Option[LogBranch] =
    Option.when(branch != LogBranches.Main)(lookup(branch)).flatten

  // Tells a branch from a dropped one of the same name
  private[catalog] val branchId: String = branchInfo.fold(LogBranches.Main)(_.id)

  /**
    * The branches whose logs this branch reads, itself first, then its parent and so on to main:
    * each one's id, and the versions its log holds here, after `from` up to `to`
    */
  private[lstore] val lineage: Seq[LogCatalog.LogRange] =
    def up(name: String, to: Long): List[LogCatalog.LogRange] =
      Option.when(name != LogBranches.Main)(lookup(name)).flatten match
        case Some(b) =>
          LogCatalog.LogRange(b.id, b.forkSeq min to, to) :: up(b.parent, b.forkSeq min to)
        case None =>
          List(LogCatalog.LogRange(LogBranches.Main, 0L, to))
    up(branch, Long.MaxValue)

  // The protocol this catalog checked last; commits re-read it when the log shows a newer one
  @volatile
  private var checked: LogProtocol = LogCatalog.readable(
    openedProtocol.getOrElse(LogProtocol.read(database)),
    support
  )

  // Partition sets are under the database's root, shared by its branches
  private[lstore] val relations = CatalogRelations(StoredPartitionSets(database))
  private val applier           = CatalogApplier(relations)
  private val state             = LogState(applier)
  // Reads several paths of this branch in parallel
  private val readAll: Option[Seq[String] => Seq[Option[Array[Byte]]]] = Some(paths =>
    TaskRunner.inParallel(TaskRunner.default, paths.size)(i => storage.read(paths(i)))
  )

  private val follower = Follower(storage, state, readAll)

  private def newCommitter() = Committer(
    storage,
    follower,
    CatalogRules(relations, writable, guarded, isMain = branch == LogBranches.Main),
    committerId,
    maxBatch = maxBatch,
    backoff = backoff
  )

  @volatile
  private var committer = newCommitter()

  // Of the committers before it
  @volatile
  private var earlierLostRaces = 0L

  // An error other than I/O, such as a refused request, stops a committer for good. A new one goes
  // on after it: it reads the log first, so it finds a batch of the old one that landed
  private def submitAll(txs: Seq[LogTransaction]): Seq[CommitResult] =
    val c = committer
    try c.submitAll(txs)
    finally c
        .stoppedBy
        .foreach { e =>
          synchronized {
            if committer eq c then
              warn(s"The commit writer of branch ${branch} stopped, and a new one starts", e)
              earlierLostRaces += c.lostRaces
              committer = newCommitter()
          }
        }

  // The first batches after the adopted root, read together with its files
  private val tailWindow = CatalogRoots.TailWindow(Follower.FirstWindow)

  // Adopt the latest root before replaying, so only later batches are replayed
  CatalogRoots
    .load(
      storage,
      database,
      maxRootSeq,
      readAll,
      rootHint,
      Some(tailWindow),
      OptimizerOptions.fromSystem().isEnabled(Optimization.LStoreLazyWorkspaceChunks)
    )
    .foreach { (r, loaded) =>
      state.adopt(r.seq, r.state.timeMillis) {
        CatalogSegments.restore(loaded, relations)
        relations.restoreRetired(r.state.retiredBytes, r.state.retiredFiles)
        applier.restoreRevision(r.state.revision)
      }
      relations.adopt(r, 0L)
    }

  /** The number of paths per workspace chunk the roots this catalog writes hold */
  @volatile
  private[lstore] var rootChunkPaths: Int = CatalogSegments.chunkPaths

  /**
    * The number of files per root partition set, and of commits per chunk, in the roots it writes
    */
  @volatile
  private[lstore] var rootSetFiles: Int = CatalogRoots.setFiles

  /** The last applied seq, without reading the log */
  def appliedSeq: Long = state.appliedSeq

  /** Applies every batch in the log now and returns the latest seq */
  def head: Long = follower.catchUp()

  // Applies the tail after the adopted root by reading batches by name in parallel, when opening
  private def openTail(): Unit =
    val seq = follower.catchUpProbing(first = tailWindow.found)
    // A branch has every version up to its fork, so fewer means its parent's log was truncated
    branchInfo
      .filter(b => maxRootSeq == Long.MaxValue && b.forkSeq > seq)
      .foreach(b =>
        throw StatusCode
          .CORRUPTED_LOG_RECORD
          .newException(
            s"Branch ${branch} starts at version ${b.forkSeq}, but the log of ${b.parent} has no " +
              s"batch ${seq + 1}, and no root after it was adopted"
          )
      )

  /** Waits for nothing: catches up and tells whether `seq` is applied, to read one's own writes */
  def catchUpTo(seq: Long): Boolean = follower.catchUpTo(seq)

  /** The catalog as of `seq`, which must be committed */
  def at(seq: Long): CatalogView =
    if seq < 0 || !catchUpTo(seq) then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Version ${seq} of the catalog doesn't exist")
    CatalogView(relations, seq)

  /** The catalog at its latest seq */
  def latest: CatalogView = CatalogView(relations, head)

  /**
    * The batches of seqs `from` to `to` of this branch (its parent's up to its fork), read in
    * parallel windows. A missing batch, as truncation below the horizon leaves, is
    * `UNEXPECTED_STATE`
    */
  def batches(from: Long, to: Long): Seq[(Long, LogBatch)] = batchesAt(from to to)

  /** The batches of `seqs`, in their order, read as [[batches]] reads a range */
  def batchesAt(seqs: Seq[Long]): Seq[(Long, LogBatch)] = readBatches(seqs).map { (seq, b) =>
    seq ->
      b.getOrElse(
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(s"Log batch ${seq} is missing; it may have been truncated")
      )
  }

  /** Those batches of `seqs` that truncation hasn't deleted, read as [[batches]] reads a range */
  def keptBatchesAt(seqs: Seq[Long]): Seq[(Long, LogBatch)] = readBatches(seqs).collect {
    case (seq, Some(b)) =>
      seq -> b
  }

  private def readBatches(seqs: Seq[Long]): Seq[(Long, Option[LogBatch])] =
    seqs
      .grouped(LogCatalog.batchWindow)
      .flatMap { seqs =>
        readAll
          .get(seqs.map(LogStorage.logPath))
          .zip(seqs)
          .map((bytes, seq) => seq -> bytes.map(LogBatchCodec.decode))
      }
      .toSeq

  /** A transaction of `ops`, which [[commit]] or [[commitAll]] submit */
  def transaction(
      ops: Seq[CatalogOp],
      conditions: Seq[CatalogCondition] = Seq.empty,
      author: String = "wvlet",
      txId: String = ULID.newULIDString,
      reads: Map[String, Long] = Map.empty
  ): LogTransaction = LogTransaction(
    txId,
    author,
    reads,
    conditions.map(CatalogCodec.encode),
    ops.map(CatalogCodec.encode)
  )

  /** Commits `ops` at one version, or not at all */
  def commit(
      ops: Seq[CatalogOp],
      conditions: Seq[CatalogCondition] = Seq.empty,
      author: String = "wvlet"
  ): CommitResult = commitAll(Seq(transaction(ops, conditions, author))).head

  // What the writers of open commits check, by the submitted transaction itself: attempts of one
  // request share its id. Not in the log, as it is up to the writer whether its commit still makes
  // sense
  private val guards = AtomicReference(
    List.empty[(LogTransaction, CatalogReader => Option[String])]
  )

  private def guarded(tx: LogTransaction, state: CatalogReader): Option[String] = guards
    .get
    .find(_._1 eq tx)
    .flatMap((_, guard) => guard(state))

  /**
    * Commits `tx` unless `guard` returns a reason not to, given the state right before the version
    * that it commits at
    */
  private[lstore] def commitGuarded(tx: LogTransaction)(
      guard: CatalogReader => Option[String]
  ): CommitResult =
    val submitted = prepare(tx).copy()
    guards.updateAndGet((submitted, guard) :: _)
    try submitAll(Seq(submitted)).head
    finally guards.updateAndGet(_.filterNot(_._1 eq submitted))

  /** Submits several transactions together, so they can share a batch; results are in order */
  def commitAll(txs: Seq[LogTransaction]): Seq[CommitResult] = submitAll(txs.map(prepare))

  // ---- Protocol ----

  /** The protocol of the database, as this catalog last checked it */
  def protocol: LogProtocol = checked

  /**
    * Adds `features`, which this build must know, to the database's protocol, so builds that don't
    * know them stop opening (reader features) or committing to (writer features) it
    */
  def enableFeatures(features: Set[LogFeature]): LogProtocol = synchronized {
    checked = LogProtocol.addFeatures(database, features, support)
    checked
  }

  /**
    * Stops builds that can't read format 3 roots from opening the database, before its truncated
    * log depends on one
    */
  private[lstore] def requireColumnarRoots(): Unit =
    val f = Set(LogProtocol.ColumnarRoots)
    if !checked.lists(f) then
      enableFeatures(f)

  // Fails unless this build may commit to the database, adds the features `tx` needs, and records
  // the protocol revision the commit was checked under
  private def prepare(tx: LogTransaction): LogTransaction =
    val p = synchronized {
      writableOrFail(checked)
      val needed = support.requiredBy(tx)
      if !checked.lists(needed) then
        checked = LogProtocol.addFeatures(database, needed, support)
      checked
    }
    if p.revision == 1 then
      tx
    else
      tx.copy(reads = tx.reads + (LogProtocol.readsKey -> p.revision))

  private def writableOrFail(p: LogProtocol): Unit = support
    .cannotWrite(p)
    .foreach(reason =>
      throw StatusCode
        .UNSUPPORTED_LOG_FORMAT
        .newException(s"This build can't commit to the database: ${reason}")
    )

  // The commit rule: a transaction checked under an older protocol than one the log has committed
  // under commits only if this build can write the newer protocol too
  private def writable(tx: LogTransaction): Option[String] =
    val seen = applier.protocolRevision
    if seen <= LogProtocol.revisionOf(tx) then
      None
    else
      val p = synchronized {
        if checked.revision < seen then
          checked = LogProtocol.read(database)
        checked
      }
      support.cannotWrite(p).map(r => s"This build can't commit to the database: ${r}")

  /**
    * New staged changes on the latest version, committed by [[StagedChanges.commit]]. With a
    * `requestId` ([[RequestId]]), at most one changeset of that request commits: check
    * [[committedRequest]] after this and before doing its work, so that the base never holds the
    * request's own commit unnoticed
    */
  def begin(
      author: String = "wvlet",
      requestId: Option[String] = None,
      metadata: Map[String, String] = Map.empty
  ): StagedChanges = StagedChanges.begin(this, branch, author, requestId, metadata)

  /**
    * The version the transaction of request `requestId` committed at in this branch's log, or None.
    * A request is remembered while its commit is at or above the horizon, as the commit rule counts
    * it: for the retention period at least, and possibly not after it
    */
  def committedRequest(requestId: String): Option[Long] =
    val txId = RequestId.txIdOf(requestId)
    val view = latest
    view.commit(txId).map(_.seq).filter(_ >= view.horizon)

  /**
    * Runs `body` on new staged changes and commits them when it returns; an exception discards them
    * and propagates
    */
  def stage(author: String = "wvlet")(body: StagedChanges => Unit): CommitResult =
    val staged = begin(author)
    try
      body(staged)
    catch
      case e: Throwable =>
        staged.discard()
        throw e
    staged.commit()

  // ---- Roots ----

  // One compaction at a time per catalog, so two writers don't build the same root
  private val compactLock = Object()

  /** The root whose statistics reads use, if any */
  def root: Option[CatalogRoot] = relations.root

  /**
    * The log bytes of inline `AddFiles` and workspace puts and deletes applied since the root,
    * which a reader replays until [[compact]] writes a new one
    */
  def inlineBytes: Long = relations.inlineBytes

  /**
    * The log batches of this branch applied since the root, each of which opening the branch reads
    * with one request. On a branch without a root of its own, the batches after its fork
    */
  def tailBatches: Long =
    (appliedSeq - relations.root.fold(0L)(_.seq).max(branchInfo.fold(0L)(_.forkSeq))).max(0L)

  /**
    * Writes a root at the latest version, moving the statistics of files added since the last root
    * into root partition sets, and adopts it. Not a commit: no read changes. Another process's root
    * at the same version is adopted instead. Returns the adopted root. With `stateHash`, the root
    * records the [[CatalogStateHash]] at its version, which reads every file entry of the catalog,
    * so automatic compaction after writes leaves it out. After a process was idle or suspended for
    * long, garbage collection may have deleted files the root would name: then it writes none, and
    * the adopted root stays
    */
  def compact(
      stateHash: Boolean = false,
      clock: () => Long = () => System.currentTimeMillis()
  ): Option[CatalogRoot] = compactLock.synchronized:
    val started = clock()
    if maxRootSeq < Long.MaxValue || !relations.root.exists(isOld(_, started)) || movesOn() then
      writeRoot(started, stateHash, clock)
    relations.root

  // Writes and adopts a root at the latest version, when it is after the adopted one
  private def writeRoot(started: Long, stateHash: Boolean, clock: () => Long): Unit =
    val (seq, covered, time, revision, retiredBytes, retiredFiles) = state.exclusive(
      (
        head,
        relations.inlineBytes,
        state.appliedTimeMillis,
        applier.protocolRevision,
        relations.retiredBytes,
        relations.retiredFiles
      )
    )
    if seq > 0 && seq <= maxRootSeq && relations.root.forall(_.seq < seq) then
      // The hash reads the previous root, if any, which gives the same reads as the new one
      val hash    = Option.when(stateHash)(CatalogStateHash.of(CatalogView(relations, seq)))
      val pruning = RootPruning.of(relations, seq)
      val content = CatalogSegments.build(
        relations,
        seq,
        relations.root,
        time,
        revision,
        retiredBytes,
        retiredFiles,
        database,
        pruning,
        rootChunkPaths,
        rootSetFiles
      )
      val built = CatalogRoots
        .build(
          relations,
          relations.root,
          seq,
          content,
          database,
          pruning,
          rootSetFiles,
          () => floor
        )
        .copy(stateHash = hash)
      if pruning.horizon > 0 then
        requireColumnarRoots()
      val root =
        if relations.root.exists(isOld(_, started)) && namesMissing(built) then
          None
        else if tookLong(started, clock()) then
          None
        else if storage.putOwnIfAbsent(LogStorage.rootPath(seq), CatalogRoots.encode(built)) then
          if tookLong(started, clock()) then
            storage.delete(LogStorage.rootPath(seq))
            None
          else
            // Only soon after reading the log up to `seq`: a hint that lands later could point
            // readers at a root whose next batches truncation already deleted
            LogRootCodec.putHint(storage, seq)
            Some(built)
        else
          // An older build's root would bring the rows of its files back into memory
          CatalogRoots.read(storage, database, seq).filter(r => r.seq == seq && r.columnar)
      root.foreach(r => state.exclusive(relations.adopt(r, covered)))
    end if

  end writeRoot

  // Moves on from a root that others may have replaced long ago to the latest one. False when it
  // can't: a root built on the adopted one could name files that garbage collection is deleting
  private def movesOn(): Boolean =
    try
      head
      adoptHinted()
      true
    catch
      case NonFatal(e) =>
        warn(
          s"Not compacting branch ${branch}, as its latest root can't be adopted. If this goes " +
            s"on, open the database again: ${e.getMessage}"
        )
        false

  // Whether a compaction took so long, as in a suspended process, that garbage collection may be
  // deleting the files it wrote
  private def tookLong(started: Long, now: Long): Boolean =
    val long = isLong(started, now)
    if long then
      warn(s"Dropping a root of branch ${branch}: its compaction took ${(now - started) / 1000} s")
    long

  // Long enough that files no root names any more may be deleted soon
  private def isLong(from: Long, to: Long): Boolean = to - from >= LogStorage.GraceMillis / 2

  // Whether a later root may have replaced `r` for long, which only this process still uses then
  private def isOld(r: CatalogRoot, now: Long): Boolean = isLong(r.state.timeMillis, now)

  // Whether storage lacks a file that root `r` names
  private def namesMissing(r: CatalogRoot): Boolean =
    val paths   = r.filePaths.toIndexedSeq
    val missing = paths
      .zip(LogCatalog.parallelCalls(paths.size)(i => database.info(paths(i)).isEmpty))
      .collectFirst { case (p, true) =>
        p
      }
    missing.foreach(p =>
      warn(
        s"Not writing a root at version ${r.seq} of branch ${branch}: ${p} was removed. If this " +
          "goes on, open the database again"
      )
    )
    missing.isDefined

  // When this catalog last looked for a newer root, and its inline bytes then
  @volatile
  private var rootLookup: (Long, Long) = (System.currentTimeMillis(), 0L)

  /**
    * Adopts the latest root when another process wrote it after the one adopted here, so that a
    * process that only reads drops the history the root covers from memory, and doesn't read files
    * of a superseded root that garbage collection may delete. It looks for one every
    * [[LogCatalog.RootLookupMillis]], and once the inline rows since its root take `tailBytes` of
    * the log. Returns whether it adopted one
    */
  private[lstore] def followRootIfDue(
      tailBytes: Long,
      now: Long = System.currentTimeMillis()
  ): Boolean =
    // Without the lock, so that a statement waits for a running compaction only when it is due
    def isDue: Boolean =
      val bytes      = inlineBytes
      val (at, seen) = rootLookup
      // A look that found nothing newer isn't repeated for every commit after it
      val tailIsLong = bytes > tailBytes && bytes - seen.min(bytes) > tailBytes / 4
      maxRootSeq == Long.MaxValue && (now - at >= LogCatalog.RootLookupMillis || tailIsLong)
    isDue &&
    compactLock.synchronized {
      isDue && {
        rootLookup = (now, inlineBytes)
        val adopted = adoptHinted()
        if adopted then
          rootLookup = (now, inlineBytes)
        adopted
      }
    }

  end followRootIfDue

  /** Adopts the latest root when another process wrote it after the one adopted here */
  private[lstore] def followRoot(): Unit =
    if maxRootSeq == Long.MaxValue then
      compactLock.synchronized {
        // The root may be at a version that this catalog hasn't applied yet
        head
        adoptHinted()
      }

  // Adopts the root `roots/latest` names when it is newer than the adopted one. Call under
  // `compactLock`
  private def adoptHinted(): Boolean = LogRootCodec
    .hint(storage)
    .filter(seq => seq > 0 && seq <= appliedSeq && relations.root.forall(_.seq < seq))
    .flatMap(CatalogRoots.readOnly(storage, database, _))
    .filter(_.columnar)
    .exists { r =>
      // Read before appliers are excluded, since there may be many
      val chunks = relations.chunksNotIn(r)
      LogCatalog.parallelCalls(chunks.size)(i => chunks(i).load())
      state.exclusive {
        val covered =
          if r.seq == appliedSeq then
            inlineBytes
          else
            relations.inlineBytesUpTo(r.seq)
        relations.adopt(r, covered)
      }
      true
    }

  // ---- Retention ----

  /** The database's retention policy and the floor of each branch */
  def retention: RetentionRecord =
    val r = RetentionRecord.latest(database, retentionSeen)
    retentionSeen = Some(r)
    r._2

  // The latest retention record this catalog read: later ones are read past it, without listing
  @volatile
  private var retentionSeen: Option[(Long, RetentionRecord)] = None

  /**
    * The bytes of data files retired or dropped by the batches this catalog applied, replay
    * included
    */
  def retiredBytes: Long = relations.retiredBytes

  /** The data files retired or dropped by the batches this catalog applied, replay included */
  def retiredFiles: Long = relations.retiredFiles

  /** The oldest retained versions of this branch */
  def floor: BranchFloor = retention.floorOf(branchId)

  /**
    * Expires the versions of every branch that `policy` (the recorded one when None) no longer
    * retains, and deletes the files no retained version reads. Not a commit: no read at a retained
    * version changes
    */
  def expire(
      policy: Option[RetentionPolicy] = None,
      now: Long = System.currentTimeMillis()
  ): Expiry = expireLock.synchronized(CatalogExpiry.expire(this, policy, now))

  /**
    * Deletes the garbage of the database older than `graceMillis`: files nothing names, stale
    * staged changesets, and dropped branches' logs and roots ([[CatalogOrphans]]). Not a commit
    */
  def removeOrphans(
      now: Long = System.currentTimeMillis(),
      graceMillis: Long = CatalogOrphans.DefaultGraceMillis
  ): Orphans = expireLock.synchronized(CatalogOrphans.remove(this, now, graceMillis))

  // One expiry pass at a time per catalog
  private val expireLock = Object()

  /** How many times another process took the seq this catalog tried */
  def lostRaces: Long = earlierLostRaces + committer.lostRaces

  // ---- Branches ----

  /** The branches of the database, `main` excluded */
  def branches: Seq[LogBranch] = LogBranches.list(database, LogCatalog.parallelCalls)

  /**
    * Creates branch `name` from this branch at version `forkSeq` (the latest by default); nothing
    * is copied
    */
  def createBranch(name: String, forkSeq: Option[Long] = None): LogBranch =
    val headSeq = head
    val at      = forkSeq.getOrElse(headSeq)
    if at < 0 || at > headSeq then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Version ${at} of branch ${branch} doesn't exist (the latest is ${headSeq})")
    checkForkable(floor, at)
    val created = LogBranches.create(database, name, branch, at, openedId = Some(branchId))
    // Check again now that expiry passes find the branch: one that didn't has recorded its floors
    // (`Reuse.lean`)
    val f = floor
    try
      checkForkable(f, at)
    catch
      case e: WvletLangException =>
        LogBranches.discard(database, created)
        throw e
    // The branch starts with this branch's floors, so its reads of expired versions fail too, but
    // for the fork, which a snapshot may retain below them
    // Before the floors, so that a crash from here on leaves a branch that passes can leave out
    checkNotOrphan(created)
    // Recorded even at 0, which tells passes that the fork was checked
    RetentionRecord.update(database)(_.copy(branches = Map(created.id -> f.atMost(at))))
    checkNotOrphan(created)
    created

  end createBranch

  // Fails, removing `created`, when a branch it starts from is gone: a drop that listed its children
  // before `created` was there may delete it at any time
  private def checkNotOrphan(created: LogBranch): Unit =
    if isOrphan(created) then
      LogBranches.discard(database, created)
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Branch ${created
              .name} can't be created: branch ${branch}, or one it starts from, was " +
            "dropped meanwhile"
        )

  // A branch replays the log up to its fork, so unlike a clone it can't start at a version that a
  // snapshot retains after the log before the horizon is gone, nor before the root that stands in
  // for that log, which a truncation may have written above the horizon
  private def checkForkable(floor: BranchFloor, at: Long): Unit =
    CatalogExpiry.checkAllRetained(this, floor, at)
    val start = forkStart(at)
    if at < start then
      throw StatusCode
        .VERSION_EXPIRED
        .newException(
          s"A branch can't start at version ${at} of branch ${branch}: the log before version " +
            s"${start} has expired"
        )

  /** The oldest version a branch may start at, where a replay up to version `at` reads the log */
  private[lstore] def forkStart(at: Long): Long =
    val horizon = logStart(at)
    if at < horizon || horizon <= 1 then
      horizon
    else
      LogRootCodec.seqs(storage).filter(_ >= horizon - 1).minOption.getOrElse(horizon)

  /**
    * Whether branch `b`, which can't be opened, is left from a creation that never finished: a
    * branch it starts from was dropped, or the log was truncated past its fork, before its creator
    * checked that, and nothing was written to it
    */
  private[lstore] def isLeftover(b: LogBranch): Boolean =
    !retention.branches.contains(b.id) &&
      database.list(LogBranches.folder(b.name, b.id), limit = 1).isEmpty &&
      (isOrphan(b) || b.forkSeq < onBranch(b.parent).forkStart(b.forkSeq))

  // Whether a branch that `b` starts from, directly or not, was dropped
  private def isOrphan(b: LogBranch): Boolean =
    b.parent != LogBranches.Main &&
      LogBranches.read(database, b.parent).filter(_.id == b.parentId).forall(isOrphan)

  /** The latest version of branch `b`; None when its creation never finished */
  def headOf(b: LogBranch): Option[Long] = CatalogExpiry
    .openBranches(this, Seq(b))
    ._1
    .find(_.branch == b.name)
    .map(_.head)

  // The latest horizon of the logs that a replay up to version `at` reads: this branch's and its
  // parents', also when `at` is after this branch's fork
  private def logStart(at: Long): Long = branchInfo
    .map(b => onBranch(b.parent).logStart(at))
    .getOrElse(0L)
    .max(latest.horizon)

  /** Drops branch `name` of the database; the data files and logs stay for now */
  def dropBranch(name: String): Unit = LogBranches.drop(database, name)

  /** Branch `name` of the same database, caught up to its latest version */
  def onBranch(name: String): LogCatalog = onBranch(name, Seq.empty)

  /** [[onBranch]], with `known` branches of the database the caller just read */
  private[lstore] def onBranch(name: String, known: Seq[LogBranch]): LogCatalog =
    val id =
      if name == LogBranches.Main then
        LogBranches.Main
      else
        known
          .find(_.name == name)
          .orElse(LogBranches.read(database, name))
          .getOrElse(throw StatusCode.INVALID_ARGUMENT.newException(s"Branch not found: ${name}"))
          .id
    def opened = family.synchronized(family.get(name).filter(_.branchId == id))
    val c      = opened.getOrElse {
      // Replay the tail outside the lock, and share the catalog only once it opened
      val c = LogCatalog(
        database,
        name,
        this.id,
        committerId,
        maxBatch,
        backoff,
        family,
        maxRootSeq,
        support,
        known = known
      )
      c.openTail()
      family.synchronized(
        opened.getOrElse {
          family(name) = c;
          c
        }
      )
    }
    c.head
    c

  end onBranch

end LogCatalog

object LogCatalog:
  /** How often a catalog looks for a root of another process ([[LogCatalog.followRootIfDue]]) */
  private[lstore] val RootLookupMillis: Long = 10L * 60 * 1000

  /** The versions after `from` up to `to`, held by the log of the branch with id `branchId` */
  private[lstore] case class LogRange(branchId: String, from: Long, to: Long)

  /** How many batches [[LogCatalog.batches]] reads at once */
  val batchWindow: Int = 64

  /** Runs independent storage requests, such as an object store's deletes, on the task runner */
  val parallelCalls: ParallelCalls =
    new ParallelCalls:
      override def apply[A](n: Int)(call: Int => A): IndexedSeq[A] =
        TaskRunner.inParallel(TaskRunner.default, n)(call)

  /**
    * Runs the requests of a log outside a query, such as a server's job log: as many at a time on
    * every host, since they wait for the network and not for a core
    */
  val parallelRequests: ParallelCalls =
    new ParallelCalls:
      override def apply[A](n: Int)(call: Int => A): IndexedSeq[A] =
        RemoteCall.inParallel(0 until n, MaxParallelRequests)(call)

  private val MaxParallelRequests = 64

  /** Creates a catalog in empty `storage`; fails when one is there */
  def create(
      storage: LogStorage,
      committerId: String = ULID.newULIDString,
      support: LogProtocol.Support = LogProtocol.current
  ): LogCatalog =
    if !LogProtocol.create(storage, ULID.newULIDString) then
      throw StatusCode.INVALID_ARGUMENT.newException("A catalog exists at this location already")
    // No root yet, so opening replays without listing `roots/`
    LogRootCodec.putHint(storage, 0)
    RetentionRecord.create(storage)
    open(storage, committerId, support = support)

  private def readable(p: LogProtocol, support: LogProtocol.Support): LogProtocol =
    support
      .cannotRead(p)
      .foreach(reason =>
        throw StatusCode
          .UNSUPPORTED_LOG_FORMAT
          .newException(s"This build can't open the database: ${reason}")
      )
    p

  /** Whether `storage` holds a catalog */
  def exists(storage: LogStorage): Boolean = LogProtocol.exists(storage)

  /**
    * Opens branch `branch` of the catalog in `storage` and replays its log. Fails with
    * UNSUPPORTED_LOG_FORMAT when the database needs a format or reader feature this build lacks
    */
  def open(
      storage: LogStorage,
      committerId: String = ULID.newULIDString,
      maxBatch: Int = 256,
      branch: String = LogBranches.Main,
      maxRootSeq: Long = Long.MaxValue,
      support: LogProtocol.Support = LogProtocol.current,
      backoff: CommitBackoff = CommitBackoff()
  ): LogCatalog =
    // `roots/latest` and its root are read together with the protocol
    val prefetch = branch == LogBranches.Main && maxRootSeq == Long.MaxValue
    val reads    =
      parallelCalls(
        if prefetch then
          2
        else
          1
      ) {
        case 0 =>
          Left(LogProtocol.read(storage))
        case _ =>
          Right(CatalogRoots.readHint(storage))
      }
    val protocol = readable(
      reads
        .collectFirst { case Left(p) =>
          p
        }
        .get,
      support
    )
    val family  = mutable.HashMap.empty[String, LogCatalog]
    val catalog = LogCatalog(
      storage,
      branch,
      protocol.id,
      committerId,
      maxBatch,
      backoff,
      family,
      maxRootSeq,
      support,
      Some(protocol),
      reads.collectFirst { case Right(h) =>
        h
      }
    )
    family(branch) = catalog
    catalog.openTail()
    catalog

  end open

end LogCatalog
