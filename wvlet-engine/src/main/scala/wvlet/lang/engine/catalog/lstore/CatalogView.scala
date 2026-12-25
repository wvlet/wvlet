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
import wvlet.lang.lstore.RowVersion
import wvlet.lang.lstore.Unloaded

import scala.collection.immutable.SortedSet
import scala.collection.mutable

/**
  * Reads the rows of partition sets. Partition sets never change, so a source may cache them;
  * replay and commit validation never call it
  */
trait PartitionSetSource:
  /**
    * The rows of the partition set that can hold a row in `predicate`, with their row numbers: all
    * of them for an empty predicate
    */
  def rows(set: PartitionSetRow, predicate: Seq[ColumnRange]): IndexedSeq[(Int, PartitionRow)]

  /** The files of a root partition set that can hold a row in `predicate` */
  def rootRows(set: PartitionSet, predicate: Seq[ColumnRange]): IndexedSeq[RootFile]

  /** Every file of a root partition set, for a pass over many sets: nothing is cached */
  def scanRoot(set: PartitionSet): IndexedSeq[RootFile]

  /**
    * Every row of a partition set without its statistics, for a pass over many sets, as
    * [[scanRoot]]
    */
  def listRows(set: PartitionSetRow): IndexedSeq[(Int, PartitionRow)]

  /** [[scanRoot]] without the files' statistics */
  def listRoot(set: PartitionSet): IndexedSeq[RootFile]

  /** The file ids of a root partition set. Replay and commit validation may call it */
  def index(ref: SegmentRef): FileIndex

  /** Every row of a root's commit chunk, for a pass over many chunks: nothing is cached */
  def chunkRows(chunk: CommitChunk): ChunkRows

  /** The changes of each table in a root's commit chunk, oldest first */
  def changeRows(chunk: CommitChunk): Map[LogId, Seq[RowVersion[TableChange]]]

  /** The last commit of `txId` in a root's commit chunk at or before `seq` */
  def commitRow(chunk: CommitChunk, txId: String, seq: Long): Option[CommitRow]

end PartitionSetSource

object PartitionSetSource:
  /** For a catalog that has no partition sets to read */
  val none: PartitionSetSource =
    new PartitionSetSource:
      override def rows(e: PartitionSetRow, p: Seq[ColumnRange]): IndexedSeq[(Int, PartitionRow)] =
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(s"No source to read partition set ${e.set.path}")

      override def rootRows(set: PartitionSet, p: Seq[ColumnRange]): IndexedSeq[RootFile] = noRoot(
        set.path
      )

      override def scanRoot(set: PartitionSet): IndexedSeq[RootFile] = noRoot(set.path)

      override def listRows(e: PartitionSetRow): IndexedSeq[(Int, PartitionRow)] = rows(e, Nil)

      override def listRoot(set: PartitionSet): IndexedSeq[RootFile] = noRoot(set.path)

      override def index(ref: SegmentRef): FileIndex = noRoot(ref.path)

      override def chunkRows(chunk: CommitChunk): ChunkRows = noRoot(chunk.segment.path)

      override def changeRows(chunk: CommitChunk): Map[LogId, Seq[RowVersion[TableChange]]] =
        noRoot(chunk.segment.path)

      override def commitRow(chunk: CommitChunk, txId: String, seq: Long): Option[CommitRow] =
        noRoot(chunk.segment.path)

      private def noRoot(path: String): Nothing =
        throw StatusCode.UNEXPECTED_STATE.newException(s"No source to read ${path} of a root")

end PartitionSetSource

/**
  * How a live file is held: an inline row, a row of an own partition set, in a root partition set
  * alone, or inherited from a parent
  */
enum FileHold:
  case Inline,
    InSet,
    Covered,
    Inherited

/**
  * The catalog's relations. `names` and `changes` are indexes for validation; the others are the
  * `system.*` relations. `setSource` reads partition sets for reads that list files
  */
class CatalogRelations(val setSource: PartitionSetSource = PartitionSetSource.none):
  val names         = LogRelation[(Option[LogId], String), LogId]("names")
  val tables        = LogRelation[LogId, TableRow]("system.tables")
  val columns       = LogRelation[(LogId, Int, Int), ColumnRow]("system.columns")
  val partitions    = LogRelation[(LogId, FileId), PartitionRow]("system.partitions")
  val partitionSets = LogRelation[(LogId, LogId), PartitionSetRow]("system.partition_sets")
  // Removal rows: inherited files a clone retired, files of the table's own partition sets, and
  // files the root covers that were retired after it
  val tombstones = LogRelation[(LogId, FileId), Boolean]("tombstones")
  // Partition sets a clone inherited and retired as a whole
  val setTombstones = LogRelation[(LogId, LogId), Boolean]("partition_set_tombstones")
  // The last `RetireAll` of a table: its files added before the operation, and those it inherits,
  // are retired
  val retiredAll = LogRelation[LogId, LogId]("retired_all")
  val changes    = LogRelation[LogId, TableChange]("changes")
  val snapshots  = LogRelation[String, SnapshotRow]("system.snapshots")
  // The commits after the root; the root's commit chunks hold the others
  val commits = LogRelation[String, CommitRow]("system.commits")
  val schemas = LogRelation[LogId, String]("system.schemas")
  // The log's horizon (`SetHorizon`), under the one key `CatalogRelations.horizonKey`
  val horizons   = LogRelation[String, Long]("horizon")
  val workspaces = LogRelation[LogId, WorkspaceRow]("system.workspaces")
  // Loads a root's unread workspace chunk into both relations it fills
  private[lstore] val workspaceLock = Object()
  val workspaceFiles                = LogRelation[(LogId, String), WorkspaceEntry](
    "system.workspace_files",
    Some(workspaceLock)
  )

  // The seq of the last put or delete at each path of a workspace (`NoPathChangeSince`)
  val pathChanges = LogRelation[(LogId, String), Long]("path_changes", Some(workspaceLock))
  // Every `MergeFrom` of this branch and, up to its fork, its parent's, by operation id
  val merges = LogRelation[LogId, MergeRow]("merges")

  @volatile
  private var adopted: Option[CatalogRoot] = None

  @volatile
  private var tailBytes = 0L

  /** The root reads take covered files' statistics from */
  def root: Option[CatalogRoot] = adopted

  /**
    * The log bytes of inline `AddFiles`, `PutFiles`, and `DeleteFiles` operations applied after the
    * root: what a reader replays on top of it
    */
  def inlineBytes: Long = tailBytes

  // Of some seqs after the root, the inline bytes up to each: one per `InlineMarkBytes`
  private var inlineMarks = Vector.empty[(Long, Long)]

  private[lstore] def addInlineBytes(n: Long, seq: Long): Unit =
    if tailBytes - inlineMarks.lastOption.fold(0L)(_._2) >= CatalogRelations.InlineMarkBytes then
      inlineMarks :+= (seq - 1, tailBytes)
    tailBytes += n

  /** At most the [[inlineBytes]] when `seq` was the latest applied seq, for a root another wrote */
  private[lstore] def inlineBytesUpTo(seq: Long): Long =
    inlineMarks.takeWhile(_._1 <= seq).lastOption.fold(0L)(_._2)

  @volatile
  private var retired = 0L

  /** The bytes of data files retired or dropped by the batches applied, replay included */
  def retiredBytes: Long = retired

  @volatile
  private var retiredCount = 0L

  /** The data files retired or dropped by the batches applied, replay included */
  def retiredFiles: Long = retiredCount

  private[lstore] def addRetired(n: Long, files: Long = 0L): Unit =
    retired += n
    retiredCount += files

  /** Starts from the bytes and files a root recorded, before any batch is applied */
  private[lstore] def restoreRetired(n: Long, files: Long): Unit =
    retired = n
    retiredCount = files

  /** The unread workspace chunks root `r` doesn't name, which [[adopt]] reads */
  private[lstore] def chunksNotIn(r: CatalogRoot): Seq[Unloaded[(LogId, String), WorkspaceEntry]] =
    val named = r.state.segments.map(_.path).toSet
    workspaceFiles.unloadedRanges.filterNot(u => named(u.source)).toSeq

  /**
    * Makes `r` the root, then drops the rows of the files it covers, which reads take from its
    * partition sets from then on ([[stable]]). `covered`: the [[inlineBytes]] when `r.seq` was the
    * latest applied seq. Call while no batch is applied
    */
  private[lstore] def adopt(r: CatalogRoot, covered: Long): Unit =
    // Orphan removal keeps only the adopted root's chunks
    chunksNotIn(r).foreach(_.load())
    // A covered file retired after the root's seq gets the removal row it would have now
    if r.columnar then
      partitions
        .entries
        .filter { case ((_, f), vs) =>
          r.covers(f) && !vs.last.row.isDelete
        }
        .foreach { case ((t, f), vs) =>
          val v = vs.last
          if !v.isOpen && v.removedSeq > r.seq then
            tombstones.upsert((t, f), true, v.removedSeq)
        }
    adopted = Some(r)
    tailBytes = (tailBytes - covered).max(0L)
    inlineMarks = inlineMarks.filter(_._1 > r.seq).map((seq, n) => (seq, (n - covered).max(0L)))
    if r.columnar then
      partitions.retainVersions((k, v) => v.row.isDelete || !r.covers(k._2))
      tombstones.retainVersions((k, v) => v.addedSeq > r.seq || !foldsRemoval(r, k._1, k._2))
      commits.retainVersions((_, v) => v.addedSeq > r.seq)
      changes.retainVersions((_, v) => v.removedSeq > r.seq)

  /**
    * Whether root `r` holds the removals of file `f` of table `t` in its partition sets: a data
    * file of the table's own that it covers, not one a clone inherits or of a large partition set
    */
  private[lstore] def foldsRemoval(r: CatalogRoot, t: LogId, f: FileId): Boolean =
    r.covers(f) && isOwn(t, f) && !inLargeSet(t, f)

  /** Whether file `f` is in a partition set of table `t` that roots leave as it is */
  private[lstore] def inLargeSet(t: LogId, f: FileId): Boolean = partitionSets
    .versions((t, f.opId))
    .headOption
    .exists(_.row.set.count >= CatalogRoots.maxAbsorbedFiles)

  // A table's own files are added after it is created, and those a clone inherits before
  private[lstore] def isOwn(t: LogId, f: FileId): Boolean = summon[Ordering[LogId]].gt(f.opId, t)

  /**
    * The result of `read`, which reads one root and the rows after it: runs it again when a root
    * was adopted meanwhile, since adoption drops rows. `read` must return no lazy iterator over the
    * relations
    */
  private[lstore] def stable[A](read: => A): A =
    var result = Option.empty[A]
    while result.isEmpty do
      val before = adopted
      val a      = read
      if adopted eq before then
        result = Some(a)
    result.get

  // The commit chunks that may hold a change of a table replaced after `seq`, in seq order. They hold
  // the changes older than those of the relation
  private def chunksAfter(seq: Long): Seq[CommitChunk] = adopted
    .filter(_.columnar)
    .toSeq
    .flatMap(_.state.commits)
    .filter(_.to > seq)

  // Whether the relation has every change of table `id`, whose first one creates it
  private def allChangesHeld(id: LogId, held: Seq[RowVersion[TableChange]]): Boolean = held
    .headOption
    .forall(_.addedSeq <= id.seq)

  /**
    * What `find` gets for each of `ids` from its versions in `chunks`, the first chunk with an
    * answer first. One pass whatever the number of ids, which ends once each has an answer
    */
  private def findInChunks[A](ids: Iterable[LogId], chunks: Seq[CommitChunk])(
      find: (LogId, Seq[RowVersion[TableChange]]) => Option[A]
  ): Map[LogId, A] =
    val found = Map.newBuilder[LogId, A]
    var left  = ids.toSet
    val it    = chunks.iterator
    while left.nonEmpty && it.hasNext do
      val rows = setSource.changeRows(it.next())
      for
        id <- left
        vs <- rows.get(id)
        a  <- find(id, vs)
      do
        found += id -> a
        left -= id
    found.result()

  /**
    * The last change of each of the tables and workspaces `ids` as of `seq` (`ColumnarRoots.lean`,
    * `change_chunks`)
    */
  def changesAt(ids: Seq[LogId], seq: Long): Map[LogId, TableChange] = stable {
    val view    = changes.at(seq)
    val held    = ids.flatMap(id => view.lookup(id).map(id -> _)).toMap
    val missing = ids.filter(id =>
      !held.contains(id) && seq >= id.seq && !allChangesHeld(id, changes.versions(id))
    )
    held ++
      findInChunks(missing, chunksAfter(seq))((_, vs) => vs.find(_.removedSeq > seq)).collect {
        case (id, v) if v.addedSeq <= seq =>
          id -> v.row
      }
  }

  /** The first version after `after` that changed each of the tables and workspaces `ids` */
  def firstChanges(ids: Seq[LogId], after: Long = -1L): Map[LogId, Long] = stable {
    def first(vs: Seq[RowVersion[TableChange]]) = vs.map(_.addedSeq).find(_ > after)
    val older                                   = ids.filter { id =>
      val held = changes.versions(id)
      !allChangesHeld(id, held) && held.head.addedSeq > after
    }
    val oldest = older.map(_.seq).minOption.getOrElse(0L)
    ids.flatMap(id => first(changes.versions(id)).map(id -> _)).toMap ++
      findInChunks(older, chunksAfter(after.max(oldest)))((_, vs) => first(vs))
  }

  /** The `ks(id)`-th last version that changed each table and workspace `id` that has as many */
  def kthLastChanges(ks: Map[LogId, Int]): Map[LogId, Long] = stable {
    val seqs = mutable
      .Map
      .from(ks.keys.map(id => id -> changes.versions(id).map(_.addedSeq).distinct.reverse.toVector))
    def kth(id: LogId) = seqs(id).lift(ks(id) - 1)
    val older  = ks.keys.filter(id => kth(id).isEmpty && !allChangesHeld(id, changes.versions(id)))
    val oldest = older.map(_.seq).minOption.getOrElse(0L)
    findInChunks(older, chunksAfter(oldest).reverse) { (id, vs) =>
      seqs(id) = (seqs(id) ++ vs.reverseIterator.map(_.addedSeq)).distinct
      // The id's first change ends its search
      kth(id).orElse(Option.when(seqs(id).last <= id.seq)(0L))
    }
    ks.keys.flatMap(id => kth(id).map(id -> _)).toMap
  }

  /** Every version that changed table or workspace `id` */
  def changeSeqs(id: LogId): Set[Long] = stable {
    val held  = changes.versions(id)
    val older =
      if allChangesHeld(id, held) then
        Nil
      else
        chunksAfter(id.seq).flatMap(setSource.changeRows(_).getOrElse(id, Nil))
    (older ++ held).map(_.addedSeq).toSet
  }

  /** How many versions in `from(id)` until `until(id)` changed each table and workspace `id` */
  def changeCounts(from: LogId => Long, until: LogId => Long): Map[LogId, Int] = stable {
    val ids    = changes.entries.map(_._1).filter(t => from(t) < until(t)).toSeq
    val oldest = ids.map(from).minOption.getOrElse(Long.MaxValue)
    val seqs   = mutable.Map.empty[LogId, mutable.Set[Long]]
    def add(id: LogId, v: RowVersion[TableChange]): Unit =
      if v.addedSeq >= from(id) && v.addedSeq < until(id) then
        seqs.getOrElseUpdate(id, mutable.Set.empty) += v.addedSeq
    ids.foreach(t => changes.versions(t).foreach(add(t, _)))
    if ids.exists(t =>
        !allChangesHeld(t, changes.versions(t)) && changes.versions(t).head.addedSeq > from(t)
      )
    then
      chunksAfter(oldest).foreach(c => setSource.chunkRows(c).changes.foreach((t, v) => add(t, v)))
    seqs.view.mapValues(_.size).toMap
  }

  /**
    * Every data file version of table `only` (every table's when None): its row, the seq that added
    * it, and the seq that removed it. Files of the partition sets the root doesn't hold are left
    * out, and those added at or before `after` may be. Reads each root partition set once from
    * `source`, and may pass a file twice when a root is adopted meanwhile
    */
  private[lstore] def foreachFile(
      only: Option[LogId] = None,
      after: Long = 0L,
      source: PartitionSetSource = setSource
  )(f: (LogId, FileId, RowVersion[PartitionRow]) => Unit): Unit = stable {
    val r = adopted.filter(_.columnar)
    partitions
      .entriesFrom((only.getOrElse(LogId.min), FileId.min))
      .takeWhile((k, _) => only.forall(_ == k._1))
      .foreach { case ((t, id), vs) =>
        if vs.last.row.isDelete || !r.exists(_.covers(id)) then
          vs.foreach(f(t, id, _))
      }
    for
      root    <- r.toSeq
      (t, tr) <- only.fold(root.tables.toSeq)(t => root.tables.get(t).map(t -> _).toSeq)
      s       <- tr.sets
      if s.index.forall(_.last.seq > after)
      file <- source.scanRoot(s.set)
    do
      f(t, file.id, RowVersion(file.id.seq, removalOf(t, file), file.row))
  }

  // The seq that removed a file of a root partition set, by the root or after it
  private def removalOf(t: LogId, file: RootFile): Long =
    if file.removed != Long.MaxValue then
      file.removed
    else
      val alone = tombstones.versions((t, file.id)).headOption.map(_.addedSeq)
      val all   = retiredAll
        .versions(t)
        .find(v => summon[Ordering[LogId]].lt(file.id.opId, v.row))
        .map(_.addedSeq)
      (alone ++ all).minOption.getOrElse(Long.MaxValue)

  /** Loads the unloaded workspace chunks that hold `path` of workspace `w` or its folders */
  private[lstore] def preloadPut(w: LogId, path: String): Unit =
    val segments = path.split("/")
    (1 to segments.size).foreach(n => workspaceFiles.preload((w, segments.take(n).mkString("/"))))
    preloadUnder(w, s"${path}/")

  /**
    * Loads the unloaded workspace chunks a path of `DeleteFiles` or `NoPathChangeSince` matches:
    * every path under a folder `p/`, or the whole workspace for `/`
    */
  private[lstore] def preloadMatched(w: LogId, path: String): Unit =
    if path == "/" then
      preloadUnder(w, "")
    else if path.endsWith("/") then
      preloadUnder(w, path)
    else
      workspaceFiles.preload((w, path))

  private def preloadUnder(w: LogId, folder: String): Unit = workspaceFiles.preload(
    (w, folder),
    k => k._1 == w && k._2.startsWith(folder)
  )

end CatalogRelations

object CatalogRelations:
  /** The key of the one row of the `horizon` relation */
  val horizonKey = "horizon"

  // How often a catalog notes its inline bytes ([[CatalogRelations.inlineBytesUpTo]])
  private val InlineMarkBytes = 64L * 1024

/**
  * Reads the catalog's state. The primitives are per-table lookups; [[files]] and [[columns]] add
  * what a clone inherits from its parent at `forkSeq`
  */
trait CatalogReader:
  /** The table named `name` in `schema` (`None`: the implicit `main`) */
  def tableId(schema: Option[LogId], name: String): Option[LogId]
  def table(id: LogId): Option[TableRow]

  /** The table named `name` in the implicit `main` schema */
  def tableId(name: String): Option[LogId] = tableId(None, name)

  /** The name of visible schema `id` */
  def schemaName(id: LogId): Option[String]

  /** Every visible schema, by id */
  def schemaRows: Seq[(LogId, String)]

  /** Whether a visible table or workspace is in schema `id` */
  def hasTables(id: LogId): Boolean

  /** Visible workspace `id` */
  def workspace(id: LogId): Option[WorkspaceRow]

  /** The workspace's entries at logical paths at or after `from`, in path order */
  def entries(id: LogId, from: String = ""): Iterator[(String, WorkspaceEntry)]

  /** The seq of the last put or delete at each path of the workspace at or after `from` */
  def pathChanges(id: LogId, from: String): Iterator[(String, Long)]

  /** The workspace's entry at `path` */
  def entry(id: LogId, path: String): Option[WorkspaceEntry]

  /** The workspace's entries under `folder` (ending in `/`; `""` for all), in path order */
  def entriesUnder(id: LogId, folder: String): Iterator[(String, WorkspaceEntry)]

  /** The seq of the last put or delete at `path` of the workspace */
  def pathChange(id: LogId, path: String): Option[Long]

  /** The seq of the last put or delete at each path under `folder` (`""` for all), in path order */
  def pathChangesUnder(id: LogId, folder: String): Iterator[(String, Long)]

  /** The seq of the newest merge into this branch, 0 for none */
  def lastMergeSeq: Long

  /** The columns of the table's own schema `version`, by column id */
  def ownColumns(id: LogId, version: Int): Seq[(Int, ColumnRow)]

  def change(id: LogId): Option[TableChange]

  /** The table's own files held in memory with an id at or after `from`, in id order */
  protected def heldFiles(id: LogId, from: FileId): Iterator[(FileId, PartitionRow)]

  /**
    * The table's own live files with an id at or after `from`, in id order, that aren't in a
    * partition set or covered by the root: those added after the root, and every delete file
    */
  def ownFiles(id: LogId, from: FileId = FileId.min): Iterator[(FileId, PartitionRow)] =
    // The rows before the root: adoption drops the rows of the files it covers after publishing it
    val rows = heldFiles(id, from)
    root.filter(_.columnar) match
      case Some(r) =>
        rows.filter((f, p) => p.isDelete || !r.covers(f))
      case None =>
        rows

  /** The table's own partition sets with a pointer id at or after `from`, in id order */
  def ownSets(id: LogId, from: LogId = LogId.min): Iterator[(LogId, PartitionSetRow)]

  def tombstoned(id: LogId, file: FileId): Boolean

  /** The last operation that retired every file of the table */
  def retiredAll(id: LogId): Option[LogId]

  /** The result of `read`, all of it against one adopted root */
  private[lstore] def stable[A](read: => A): A

  /** Whether the clone retired its inherited partition set `pointer` as a whole */
  def setRetired(id: LogId, pointer: LogId): Boolean

  /** Reads the rows of partition sets */
  def setSource: PartitionSetSource

  /** The root that holds the statistics of the files it covers, which replay keeps without them */
  def root: Option[CatalogRoot]

  /** The version this reader reads */
  def seq: Long

  // The root partition sets of table `id` that hold a file live at this version
  private def rootSets(r: CatalogRoot, id: LogId): Seq[(RootSet, RootSetIndex)] =
    for
      s <- r.tables.get(id).toSeq.flatMap(_.sets)
      i <- s.index
      if i.first.seq <= seq && (s.live || seq < r.seq && i.removedTo.exists(_ > seq))
    yield s -> i

  protected def rootSmallFiles(r: CatalogRoot, id: LogId): Long =
    rootSets(r, id).filter(_._1.live).map(_._2.small).sum

  // Whether a file of a root partition set that is live at the root's seq was retired after it
  private def retiredAfterRoot(id: LogId): FileId => Boolean =
    val all = retiredAll(id)
    f => all.exists(op => summon[Ordering[LogId]].lt(f.opId, op)) || tombstoned(id, f)

  /**
    * The live files of table `id` that root `r` covers and that can hold a row in `predicate`, in
    * id order: the files of its live sets, and for a read before the root's seq those of its
    * history sets, without the ones retired since. `ids` narrows the sets read to those that may
    * hold them
    */
  protected def coveredFiles(
      r: CatalogRoot,
      id: LogId,
      predicate: Seq[ColumnRange],
      ids: Option[Set[FileId]] = None
  ): Seq[(FileId, PartitionRow)] =
    val retired = retiredAfterRoot(id)
    val sets    =
      rootSets(r, id)
        .filter((s, i) =>
          CatalogSemantics.mayMatch(s.set.asDataFile, predicate) && ids.forall(_.exists(i.mayHold))
        )
        .map(_._1.set)
        .toIndexedSeq
    LogCatalog
      .parallelCalls(sets.size)(i =>
        setSource
          .rootRows(sets(i), predicate)
          .filter(f => f.visibleAt(seq) && ids.forall(_.contains(f.id)) && !retired(f.id))
          .map(f => f.id -> f.row)
      )
      .flatten
      .sortBy(_._1)

  /** The indexed file `f` of table `id`, when the root covers it and it is live */
  private def coveredFile(id: LogId, f: FileId): Option[IndexedFile] = root
    .filter(_.covers(f))
    .flatMap(r =>
      rootSets(r, id)
        .iterator
        .filter(_._2.mayHold(f))
        .flatMap((_, i) => setSource.index(i.segment).lookup(f))
        .find(_.visibleAt(seq))
    )
    .filterNot(_ => retiredAfterRoot(id)(f))

  /**
    * Whether the root covers a live data file of the table that was added after `base`, whose rows
    * don't all date from `base` or before, and whose root partition set may match `predicate`
    */
  def coveredMayMatch(id: LogId, base: Long, predicate: Seq[ColumnRange]): Option[FileId] = stable {
    val retired = retiredAfterRoot(id)
    root
      .toSeq
      .flatMap(rootSets(_, id))
      .iterator
      .filter((s, i) => i.last.seq > base && CatalogSemantics.mayMatch(s.set.asDataFile, predicate))
      .flatMap((_, i) => setSource.index(i.segment).files)
      .find(f =>
        f.id.seq > base && !f.since.exists(_ <= base) && f.visibleAt(seq) && !retired(f.id)
      )
      .map(_.id)
  }

  /** The seq the rows of the table's own live file `f` date from, None when it isn't its own */
  def sinceOf(id: LogId, f: FileId): Option[Long] = stable {
    ownFiles(id, f)
      .nextOption()
      .filter(_._1 == f)
      .map(_._2.sinceOf(f))
      .orElse(
        ownSets(id, f.opId).nextOption().filter(_._1 == f.opId).map(_._2.since.getOrElse(f.seq))
      )
      .orElse(coveredFile(id, f).map(_.dated))
  }

  /** The table's live data files whose rows date from before `at`, from the catalog only */
  def liveBefore(id: LogId, at: Long): Option[FileId] = stable(filesBefore(id, at).nextOption())

  /**
    * The ids of the table's live data and delete files, without reading partition sets, which may
    * have expired
    */
  def liveFileIds(id: LogId): Set[FileId] =
    stable(filesBefore(id, Long.MaxValue).toSet) ++ deleteFiles(id).map(_._1)

  /** Loads the file indexes [[liveBefore]] may read */
  def preloadBefore(id: LogId, at: Long): Unit = stable(filesBefore(id, at).foreach(_ => ()))

  private def filesBefore(id: LogId, at: Long): Iterator[FileId] =
    if table(id).isEmpty then
      Iterator.empty
    else
      val retired = retiredAfterRoot(id)
      val r       = root
      ownFiles(id).filter((f, p) => !p.isDelete && p.sinceOf(f) < at).map(_._1) ++
        largeSets(r, id)
          .iterator
          .filter((p, e) => e.since.getOrElse(p.seq) < at)
          .flatMap((p, e) => Iterator.range(0, e.set.count).map(FileId(p.seq, p.tx, p.ord, _)))
          .filterNot(tombstoned(id, _)) ++
        r.toSeq
          .flatMap(rootSets(_, id))
          .iterator
          .filter(_._2.oldest < at)
          .flatMap((_, i) => setSource.index(i.segment).files)
          .filter(f => f.dated < at && f.visibleAt(seq) && !retired(f.id))
          .map(_.id) ++
        parentOf(id)
          .iterator
          .flatMap((parent, view) => view.filesBefore(parent, at))
          .filterNot(inheritedRetired(id, _))

  /** An estimate of the table's live data files and their bytes, from the catalog only */
  def fileEstimate(id: LogId): (Long, Long) = stable {
    val r       = root
    val own     = ownFiles(id).map(_._2.file.storedBytes).toSeq
    val inSets  = largeSets(r, id).map(_._2.set.count.toLong).sum
    val covered =
      if retiredAll(id).exists(op => r.exists(_.seq < op.seq)) then
        Nil
      else
        r.toSeq.flatMap(rootSets(_, id))
    val (inherited, inheritedBytes) =
      parentOf(id)
        .filter(_ => retiredAll(id).isEmpty)
        .fold((0L, 0L))((parent, view) => view.fileEstimate(parent))
    (
      own.size + inSets + covered.map(_._1.set.count.toLong).sum + inherited,
      own.sum + inSets * CatalogApplier.retiredFileBytes + covered.map(_._2.bytes).sum +
        inheritedBytes
    )
  }

  /**
    * The bytes of the table's own file `f`, or an estimate when the catalog doesn't hold its size
    */
  def bytesOf(id: LogId, f: FileId): Long = stable {
    ownFiles(id, f)
      .nextOption()
      .filter(_._1 == f)
      .map(_._2.file.storedBytes)
      .orElse(
        root
          .filter(_.covers(f))
          .flatMap(rootSets(_, id).find(_._2.mayHold(f)))
          .map((s, i) => i.bytes / s.set.count.max(1))
      )
      .getOrElse(CatalogApplier.retiredFileBytes)
  }

  def snapshot(name: String): Option[SnapshotRow]

  /** Whether a named snapshot is at `seq` */
  def pinned(seq: Long): Boolean

  /**
    * Whether transaction `txId` is committed at or above the horizon; commits below it may be gone,
    * so every node decides retries alike
    */
  def committed(txId: String): Boolean

  /** The log's horizon: no read of a version below it may start, unless a snapshot is there */
  def horizon: Long

  /** Whether an operation may read the catalog as of `at`, by the horizon commit rule */
  def readable(at: Long): Boolean = at >= horizon || pinned(at)

  /** The catalog at an earlier, committed seq */
  def past(seq: Long): CatalogView

  /** The table named `name` of `schema` (`None`: `main`) with its id */
  def tableNamed(name: String, schema: Option[LogId] = None): Option[(LogId, TableRow)] = tableId(
    schema,
    name
  ).flatMap(id => table(id).map(id -> _))

  /** Columns of schema `version`, from the parent when a clone has no rows of its own for it */
  def columns(id: LogId, version: Int): Seq[(Int, ColumnRow)] =
    val own = ownColumns(id, version)
    if own.nonEmpty then
      own
    else
      table(id) match
        case Some(TableRow(_, _, _, Some(parent), Some(forkSeq), _, _, _)) =>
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
      case Some(TableRow(_, _, _, Some(parent), Some(forkSeq), _, _, _)) =>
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
        // Every file is retired: don't read the parent's
        if retiredAll(id).isDefined then
          Seq.empty
        else
          view.files(parent, predicate).filterNot((f, _) => inheritedRetired(id, f))
      )
      .getOrElse(Seq.empty)

  private def inheritedRetired(id: LogId, f: FileId): Boolean =
    retiredAll(id).isDefined || tombstoned(id, f) || setRetired(id, f.opId)

  // The table's own partition sets whose rows the root doesn't hold
  private def largeSets(r: Option[CatalogRoot], id: LogId): Seq[(LogId, PartitionSetRow)] =
    ownSets(id).filterNot((p, _) => r.exists(_.absorbs(id, p))).toSeq

  // The live files of the table's own partition sets that the root doesn't hold and that can hold a
  // row in `predicate`: sets whose merged statistics can't match are not read
  private def setFiles(
      r: Option[CatalogRoot],
      id: LogId,
      predicate: Seq[ColumnRange]
  ): Seq[(FileId, PartitionRow)] = largeSets(r, id)
    .filter((_, e) => CatalogSemantics.mayMatch(e.set.asDataFile, predicate))
    .flatMap { (ptr, e) =>
      setSource
        .rows(e, predicate)
        .map((n, p) => FileId(ptr.seq, ptr.tx, ptr.ord, n) -> p)
        .filterNot((f, _) => tombstoned(id, f))
        // A set a `RewriteFiles` added dates its files' rows, which delete files compare against
        .map((f, p) => f -> e.since.fold(p)(s => p.copy(since = Some(s))))
    }

  /**
    * Every live file of the table that can hold a row in `predicate` (all for an empty one),
    * inherited ones first, then the table's own in id order whether inline or in a partition set.
    * Pruning is this query: partition sets by their merged statistics, then their rows and the
    * inline ones by [[CatalogSemantics.mayMatch]]
    */
  def files(id: LogId, predicate: Seq[ColumnRange] = Nil): Seq[(FileId, PartitionRow)] =
    if table(id).isEmpty then
      Seq.empty
    else
      val own = stable {
        val r    = root
        val rows =
          ownFiles(id)
            .filter((_, p) => !p.isDelete && CatalogSemantics.mayMatch(p.file, predicate))
            .toSeq
        val covered = r.toSeq.flatMap(coveredFiles(_, id, predicate))
        val held    = setFiles(r, id, predicate)
        if held.isEmpty then
          // Every file the root covers was added before the others
          covered ++ rows
        else
          (covered ++ rows ++ held).sortBy(_._1)
      }
      inheritedFiles(id, predicate) ++ own

  /**
    * The live files of table `id` that were added on this branch after the latest root, in no
    * order, without reading what the root covers
    */
  def filesAfterRoot(id: LogId): Seq[(FileId, PartitionRow)] =
    if table(id).isEmpty then
      Seq.empty
    else
      stable {
        ownFiles(id).filter((_, p) => !p.isDelete).toSeq ++ setFiles(root, id, Nil)
      }

  /** The live files of the table among `ids`, reading only the partition sets that hold them */
  def filesOf(id: LogId, ids: Set[FileId]): Seq[(FileId, PartitionRow)] =
    if ids.isEmpty || table(id).isEmpty then
      Seq.empty
    else
      val ops = ids.map(_.opId)
      val own = stable {
        val r = root
        r.toSeq.flatMap(coveredFiles(_, id, Nil, Some(ids))) ++
          ownFiles(id).filter((f, p) => !p.isDelete && ids.contains(f)) ++
          largeSets(r, id)
            .filter((p, _) => ops.contains(p))
            .flatMap((p, e) =>
              setSource
                .rows(e, Nil)
                .map((n, row) => FileId(p.seq, p.tx, p.ord, n) -> row)
                .filter((f, _) => ids.contains(f) && !tombstoned(id, f))
            )
      }
      own ++
        parentOf(id)
          .toSeq
          .flatMap((parent, view) =>
            view.filesOf(parent, ids.filterNot(f => own.exists(_._1 == f)))
          )
          .filterNot((f, _) => inheritedRetired(id, f))

  /**
    * The table's live delete files, inherited ones first, then its own in id order. Their rows keep
    * their statistics: a root never holds them
    */
  def deleteFiles(id: LogId): Seq[(FileId, PartitionRow)] =
    if table(id).isEmpty then
      Seq.empty
    else
      val inherited = parentOf(id)
        .map((parent, view) =>
          view.deleteFiles(parent).filterNot((f, _) => inheritedRetired(id, f))
        )
        .getOrElse(Seq.empty)
      inherited ++ ownFiles(id).filter(_._2.isDelete)

  /** How file `f` is live in the table, read from the catalog only; None when it isn't live */
  def liveFile(id: LogId, f: FileId): Option[FileHold] = stable {
    if ownFiles(id, f).nextOption().exists(_._1 == f) then
      Some(FileHold.Inline)
    else if tombstoned(id, f) then
      None
    else if ownSets(id, f.opId)
        .nextOption()
        .exists((p, e) =>
          p == f.opId && f.n >= 0 && f.n < e.set.count && !root.exists(_.absorbs(id, p))
        )
    then
      Some(FileHold.InSet)
    else if coveredFile(id, f).isDefined then
      Some(FileHold.Covered)
    else
      parentOf(id).flatMap((parent, view) =>
        Option.when(!inheritedRetired(id, f) && view.liveFile(parent, f).isDefined)(
          FileHold.Inherited
        )
      )
  }

  /** The partition sets of the table, inherited ones included */
  def liveSets(id: LogId): Seq[LogId] =
    parentOf(id)
      .filter(_ => retiredAll(id).isEmpty)
      .toSeq
      .flatMap((parent, view) => view.liveSets(parent).filterNot(setRetired(id, _))) ++
      ownSets(id).map(_._1)

end CatalogReader

/**
  * The catalog as of `seq`. Reads take no lock and see nothing committed after `seq`; `seq` must
  * not be ahead of the catalog's applied seq.
  */
class CatalogView(
    relations: CatalogRelations,
    val seq: Long,
    override val setSource: PartitionSetSource
) extends CatalogReader:
  def this(relations: CatalogRelations, seq: Long) = this(relations, seq, relations.setSource)

  override def tableId(schema: Option[LogId], name: String): Option[LogId] = relations
    .names
    .at(seq)
    .lookup((schema, name))

  override def table(id: LogId): Option[TableRow] = relations.tables.at(seq).lookup(id)

  override def schemaName(id: LogId): Option[String] = relations.schemas.at(seq).lookup(id)
  override def schemaRows: Seq[(LogId, String)]      = relations.schemas.at(seq).scan().toSeq
  override def hasTables(id: LogId): Boolean         =
    tables.exists(_._2.schema.contains(id)) || workspaces.exists(_._2.schema.contains(id))

  override def workspace(id: LogId): Option[WorkspaceRow] = relations.workspaces.at(seq).lookup(id)

  override def entries(id: LogId, from: String): Iterator[(String, WorkspaceEntry)] = relations
    .workspaceFiles
    .at(seq)
    .scanWhile((id, from))(_._1 == id)
    .map((k, e) => k._2 -> e)

  override def pathChanges(id: LogId, from: String): Iterator[(String, Long)] = relations
    .pathChanges
    .at(seq)
    .scanWhile((id, from))(_._1 == id)
    .map((k, s) => k._2 -> s)

  override def entry(id: LogId, path: String): Option[WorkspaceEntry] = relations
    .workspaceFiles
    .at(seq)
    .lookup((id, path))

  override def entriesUnder(id: LogId, folder: String): Iterator[(String, WorkspaceEntry)] =
    relations
      .workspaceFiles
      .at(seq)
      .scanWhile((id, folder))(k => k._1 == id && k._2.startsWith(folder))
      .map((k, e) => k._2 -> e)

  override def pathChange(id: LogId, path: String): Option[Long] = relations
    .pathChanges
    .at(seq)
    .lookup((id, path))

  override def pathChangesUnder(id: LogId, folder: String): Iterator[(String, Long)] = relations
    .pathChanges
    .at(seq)
    .scanWhile((id, folder))(k => k._1 == id && k._2.startsWith(folder))
    .map((k, s) => k._2 -> s)

  /**
    * The seqs after `from`, up to this view's, at which a put or delete changed the entry at `path`
    * of workspace `id`, or one under it when `path` is a folder (`""`: every path)
    */
  def pathChangeSeqs(id: LogId, path: String, from: Long): SortedSet[Long] =
    val folder =
      if path.isEmpty then
        ""
      else
        s"${path}/"
    SortedSet.from(
      relations
        .pathChanges
        .entriesWhile((id, path))(k => k._1 == id && k._2.startsWith(path))
        .filter((k, _) => k._2 == path || k._2.startsWith(folder))
        .flatMap(_._2.iterator.map(_.addedSeq).filter(s => s > from && s <= seq))
    )

  /** Every merge, oldest first */
  def merges: Iterator[(LogId, MergeRow)] = relations.merges.at(seq).scan()

  override def lastMergeSeq: Long = relations.merges.lastAt(seq).fold(0L)(_._1.seq)

  /** `system.workspaces` */
  def workspaces: Iterator[(LogId, WorkspaceRow)] = relations.workspaces.at(seq).scan()

  /** `system.workspace_files` */
  def workspaceFiles: Iterator[((LogId, String), WorkspaceEntry)] = relations
    .workspaceFiles
    .at(seq)
    .scan()

  override def ownColumns(id: LogId, version: Int): Seq[(Int, ColumnRow)] =
    relations
      .columns
      .at(seq)
      .scanFrom((id, version, Int.MinValue))
      .takeWhile((k, _) => k._1 == id && k._2 == version)
      .map((k, c) => k._3 -> c)
      .toSeq

  override def change(id: LogId): Option[TableChange] = relations.changesAt(Seq(id), seq).get(id)

  /** Every version up to this one that changed table or workspace `id` */
  def changeSeqs(id: LogId): Set[Long] = relations.changeSeqs(id).filter(_ <= seq)

  /** [[change]] of each of `ids` */
  def changes(ids: Seq[LogId]): Map[LogId, TableChange] = relations.changesAt(ids, seq)

  protected override def heldFiles(id: LogId, from: FileId): Iterator[(FileId, PartitionRow)] =
    relations
      .partitions
      .at(seq)
      .scanFrom((id, from))
      .takeWhile((k, _) => k._1 == id)
      .map((k, p) => k._2 -> p)

  override def ownSets(id: LogId, from: LogId): Iterator[(LogId, PartitionSetRow)] = relations
    .partitionSets
    .at(seq)
    .scanFrom((id, from))
    .takeWhile((k, _) => k._1 == id)
    .map((k, e) => k._2 -> e)

  override def tombstoned(id: LogId, file: FileId): Boolean =
    relations.tombstones.at(seq).lookup((id, file)).isDefined

  override def retiredAll(id: LogId): Option[LogId] = relations.retiredAll.at(seq).lookup(id)

  private[lstore] override def stable[A](read: => A): A = relations.stable(read)

  override def setRetired(id: LogId, pointer: LogId): Boolean =
    relations.setTombstones.at(seq).lookup((id, pointer)).isDefined

  override def root: Option[CatalogRoot] = relations.root

  override def snapshot(name: String): Option[SnapshotRow] = relations
    .snapshots
    .at(seq)
    .lookup(name)

  override def committed(txId: String): Boolean = commit(txId).exists(_.seq >= horizon)

  override def pinned(at: Long): Boolean = snapshots.exists(_._2.seq == at)

  override def horizon: Long = relations
    .horizons
    .at(seq)
    .lookup(CatalogRelations.horizonKey)
    .getOrElse(0L)

  /**
    * At least how many of the table's own files a rewrite would merge ([[RootSetIndex.small]]),
    * from the catalog only: every covered file retired after the root counts as one of them
    */
  def smallFiles(id: LogId): Long = stable {
    val held = ownFiles(id).count((_, p) =>
      !p.isDelete && !p.file.isExternal && p.file.bytes < RewriteOptions.DefaultSmallBytes
    )
    val r       = root.filter(_.columnar)
    val covered =
      r.filter(r => !retiredAll(id).exists(_.seq > r.seq)).fold(0L)(rootSmallFiles(_, id))
    val retired =
      r.fold(0)(r =>
        relations
          .tombstones
          .at(seq)
          .scanWhile((id, FileId.min))(_._1 == id)
          .count((k, _) => relations.foldsRemoval(r, id, k._2))
      )
    held + (covered - retired).max(0L)
  }

  /** The `system.commits` row of transaction `txId` */
  def commit(txId: String): Option[CommitRow] = stable(
    relations
      .commits
      .at(seq)
      .lookup(txId)
      .orElse(
        // A transaction committed again below the horizon is in a later chunk too
        commitChunks
          .reverseIterator
          .filter(_.mayHold(txId))
          .flatMap(c => setSource.commitRow(c, txId, seq))
          .nextOption()
      )
  )

  private def commitChunks: Seq[CommitChunk] = root
    .filter(_.columnar)
    .toSeq
    .flatMap(_.state.commits)
    .filter(_.from < seq)

  override def past(s: Long): CatalogView = CatalogView(relations, s, setSource)

  /** `system.tables`: every visible table */
  def tables: Iterator[(LogId, TableRow)] = relations.tables.at(seq).scan()

  /** `system.columns`: every column of every schema version, by (table, version, column id) */
  def allColumns: Iterator[((LogId, Int, Int), ColumnRow)] = relations.columns.at(seq).scan()

  /**
    * `system.partitions`: every live file of a table's own, inline or in a partition set, including
    * files of dropped tables
    */
  def partitions: Iterator[((LogId, FileId), PartitionRow)] = stable {
    val r    = root.filter(_.columnar)
    val held = relations
      .partitions
      .at(seq)
      .scan()
      .filter { case ((_, f), p) =>
        p.isDelete || !r.exists(_.covers(f))
      }
    val covered = r
      .toSeq
      .flatMap(r =>
        r.tables.keys.toSeq.flatMap(t => coveredFiles(r, t, Nil).map((f, p) => (t, f) -> p))
      )
    // The files of the partition sets the root holds are listed with the other partition sets'
    val (absorbed, inline) = covered.partition { case ((t, f), _) =>
      r.exists(_.absorbs(t, f.opId))
    }
    val large = sets
      .filterNot { case ((t, ptr), _) =>
        r.exists(_.absorbs(t, ptr))
      }
      .toSeq
      .flatMap { case ((t, ptr), e) =>
        setSource
          .rows(e, Nil)
          .map((n, p) => (t, FileId(ptr.seq, ptr.tx, ptr.ord, n)) -> p.copy(since = e.since))
          .filterNot { case ((t, f), _) =>
            tombstoned(t, f)
          }
      }
    ((held ++ inline).toSeq.sortBy(_._1) ++ (absorbed ++ large).sortBy(_._1)).iterator
  }

  /**
    * `system.partition_sets`: every partition set of a table's own, including those of dropped
    * tables
    */
  def sets: Iterator[((LogId, LogId), PartitionSetRow)] = relations.partitionSets.at(seq).scan()

  /** `system.snapshots` */
  def snapshots: Iterator[(String, SnapshotRow)] = relations.snapshots.at(seq).scan()

  /** `system.commits` */
  def commits: Iterator[(String, CommitRow)] = stable {
    val last = mutable.TreeMap.empty[String, CommitRow]
    commitChunks
      .iterator
      .flatMap(setSource.chunkRows(_).commits)
      .filter(_._2.seq <= seq)
      .foreach(last += _)
    relations.commits.at(seq).scan().foreach(last += _)
    last.iterator
  }

  /** The `system.commits` rows of version `at` */
  def commitsAt(at: Long): Seq[CommitRow] = stable {
    val tail = relations.commits.at(seq).scan().map(_._2).filter(_.seq == at).toSeq
    if tail.nonEmpty then
      tail
    else
      commitChunks
        .filter(c => c.from < at && at <= c.to)
        .flatMap(setSource.chunkRows(_).commits)
        .map(_._2)
        .filter(_.seq == at)
  }

end CatalogView
