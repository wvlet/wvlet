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

  /** The rows of a root partition set that can hold a row in `predicate`, by file id */
  def rootRows(set: PartitionSet, predicate: Seq[ColumnRange]): IndexedSeq[(FileId, PartitionRow)]

object PartitionSetSource:
  /** For a catalog that has no partition sets to read */
  val none: PartitionSetSource =
    new PartitionSetSource:
      override def rows(e: PartitionSetRow, p: Seq[ColumnRange]): IndexedSeq[(Int, PartitionRow)] =
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(s"No source to read partition set ${e.set.path}")

      override def rootRows(
          set: PartitionSet,
          p: Seq[ColumnRange]
      ): IndexedSeq[(FileId, PartitionRow)] =
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(s"No source to read root partition set ${set.path}")

/**
  * How a live file is held: an inline row, a row of an own partition set, or inherited from a
  * parent
  */
enum FileHold:
  case Inline,
    InSet,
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
  // Removal rows: inherited files a clone retired and files of the table's own partition sets
  val tombstones = LogRelation[(LogId, FileId), Boolean]("tombstones")
  // Partition sets a clone inherited and retired as a whole
  val setTombstones = LogRelation[(LogId, LogId), Boolean]("partition_set_tombstones")
  val changes       = LogRelation[LogId, TableChange]("changes")
  val snapshots     = LogRelation[String, SnapshotRow]("system.snapshots")
  val commits       = LogRelation[String, CommitRow]("system.commits")
  val schemas       = LogRelation[LogId, String]("system.schemas")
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

  private[lstore] def addInlineBytes(n: Long): Unit = tailBytes += n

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

  /**
    * Makes `r` the root, then drops the inline statistics of the files it covers. A reader that
    * sees a dropped one therefore sees the root. `covered`: the [[inlineBytes]] when `r.seq` was
    * the latest applied seq. Call while no batch is applied
    */
  private[lstore] def adopt(r: CatalogRoot, covered: Long): Unit =
    // Orphan removal keeps only the adopted root's chunks
    val named = r.state.segments.map(_.path).toSet
    workspaceFiles.unloadedRanges.filterNot(u => named(u.source)).foreach(_.load())
    adopted = Some(r)
    tailBytes = (tailBytes - covered).max(0L)
    partitions.replaceRows((k, p) =>
      Option.when(r.covers(k._2) && p.file.stats.nonEmpty && !p.isDelete)(p.withoutStats)
    )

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

  /** The table's own live files with an id at or after `from`, in id order */
  def ownFiles(id: LogId, from: FileId = FileId.min): Iterator[(FileId, PartitionRow)]

  /** The table's own partition sets with a pointer id at or after `from`, in id order */
  def ownSets(id: LogId, from: LogId = LogId.min): Iterator[(LogId, PartitionSetRow)]

  def tombstoned(id: LogId, file: FileId): Boolean

  /** Whether the clone retired its inherited partition set `pointer` as a whole */
  def setRetired(id: LogId, pointer: LogId): Boolean

  /** Reads the rows of partition sets */
  def setSource: PartitionSetSource

  /** The root that holds the statistics of the files it covers, which replay keeps without them */
  def root: Option[CatalogRoot]

  /** The version this reader reads */
  def seq: Long

  /**
    * The rows of table `id`'s root partition sets that can hold a row in `predicate`, by file id:
    * the live sets, and the history sets for a read before the root's seq
    */
  def rootFiles(r: CatalogRoot, id: LogId, predicate: Seq[ColumnRange]): Map[FileId, PartitionRow] =
    r.tables
      .get(id)
      .toSeq
      .flatMap(_.sets)
      .filter(s =>
        (s.live || seq < r.seq) && CatalogSemantics.mayMatch(s.set.asDataFile, predicate)
      )
      .flatMap(s => setSource.rootRows(s.set, predicate))
      .toMap

  /**
    * Inline rows with their statistics, taken from the root for files it covers, that can hold a
    * row in `predicate`
    */
  private def withStats(
      rows: Seq[(FileId, PartitionRow)],
      predicate: Seq[ColumnRange],
      rr: RootRows
  ): Seq[(FileId, PartitionRow)] = rows.flatMap { (f, p) =>
    if rr.root.exists(_.covers(f)) then
      rr.rows.get(f) match
        case Some(q) =>
          Some(f -> p.copy(file = q.file))
        case None =>
          // The root holds every covered file, so a missing one can't match
          Option.when(predicate.isEmpty)(f -> p)
    else
      Option.when(CatalogSemantics.mayMatch(p.file, predicate))(f -> p)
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
        view
          .files(parent, predicate)
          .filterNot((f, _) => tombstoned(id, f) || setRetired(id, f.opId))
      )
      .getOrElse(Seq.empty)

  /**
    * The live files of the table's own partition sets that can hold a row in `predicate`: partition
    * sets whose merged statistics can't match are not read
    */
  def setFiles(id: LogId, predicate: Seq[ColumnRange] = Nil): Seq[(FileId, PartitionRow)] =
    setFiles(id, predicate, RootRows(this, id, predicate))

  private def setFiles(
      id: LogId,
      predicate: Seq[ColumnRange],
      rr: RootRows
  ): Seq[(FileId, PartitionRow)] =
    val sets =
      ownSets(id).filter((_, e) => CatalogSemantics.mayMatch(e.set.asDataFile, predicate)).toSeq
    sets.flatMap { (ptr, e) =>
      val rows =
        if rr.root.exists(_.absorbs(id, ptr)) then
          // The root holds the rows of a small partition set
          rr.byPointer.getOrElse(ptr, Nil).filter(_._1.n < e.set.count)
        else
          setSource.rows(e, predicate).map((n, p) => FileId(ptr.seq, ptr.tx, ptr.ord, n) -> p)
      // A set a `RewriteFiles` added dates its files' rows, which delete files compare against
      rows
        .filterNot((f, _) => tombstoned(id, f))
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
      val rows = ownFiles(id).filterNot(_._2.isDelete).toSeq
      // Read the root after the rows: a row without statistics implies its root is adopted
      val rr      = RootRows(this, id, predicate)
      val inlined = withStats(rows, predicate, rr)
      val held    = setFiles(id, predicate, rr)
      val own     =
        if held.isEmpty then
          inlined
        else
          (inlined ++ held).sortBy(_._1)
      inheritedFiles(id, predicate) ++ own

  /**
    * The table's live delete files, inherited ones first, then its own in id order. Their rows keep
    * their statistics: a root never holds them
    */
  def deleteFiles(id: LogId): Seq[(FileId, PartitionRow)] =
    if table(id).isEmpty then
      Seq.empty
    else
      val inherited = parentOf(id)
        .map((parent, view) => view.deleteFiles(parent).filterNot((f, _) => tombstoned(id, f)))
        .getOrElse(Seq.empty)
      inherited ++ ownFiles(id).filter(_._2.isDelete)

  /** How file `f` is live in the table, read from the catalog only; None when it isn't live */
  def liveFile(id: LogId, f: FileId): Option[FileHold] =
    if ownFiles(id, f).nextOption().exists(_._1 == f) then
      Some(FileHold.Inline)
    else if tombstoned(id, f) then
      None
    else if ownSets(id, f.opId)
        .nextOption()
        .exists((p, e) => p == f.opId && f.n >= 0 && f.n < e.set.count)
    then
      Some(FileHold.InSet)
    else
      parentOf(id).flatMap((parent, view) =>
        Option.when(!setRetired(id, f.opId) && view.liveFile(parent, f).isDefined)(
          FileHold.Inherited
        )
      )

  /**
    * The inline files and partition sets of the table, inherited ones included, read from the
    * catalog only: what retiring all files retires
    */
  def liveItems(id: LogId): (Seq[FileId], Seq[LogId]) =
    val (files, pointers) = inheritedItems(id)
    (files ++ ownFiles(id).map(_._1), pointers ++ ownSets(id).map(_._1))

  /** The inline files and partition sets a clone inherits and hasn't retired */
  def inheritedItems(id: LogId): (Seq[FileId], Seq[LogId]) = parentOf(id)
    .map { (parent, view) =>
      val (files, pointers) = view.liveItems(parent)
      (files.filterNot(tombstoned(id, _)), pointers.filterNot(setRetired(id, _)))
    }
    .getOrElse((Nil, Nil))

end CatalogReader

/** The root a read uses, and its rows of one table, decoded at most once per read */
private class RootRows(reader: CatalogReader, id: LogId, predicate: Seq[ColumnRange]):
  val root: Option[CatalogRoot] = reader.root

  lazy val rows: Map[FileId, PartitionRow] = root
    .map(reader.rootFiles(_, id, predicate))
    .getOrElse(Map.empty)

  /** The rows of each absorbed partition set, by pointer id, in file id order */
  lazy val byPointer: Map[LogId, Seq[(FileId, PartitionRow)]] = rows
    .toSeq
    .groupBy(_._1.opId)
    .map((k, v) => k -> v.sortBy(_._1))

/**
  * The catalog as of `seq`. Reads take no lock and see nothing committed after `seq`; `seq` must
  * not be ahead of the catalog's applied seq.
  */
class CatalogView(relations: CatalogRelations, val seq: Long) extends CatalogReader:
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

  override def change(id: LogId): Option[TableChange] = relations.changes.at(seq).lookup(id)

  override def ownFiles(id: LogId, from: FileId): Iterator[(FileId, PartitionRow)] = relations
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

  override def setRetired(id: LogId, pointer: LogId): Boolean =
    relations.setTombstones.at(seq).lookup((id, pointer)).isDefined

  override def setSource: PartitionSetSource = relations.setSource
  override def root: Option[CatalogRoot]     = relations.root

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

  /** The `system.commits` row of transaction `txId` */
  def commit(txId: String): Option[CommitRow] = relations.commits.at(seq).lookup(txId)
  override def past(s: Long): CatalogView     = CatalogView(relations, s)

  /** `system.tables`: every visible table */
  def tables: Iterator[(LogId, TableRow)] = relations.tables.at(seq).scan()

  /** `system.columns`: every column of every schema version, by (table, version, column id) */
  def allColumns: Iterator[((LogId, Int, Int), ColumnRow)] = relations.columns.at(seq).scan()

  /**
    * `system.partitions`: every live file of a table's own, inline or in a partition set, including
    * files of dropped tables
    */
  def partitions: Iterator[((LogId, FileId), PartitionRow)] =
    val inline = relations.partitions.at(seq).scan()
    // Read the root after the rows: a row without statistics implies its root is adopted
    val r      = root
    val byFile = mutable.HashMap.empty[LogId, Map[FileId, PartitionRow]]
    inline.map { case ((t, f), p) =>
      r.filter(_.covers(f)) match
        case Some(r) =>
          val q = byFile.getOrElseUpdate(t, rootFiles(r, t, Nil)).get(f)
          (t, f) -> q.fold(p)(q => p.copy(file = q.file))
        case None =>
          (t, f) -> p
    } ++
      sets.flatMap { case ((t, ptr), e) =>
        setSource
          .rows(e, Nil)
          .iterator
          .map((n, p) => (t, FileId(ptr.seq, ptr.tx, ptr.ord, n)) -> p)
          .filterNot { case ((t, f), _) =>
            tombstoned(t, f)
          }
      }

  /**
    * `system.partition_sets`: every partition set of a table's own, including those of dropped
    * tables
    */
  def sets: Iterator[((LogId, LogId), PartitionSetRow)] = relations.partitionSets.at(seq).scan()

  /** `system.snapshots` */
  def snapshots: Iterator[(String, SnapshotRow)] = relations.snapshots.at(seq).scan()

  /** `system.commits` */
  def commits: Iterator[(String, CommitRow)] = relations.commits.at(seq).scan()

end CatalogView
