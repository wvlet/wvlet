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

import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.lstore.CatalogExpiry.Ref

import scala.collection.immutable.TreeSet
import scala.collection.mutable

/** A branch as an expiry pass sees it: its versions up to `head`, retained from `floor` on */
private[lstore] case class ExpiryBranch(
    catalog: LogCatalog,
    floor: BranchFloor,
    head: Long,
    expired: ExpiredSets
)

private[lstore] object ExpiryBranch:
  def apply(catalog: LogCatalog, floor: BranchFloor, head: Long): ExpiryBranch = ExpiryBranch(
    catalog,
    floor,
    head,
    ExpiredSets(catalog)
  )

/**
  * Finds what an expiry pass deletes without reading every partition set
  * (`WvletFormal/LogCatalog/ExpirySkip.lean`). A set is left unread when the catalog in memory
  * shows that a retained version of its own table reads every file in it. A file has one path, but
  * a path may have two files: `restore table` adds a table's old files again, in the transaction
  * that retires all of its files. So before a file goes, the sets that may name its path again are
  * read too: those another branch lists the file in, and those of its table's clones and ancestors
  * that hold files such a transaction added after it, or, when one added the file itself, older
  * files. A root forgets a dropped table once the horizon passes its drop, and with it whose clone
  * the table was, but keeps listing its files: one that a restore added may be any table's
  * (`forgotten_restored`).
  *
  * A partition set a root absorbed may also name files a root under a horizon left out. They were
  * deleted before the horizon passed them, unless an Iceberg export held them: with `readAbsorbed`,
  * such sets are read to find them. The same holds for the sets of a table the root forgot, which
  * only name files that were deleted before (`forgotten_unread`)
  */
private[lstore] class ExpiryScope(
    branches: IndexedSeq[ExpiryBranch],
    pass: PassPartitionSets,
    readAbsorbed: Boolean = true
):
  import ExpiryScope.*

  private val fileOrder = summon[Ordering[FileId]]
  private val opOrder   = summon[Ordering[LogId]]

  /**
    * The files and partition sets, by path, that the logs reference and no retained version reads:
    * those `pinned` doesn't name, and the paths of those it does
    */
  def gone(pinned: Set[String]): (Map[String, Ref], Set[String]) =
    var result = Option.empty[(Map[String, Ref], Set[String])]
    while result.isEmpty do
      // A root adopted meanwhile lists the files in other sets: start over
      val roots = branches.map(_.catalog.relations.root)
      val found = round(pinned)
      if branches.map(_.catalog.relations.root).zip(roots).forall((a, b) => sameRoot(a, b)) then
        result = Some(found)
    result.get

  private def sameRoot(a: Option[CatalogRoot], b: Option[CatalogRoot]): Boolean =
    a.zip(b).forall(_ eq _) && a.isDefined == b.isDefined

  private def round(pinned: Set[String]): (Map[String, Ref], Set[String]) =
    val done = settledSets
    // The sets left unread. A root before format 3 holds only statistics: read all then
    var unread =
      if branches.forall(_.catalog.relations.root.forall(_.columnar)) then
        val (kept, others) = branches
          .indices
          .flatMap(listedSets)
          .filterNot(s => done.contains(s._1.path))
          .partition(_._2)
        // Branches share the sets they inherit, and a set one keeps may be expired in another
        val needed = others.map(_._1.path).toSet
        kept.map(_._1).filterNot(s => needed.contains(s.path))
      else
        IndexedSeq.empty[ListedSet]
    var result = Option.empty[(Map[String, Ref], Set[String])]
    while result.isEmpty do
      val skipped = unread.map(_.path).toSet ++ done
      val source  = pass.without(skipped)
      val refs    = branches
        .map(b => CatalogExpiry.referenced(b.catalog, b.head, pass, skipped))
        .reduce(_ ++ _)
      val keep =
        branches
          .flatMap(b =>
            try
              CatalogExpiry.kept(b.catalog, b.floor, b.head, Some(source.leavingOut(b.expired)))
            catch
              case e: WvletLangException if b.catalog.branchInfo.isDefined =>
                throw e
                  .statusCode
                  .newException(s"Branch ${b.catalog.branch} can't be read: ${e.getMessage}", e)
          )
          .toSet
      val (held, gone) = refs
        .filterNot((p, _) => keep.contains(p))
        .partition((p, _) => pinned.contains(p))
      val more =
        if unread.isEmpty || gone.isEmpty then
          Set.empty[String]
        else
          mayName(unread, goneFiles(gone, source))
      if more.isEmpty then
        result = Some((gone, held.keySet))
      else
        unread = unread.filterNot(s => more.contains(s.path))
    end while
    result.get

  end round

  // The root partition sets of tables that every branch listing them forgot. A root forgets a table
  // once the horizon passes its drop, which a pass commits after it deleted the table's files
  private def settledSets: Set[String] =
    if readAbsorbed then
      Set.empty
    else
      val (forgotten, known) = branches
        .flatMap { b =>
          val relations = b.catalog.relations
          relations
            .root
            .filter(_.columnar)
            .toSeq
            .flatMap(_.tables)
            .map((t, tr) => (relations.tables.versions(t).isEmpty, tr.sets.map(_.set.path)))
        }
        .partition(_._1)
      forgotten.flatMap(_._2).toSet -- known.flatMap(_._2)

  // The sets branch `i` lists, and whether a retained version of the set's own table surely reads
  // every file in it
  private def listedSets(i: Int): Seq[(ListedSet, Boolean)] =
    val b         = branches(i)
    val relations = b.catalog.relations
    val pins      = b.catalog.at(b.head).snapshots.map(_._2).toSeq
    val views     = mutable.Map.empty[LogId, Seq[Long]]
    // Whether a read at a retained version sees every file of `s`, none removed before `removedFrom`
    def isKept(s: ListedSet, removedFrom: Long): Boolean =
      val floor = b.floor.of(s.table).min(b.head)
      views
        .getOrElseUpdate(s.table, viewsOf(relations, s.table, floor, b.head, pins))
        .exists { at =>
          // Files added after the floor are kept anyway
          removedFrom > at &&
          (at >= floor || s.last.seq <= at) && !removedBy(relations, s.table, s.first, s.last, at)
        }
    val root   = relations.root
    val pruned = readAbsorbed && b.catalog.latest.horizon > 0
    val own    =
      for
        ((t, p), vs) <- relations.partitionSets.entries.toSeq
        v            <- vs
        if v.addedSeq <= b.head
      yield
        val s = ListedSet(i, t, fileOf(p, 0), fileOf(p, Int.MaxValue), v.row.set.path)
        s -> (!(pruned && root.exists(_.absorbs(t, p))) && isKept(s, v.removedSeq))
    val inRoot =
      for
        (t, tr) <- root.toSeq.flatMap(_.tables)
        s       <- tr.sets
        x       <- s.index
      yield
        val removedFrom =
          if s.live then
            Some(Long.MaxValue)
          else
            x.removedFrom
        val set = ListedSet(i, t, x.first, x.last, s.set.path)
        set -> removedFrom.exists(isKept(set, _))
    own ++ inRoot

  end listedSets

  // Retained versions that read table `t`: the floor or the first one after it that has the table,
  // and those of snapshots
  private def viewsOf(
      relations: CatalogRelations,
      t: LogId,
      floor: Long,
      head: Long,
      pins: Seq[SnapshotRow]
  ): Seq[Long] =
    val versions          = relations.tables.versions(t)
    def visible(at: Long) = versions.exists(v => v.addedSeq <= at && at < v.removedSeq)
    val first             =
      if visible(floor) then
        Some(floor)
      else
        versions.map(_.addedSeq).filter(s => s > floor && s <= head).minOption
    first.toSeq ++ pins.filter(s => s.table.forall(_ == t) && visible(s.seq)).map(_.seq)

  // Whether an operation up to version `at` removed a file of table `t` between `first` and `last`
  private def removedBy(
      relations: CatalogRelations,
      t: LogId,
      first: FileId,
      last: FileId,
      at: Long
  ): Boolean =
    relations
      .retiredAll
      .versions(t)
      .exists(v => v.addedSeq <= at && opOrder.gt(v.row, first.opId)) ||
      relations
        .tombstones
        .entriesFrom((t, first))
        .takeWhile { case ((id, f), _) =>
          id == t && fileOrder.lteq(f, last)
        }
        .exists(_._2.exists(_.addedSeq <= at))

  // Every listed file whose path is in `gone`
  private def goneFiles(gone: Map[String, Ref], source: PartitionSetSource): Seq[GoneFile] =
    branches
      .indices
      .flatMap { i =>
        val b     = branches(i)
        val files = mutable.ArrayBuffer.empty[GoneFile]
        b.catalog
          .relations
          .foreachFile(source = source)((t, f, v) =>
            if gone.contains(v.row.file.path) then
              files += GoneFile(i, t, f, v.row.file.path, true)
          )
        b.catalog
          .relations
          .partitionSets
          .entries
          .foreach { case ((t, p), vs) =>
            vs.filter(v => v.addedSeq <= b.head && pass.hasSet(v.row.set.path))
              .foreach(v =>
                source
                  .listRows(v.row)
                  .foreach((n, r) =>
                    if gone.contains(r.file.path) then
                      files += GoneFile(i, t, fileOf(p, n), r.file.path, false)
                  )
              )
          }
        files
      }

  // The paths of the sets in `unread` that may name the path of one of `files`
  private def mayName(unread: Seq[ListedSet], files: Seq[GoneFile]): Set[String] =
    val relations = branches.map(_.catalog.relations)
    val family    = families(relations)
    // The operations that retired all files of each table, on any branch
    val marks = mutable.Map.empty[LogId, Set[LogId]]
    relations.foreach(
      _.retiredAll
        .entries
        .foreach((t, vs) => marks(t) = marks.getOrElse(t, Set.empty) ++ vs.map(_.row))
    )
    def readded(t: LogId, f: FileId) = marks
      .getOrElse(t, Set.empty)
      .exists(m => m.seq == f.seq && m.tx == f.tx && m.ord < f.op)
    val byFamily = files.groupBy(g => family(g.table))
    val oldest   = byFamily.map((k, gs) => k -> gs.map(_.file).min)
    val restored = byFamily.flatMap((k, gs) =>
      gs.filter(g => readded(g.table, g.file)).map(_.file).maxOption.map(k -> _)
    )
    // Another branch may have given the id of a forgotten table to a table of its own
    val forgotten = files.filter(g => relations(g.branch).tables.versions(g.table).isEmpty)
    // Roots list them for good, also after a pass deleted them
    val stray         = stored(forgotten.filter(g => readded(g.table, g.file)))
    val oldestStray   = stray.map(_.file).minOption
    val restoredStray = stray.map(_.file).maxOption
    // A branch lists a file in one place besides a partition set the root absorbed
    val byTable = files.groupBy(_.table)
    val unseen  = mutable.Map.empty[(Int, LogId), TreeSet[FileId]]
    def unseenIn(b: Int, t: LogId): TreeSet[FileId] = unseen.getOrElseUpdate(
      (b, t),
      byTable
        .get(t)
        .fold(TreeSet.empty[FileId]) { gs =>
          TreeSet.from(gs.map(_.file)) -- gs.filter(g => g.branch == b && g.listed).map(_.file)
        }
    )
    unread
      .filter { s =>
        def sameFile = unseenIn(s.branch, s.table)
          .rangeFrom(s.first)
          .headOption
          .exists(fileOrder.lteq(_, s.last))
        def later = (oldest.get(family(s.table)) ++ oldestStray)
          .minOption
          .exists(f =>
            marks
              .getOrElse(s.table, Set.empty)
              .exists(m =>
                opOrder.gt(m, f.opId) && opOrder.gt(s.last.opId, m) &&
                  opOrder.lteq(s.first.opId, LogId(m.seq, m.tx, Int.MaxValue))
              )
          )
        def earlier = (restored.get(family(s.table)) ++ restoredStray).exists(
          fileOrder.lt(s.first, _)
        )
        sameFile || later || earlier
      }
      .map(_.path)
      .toSet

  end mayName

  // Whether storage held each path when this pass first looked
  private val inStorage = mutable.Map.empty[String, Boolean]

  private def stored(files: Seq[GoneFile]): Seq[GoneFile] =
    val paths = files.map(_.path).filterNot(inStorage.contains).distinct
    if paths.nonEmpty then
      val found = CatalogExpiry.present(branches.head.catalog.database, paths)
      paths.foreach(p => inStorage(p) = found.contains(p))
    files.filter(g => inStorage(g.path))

  // The oldest ancestor of each table over all branches, which its clones share. A parent is older
  private def families(relations: Seq[CatalogRelations]): Map[LogId, LogId] =
    val family                  = mutable.Map.empty[LogId, LogId]
    def rootOf(t: LogId): LogId =
      family.get(t) match
        case Some(p) if p != t =>
          rootOf(p)
        case _ =>
          t
    for
      r       <- relations
      (t, vs) <- r.tables.entries
      parent  <- vs.flatMap(_.row.parent)
    do
      val (a, b) = (rootOf(t), rootOf(parent))
      if a != b then
        family(opOrder.max(a, b)) = opOrder.min(a, b)
    family.keys.map(t => t -> rootOf(t)).toMap.withDefault(identity)

end ExpiryScope

private[lstore] object ExpiryScope:
  /** A set of table `table` with files from `first` to `last` that branch `branch` lists */
  private case class ListedSet(branch: Int, table: LogId, first: FileId, last: FileId, path: String)

  /** A file to delete. `listed`: read from a row or a root's set, not from the table's own set */
  private case class GoneFile(
      branch: Int,
      table: LogId,
      file: FileId,
      path: String,
      listed: Boolean
  )

  private def fileOf(set: LogId, n: Int): FileId = FileId(set.seq, set.tx, set.ord, n)

end ExpiryScope
