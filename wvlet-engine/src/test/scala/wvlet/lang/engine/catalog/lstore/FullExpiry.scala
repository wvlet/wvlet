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

import wvlet.lang.engine.catalog.lstore.CatalogExpiry.Ref
import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.LogStorage

import scala.collection.mutable

/**
  * Expiry by its definition, the oracle of `CatalogExpiry` and `CatalogOrphans`: lists every file
  * any version of any branch references and every file a retained version reads, reading every
  * partition set each time, and deletes the difference
  */
object FullExpiry:
  private def readAt(
      view: CatalogView,
      id: LogId,
      setPaths: Map[LogId, String],
      out: mutable.Set[String]
  ): Unit =
    if view.table(id).isDefined then
      view.files(id).foreach((_, p) => out += p.file.path)
      view.deleteFiles(id).foreach((_, p) => out += p.file.path)
      view.liveSets(id).foreach(p => setPaths.get(p).foreach(out += _))

  /** The files and partition sets a retained version of `c` up to `head` reads */
  def kept(c: LogCatalog, floor: BranchFloor, head: Long): Set[String] =
    val relations = c.relations
    val out       = mutable.Set.empty[String]
    val setPaths  =
      relations.partitionSets.entries.map((k, vs) => k._2 -> vs.last.row.set.path).toMap
    relations
      .tables
      .entries
      .foreach { (id, versions) =>
        val ft = floor.of(id).min(head)
        if versions.exists(_.removedSeq > ft) then
          readAt(c.at(ft), id, setPaths, out)
          versions
            .zip(None +: versions.map(Some(_)))
            .filter((v, prev) =>
              v.addedSeq > ft && v.addedSeq <= head && prev.forall(_.removedSeq < v.addedSeq)
            )
            .foreach((v, _) => readAt(c.at(v.addedSeq), id, setPaths, out))
          relations.foreachFile(Some(id), after = ft)((_, _, v) =>
            if v.addedSeq > ft then
              out += v.row.file.path
          )
          relations
            .partitionSets
            .entriesFrom((id, LogId.min))
            .takeWhile(_._1._1 == id)
            .foreach { (_, vs) =>
              vs.filter(_.addedSeq > ft)
                .foreach { v =>
                  out += v.row.set.path
                  relations.setSource.rows(v.row, Nil).foreach((_, p) => out += p.file.path)
                }
            }
      }
    c.at(head)
      .snapshots
      .foreach { (_, s) =>
        val view = c.at(s.seq)
        s.table match
          case Some(id) =>
            readAt(view, id, setPaths, out)
          case None =>
            view.tables.foreach((id, _) => readAt(view, id, setPaths, out))
      }
    out.toSet

  end kept

  /** Every file and partition set the log of `c` up to `head` references */
  def referenced(c: LogCatalog, head: Long): Map[String, Ref] =
    val relations = c.relations
    val out       = mutable.LinkedHashMap.empty[String, Ref]
    relations.foreachFile()((t, _, v) =>
      if v.addedSeq <= head then
        out(v.row.file.path) = Ref(v.row.file.path, t, v.row.file.bytes, false)
    )
    relations
      .partitionSets
      .entries
      .flatMap((k, vs) => vs.filter(_.addedSeq <= head).map(k._1 -> _.row))
      .filter((_, e) => c.database.info(e.set.path).isDefined)
      .foreach { (t, e) =>
        out(e.set.path) = Ref(e.set.path, t, 0L, true)
        relations
          .setSource
          .rows(e, Nil)
          .foreach((_, p) => out(p.file.path) = Ref(p.file.path, t, p.file.bytes, false))
      }
    out.toMap

  /**
    * A whole pass at `now` over `main`: records the floors, deletes the expired files, truncates
    * the logs, then deletes the data files and partition sets of tables that nothing names. Returns
    * how many of both expired, how many were garbage, and the files of `staged` that no longer
    * stay. `staged` is the version an open changeset of a branch names, of one table or all of
    * them, whose files stay unless the log is truncated past it
    */
  def expire(
      main: LogCatalog,
      policy: RetentionPolicy,
      now: Long,
      staged: Option[(String, Option[LogId], Long)] = None
  ): (Int, Int, Set[String]) =
    val storage  = main.database
    val branches = CatalogExpiry.branchesOf(main).map(b => b -> b.head)
    def scopes   = CatalogExpiry.branchesOf(main).map(IcebergExport.scopeOf)
    val record   =
      RetentionRecord.update(storage) { current =>
        val pins = CatalogExpiry.pinsOf(LogSubscriptions.byBranch(storage), now)
        RetentionRecord(policy, CatalogExpiry.floorsOf(branches, policy, current, now, pins))
      }
    // Commits that landed since the floors were computed count too
    val current = branches.map((b, _) => b -> b.head)
    val pinned  = mutable.Set.empty[String]
    staged.foreach { (branch, table, seq) =>
      current
        .map(_._1)
        .find(_.branch == branch)
        .foreach { b =>
          val setPaths =
            b.relations.partitionSets.entries.map((k, vs) => k._2 -> vs.last.row.set.path).toMap
          table
            .fold(b.at(seq).tables.map(_._1).toSeq)(Seq(_))
            .foreach(readAt(b.at(seq), _, setPaths, pinned))
        }
    }
    val keep =
      current.flatMap((b, h) => kept(b, record.floorOf(b.branchId), h)).toSet ++ pinned ++
        IcebergExport.exportedPaths(storage, scopes)
    val gone =
      current
        .flatMap((b, h) => referenced(b, h))
        .toMap
        .values
        .filter(r => !keep.contains(r.path) && storage.info(r.path).isDefined)
        .toSeq
    storage.deleteAll(gone.map(_.path))
    CatalogTruncation.truncate(main, record, now)
    // A change that names a version below the horizon can't commit any more
    val committable = staged.forall((branch, _, seq) =>
      current.map(_._1).find(_.branch == branch).forall(_.latest.readable(seq))
    )
    val named =
      CatalogExpiry.branchesOf(main).flatMap(b => referenced(b, Long.MaxValue).keys).toSet ++
        pinned.filter(_ => committable) ++ IcebergExport.exportedPaths(storage, scopes)
    val garbage = files(storage).filter(p =>
      !named.contains(p) && storage.info(p).exists(_.modifiedMillis < now - LogStorage.GraceMillis)
    )
    storage.deleteAll(garbage)
    (gone.size, garbage.size, pinned.filterNot(_ => committable).toSet)

  end expire

  /** The files that a retained version of some branch reads and `storage` doesn't have */
  def missing(storage: LogStorage): Seq[String] =
    val stored = storage.list("", limit = Int.MaxValue).toSet
    val main   = LogCatalog.open(storage)
    CatalogExpiry
      .branchesOf(main)
      .flatMap { c =>
        val head     = c.head
        val floor    = c.floor
        val setPaths =
          c.relations.partitionSets.entries.map((k, vs) => k._2 -> vs.last.row.set.path).toMap
        def check(at: Long, table: Option[LogId], retained: LogId => Boolean): Seq[String] =
          val v = c.at(at)
          v.tables
            .toSeq
            .filter((id, _) => table.forall(_ == id) && retained(id))
            .flatMap { (id, t) =>
              val sets  = v.liveSets(id).flatMap(setPaths.get).toSeq
              val files =
                if sets.forall(stored.contains) then
                  (v.files(id) ++ v.deleteFiles(id)).map(_._2.file.path)
                else
                  Nil
              (sets ++ files)
                .filterNot(stored.contains)
                .map(p => s"${t.name} of ${c.branch} at version ${at}: ${p}")
            }
        val from = (floor.floor +: floor.tables.values.toSeq).min.min(head).max(1L)
        (from to head).flatMap(at => check(at, None, id => at >= floor.of(id).min(head))) ++
          c.latest.snapshots.toSeq.flatMap((_, s) => check(s.seq, s.table, _ => true))
      }

  end missing

  /** The data files and the partition sets of tables in `storage`, without those of roots */
  def files(storage: LogStorage): Seq[String] =
    storage.list("data/", limit = Int.MaxValue) ++
      storage.list("partition_sets/", limit = Int.MaxValue).filterNot(_.contains("/root-"))

end FullExpiry
