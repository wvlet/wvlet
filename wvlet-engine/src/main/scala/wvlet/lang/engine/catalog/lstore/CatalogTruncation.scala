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
import wvlet.lang.engine.catalog.lstore.CatalogOp.SetHorizon
import wvlet.lang.lstore.LogBranch
import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.LogRootCodec
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogTruncationMarks
import wvlet.lang.lstore.RowVersion
import wvlet.uni.log.LogSupport

/**
  * Log truncation (`design/lstore-format.md`, Log truncation): per branch, commits a horizon at or
  * below every floor that reads the branch's log, makes sure a root at or above it exists for the
  * branch and every branch that reads its log, then deletes the branch's own batches below the
  * horizon that are older than the grace period. `log/<horizon>` and later batches stay, so the log
  * is never empty and its oldest batch shows where it starts.
  */
object CatalogTruncation extends LogSupport:

  /**
    * Truncates the log of every branch of the database of `c` at time `now`; returns the batches
    * deleted. `record` holds the floors the expiry pass just wrote, and `checks` the root partition
    * sets that needn't be read again
    */
  def truncate(
      c: LogCatalog,
      record: RetentionRecord,
      now: Long,
      graceMillis: Long = CatalogOrphans.DefaultGraceMillis,
      checks: Option[SetChecks] = None
  ): Int =
    val branches = LogBranches.list(c.database, LogCatalog.parallelCalls)
    val catalogs = CatalogExpiry.branchesOf(c, branches)
    val byName   = catalogs.map(b => b.branch -> b).toMap
    val ids      = branches.map(_.id).toSet
    val prepared = catalogs.flatMap { b =>
      val readers = descendants(b.branch, branches).flatMap((d, cap) =>
        byName.get(d.name).map(_ -> cap)
      )
      prepare(b, readers, record, now - graceMillis, checks)
    }
    if prepared.isEmpty then
      0
    else
      // A branch created since the listing may need the batches. The creator of one that this
      // listing misses finds the horizons and the roots, which are there by now, when it checks its
      // fork (`truncation_sees`)
      val current = LogBranches.list(c.database, LogCatalog.parallelCalls)
      prepared
        .filterNot(t =>
          descendants(t.branch.branch, current).exists((r, cap) =>
            !ids.contains(r.id) && cap < t.branch.forkStart(cap)
          )
        )
        .map(delete)
        .sum
    end if

  end truncate

  // Batches of `branch` to delete, whose `roots`, its own and one per reader, are in storage
  private case class Prepared(
      branch: LogCatalog,
      readers: Seq[LogCatalog],
      horizon: Long,
      roots: Seq[CatalogRoot],
      batches: Seq[String]
  )

  /**
    * The branches that read the log of `branch`, each with the last version of it they read: the
    * least fork on the way up to it
    */
  private def descendants(branch: String, all: Seq[LogBranch]): Seq[(LogBranch, Long)] =
    val byName = all.map(b => b.name -> b).toMap
    // The fork into `branch` of `b`'s chain, if it reaches `branch`
    def capOf(b: LogBranch, cap: Long, depth: Int): Option[Long] =
      if depth > all.size then
        None
      else if b.parent == branch then
        Some(cap min b.forkSeq)
      else
        byName
          .get(b.parent)
          .filter(_.id == b.parentId)
          .flatMap(p => capOf(p, cap min b.forkSeq, depth + 1))
    all.flatMap(b => capOf(b, Long.MaxValue, 0).map(b -> _))

  /** The highest horizon branch `b` may commit: no read of its log that may still start is below */
  private[lstore] def horizonFor(
      b: LogCatalog,
      readers: Seq[(LogCatalog, Long)],
      record: RetentionRecord,
      head: Long
  ): Long =
    def floors(x: LogCatalog): Seq[Long] =
      val f = record.floorOf(x.branchId)
      f.floor +: f.tables.values.toSeq
    // A reader's snapshots and clones read the parent's past too, at versions its own commit rule
    // checked against its own horizon. Those it inherited are the parent's own pins
    def pins(x: LogCatalog, cap: Long): Seq[Long] =
      def own[R](v: RowVersion[R]) = v.isOpen && v.addedSeq > cap
      x.relations.snapshots.entries.flatMap(_._2.filter(own).map(_.row.seq)).toSeq ++
        x.relations.tables.entries.flatMap(_._2.filter(own).flatMap(_.row.forkSeq)).toSeq
    val caps = floors(b) ++ readers.flatMap((r, cap) => (cap +: floors(r)) ++ pins(r, cap))
    (caps :+ head).min.max(0L)

  // Commits the horizon of `b` and makes sure of the roots that stand in for the batches below it;
  // None when no batch may go
  private def prepare(
      b: LogCatalog,
      readers: Seq[(LogCatalog, Long)],
      record: RetentionRecord,
      cutoff: Long,
      checks: Option[SetChecks]
  ): Option[Prepared] =
    val head   = b.head
    val h      = horizonFor(b, readers, record, head)
    val branch = b.branchInfo
    // Batches up to the fork are the parent's
    val fork   = branch.fold(0L)(_.forkSeq)
    val prefix = branch.fold("")(br => LogBranches.folder(br.name, br.id))
    // The branch's own batches older than the grace period, oldest first (names list in seq
    // order). Batches are put in seq order, so the first young one ends the run
    val aged = b
      .database
      .listInfo(prefix + "log/")
      .filter((p, _) => LogStorage.isLogPath(p.stripPrefix(prefix)))
      .map((p, i) => (LogStorage.seqOf(p.stripPrefix(prefix)), p, i))
      .filter(_._1 > fork)
      .takeWhile((_, _, i) => i.exists(_.modifiedMillis < cutoff))
    def deletable(upTo: Long): Seq[String] = aged.takeWhile(_._1 < upTo).map(_._2).toList
    // A horizon is committed only when it lets some batch go. A conflict means another process
    // moved it first, which the horizon read below tells
    if h > b.latest.horizon && deletable(h).nonEmpty then
      b.commit(Seq(SetHorizon(h)), author = "wvlet-expire")
    val horizon = b.latest.horizon
    val gone    = deletable(horizon)
    if gone.isEmpty then
      None
    else
      val roots =
        rootFrom(b, horizon, checks).toSeq ++
          readers.flatMap((r, _) => readerRoot(r, horizon - 1, checks))
      Option.when(roots.size > readers.size)(Prepared(b, readers.map(_._1), horizon, roots, gone))

  end prepare

  private def delete(t: Prepared): Int =
    if t.roots.exists(_.columnar) then
      t.branch.requireColumnarRoots()
    // Before any batch goes, so readers of this log, on any branch, tell the gap from the head
    (t.branch +: t.readers).foreach(r => LogTruncationMarks.put(r.storage, t.horizon))
    t.branch.database.deleteAll(t.batches)
    t.batches.size

  // `rootFrom` of a branch that reads the log. One left by a creation that never finished may have
  // lost the partition sets a root needs, and then keeps the batches
  private def readerRoot(r: LogCatalog, seq: Long, checks: Option[SetChecks]): Option[CatalogRoot] =
    try
      rootFrom(r, seq, checks)
    catch
      case e: WvletLangException if ExpiredSets(r).isLeftover =>
        warn(s"Unusable branch ${r.branch} keeps the log it starts from: ${e.getMessage}")
        None

  // The latest valid root of branch `b`, when at or above `seq`, writing one at its head if not
  private def rootFrom(b: LogCatalog, seq: Long, checks: Option[SetChecks]): Option[CatalogRoot] =
    checks.foreach(k => b.relations.root.foreach(k.load))
    def found = CatalogRoots
      .load(b.storage, b.database, Long.MaxValue, intact = p => checks.exists(_.isIntact(p)))
      .map(_._1)
      .filter(_.seq >= seq)
    // The latest root is read only when it may do: checking one reads every index it names
    val root = Option
      .when(LogRootCodec.hint(b.storage).forall(_ >= seq))(())
      .flatMap(_ => found)
      .orElse {
        b.compact()
        found
      }
    root.foreach(r => checks.foreach(_.rootPassed(r)))
    root

end CatalogTruncation
