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
import wvlet.lang.lstore.RowVersion

import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters.*

/**
  * The partition sets of one pass over a whole database, such as expiry: each is read once from
  * `source`, whatever the number of branches, versions, and steps that list its files, and [[load]]
  * reads many in parallel. Files have no statistics, so a predicate prunes nothing. The rows stay
  * for the object's lifetime, so keep one only as long as the pass
  */
private[lstore] class PassPartitionSets(source: PartitionSetSource) extends PartitionSetSource:
  private val own   = ConcurrentHashMap[String, IndexedSeq[(Int, PartitionRow)]]().asScala
  private val roots = ConcurrentHashMap[String, IndexedSeq[RootFile]]().asScala

  /**
    * Reads those of the tables' partition sets `sets` and of the root partition sets `rootSets`
    * that this pass didn't read yet
    */
  def load(sets: Seq[PartitionSetRow], rootSets: Seq[PartitionSet]): Unit =
    val missing =
      sets.filterNot(e => own.contains(e.set.path)).distinctBy(_.set.path).map(Left(_)) ++
        rootSets.filterNot(s => roots.contains(s.path)).distinctBy(_.path).map(Right(_))
    val reads = missing.toIndexedSeq
    LogCatalog.parallelCalls(reads.size)(i =>
      reads(i) match
        case Left(e) =>
          listRows(e)
          ()
        case Right(s) =>
          listRoot(s)
          ()
    )

  /**
    * Whether this pass read the root partition set at `path`, which checked it against its checksum
    */
  def hasRoot(path: String): Boolean = roots.contains(path)

  /** Whether this pass read the partition set of a table at `path` */
  def hasSet(path: String): Boolean = own.contains(path)

  /** This pass's sets, where those at `paths` list no file and aren't read */
  def without(paths: Set[String]): PassPartitionSets =
    val all = this
    new PassPartitionSets(source):
      override def listRows(e: PartitionSetRow): IndexedSeq[(Int, PartitionRow)] =
        if paths.contains(e.set.path) then
          IndexedSeq.empty
        else
          all.listRows(e)

      override def listRoot(set: PartitionSet): IndexedSeq[RootFile] =
        if paths.contains(set.path) then
          IndexedSeq.empty
        else
          all.listRoot(set)

  /** This pass's sets, where those `expired` holds list no file */
  def leavingOut(expired: ExpiredSets): PassPartitionSets =
    val all = this
    new PassPartitionSets(source):
      override def listRows(e: PartitionSetRow): IndexedSeq[(Int, PartitionRow)] =
        try
          all.listRows(e)
        catch
          case _: WvletLangException if expired.contains(e.set.path) =>
            IndexedSeq.empty

      override def listRoot(set: PartitionSet): IndexedSeq[RootFile] = all.listRoot(set)

  override def listRows(e: PartitionSetRow): IndexedSeq[(Int, PartitionRow)] = own.getOrElseUpdate(
    e.set.path,
    source.listRows(e)
  )

  override def listRoot(set: PartitionSet): IndexedSeq[RootFile] = roots.getOrElseUpdate(
    set.path,
    source.listRoot(set)
  )

  override def rows(e: PartitionSetRow, p: Seq[ColumnRange]): IndexedSeq[(Int, PartitionRow)] =
    listRows(e)

  override def rootRows(set: PartitionSet, p: Seq[ColumnRange]): IndexedSeq[RootFile] = listRoot(
    set
  )

  override def scanRoot(set: PartitionSet): IndexedSeq[RootFile] = listRoot(set)
  override def index(ref: SegmentRef): FileIndex                 = source.index(ref)
  override def chunkRows(chunk: CommitChunk): ChunkRows          = source.chunkRows(chunk)

  override def changeRows(chunk: CommitChunk): Map[LogId, Seq[RowVersion[TableChange]]] = source
    .changeRows(chunk)

  override def commitRow(chunk: CommitChunk, txId: String, seq: Long): Option[CommitRow] = source
    .commitRow(chunk, txId, seq)

end PassPartitionSets

/**
  * The partition sets that branch `c` inherits and that expired before its creation finished: a
  * pass deleted them before it could find the branch, and the creator didn't get to drop the branch
  * (`LogCatalog.createBranch`). Nobody can read the tables they belong to there
  */
private[lstore] class ExpiredSets(c: LogCatalog):
  private val seen = ConcurrentHashMap[String, Boolean]()

  // A missing set of a fork that the parent retains is damage, which has to fail
  private lazy val forkExpired: Boolean = c
    .branchInfo
    .exists { b =>
      val parent = c.onBranch(b.parent)
      try
        CatalogExpiry.checkAllRetained(parent, parent.floor, b.forkSeq)
        false
      catch
        case e: WvletLangException if e.statusCode == StatusCode.VERSION_EXPIRED =>
          true
    }

  private lazy val inherited: Set[String] =
    val fork = c.branchInfo.fold(0L)(_.forkSeq)
    c.relations
      .partitionSets
      .entries
      .flatMap(_._2.filter(_.addedSeq <= fork).map(_.row.set.path))
      .toSet

  /** Whether the set at `path`, which couldn't be read, is one of them */
  def contains(path: String): Boolean = seen.computeIfAbsent(
    path,
    _ => forkExpired && inherited.contains(path) && c.database.read(path).isEmpty
  )

  /** Whether [[contains]] held for a set */
  def found: Boolean = seen.containsValue(true)

  /** Whether the branch inherits such a set */
  def nonEmpty: Boolean = found || forkExpired && inherited.exists(contains)

end ExpiredSets
