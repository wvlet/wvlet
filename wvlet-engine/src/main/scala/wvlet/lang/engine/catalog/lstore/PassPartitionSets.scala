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
  def without(paths: Set[String]): PartitionSetSource =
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
