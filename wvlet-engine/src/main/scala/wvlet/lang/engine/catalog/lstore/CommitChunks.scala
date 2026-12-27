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

import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.RowVersion

import scala.collection.mutable

/**
  * Reads the commit chunks of roots, which hold the only copy of the commits a root covers. A
  * transaction id is first looked up in the hashes of a chunk's ids, which stay in memory (4 bytes
  * a commit) once an id in the chunk's range is asked for: ids that ascend with time, as ULIDs do,
  * are above every chunk's range. A missing or damaged chunk fails the caller, which must not take
  * its transactions as uncommitted
  */
class CommitChunks(storage: LogStorage, maxHashed: Int = 1024):
  private val hashes = mutable.LinkedHashMap.empty[String, Array[Int]]
  // The rows of the chunk read last: a retried batch asks for several of its ids
  private var latest = Option.empty[(String, IndexedSeq[(String, CommitRow)])]

  // The table changes of the chunks read last: reads of successive versions stay in one chunk
  private val changed = mutable
    .LinkedHashMap
    .empty[String, Map[LogId, Seq[RowVersion[TableChange]]]]

  /** The changes `chunk` holds of each table, oldest first */
  def changes(chunk: CommitChunk): Map[LogId, Seq[RowVersion[TableChange]]] =
    val path = chunk.segment.path
    // Read outside the lock, which commits take to look up a transaction
    val vs = changed
      .synchronized(changed.remove(path))
      .getOrElse(rows(chunk).changes.groupMap(_._1)(_._2))
    changed.synchronized {
      changed(path) = vs
      if changed.size > CommitChunks.maxChanged then
        changed.remove(changed.head._1)
    }
    vs

  /** Every row of `chunk` */
  def rows(chunk: CommitChunk): ChunkRows = CatalogSegments.chunkRows(
    chunk.segment,
    p => Some(RootFiles.read(storage, p, chunk.segment.checksum, "Commit chunk"))
  )

  /** The last commit of `txId` in `chunk` at or before `seq` */
  def lookup(chunk: CommitChunk, txId: String, seq: Long): Option[CommitRow] = synchronized {
    val path                                    = chunk.segment.path
    def load(): IndexedSeq[(String, CommitRow)] = latest
      .filter(_._1 == path)
      .map(_._2)
      .getOrElse {
        val rs = rows(chunk).commits
        latest = Some(path -> rs)
        rs
      }
    val ids = hashes.getOrElseUpdate(path, load().map(_._1.hashCode).sorted.toArray)
    if hashes.size > maxHashed then
      hashes.remove(hashes.head._1)
    if contains(ids, txId.hashCode) then
      load().filter((t, c) => t == txId && c.seq <= seq).lastOption.map(_._2)
    else
      None
  }

  private def contains(sorted: Array[Int], h: Int): Boolean =
    var lo = 0
    var hi = sorted.length
    while lo < hi do
      val mid = (lo + hi) >>> 1
      if sorted(mid) < h then
        lo = mid + 1
      else
        hi = mid
    lo < sorted.length && sorted(lo) == h

end CommitChunks

object CommitChunks:
  /** The number of chunks whose table changes are kept */
  val maxChanged: Int = 4
