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
package wvlet.lang.oltp

import scala.collection.mutable.ArrayBuffer

/**
  * The commit point: an append-only log of committed transactions in version order. Only the
  * sequencer appends; a transaction is committed once [[append]] returns.
  */
trait CommitLog extends AutoCloseable:
  /** Appends `records`, whose versions continue the log's, and returns once they are durable */
  def append(records: IndexedSeq[TxnRecord]): Unit

  /** The records with a version of at least `version`, in order */
  def readFrom(version: Long): Iterator[TxnRecord]

  /** The records with a version from `version` through `until`, in order */
  def readFrom(version: Long, until: Long): Iterator[TxnRecord] = readFrom(version).takeWhile(
    _.version <= until
  )

  /** The version of the last record, or 0 when the log is empty */
  def lastVersion: Long

  /** Lets the log drop records below `version`, which a sorted run already holds */
  def truncateBefore(version: Long): Unit

  override def close(): Unit = ()

/** A [[CommitLog]] in memory, for tests and for measuring the commit path without a disk */
class MemoryCommitLog extends CommitLog:
  private val records = ArrayBuffer.empty[TxnRecord]
  // Version of records(0); records below it were truncated
  private var first = 1L

  override def append(rs: IndexedSeq[TxnRecord]): Unit = synchronized {
    rs.foreach { r =>
      if records.isEmpty then
        first = r.version
      require(r.version == first + records.size, s"version ${r.version} does not follow the log")
      records += r
    }
  }

  override def readFrom(version: Long): Iterator[TxnRecord] = synchronized {
    records.drop((version - first).max(0L).toInt).toIndexedSeq.iterator
  }

  override def lastVersion: Long = synchronized(first + records.size - 1)

  override def truncateBefore(version: Long): Unit = synchronized {
    val n = (version - first).min(records.size.toLong).toInt
    if n > 0 then
      records.remove(0, n)
      first += n
  }

end MemoryCommitLog
