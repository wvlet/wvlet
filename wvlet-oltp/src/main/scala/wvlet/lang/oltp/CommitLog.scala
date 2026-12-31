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
  * The commit point: an append-only log of committed transactions in version order. One thread at a
  * time, the store's [[LogWriter]] or its sequencer, appends, while others read and truncate; a
  * transaction is durable once [[append]] returns.
  */
trait CommitLog extends AutoCloseable:
  /** Appends `records`, whose versions continue the log's, and returns once they are durable */
  def append(records: IndexedSeq[TxnRecord]): Unit

  /**
    * Whether the next one to open the log may find records whose [[append]] failed, and keep them.
    * A store then can't tell whether these commits will last
    */
  def mayKeepFailedAppends: Boolean = false

  /** The most bytes that one transaction may have in this log, which writes it as one array */
  def maxTransactionBytes: Long = 1L << 30

  /** Whether the log takes records of large transactions, whose writes are in files */
  def takesFiles: Boolean = false

  /**
    * Whether [[truncateBefore]] moves the records to an archive, which [[readFrom]] reads too. A
    * collection of checkpoints cuts it
    */
  def archives: Boolean = false

  /** The records with a version of at least `version`, in order */
  def readFrom(version: Long): Iterator[TxnRecord]

  /** The records with a version from `version` through `until`, in order */
  def readFrom(version: Long, until: Long): Iterator[TxnRecord] = readFrom(version).takeWhile(
    _.version <= until
  )

  /** The version of the last record, or 0 when the log is empty */
  def lastVersion: Long

  /**
    * The live rows at a version, as one record of puts, when the log opened from a checkpoint
    * instead of its first record: a store applies it before the records after it. It is not a
    * change, so [[readFrom]] doesn't return it. A log may drop it at the first [[append]]
    */
  def checkpoint: Option[TxnRecord] = None

  /** Lets the log drop records below `version`, which a sorted run already holds */
  def truncateBefore(version: Long): Unit

  override def close(): Unit = ()

end CommitLog

/**
  * A [[CommitLog]] in memory, for tests and for measuring the commit path without a disk. Its first
  * record follows version `startAfter`
  */
class MemoryCommitLog(startAfter: Long = 0) extends CommitLog:
  private val records = ArrayBuffer.empty[TxnRecord]
  // Version of records(0); records below it were truncated
  private var first = startAfter + 1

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
