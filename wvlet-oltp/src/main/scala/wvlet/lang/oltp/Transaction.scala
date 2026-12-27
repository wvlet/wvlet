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

import wvlet.lang.api.StatusCode

import scala.collection.mutable
import scala.jdk.CollectionConverters.*

/** Where a [[Transaction]] reads its snapshot and sends its commit: the store or a replica */
private[oltp] trait TransactionSource:
  def get(key: Bytes, v: Long): Option[Bytes]

  /** The entries in `range` at version `v`; close the scan unless it is drained */
  def scan(range: KeyRange, v: Long): SnapshotScan
  private[oltp] def commit(req: CommitRequest): Long
  private[oltp] def closeSnapshot(v: Long): Unit

  /**
    * Runs `body`, which reads this source, so the source keeps what it reads until `body` returns
    */
  private[oltp] def reading[A](body: => A): A = body

/**
  * A transaction reading the snapshot at `readVersion`. Writes are buffered and visible to its own
  * reads; reads from the snapshot are recorded for the commit-time check. Not thread-safe: one
  * client uses it.
  */
class Transaction private[oltp] (
    store: TransactionSource,
    val readVersion: Long,
    val iso: Isolation
) extends AutoCloseable:
  private val buffer     = java.util.TreeMap[Bytes, Option[Bytes]]()
  private val pointReads = mutable.ArrayBuffer.empty[Bytes]
  private val rangeReads = mutable.ArrayBuffer.empty[KeyRange]
  private var open       = true

  private def checkOpen(): Unit =
    if !open then
      throw StatusCode.UNEXPECTED_STATE.newException("The transaction is already finished")

  /** The value of `key` */
  def get(key: Bytes): Option[Bytes] =
    checkOpen()
    if buffer.containsKey(key) then
      buffer.get(key)
    else
      pointReads += key
      store.get(key, readVersion)

  /**
    * The entries in [from, until) in key order, at most `limit` of them. The recorded read range
    * ends after the last entry returned when the limit cuts the scan.
    */
  def scan(
      from: Bytes,
      until: Option[Bytes] = None,
      limit: Int = Int.MaxValue
  ): IndexedSeq[(Bytes, Bytes)] =
    checkOpen()
    if limit <= 0 then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Scan limit must be positive: ${limit}")
    if until.exists(_ <= from) then
      return IndexedSeq.empty
    val range = KeyRange(from, until)
    val own   =
      val sub =
        until match
          case Some(u) =>
            buffer.subMap(from, true, u, false)
          case None =>
            buffer.tailMap(from, true)
      sub.entrySet().iterator().asScala.map(e => e.getKey -> e.getValue).buffered
    // The snapshot iterator reads lazily, so it must be drained inside the read scope
    store.reading {
      val opened = store.scan(range, readVersion)
      try
        val snap                = opened.buffered
        val out                 = IndexedSeq.newBuilder[(Bytes, Bytes)]
        var n                   = 0
        var last: Option[Bytes] = None
        while n < limit && (own.hasNext || snap.hasNext) do
          val fromOwn = own.hasNext && (!snap.hasNext || own.head._1 <= snap.head._1)
          if fromOwn then
            val (k, v) = own.next()
            if snap.hasNext && snap.head._1 == k then
              snap.next()
            v.foreach { value =>
              out += k -> value
              n += 1
              last = Some(k)
            }
          else
            val e = snap.next()
            out += e
            n += 1
            last = Some(e._1)
        val cut = n >= limit && (own.hasNext || snap.hasNext)
        rangeReads += (
          if cut then
            // The successor of the last key: the scan read nothing after it
            KeyRange(from, last.map(_ ++ Bytes.wrap(Array[Byte](0))))
          else
            range
        )
        out.result()
      finally
        opened.close()
      end try
    }

  end scan

  /** All entries whose key starts with `prefix` */
  def scanPrefix(prefix: Bytes, limit: Int = Int.MaxValue): IndexedSeq[(Bytes, Bytes)] = scan(
    prefix,
    Bytes.prefixEnd(prefix),
    limit
  )

  def put(key: Bytes, value: Bytes): Unit =
    checkOpen()
    buffer.put(key, Some(value))

  def delete(key: Bytes): Unit =
    checkOpen()
    buffer.put(key, None)

  /**
    * Commits the writes and returns the commit version, or the read version for a transaction that
    * wrote nothing. Throws [[StatusCode.COMMIT_CONFLICT]] when the commit check rejects it.
    */
  def commit(): Long =
    checkOpen()
    try
      if buffer.isEmpty then
        readVersion
      else
        val writes =
          buffer.entrySet().iterator().asScala.map(e => Write(e.getKey, e.getValue)).toIndexedSeq
        store.commit(
          CommitRequest(iso, readVersion, pointReads.toIndexedSeq, rangeReads.toIndexedSeq, writes)
        )
    finally finish()

  /** Drops the writes */
  def rollback(): Unit =
    if open then
      finish()

  override def close(): Unit = rollback()

  private def finish(): Unit =
    open = false
    store.closeSnapshot(readVersion)

end Transaction
