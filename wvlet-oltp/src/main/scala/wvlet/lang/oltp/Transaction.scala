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
import wvlet.lang.api.WvletLangException

import java.util.concurrent.atomic.AtomicLong
import scala.collection.mutable
import scala.jdk.CollectionConverters.*

/** Where a [[Transaction]] reads its snapshot and sends its commit: the store or a replica */
private[oltp] trait TransactionSource:
  def get(key: Bytes, v: Long): Option[Bytes]

  /** The entries in `range` at version `v`; close the scan unless it is drained */
  def scan(range: KeyRange, v: Long): SnapshotScan
  private[oltp] def commit(req: CommitRequest): Long
  private[oltp] def closeSnapshot(v: Long): Unit

  /** Where a large transaction puts its writes, or None to keep all in memory */
  private[oltp] def txnFiles: Option[LsmStore] = None

  /**
    * Runs `body`, which reads this source, so the source keeps what it reads until `body` returns
    */
  private[oltp] def reading[A](body: => A): A = body

  /** What the open transactions of this source may keep in memory together */
  private[oltp] val memory: TransactionMemory = TransactionMemory()

/**
  * The memory that open transactions share for what they write and for what they remember of their
  * reads. Transactions take it in steps of [[TransactionMemory.Step]], and those that need less
  * than one step aren't counted.
  */
private[oltp] class TransactionMemory(
    val limit: Long = (Runtime.getRuntime.maxMemory() / 4).max(64L << 20)
):
  private val taken = AtomicLong(0)

  /** The memory of a transaction's writes at which they move to files; tests lower it */
  @volatile
  var spillBytes: Long = 32L << 20

  /** The bytes taken now */
  def used: Long = taken.get()

  /** Takes `bytes`, unless less is left */
  def take(bytes: Long): Boolean =
    var now = taken.get()
    while now + bytes <= limit && !taken.compareAndSet(now, now + bytes) do
      now = taken.get()
    now + bytes <= limit

  def giveBack(bytes: Long): Unit = taken.addAndGet(-bytes)

private[oltp] object TransactionMemory:
  val Step: Long = 1L << 20

  // The objects of a key and a value, and the entry of the map
  private[oltp] val WriteOverhead = 160
  // The objects of a key or a range, and the place in the list
  private[oltp] val ReadOverhead = 80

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
  // About what the writes and the remembered reads take, and what of it is taken from the store's
  // memory
  private var writeBytes = 0L
  private var readBytes  = 0L
  private var taken      = 0L
  // Only a serializable transaction that writes needs its reads. It forgets them when they take too
  // much memory before it writes
  private var remembersReads = iso == Isolation.SSI
  // Earlier writes, moved to files. Newest first
  private val spilled = TxnSpills()
  private val spillAt =
    store.txnFiles.fold(Long.MaxValue)(_ => store.memory.spillBytes.min(store.memory.limit / 4))

  // Why the transaction can't commit any more
  private var refused = Option.empty[String]

  private def checkOpen(): Unit =
    if !open then
      throw StatusCode.UNEXPECTED_STATE.newException("The transaction is already finished")
    refused.foreach(m => throw StatusCode.RESOURCE_EXHAUSTED.newException(m))

  /** Takes memory for what is held now. False when the store has too little left */
  private def hasMemory: Boolean =
    val more = writeBytes + readBytes - taken
    more < TransactionMemory.Step || {
      val fits = store.memory.take(more)
      if fits then
        taken += more
      fits
    }

  private def refuseForMemory(): Unit = refuse(
    s"The open transactions need more than the ${store.memory.limit >> 20} MB of memory that " +
      s"they can take together, and this one has ${(writeBytes + readBytes) >> 20} MB: write " +
      "the rows in several transactions, or give the process a larger heap"
  )

  // Drops the writes at once, since other transactions wait for the memory
  private def refuse(reason: String): Unit =
    refused = Some(reason)
    buffer.clear()
    spilled.discard()
    writeBytes = 0
    forgetReads()
    checkOpen()

  private def forgetReads(): Unit =
    remembersReads = false
    pointReads.clear()
    rangeReads.clear()
    readBytes = 0
    giveBackUnused()

  /** Remembers a read, which `add` adds, for the check of the commit */
  private def remember(key: Bytes)(add: => Unit): Unit =
    if remembersReads then
      add
      readBytes += key.length + TransactionMemory.ReadOverhead
      if !hasMemory then
        if buffer.isEmpty && spilled.isEmpty then
          forgetReads()
        else
          refuseForMemory()

  private def write(key: Bytes, value: Option[Bytes]): Unit =
    checkOpen()
    val old = buffer.put(key, value)
    writeBytes += value.fold(0)(_.length)
    if old == null then
      writeBytes += key.length + TransactionMemory.WriteOverhead
    else
      writeBytes -= old.fold(0)(_.length)
    if writeBytes >= spillAt then
      spill()
    if iso == Isolation.SSI && !remembersReads then
      refuse(
        "A serializable transaction can't write after reads that took too much memory to check " +
          "at its commit: read fewer rows, or write in another transaction"
      )
    else if !hasMemory then
      refuseForMemory()

  /** Whether the transaction has written anything yet */
  def hasWrites: Boolean = !buffer.isEmpty || !spilled.isEmpty

  /** Whether the transaction has written or deleted `key` */
  def hasWritten(key: Bytes): Boolean = buffer.containsKey(key) || spilled.get(key).nonEmpty

  private def buffered: Iterator[Versioned] = buffer
    .entrySet()
    .iterator()
    .asScala
    .map(e => Versioned(e.getKey, 0, e.getValue))

  private def spill(): Unit =
    store.txnFiles.foreach(lsm => spilled.add(lsm, buffered))
    // The commit check compares all keys of the files with other writes, so reads of these keys
    // needn't be remembered (`check_more`)
    val kept = pointReads.filterNot(buffer.containsKey)
    readBytes -= pointReads.iterator.map(_.length).sum - kept.iterator.map(_.length).sum
    readBytes -= (pointReads.size - kept.size) * TransactionMemory.ReadOverhead
    pointReads.clear()
    pointReads ++= kept
    buffer.clear()
    writeBytes = 0
    giveBackUnused()

  private def giveBackUnused(): Unit =
    val unused = (taken - writeBytes - readBytes).max(0)
    store.memory.giveBack(unused)
    taken -= unused

  /** The value of `key` */
  def get(key: Bytes): Option[Bytes] =
    checkOpen()
    if buffer.containsKey(key) then
      buffer.get(key)
    else
      spilled.get(key) match
        case Some(e) =>
          e.value
        case None =>
          remember(key)(pointReads += key)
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
      val inMemory = sub.entrySet().iterator().asScala.map(e => Versioned(e.getKey, 0, e.getValue))
      spilled.over(inMemory, range).map(e => e.key -> e.value).buffered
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
        val cut  = n >= limit && (own.hasNext || snap.hasNext)
        val read =
          if cut then
            // The successor of the last key: the scan read nothing after it
            KeyRange(from, last.map(_ ++ Bytes.wrap(Array[Byte](0))))
          else
            range
        remember(from)(rangeReads += read)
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

  /**
    * Writes `value` under `key`. Fails with `RESOURCE_EXHAUSTED` when the open transactions of the
    * store need too much memory together; nothing of this one can commit then
    */
  def put(key: Bytes, value: Bytes): Unit = write(key, Some(value))

  /** Deletes `key`. See [[put]] */
  def delete(key: Bytes): Unit = write(key, None)

  /**
    * Commits the writes and returns the commit version, or the read version for a transaction that
    * wrote nothing. Throws [[StatusCode.COMMIT_CONFLICT]] when the commit check rejects it.
    */
  def commit(): Long =
    checkOpen()
    try
      if !spilled.isEmpty then
        // Taken back only when the commit certainly isn't in the log (`submitted_must_stay`)
        val run = spilled.finish(store.txnFiles.get, buffered)
        try
          store.commit(
            CommitRequest(
              iso,
              readVersion,
              pointReads.toIndexedSeq,
              rangeReads.toIndexedSeq,
              IndexedSeq.empty,
              Some(run)
            )
          )
        catch
          case e: WvletLangException
              if e.statusCode == StatusCode.COMMIT_CONFLICT ||
                e.statusCode == StatusCode.RESOURCE_EXHAUSTED =>
            run.retire()
            throw e
        finally
          run.release()
      else if buffer.isEmpty then
        readVersion
      else
        val writes =
          buffer.entrySet().iterator().asScala.map(e => Write(e.getKey, e.getValue)).toIndexedSeq
        store.commit(
          CommitRequest(iso, readVersion, pointReads.toIndexedSeq, rangeReads.toIndexedSeq, writes)
        )
    finally finish()
    end try

  end commit

  /** Drops the writes */
  def rollback(): Unit =
    if open then
      finish()

  override def close(): Unit = rollback()

  private def finish(): Unit =
    open = false
    spilled.discard()
    store.memory.giveBack(taken)
    taken = 0
    store.closeSnapshot(readVersion)

end Transaction
