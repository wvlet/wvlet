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
package wvlet.lang.engine.distributed

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.exec.SharedMemoryLimit
import wvlet.lang.engine.vector.Batch

import scala.collection.mutable

/** A producer task of an exchange: the stage's task within its query */
final case class ProducerTask(query: String, stage: Int, task: Int):
  def pageKey(bucket: Int, seq: Long): PageKey = PageKey(query, stage, task, bucket, seq)

/** A producer's answer to a fetch */
enum FetchResult:
  /**
    * Pages from the token on, contiguous and in seq order; `next` is the token after them, and
    * `finished` says the producer finished with no page at or after `next`
    */
  case Pages(pages: IndexedSeq[ExchangePage], next: Long, finished: Boolean)

  /** A page at or after the token was released by an ack (level `none` only): the query retries */
  case Gone

  /** The attempt asked for is lost: the consumer asks for a live attempt or the committed output */
  case UnknownAttempt

/**
  * The pages of one producer attempt, per bucket, numbered from 0 in the order they are added, and
  * served by seq whichever tier holds them (`design/distributed.md`, Backpressure and spill).
  *
  *   - Pages enter memory. Under `local` and `durable` each is then written behind to `spool`; the
  *     page is served from memory meanwhile.
  *   - The producer never waits. When memory stays above `memoryLimitBytes` for `spillAfterMillis`,
  *     or no bucket has readers yet, the oldest pages leave memory: to `spool` under `none`, or
  *     just dropped where their write-behind copy exists. Without a spool (`none` only), pages stay
  *     in memory.
  *   - `workerMemory` counts the bytes in memory with the other buffers of the same worker, whose
  *     finished attempts the worker spills when they hold more than its share ([[ExchangeMemory]]).
  *     `queryMemory` counts them with what the query's tasks hold on the worker.
  *   - A fetch's token acknowledges the reader's pages below it. Once every reader of a bucket
  *     ([[setReaders]]) acknowledged a page, it is released: from memory and the spool under
  *     `none`, from memory only (after its write-behind copy is persisted) otherwise.
  *
  * One thread adds pages ([[add]], [[relieve]], [[finish]], [[spillAll]]); any thread fetches.
  */
final class ExchangeBuffer(
    val task: ProducerTask,
    val buckets: Int,
    val durability: ExchangeDurability,
    spool: ExchangeSpool,
    memoryLimitBytes: Long,
    spillAfterMillis: Long,
    latin1Strings: Boolean = true,
    clock: () => Long = () => System.currentTimeMillis(),
    workerMemory: ExchangeMemory = ExchangeMemory.Unlimited,
    queryMemory: Option[SharedMemoryLimit] = None
):
  require(
    durability == ExchangeDurability.None || spool != null,
    s"A ${durability} exchange needs a spool"
  )

  private val writeBehind = durability != ExchangeDurability.None

  private final class Bucket(val index: Int):
    // The seq of the next page added
    var produced = 0L
    val memory   = mutable.LongMap.empty[ExchangePage]
    val spooled  = mutable.LongMap.empty[SpoolLocation]
    // Pages below were released everywhere (`none`)
    var released = 0L
    // Pages below were acknowledged by every reader
    var acked                = 0L
    var readers: Set[String] = null
    val tokens               = mutable.HashMap.empty[String, Long]
    var rows                 = 0L
    var bytes                = 0L

  private val state = Array.tabulate(buckets)(Bucket(_))
  // Pages in memory, oldest first
  private val order       = mutable.LinkedHashSet.empty[(Int, Long)]
  private var inMemory    = 0L
  private var fullSince   = -1L
  private var hasReaders  = false
  private var finishedAll = false
  private var discarded   = false

  /** Bytes of the pages held in memory */
  def memoryBytes: Long = synchronized(inMemory)

  /** Pages added to `bucket` */
  def pages(bucket: Int): Long = synchronized(state(bucket).produced)

  /** Rows added to `bucket` */
  def rows(bucket: Int): Long = synchronized(state(bucket).rows)

  /** Page bytes added to `bucket` */
  def bytes(bucket: Int): Long = synchronized(state(bucket).bytes)

  /** Pages of `bucket` held in memory, in seq order */
  def memorySeqs(bucket: Int): Seq[Long] = synchronized(state(bucket).memory.keys.toSeq.sorted)

  /** Pages of `bucket` held in the spool, in seq order */
  def spooledSeqs(bucket: Int): Seq[Long] = synchronized(state(bucket).spooled.keys.toSeq.sorted)

  /** Pages of `bucket` below this seq were released by acks (`none` only; 0 otherwise) */
  def released(bucket: Int): Long = synchronized(state(bucket).released)

  /** Add the rows of `b` as the next page of `bucket` */
  def add(bucket: Int, b: Batch): Unit =
    require(!finishedAll, "Adding a page after the producer finished")
    val bk   = state(bucket)
    val seq  = bk.produced
    val page = ExchangePage.encode(task.pageKey(bucket, seq), b, latin1Strings)
    // A dropped attempt's producer may add pages until it sees the stop: they are not kept
    val kept = synchronized {
      if !discarded then
        bk.memory(seq) = page
        order += ((bucket, seq))
        inMemory += page.size
        countInMemory(page.size)
        bk.produced = seq + 1
        bk.rows += page.rows
        bk.bytes += page.size
        // Every reader may already be past it (a reader that finished early)
        release(bk)
      !discarded
    }
    if !kept then
      return
    if writeBehind then
      val loc = spool.write(page)
      synchronized {
        bk.spooled(seq) = loc
        // Acknowledged while it was written
        if seq < bk.acked then
          dropFromMemory(bk, seq)
      }
    relieve()

  end add

  /** Move pages out of memory if it stayed full long enough, or no bucket has readers yet */
  def relieve(): Unit =
    val victims = synchronized {
      if inMemory <= memoryLimitBytes then
        fullSince = -1L
        Nil
      else
        val now = clock()
        if fullSince < 0 then
          fullSince = now
        // A worker over its share of memory spills at once
        if spool == null ||
          (now - fullSince < spillAfterMillis && hasReaders && !workerMemory.isOver)
        then
          Nil
        else
          oldestBeyondLimit()
    }
    spillPages(victims)

  /** Pages in memory, oldest first, until the rest fit in the limit */
  private def oldestBeyondLimit(): List[(Int, Long)] =
    var excess = inMemory - memoryLimitBytes
    val out    = List.newBuilder[(Int, Long)]
    val it     = order.iterator
    while excess > 0 && it.hasNext do
      val (b, seq) = it.next()
      state(b).memory.get(seq) match
        case Some(p) =>
          out += ((b, seq))
          excess -= p.size
        case scala.None =>
    out.result()

  // Spool the pages (under `none`) and drop them from memory. Called by the adding thread only
  private def spillPages(victims: List[(Int, Long)]): Unit =
    victims.foreach { (b, seq) =>
      val bk = state(b)
      if writeBehind then
        synchronized(dropFromMemory(bk, seq))
      else
        synchronized(bk.memory.get(seq)) match
          case Some(page) =>
            val loc = spool.write(page)
            synchronized {
              // Released while it was written: forget it
              if seq >= bk.released then
                bk.spooled(seq) = loc
              dropFromMemory(bk, seq)
            }
          case scala.None =>
    }
    synchronized {
      if inMemory <= memoryLimitBytes then
        fullSince = -1L
    }

  private def countInMemory(delta: Long): Unit =
    workerMemory.add(delta)
    queryMemory.foreach(_.add(delta))

  private def dropFromMemory(bk: Bucket, seq: Long): Unit =
    bk.memory.remove(seq) match
      case Some(p) =>
        inMemory -= p.size
        countInMemory(-p.size)
        order -= ((bk.index, seq))
      case scala.None =>

  /** The producer added its last page. A dropped attempt, which lacks pages, stays unfinished */
  def finish(): Unit =
    synchronized {
      finishedAll = !discarded
    }
    if writeBehind then
      spool.flush()

  /** Move every page out of memory, so that a finished task holds none (with a spool only) */
  def spillAll(): Unit =
    if spool != null then
      val all = synchronized(order.toList)
      spillPages(all)
      spool.flush()

  /**
    * Forget every page held in memory, and any page added later (the attempt was dropped),
    * returning their bytes. Fetches answer *unknown attempt* from now on
    */
  def discard(): Unit = synchronized {
    discarded = true
    countInMemory(-inMemory)
    inMemory = 0L
    state.foreach(_.memory.clear())
    order.clear()
  }

  /** The spool's index of every page, in (bucket, seq) order, with each bucket's statistics */
  def spoolIndex(attempt: Int): SpoolIndex = synchronized {
    val entries = state
      .toIndexedSeq
      .flatMap { bk =>
        require(
          bk.spooled.size == bk.produced,
          s"Bucket ${bk.index} has ${bk.produced} pages, ${bk.spooled.size} spooled"
        )
        bk.spooled.toIndexedSeq.sortBy(_._1).map((seq, loc) => SpoolEntry(bk.index, seq, loc))
      }
    val stats = state.toIndexedSeq.map(bk => BucketStats(bk.index, bk.produced, bk.rows, bk.bytes))
    SpoolIndex(task, attempt, entries, stats)
  }

  /**
    * Finish this attempt and commit it as `attempt` with `markers`, writing its spool index first
    * under `local` and `durable`. The record the task's marker holds afterwards: another attempt's
    * when that one committed first, and this attempt's output is then abandoned
    */
  def commit(attempt: Int, markers: CommitMarkers): CommitRecord =
    if !synchronized(finishedAll) then
      finish()
    if writeBehind then
      spool.writeIndex(spoolIndex(attempt))
    markers.commit(task, attempt)

  /**
    * The consumers that read `bucket` (every consumer of a broadcast). Until they are set, no page
    * of the bucket is released
    */
  def setReaders(bucket: Int, consumers: Set[String]): Unit = synchronized {
    val bk = state(bucket)
    bk.readers = consumers
    hasReaders = true
    release(bk)
  }

  /** `consumer` acknowledges the pages of `bucket` below `token` */
  def ack(consumer: String, bucket: Int, token: Long): Unit = synchronized {
    ackLocked(state(bucket), consumer, token)
  }

  private def ackLocked(bk: Bucket, consumer: String, token: Long): Unit =
    if token > bk.tokens.getOrElse(consumer, 0L) then
      bk.tokens(consumer) = token
      release(bk)

  /** `consumer` read everything it needs: acknowledges every page of its buckets */
  def finishReader(consumer: String): Unit = synchronized {
    // Every bucket, as its readers may not be set yet; only readers' tokens release pages
    state.foreach { bk =>
      bk.tokens(consumer) = Long.MaxValue
      release(bk)
    }
  }

  private def release(bk: Bucket): Unit =
    if bk.readers != null then
      val upTo =
        if bk.readers.isEmpty then
          bk.produced
        else
          math.min(bk.readers.iterator.map(bk.tokens.getOrElse(_, 0L)).min, bk.produced)
      var seq = bk.acked
      while seq < upTo do
        if !writeBehind then
          dropFromMemory(bk, seq)
          bk.spooled.remove(seq)
        else if bk.spooled.contains(seq) then
          dropFromMemory(bk, seq)
        seq += 1
      if upTo > bk.acked then
        bk.acked = upTo
        if !writeBehind then
          bk.released = upTo

  /**
    * Pages of `bucket` from `token` on, up to about `maxBytes` (at least one page when one is
    * ready), acknowledging the pages below `token` for `consumer`
    */
  def fetch(consumer: String, bucket: Int, token: Long, maxBytes: Long): FetchResult =
    val bk    = state(bucket)
    val found = synchronized {
      if discarded then
        return FetchResult.UnknownAttempt
      // A consumer that switched from another attempt may be ahead of this one: it waits
      if token > bk.produced && finishedAll then
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(s"Fetching ${task.pageKey(bucket, token)} beyond ${bk.produced} pages")
      ackLocked(bk, consumer, token)
      if token < bk.released then
        null
      else
        val out   = IndexedSeq.newBuilder[Either[ExchangePage, SpoolLocation]]
        var seq   = token
        var total = 0L
        var stop  = false
        while !stop && seq < bk.produced && (total == 0 || total < maxBytes) do
          bk.memory.get(seq) match
            case Some(p) =>
              out += Left(p)
              total += p.size
            case scala.None =>
              bk.spooled.get(seq) match
                case Some(loc) =>
                  out += Right(loc)
                  total += loc.length
                case scala.None =>
                  stop = true
          if !stop then
            seq += 1
        (out.result(), seq, finishedAll && seq == bk.produced)
    }
    if found == null then
      FetchResult.Gone
    else
      val (located, next, finished) = found
      val pages                     = located.map {
        case Left(p) =>
          p
        case Right(loc) =>
          spool.read(loc)
      }
      FetchResult.Pages(pages, next, finished)

  end fetch

  /**
    * [[fetch]] from token 0 for each of `buckets` in turn, for `consumer`, up to about `maxBytes`
    * in all: answers for a prefix of `buckets`
    */
  def fetchStarts(
      consumer: String,
      buckets: IndexedSeq[Int],
      maxBytes: Long
  ): IndexedSeq[FetchResult] =
    val out  = IndexedSeq.newBuilder[FetchResult]
    var left = maxBytes
    val it   = buckets.iterator
    while left > 0 && it.hasNext do
      val r = fetch(consumer, it.next(), 0L, left)
      r match
        case FetchResult.Pages(pages, _, _) =>
          left -= pages.iterator.map(_.size.toLong).sum
        case _ =>
      out += r
    out.result()

end ExchangeBuffer
