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
package wvlet.lang.engine.exec

import wvlet.lang.engine.vector.*

import java.util.concurrent.atomic.AtomicLong
import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * Fills a spilled build's Bloom filter ([[JoinSpill]]) in tasks of `runner`, one per routed batch
  * (`spill_bloom_parallel_fill`). They OR their bits into the one shared array ([[AtomicWords]]): a
  * filter per thread would take the filter's size (up to 256 MB) times the parallelism.
  *
  * The batches in flight hold their key columns and hashes, which are reserved, at most `capBytes`
  * of them and at most twice the parallelism of batches. [[add]] waits for the oldest past that. A
  * batch that doesn't fit the cap alone, or that the query has no room for, is the caller's to
  * fill, after every task in flight has ended. A batch of fewer than `minRows` rows isn't worth a
  * task: [[add]] fills it, atomically too.
  *
  * Used by one thread. The filter may be read, or dropped, only after [[drain]] or [[abort]]. A
  * batch no task has started is filled by the thread that waits for it ([[ComputeOnce]]), so a
  * caller that is itself a task of `runner` never waits for a task queued behind it
  */
final class BloomFill(
    words: Array[Long],
    shift: Int,
    types: IndexedSeq[PType],
    runner: TaskRunner,
    memory: MemoryContext,
    val capBytes: Long,
    minRows: Int = BloomFill.MinRows
):
  import BloomFill.*

  private val maxInFlight = 2 * runner.parallelism

  // Tells queued tasks not to start
  @volatile
  private var stopped = false

  private final class Task(val bytes: Long, held: MemoryContext, fill: () => Unit):
    private val once                            = ComputeOnce(fill)
    private var handle: TaskRunner.Handle[Unit] = null

    def submit(): Unit = handle = runner.submit(() => once.runUnless(() => stopped))

    def isDone: Boolean = once.isDone

    /** Wait for the task, filling here unless it has started */
    def get(): Unit = once.get()

    def cancel(): Unit =
      if handle != null then
        handle.cancel()

    def awaitIfStarted(): Unit = once.awaitIfStarted()

    def release(): Unit =
      cancel()
      held.release()

  // The calling thread's, for small batches
  private val hashers       = JoinSpill.bloomHashers(types)
  private val inFlight      = mutable.Queue.empty[Task]
  private var inFlightBytes = 0L

  /**
    * Fill the filter with the keys `raw` (`n` rows), whose seeded hashes are `h`, in a task. False
    * when the caller has to: no task is in flight then
    */
  def add(raw: Array[Vec], n: Int, h: Array[Int]): Boolean =
    if n < minRows then
      fill(raw, n, h, hashers)
      return true
    // What ended tasks held returns now, not when a limit is reached
    while inFlight.nonEmpty && inFlight.head.isDone do
      waitOldest()
    val bytes = bytesOf(raw, n)
    if bytes > capBytes then
      drain()
      return false
    while inFlight.nonEmpty && (inFlight.size >= maxInFlight || inFlightBytes + bytes > capBytes) do
      waitOldest()
    val held = memory.child()
    if !held.reserveIfRoom(bytes) then
      drain()
      false
    else
      val t = Task(bytes, held, () => fill(raw, n, h, JoinSpill.bloomHashers(types)))
      // In the queue first, so that a failed submit leaves nothing behind that abort misses
      inFlight.enqueue(t)
      inFlightBytes += bytes
      peakBytes.accumulateAndGet(inFlightBytes, math.max(_, _))
      t.submit()
      batchesFilled.incrementAndGet()
      true

  private def fill(raw: Array[Vec], n: Int, h: Array[Int], hashers: IndexedSeq[GroupTable]): Unit =
    QueryToken.check()
    val x = JoinSpill.bloomHashes(hashers, raw, n, h)
    var i = 0
    while i < n do
      if !JoinSpill.anyNull(raw, i) then
        AtomicWords.or(words, (x(i) >>> shift).toInt, RowKeyFilter.maskOf(x(i)))
      i += 1

  // The task stays in the queue until it has ended: a wait that is interrupted leaves it to abort
  private def waitOldest(): Unit =
    inFlight.head.get()
    val t = inFlight.dequeue()
    inFlightBytes -= t.bytes
    t.release()

  /** Wait for every batch in flight, raising the first failure (call [[abort]] then) */
  def drain(): Unit =
    while inFlight.nonEmpty do
      waitOldest()

  /**
    * Give up the batches in flight (after a failure): no queued task starts, the running ones are
    * waited for, and the reservations return. Raises nothing
    */
  def abort(): Unit =
    stopped = true
    var interrupted = false
    inFlight.foreach(_.cancel())
    inFlight.foreach { t =>
      var ended = false
      while !ended do
        try
          t.awaitIfStarted()
          ended = true
        catch
          // An interrupt ends only the wait, and it clears the interrupt flag
          case _: InterruptedException =>
            interrupted = true
          case NonFatal(_) =>
      t.release()
    }
    inFlight.clear()
    inFlightBytes = 0L
    if interrupted then
      TaskRunner.restoreInterrupt()

end BloomFill

object BloomFill:
  /** The most bytes of the batches in flight, but at most the share of the Bloom filter itself */
  inline val MaxBytes = 64L << 20

  /** The rows below which a batch is filled by the calling thread */
  inline val MinRows = 1024

  // What a task's hasher of one key column allocates (a GroupTable's slots and group arrays)
  private inline val HasherBytes = 16L << 10

  /** Batches filled in tasks, and the most bytes one fill had in flight (for tests and benches) */
  val batchesFilled: AtomicLong = AtomicLong(0)
  val peakBytes: AtomicLong     = AtomicLong(0)

  /** The cap under a spill threshold of `thresholdBytes`: 1/64 of it, at most [[MaxBytes]] */
  def capBytes(thresholdBytes: Long): Long = math.min(
    MaxBytes,
    thresholdBytes / JoinSpill.BloomFraction
  )

  /**
    * The estimated bytes a batch in flight holds: its key columns, the seeded hash (4), and what
    * its task allocates: the Bloom hash (8) and one column's hash (4) per row, and for keys of
    * several columns a hasher of each
    */
  private[exec] def bytesOf(raw: Array[Vec], n: Int): Long =
    val hashers =
      if raw.length > 1 then
        HasherBytes * raw.length
      else
        0L
    16L * n + hashers + raw.iterator.map(MemoryContext.estimatedBytes(_)).sum

  /**
    * The smallest cap that uses tasks (a spill threshold of 2 GB). Below it the cap holds one batch
    * or a few, so the reading thread waits for each task instead of overlapping it: TPC-DS q97 at
    * SF10 with a 256 MB threshold (a 4 MB cap, one batch) took 1.15 times as long
    */
  inline val MinCapBytes = 32L << 20

  /** [[MinCapBytes]], lower in tests that use small thresholds */
  @volatile
  private[exec] var minCapBytes: Long = MinCapBytes

  /** A fill in tasks of `runner`, null where one thread fills */
  def of(
      words: Array[Long],
      shift: Int,
      types: IndexedSeq[PType],
      runner: TaskRunner,
      memory: MemoryContext
  ): BloomFill =
    val cap = capBytes(memory.spillThresholdBytes)
    if !AtomicWords.isSupported || runner.parallelism <= 1 || cap < minCapBytes then
      null
    else
      BloomFill(words, shift, types, runner, memory, cap)

end BloomFill
