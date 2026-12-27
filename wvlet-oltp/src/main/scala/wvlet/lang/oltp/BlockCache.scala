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

import java.util.ArrayDeque
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicLongArray
import java.util.concurrent.atomic.LongAdder

/**
  * The buffer of the blocks that reads of runs fetched: data blocks and index leaves together, at
  * most `maxBytes` of memory. One is shared by every run of a store or a replica.
  *
  * Eviction gives a block a second chance: a block read again since it was last looked at stays, so
  * a scan that reads blocks once doesn't push out the blocks that point reads use. A hit takes no
  * lock.
  *
  * Once the buffer is full, a block that a scan fetched is kept only when a scan fetched it before,
  * not long ago. Blocks that are kept just to be dropped later survive young garbage collections,
  * and copying them makes the pauses longer.
  */
class BlockCache(val maxBytes: Long = 256L << 20):
  import BlockCache.*

  private final class Slot(val key: Key, val block: BlockRun.Cached):
    val bytes: Long = block.heapBytes + slotOverhead
    @volatile
    var referenced = false

  private val slots = ConcurrentHashMap[Key, Slot]()
  // Slots in the order the eviction looks at them; it and `used` are guarded by `this`
  private val clock = ArrayDeque[Slot]()
  @volatile
  private var used = 0L

  // The hashes of the blocks that scans fetched while the buffer was full, each until another block
  // takes its place, so about as many as the buffer has blocks
  private val passed =
    val n = (maxBytes / BlockRun.defaultBlockBytes).max(1L).min(1L << 24).toInt
    AtomicLongArray(Integer.highestOneBit(n))

  private val hitCount      = LongAdder()
  private val fetchCount    = LongAdder()
  private val fetchBytes    = LongAdder()
  private val evictionCount = LongAdder()

  /**
    * The part at `offset` of the run with id `run`, fetched with `load` (`length` bytes) on a miss
    *
    * @param scanned
    *   whether a scan reads it, so that a full buffer keeps it only when scans fetch it again
    */
  def get[A <: BlockRun.Cached](run: Long, offset: Long, length: Int, scanned: Boolean = false)(
      load: => A
  ): A =
    val key  = Key(run, offset)
    val slot = slots.get(key)
    if slot != null then
      hitCount.increment()
      if !slot.referenced then
        slot.referenced = true
      slot.block.asInstanceOf[A]
    else
      // Two readers may fetch the same block; both get the same immutable bytes
      val b = load
      fetchCount.increment()
      fetchBytes.add(length)
      val s = Slot(key, b)
      if !scanned || used + s.bytes <= maxBytes || fetchedAgain(key) then
        add(s)
      b

  /** Whether `key` is among the blocks that scans fetched lately; it is from now on */
  private def fetchedAgain(key: Key): Boolean =
    val h = key.hash
    passed.getAndSet((h >>> 32).toInt & (passed.length() - 1), h) == h

  /** The part at `offset` of the run if it is held, without counting as a read of it */
  def peek(run: Long, offset: Long): Option[BlockRun.Cached] = Option(slots.get(Key(run, offset)))
    .map(_.block)

  private def add(s: Slot): Unit =
    // A block larger than the buffer is read without being kept
    if s.bytes <= maxBytes then
      synchronized {
        if slots.putIfAbsent(s.key, s) == null then
          used += s.bytes
          while used > maxBytes do
            val old = clock.poll()
            if old.referenced then
              old.referenced = false
              clock.add(old)
            else
              slots.remove(old.key)
              used -= old.bytes
              evictionCount.increment()
          clock.add(s)
      }

  /** Reads served from the buffer */
  def hits: Long = hitCount.sum()

  /** Blocks fetched from the runs' files or objects */
  def fetches: Long = fetchCount.sum()

  /** Bytes of the fetched blocks */
  def fetchedBytes: Long = fetchBytes.sum()

  /** Blocks dropped to make room */
  def evictions: Long = evictionCount.sum()

  /** The approximate memory the held blocks take */
  def usedBytes: Long = used

  /** The counters now */
  def stats: Stats = Stats(maxBytes, usedBytes, hits, fetches, evictions)

end BlockCache

object BlockCache:
  // The slot, its key, and its map and queue entries
  private val slotOverhead = 128L
  private val runIds       = AtomicLong(0)

  /** An id for a run's blocks in the buffer, unique in this process */
  private[oltp] def newRunId(): Long = runIds.incrementAndGet()

  private final case class Key(run: Long, offset: Long):
    def hash: Long               = (run * 0x9e3779b97f4a7c15L + offset) * 0xbf58476d1ce4e5b9L
    override def hashCode(): Int = (hash >>> 32).toInt

  /**
    * Counters of a buffer
    *
    * @param maxBytes
    *   the buffer's limit
    * @param usedBytes
    *   the memory its blocks take
    * @param hits
    *   reads served from it
    * @param misses
    *   reads that fetched a block
    * @param evictions
    *   blocks dropped to make room
    */
  case class Stats(maxBytes: Long, usedBytes: Long, hits: Long, misses: Long, evictions: Long)

  /** The default limit of a store's buffer: a quarter of the maximum heap, and at least 64 MB */
  def defaultStoreBytes: Long = (Runtime.getRuntime.maxMemory() / 4).max(64L << 20)

end BlockCache
