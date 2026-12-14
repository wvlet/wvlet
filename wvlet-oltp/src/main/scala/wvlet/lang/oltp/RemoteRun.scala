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

import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.cloud.storage.StorageException
import wvlet.lang.api.StatusCode

import java.util.concurrent.atomic.AtomicLong

/**
  * The decoded blocks a replica holds, least recently used dropped first once they take more than
  * `maxBytes`. Shared by every run of a replica.
  */
class BlockCache(maxBytes: Long = 256L << 20):
  private case class Slot(block: BlockRun.Block, bytes: Long)

  private val slots = java.util.LinkedHashMap[(String, Int), Slot](16, 0.75f, true)
  private var used  = 0L

  private val hitCount   = AtomicLong(0)
  private val fetchCount = AtomicLong(0)
  private val fetchBytes = AtomicLong(0)

  /** The block `i` of run `name`, fetched with `load` on a miss */
  def get(name: String, i: Int, length: Int, load: => BlockRun.Block): BlockRun.Block =
    val cached = synchronized(Option(slots.get(name -> i)))
    cached match
      case Some(s) =>
        hitCount.incrementAndGet()
        s.block
      case None =>
        // Two readers may fetch the same block; both get the same immutable bytes
        val b = load
        fetchCount.incrementAndGet()
        fetchBytes.addAndGet(length)
        synchronized {
          if !slots.containsKey(name -> i) then
            val s = Slot(b, b.sizeBytes)
            slots.put(name -> i, s)
            used += s.bytes
            val it = slots.values().iterator()
            while used > maxBytes && it.hasNext do
              used -= it.next().bytes
              it.remove()
        }
        b

  /** Reads served from the cache */
  def hits: Long = hitCount.get()

  /** Blocks fetched from object storage */
  def fetches: Long = fetchCount.get()

  /** Bytes of blocks fetched from object storage */
  def fetchedBytes: Long = fetchBytes.get()

end BlockCache

/**
  * A published run read lazily: the footer and index on first use, then only the blocks a read
  * touches, by range from object storage. A read skips blocks without its key, which reads the same
  * (`Replica.lean`, `read_blocks`).
  */
class RemoteRun(val ref: RunRef, store: ObjectStore, uri: ObjectUri, cache: BlockCache)
    extends VersionedSource:
  @volatile
  private var loaded: BlockRun.Index = null

  // A collected run reads as an expired version, never as damaged data
  private def fetch(offset: Long, length: Long): Array[Byte] =
    try
      store.getRange(uri, offset, length)
    catch
      case e: StorageException if e.isNotFound =>
        throw StatusCode
          .VERSION_EXPIRED
          .newException(s"Run ${ref.name} was collected; move to a newer checkpoint")

  private def index: BlockRun.Index =
    var i = loaded
    if i == null then
      val footer = fetch(ref.size - BlockRun.footerBytes, BlockRun.footerBytes)
      val (offset, length, crc, maxVersion) = BlockRun.decodeFooter(ref.name, footer)
      i = BlockRun.decodeIndex(ref.name, fetch(offset, length), crc, maxVersion)
      loaded = i
    i

  private def block(i: Int): BlockRun.Block =
    val r = index.blocks(i)
    cache.get(ref.name, i, r.length, BlockRun.decodeBlock(ref.name, r, fetch(r.offset, r.length)))

  /** The block that holds `key`'s entries, if any block can */
  private def blockOf(key: Bytes): Int =
    val bs = index.blocks
    var lo = 0
    var hi = bs.size
    // The last block whose first key is at or before `key`
    while lo < hi do
      val mid = (lo + hi) >>> 1
      if bs(mid).firstKey <= key then
        lo = mid + 1
      else
        hi = mid
    lo - 1

  override def get(key: Bytes, v: Long): Option[Versioned] =
    if key < ref.firstKey || key > ref.lastKey || index.blocks.isEmpty then
      None
    else
      val i = blockOf(key)
      if i < 0 then
        None
      else
        val b = block(i)
        val j = b.lowerBound(key, v)
        if j < b.size && b.key(j) == key then
          Some(b.entry(j))
        else
          None

  override def scan(from: Bytes, until: Option[Bytes], v: Long): Iterator[Versioned] =
    if !ref.overlaps(from, until) then
      Iterator.empty
    else
      val start = blockOf(from).max(0)
      val it    = Iterator
        .range(start, index.blocks.size)
        .takeWhile(i => until.forall(u => index.blocks(i).firstKey < u))
        .flatMap(i => block(i).entries)
        .dropWhile(_.key < from)
        .takeWhile(e => until.forall(u => e.key < u))
      VersionedSource.newestPerKey(it, v)

  override def entries: Iterator[Versioned] = Iterator
    .range(0, index.blocks.size)
    .flatMap(i => block(i).entries)

end RemoteRun
