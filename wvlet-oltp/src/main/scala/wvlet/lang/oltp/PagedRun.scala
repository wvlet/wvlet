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

/**
  * A run in the layout of [[BlockRun]], read lazily: its root on first use, and then only the
  * leaves and data blocks a read touches, through `cache`. A read skips blocks without its key,
  * which reads the same (`Replica.lean`, `read_blocks`).
  */
abstract class PagedRun(val name: String, cache: BlockCache) extends VersionedSource:
  private val id = BlockCache.newRunId()

  @volatile
  private var loaded: BlockRun.Root = null

  /** The size of the run's file or object */
  protected def fileSize: Long

  /** The `length` bytes at `offset` */
  protected def fetch(offset: Long, length: Int): Array[Byte]

  /** Whether a full buffer keeps every block that a scan fetched */
  protected def keepsScannedBlocks: Boolean = false

  protected def root: BlockRun.Root =
    var r = loaded
    if r == null then
      if fileSize < BlockRun.footerBytes then
        throw StatusCode.CORRUPTED_DATA_FILE.newException(s"Sorted run ${name}: too short")
      val footer = BlockRun.decodeFooter(
        name,
        fetch(fileSize - BlockRun.footerBytes, BlockRun.footerBytes)
      )
      if footer.root.offset > fileSize - footer.root.length then
        throw StatusCode.CORRUPTED_DATA_FILE.newException(s"Sorted run ${name}: bad footer")
      r = BlockRun.decodeRoot(name, footer, fetch(footer.root.offset, footer.root.length))
      loaded = r
    r

  private def fetch(r: BlockRun.BlockRef): Array[Byte] =
    if r.offset < 0 || r.length < 0 || r.offset > fileSize - r.length then
      throw StatusCode
        .CORRUPTED_DATA_FILE
        .newException(s"Sorted run ${name}: a block at ${r.offset} is outside of the file")
    fetch(r.offset, r.length)

  private def leafCount: Int =
    if root.onlyLeaf.isDefined then
      1
    else
      root.leaves.size

  private def leaf(i: Int): BlockRun.Leaf =
    root.onlyLeaf match
      case Some(l) =>
        l
      case None =>
        val r = root.leaves.ref(i)
        cache.get(id, r.offset, r.length)(BlockRun.decodeLeaf(name, r, fetch(r)))

  /** The leaf that covers `key`, or -1 when the key is before the run's first one */
  private def leafOf(key: Bytes): Int =
    if root.onlyLeaf.isDefined then
      0
    else
      root.leaves.lastAtOrBefore(key)

  private def block(r: BlockRun.BlockRef, scanned: Boolean = false): BlockRun.Block =
    cache.get(id, r.offset, r.length, scanned)(BlockRun.decodeBlock(name, r, fetch(r)))

  override def get(key: Bytes, v: Long): Option[Versioned] =
    val l = leafOf(key)
    if l < 0 then
      None
    else
      val refs = leaf(l)
      val i    =
        if refs.mayContain(key) then
          refs.refs.lastAtOrBefore(key)
        else
          -1
      if i < 0 then
        None
      else
        val b = block(refs.refs.ref(i))
        val j = b.lowerBound(key, v)
        if j < b.size && b.hasKey(j, key) then
          Some(b.entry(j))
        else
          None

  override def scan(from: Bytes, until: Option[Bytes], v: Long): Iterator[Versioned] =
    val first = leafOf(from).max(0)
    val it    = Iterator
      .range(first, leafCount)
      .flatMap { l =>
        val refs  = leaf(l).refs
        val start =
          if l == first then
            refs.lastAtOrBefore(from).max(0)
          else
            0
        Iterator.range(start, refs.size).map(i => refs -> i)
      }
      .takeWhile((refs, i) => until.forall(u => refs.key(i) < u))
      .flatMap { (refs, i) =>
        val b = block(refs.ref(i), scanned = !keepsScannedBlocks)
        b.entriesFrom(b.lowerBound(from, Long.MaxValue))
      }
      .takeWhile(e => until.forall(e.key < _))
    VersionedSource.newestPerKey(it, v)

  override def readsToScan(from: Bytes, until: Option[Bytes]): Boolean =
    loaded == null || {
      val i    = leafOf(from).max(0)
      val held = root
        .onlyLeaf
        .orElse {
          if i < leafCount then
            cache.peek(id, root.leaves.ref(i).offset)
          else
            None
        }
      held match
        case Some(l: BlockRun.Leaf) if l.refs.size > 0 =>
          cache.peek(id, l.refs.ref(l.refs.lastAtOrBefore(from).max(0)).offset).isEmpty
        case _ =>
          leafCount > 0
    }

  /**
    * Every entry, read in stretches of blocks without the buffer, so that a compaction doesn't push
    * out what reads use
    */
  override def entries: Iterator[Versioned] = Iterator
    .range(0, leafCount)
    .flatMap { l =>
      val refs = readLeaf(l).refs
      stretches(Iterator.range(0, refs.size).map(refs.ref)).flatMap { rs =>
        val start = rs.head.offset
        val bytes = fetch(start, (rs.last.offset + rs.last.length - start).toInt)
        rs.iterator
          .flatMap { r =>
            val at = (r.offset - start).toInt
            BlockRun
              .decodeBlock(name, r, java.util.Arrays.copyOfRange(bytes, at, at + r.length))
              .entries
          }
      }
    }

  private def readLeaf(i: Int): BlockRun.Leaf = root
    .onlyLeaf
    .getOrElse {
      val r = root.leaves.ref(i)
      BlockRun.decodeLeaf(name, r, fetch(r))
    }

  // Groups adjacent blocks into reads of at most `PagedRun.stretchBytes`, or one block
  private def stretches(refs: Iterator[BlockRun.BlockRef]): Iterator[Vector[BlockRun.BlockRef]] =
    val in = refs.buffered
    new Iterator[Vector[BlockRun.BlockRef]]:
      override def hasNext: Boolean                  = in.hasNext
      override def next(): Vector[BlockRun.BlockRef] =
        val out   = Vector.newBuilder[BlockRun.BlockRef]
        val start = in.head.offset
        out += in.next()
        while in.hasNext && in.head.offset + in.head.length - start <= PagedRun.stretchBytes do
          out += in.next()
        out.result()

end PagedRun

object PagedRun:
  private val stretchBytes = 1 << 20

/** A published run, read by range from object storage */
class RemoteRun(val ref: RunRef, store: ObjectStore, uri: ObjectUri, cache: BlockCache)
    extends PagedRun(ref.name, cache):
  override protected def fileSize: Long = ref.size

  // Fetching a block again costs a request to the object store
  override protected def keepsScannedBlocks: Boolean = true

  // A collected run reads as an expired version, never as damaged data
  override protected def fetch(offset: Long, length: Int): Array[Byte] =
    try
      store.getRange(uri, offset, length)
    catch
      case e: StorageException if e.isNotFound =>
        throw StatusCode
          .VERSION_EXPIRED
          .newException(s"Run ${ref.name} was collected; move to a newer checkpoint")

  // The entries of a large transaction don't have their version inside
  private val committedAt = Option.when(ref.isTxn)(ref.maxVersion)

  override def get(key: Bytes, v: Long): Option[Versioned] =
    if key < ref.firstKey || key > ref.lastKey || committedAt.exists(_ > v) then
      None
    else
      super.get(key, v).map(versioned)

  private def versioned(e: Versioned): Versioned = committedAt.fold(e)(c => e.copy(version = c))

  override def readsToScan(from: Bytes, until: Option[Bytes]): Boolean =
    ref.overlaps(from, until) && super.readsToScan(from, until)

  override def scan(from: Bytes, until: Option[Bytes], v: Long): Iterator[Versioned] =
    if !ref.overlaps(from, until) || committedAt.exists(_ > v) then
      Iterator.empty
    else
      super.scan(from, until, v).map(versioned)

  override def entries: Iterator[Versioned] = super.entries.map(versioned)

end RemoteRun
