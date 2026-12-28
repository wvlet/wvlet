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
import wvlet.uni.io.CRC32

import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.util.Arrays
import scala.collection.mutable

/**
  * The layout of a sorted run's file, on local disk and on object storage. A read fetches only the
  * blocks it touches:
  *
  *   - data blocks: entries in (key, newest version first) order, each a key length and key, the
  *     version, and a value length (or -1 for a delete) and value. A block ends only between two
  *     keys, so all versions of a key are in one block.
  *   - leaves, each after the data blocks it covers: the number of 8-byte words of a Bloom filter
  *     over the keys of those blocks, the filter, and one entry per block, written as a data block:
  *     the block's first key, version 0, and its offset (8 bytes), length, and CRC32 (4 each).
  *   - the root: the number of entries, the run's max version, its last key (length and bytes), and
  *     one entry per leaf, as in a leaf.
  *   - the footer: the root's offset (8 bytes), length and CRC32 (4 each), the run's max version
  *     (8), and the magic (4).
  *
  * Layout 1 has no leaves and no filters: its footer points to a flat index of all blocks. Runs
  * published by older builds have it.
  */
object BlockRun:
  private val magicV1     = 0x57564f42 // "WVOB"
  private val magic       = 0x57564f32 // "WVO2"
  val footerBytes: Int    = 28
  val defaultBlockBytes   = 4096
  private val leafBytes   = 4096
  private val entryHeader = 16
  private val refBytes    = 16

  /** The place of a block or a leaf in the file */
  case class BlockRef(offset: Long, length: Int, crc: Int)

  /** An encoded run, its number of entries, and its first and last keys (empty without entries) */
  case class Encoded(bytes: Array[Byte], firstKey: Bytes, lastKey: Bytes, entries: Long)

  /** What a [[Writer]] wrote */
  case class Summary(size: Long, entries: Long, firstKey: Bytes, lastKey: Bytes)

  private def corrupt(name: String, msg: String) = StatusCode
    .CORRUPTED_DATA_FILE
    .newException(s"Sorted run ${name}: ${msg}")

  /** Encodes `entries`, in (key, newest version first) order, into blocks of about `blockBytes` */
  def encode(
      entries: Iterator[Versioned],
      maxVersion: Long,
      blockBytes: Int = defaultBlockBytes
  ): Encoded =
    val out = ByteArrayOutputStream()
    val w   = Writer(b => out.write(b, 0, b.length), maxVersion, blockBytes)
    entries.foreach(w.add)
    val s = w.finish()
    Encoded(out.toByteArray, s.firstKey, s.lastKey, s.entries)

  /**
    * Writes one run through `out`, which receives the file's bytes in order. It holds one leaf's
    * worth of blocks and the root in memory, not the run.
    */
  class Writer(out: Array[Byte] => Unit, maxVersion: Long, blockBytes: Int = defaultBlockBytes):
    private val block       = ByteArrayOutputStream()
    private val leaf        = ByteArrayOutputStream()
    private val root        = ByteArrayOutputStream()
    private var hashes      = mutable.ArrayBuffer.empty[Long]
    private var blockFirst  = Option.empty[Bytes]
    private var leafFirst   = Option.empty[Bytes]
    private var firstKey    = Option.empty[Bytes]
    private var last: Bytes = null
    private var offset      = 0L
    private var count       = 0L

    /** The bytes written or waiting in the current block */
    def size: Long = offset + block.size()

    /** The key of the last entry, or null */
    def lastKey: Bytes = last

    def add(e: Versioned): Unit =
      val entryBytes = entryHeader + e.key.length + e.value.fold(0)(_.length)
      if last == null || e.key != last then
        if block.size() > 0 && block.size() + entryBytes > blockBytes then
          endBlock()
        hashes += Filter.hash(e.key)
      if blockFirst.isEmpty then
        blockFirst = Some(e.key)
      if firstKey.isEmpty then
        firstKey = Some(e.key)
      writeEntry(block, e)
      last = e.key
      count += 1

    private def write(bytes: Array[Byte]): BlockRef =
      val ref = BlockRef(offset, bytes.length, CRC32.compute(bytes, 0, bytes.length))
      out(bytes)
      offset += bytes.length
      ref

    private def endBlock(): Unit = blockFirst.foreach { k =>
      writeRef(leaf, k, write(block.toByteArray))
      block.reset()
      blockFirst = None
      if leafFirst.isEmpty then
        leafFirst = Some(k)
      if leaf.size() + Filter.bytes(hashes.size) >= leafBytes then
        endLeaf()
    }

    private def endLeaf(): Unit = leafFirst.foreach { k =>
      val filter = Filter.build(hashes)
      val buf    = ByteBuffer.allocate(4 + filter.length * 8 + leaf.size())
      buf.putInt(filter.length)
      filter.foreach(buf.putLong)
      buf.put(leaf.toByteArray)
      writeRef(root, k, write(buf.array()))
      leaf.reset()
      hashes = mutable.ArrayBuffer.empty[Long]
      leafFirst = None
    }

    /** Writes the remaining blocks, the root, and the footer */
    def finish(): Summary =
      endBlock()
      endLeaf()
      val lastKey = Option(last).getOrElse(Bytes.empty)
      val head    = ByteBuffer.allocate(20 + lastKey.length)
      head.putLong(count).putLong(maxVersion).putInt(lastKey.length).put(lastKey.unsafeArray)
      val ref    = write(head.array() ++ root.toByteArray)
      val footer = ByteBuffer.allocate(footerBytes)
      footer
        .putLong(ref.offset)
        .putInt(ref.length)
        .putInt(ref.crc)
        .putLong(maxVersion)
        .putInt(magic)
      out(footer.array())
      Summary(offset + footerBytes, count, firstKey.getOrElse(Bytes.empty), lastKey)

  end Writer

  private def writeEntry(out: ByteArrayOutputStream, e: Versioned): Unit =
    val buf = ByteBuffer.allocate(entryHeader + e.key.length + e.value.fold(0)(_.length))
    buf.putInt(e.key.length).put(e.key.unsafeArray).putLong(e.version)
    e.value match
      case Some(x) =>
        buf.putInt(x.length).put(x.unsafeArray)
      case None =>
        buf.putInt(-1)
    out.write(buf.array(), 0, buf.capacity())

  private def writeRef(out: ByteArrayOutputStream, firstKey: Bytes, r: BlockRef): Unit =
    val v = ByteBuffer.allocate(refBytes).putLong(r.offset).putInt(r.length).putInt(r.crc).array()
    writeEntry(out, Versioned(firstKey, 0L, Some(Bytes.wrap(v))))

  /** The Bloom filter of a leaf: 10 bits per key and 6 probes, so about 1% false positives */
  private object Filter:
    private val bitsPerKey = 10
    private val probes     = 6

    // Part of the file format: FNV-1a over the key, then a multiply-shift mix
    def hash(key: Bytes): Long =
      val a = key.unsafeArray
      var x = 0xcbf29ce484222325L
      var i = 0
      while i < a.length do
        x = (x ^ (a(i) & 0xff)) * 0x100000001b3L
        i += 1
      x = (x ^ (x >>> 32)) * 0x9e3779b97f4a7c15L
      x ^ (x >>> 32)

    private def bit(h: Long, i: Int, bits: Long): Long =
      val x = h.toInt + i * ((h >>> 32).toInt | 1)
      ((x & 0xffffffffL) * bits) >>> 32

    /** The size of the filter of `keys` keys */
    def bytes(keys: Int): Int = ((keys.toLong * bitsPerKey + 63) / 64 * 8).toInt

    def build(hashes: mutable.ArrayBuffer[Long]): Array[Long] =
      val words = new Array[Long](bytes(hashes.size) / 8)
      val bits  = words.length * 64L
      hashes.foreach { h =>
        var i = 0
        while i < probes do
          val b = bit(h, i, bits)
          words((b >>> 6).toInt) |= 1L << (b & 63)
          i += 1
      }
      words

    def mayContain(words: Array[Long], h: Long): Boolean =
      val bits = words.length * 64L
      var i    = 0
      while i < probes && {
          val b = bit(h, i, bits)
          (words((b >>> 6).toInt) & (1L << (b & 63))) != 0
        }
      do
        i += 1
      i == probes

  end Filter

  /** A part of a run that a [[BlockCache]] holds */
  sealed trait Cached:
    /** The approximate memory it takes */
    def heapBytes: Long

  /**
    * The entries of one block, kept as the file's bytes and decoded as they are read, so that a
    * cached block takes little more memory than its bytes
    */
  final class Block private[BlockRun] (bytes: Array[Byte], starts: Array[Int]) extends Cached:
    private val buf = ByteBuffer.wrap(bytes)

    def size: Int = starts.length

    override def heapBytes: Long = bytes.length + starts.length * 4L + 160

    private def keyEnd(i: Int): Int = starts(i) + 4 + buf.getInt(starts(i))

    private def compareKey(i: Int, key: Bytes): Int = Arrays.compareUnsigned(
      bytes,
      starts(i) + 4,
      keyEnd(i),
      key.unsafeArray,
      0,
      key.length
    )

    private def version(i: Int): Long = buf.getLong(keyEnd(i))

    /** The first index whose entry is at or after (key, version) */
    def lowerBound(key: Bytes, version: Long): Int =
      var lo = 0
      var hi = size
      while lo < hi do
        val mid    = (lo + hi) >>> 1
        val c      = compareKey(mid, key)
        val before = c < 0 || (c == 0 && this.version(mid) > version)
        if before then
          lo = mid + 1
        else
          hi = mid
      lo

    /** The last index whose key is at or before `key`, or -1 */
    def lastAtOrBefore(key: Bytes): Int =
      var lo = 0
      var hi = size
      while lo < hi do
        val mid = (lo + hi) >>> 1
        if compareKey(mid, key) <= 0 then
          lo = mid + 1
        else
          hi = mid
      lo - 1

    def hasKey(i: Int, key: Bytes): Boolean = compareKey(i, key) == 0

    def key(i: Int): Bytes = Bytes.wrap(Arrays.copyOfRange(bytes, starts(i) + 4, keyEnd(i)))

    def entry(i: Int): Versioned =
      val e   = keyEnd(i)
      val len = buf.getInt(e + 8)
      Versioned(
        key(i),
        buf.getLong(e),
        if len < 0 then
          None
        else
          Some(Bytes.wrap(Arrays.copyOfRange(bytes, e + 12, e + 12 + len)))
      )

    def entries: Iterator[Versioned] = Iterator.range(0, size).map(entry)

    /** The entries from index `from` on */
    def entriesFrom(from: Int): Iterator[Versioned] = Iterator.range(from, size).map(entry)

    /** Whether every value is as long as the place of a block */
    def hasRefs: Boolean = (0 until size).forall(i => buf.getInt(keyEnd(i) + 8) == 16)

    /** The block or leaf that entry `i` of an index points to */
    def ref(i: Int): BlockRef =
      val v = keyEnd(i) + 12
      BlockRef(buf.getLong(v), buf.getInt(v + 8), buf.getInt(v + 12))

  end Block

  /** The index of a stretch of data blocks, and the filter of their keys (none in layout 1) */
  final class Leaf private[BlockRun] (filter: Option[Array[Long]], val refs: Block) extends Cached:
    override def heapBytes: Long = filter.fold(0L)(_.length * 8L) + refs.heapBytes + 64

    /** Whether a block of this leaf may hold `key` */
    def mayContain(key: Bytes): Boolean = filter.forall(Filter.mayContain(_, Filter.hash(key)))

  /** What a reader keeps in memory of a run: where its leaves are */
  final class Root private[BlockRun] (
      val leaves: Block,
      val lastKey: Bytes,
      val maxVersion: Long,
      val entries: Long,
      // Layout 1 has one leaf, which the root holds
      val onlyLeaf: Option[Leaf]
  )

  /** The place of the root (or of layout 1's index), and whether the run has layout 1 */
  case class Footer(root: BlockRef, maxVersion: Long, isV1: Boolean)

  def decodeFooter(name: String, footer: Array[Byte]): Footer =
    if footer.length != footerBytes then
      throw corrupt(name, "too short")
    val b          = ByteBuffer.wrap(footer)
    val ref        = BlockRef(b.getLong(), b.getInt(), b.getInt())
    val maxVersion = b.getLong()
    val m          = b.getInt()
    if m != magic && m != magicV1 then
      throw corrupt(name, "bad magic")
    if ref.offset < 0 || ref.length < 0 then
      throw corrupt(name, "bad footer")
    Footer(ref, maxVersion, m == magicV1)

  def decodeRoot(name: String, footer: Footer, bytes: Array[Byte]): Root =
    decoding(name) {
      check(name, footer.root, bytes)
      val b = ByteBuffer.wrap(bytes)
      if footer.isV1 then
        decodeV1Index(name, footer, b)
      else
        val entries    = b.getLong()
        val maxVersion = b.getLong()
        if maxVersion != footer.maxVersion then
          throw corrupt(name, "bad footer")
        val lastKey = TxnRecordCodec.readBytes(b)
        val leaves  = refsOf(
          name,
          footer.root,
          Arrays.copyOfRange(bytes, b.position(), bytes.length)
        )
        Root(leaves, Bytes.wrap(lastKey), maxVersion, entries, None)
    }

  private def decodeV1Index(name: String, footer: Footer, b: ByteBuffer): Root =
    def key(): Bytes = Bytes.wrap(TxnRecordCodec.readBytes(b))
    val refs         = ByteArrayOutputStream()
    var n            = b.getInt()
    while n > 0 do
      val ref = BlockRef(b.getLong(), b.getInt(), b.getInt())
      writeRef(refs, key(), ref)
      n -= 1
    val block = refsOf(name, footer.root, refs.toByteArray)
    Root(block, key(), footer.maxVersion, -1L, Some(Leaf(None, block)))

  private def check(name: String, ref: BlockRef, bytes: Array[Byte]): Unit =
    if bytes.length != ref.length || CRC32.compute(bytes, 0, bytes.length) != ref.crc then
      throw corrupt(name, s"CRC mismatch at ${ref.offset}")

  /** The block at `ref` whose bytes are `bytes`, checked against its CRC */
  def decodeBlock(name: String, ref: BlockRef, bytes: Array[Byte]): Block =
    check(name, ref, bytes)
    blockOf(name, ref, bytes)

  /** The leaf at `ref` whose bytes are `bytes`, checked against its CRC */
  def decodeLeaf(name: String, ref: BlockRef, bytes: Array[Byte]): Leaf =
    decoding(name) {
      check(name, ref, bytes)
      val b      = ByteBuffer.wrap(bytes)
      val filter = Array.fill(TxnRecordCodec.readCount(b, 8))(b.getLong())
      if filter.isEmpty then
        throw corrupt(name, s"no filter at ${ref.offset}")
      Leaf(Some(filter), refsOf(name, ref, Arrays.copyOfRange(bytes, b.position(), bytes.length)))
    }

  private def decoding[A](name: String)(body: => A): A =
    try
      body
    catch
      case _: java.nio.BufferUnderflowException =>
        throw corrupt(name, "a part ends early")

  // An index block, whose values are all places of blocks
  private def refsOf(name: String, ref: BlockRef, bytes: Array[Byte]): Block =
    val block = blockOf(name, ref, bytes)
    if !block.hasRefs then
      throw corrupt(name, s"bad index at ${ref.offset}")
    block

  private def blockOf(name: String, ref: BlockRef, bytes: Array[Byte]): Block =
    val b      = ByteBuffer.wrap(bytes)
    val starts = mutable.ArrayBuilder.ofInt()
    var pos    = 0
    while pos < bytes.length do
      starts += pos
      if bytes.length - pos < 4 then
        throw corrupt(name, s"bad entry at ${ref.offset}")
      // Lengths are read before use, so damage that a CRC missed fails here and not in a read
      val keyLength = b.getInt(pos)
      val value     = pos + 12L + keyLength
      if keyLength < 0 || value + 4 > bytes.length then
        throw corrupt(name, s"bad entry at ${ref.offset}")
      val end = value + 4 + b.getInt(value.toInt).max(0)
      if end > bytes.length then
        throw corrupt(name, s"bad entry at ${ref.offset}")
      pos = end.toInt
    Block(bytes, starts.result())

end BlockRun
