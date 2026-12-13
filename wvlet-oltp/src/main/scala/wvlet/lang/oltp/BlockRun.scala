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

import java.nio.ByteBuffer
import scala.collection.mutable

/**
  * The layout of a sorted run published to object storage, which a replica reads block by block:
  *
  *   - blocks of entries in (key, newest version first) order, each entry as in [[SortedRun]] (key
  *     length and key, version, value length or -1 and value). A block ends only between two keys,
  *     so all versions of a key are in one block.
  *   - the index: the block count, then per block its offset, length, CRC32, and first key (length
  *     and bytes), then the run's last key.
  *   - the footer: the index's offset (8 bytes), length and CRC32 (4 each), the run's max version
  *     (8), and the magic (4).
  */
object BlockRun:
  private val magic       = 0x57564f42 // "WVOB"
  val footerBytes: Int    = 28
  val defaultBlockBytes   = 4096
  private val entryHeader = 16

  /** A block's place in the file and the first key it holds */
  case class BlockRef(offset: Long, length: Int, crc: Int, firstKey: Bytes)

  /** The index of a run: its blocks and its last key */
  case class Index(blocks: IndexedSeq[BlockRef], lastKey: Bytes, maxVersion: Long)

  /** An encoded run and its first and last keys (empty for a run without entries) */
  case class Encoded(bytes: Array[Byte], firstKey: Bytes, lastKey: Bytes)

  /** Encodes `entries`, in (key, newest version first) order, into blocks of about `blockBytes` */
  def encode(
      entries: Iterator[Versioned],
      maxVersion: Long,
      blockBytes: Int = defaultBlockBytes
  ): Encoded =
    val out    = java.io.ByteArrayOutputStream()
    val refs   = IndexedSeq.newBuilder[BlockRef]
    val block  = java.io.ByteArrayOutputStream()
    var first  = Option.empty[Bytes]
    var last   = Bytes.empty
    var offset = 0L

    def flush(): Unit = first.foreach { k =>
      val bytes = block.toByteArray
      refs += BlockRef(offset, bytes.length, CRC32.compute(bytes, 0, bytes.length), k)
      out.write(bytes)
      offset += bytes.length
      block.reset()
      first = None
    }

    entries.foreach { e =>
      if e.key != last && block.size() >= blockBytes then
        flush()
      if first.isEmpty then
        first = Some(e.key)
      val v   = e.value
      val buf = ByteBuffer.allocate(entryHeader + e.key.length + v.map(_.length).getOrElse(0))
      buf.putInt(e.key.length).put(e.key.unsafeArray).putLong(e.version)
      v match
        case Some(x) =>
          buf.putInt(x.length).put(x.unsafeArray)
        case None =>
          buf.putInt(-1)
      block.write(buf.array())
      last = e.key
    }
    flush()
    val blocks = refs.result()
    val index  = encodeIndex(blocks, last)
    val crc    = CRC32.compute(index, 0, index.length)
    out.write(index)
    val footer = ByteBuffer.allocate(footerBytes)
    footer.putLong(offset).putInt(index.length).putInt(crc).putLong(maxVersion).putInt(magic)
    out.write(footer.array())
    Encoded(out.toByteArray, blocks.headOption.map(_.firstKey).getOrElse(Bytes.empty), last)

  end encode

  private def encodeIndex(refs: IndexedSeq[BlockRef], lastKey: Bytes): Array[Byte] =
    val size = 4 + refs.map(r => 20 + r.firstKey.length).sum + 4 + lastKey.length
    val buf  = ByteBuffer.allocate(size)
    buf.putInt(refs.size)
    refs.foreach { r =>
      buf.putLong(r.offset).putInt(r.length).putInt(r.crc)
      buf.putInt(r.firstKey.length).put(r.firstKey.unsafeArray)
    }
    buf.putInt(lastKey.length).put(lastKey.unsafeArray)
    buf.array()

  private def corrupt(name: String, msg: String) = StatusCode
    .CORRUPTED_DATA_FILE
    .newException(s"Published run ${name}: ${msg}")

  /** The footer's index offset, length, and CRC32, and the run's max version */
  def decodeFooter(name: String, footer: Array[Byte]): (Long, Int, Int, Long) =
    if footer.length != footerBytes then
      throw corrupt(name, "too short")
    val b = ByteBuffer.wrap(footer)
    val r = (b.getLong(), b.getInt(), b.getInt(), b.getLong())
    if b.getInt() != magic then
      throw corrupt(name, "bad magic")
    r

  def decodeIndex(name: String, bytes: Array[Byte], crc: Int, maxVersion: Long): Index =
    if CRC32.compute(bytes, 0, bytes.length) != crc then
      throw corrupt(name, "index CRC mismatch")
    val b            = ByteBuffer.wrap(bytes)
    def key(): Bytes =
      val k = new Array[Byte](b.getInt())
      b.get(k)
      Bytes.wrap(k)
    val n    = b.getInt()
    val refs = IndexedSeq.fill(n)(BlockRef(b.getLong(), b.getInt(), b.getInt(), key()))
    Index(refs, key(), maxVersion)

  /** Decodes a block, checking its CRC */
  def decodeBlock(name: String, ref: BlockRef, bytes: Array[Byte]): Block =
    if bytes.length != ref.length || CRC32.compute(bytes, 0, bytes.length) != ref.crc then
      throw corrupt(name, s"block at ${ref.offset} CRC mismatch")
    val b  = ByteBuffer.wrap(bytes)
    val ks = mutable.ArrayBuffer.empty[Bytes]
    val vs = mutable.ArrayBuffer.empty[Long]
    val xs = mutable.ArrayBuffer.empty[Option[Bytes]]
    while b.hasRemaining do
      val k = new Array[Byte](b.getInt())
      b.get(k)
      ks += Bytes.wrap(k)
      vs += b.getLong()
      val len = b.getInt()
      xs += (
        if len < 0 then
          None
        else
          val x = new Array[Byte](len)
          b.get(x)
          Some(Bytes.wrap(x))
      )
    Block(ks.toArray, vs.toArray, xs.toArray)

  /** The decoded entries of one block */
  final class Block(keys: Array[Bytes], versions: Array[Long], values: Array[Option[Bytes]]):
    def size: Int = keys.length

    def sizeBytes: Long =
      var n = 0L
      var i = 0
      while i < keys.length do
        n += entryHeader + keys(i).length + values(i).map(_.length).getOrElse(0)
        i += 1
      n

    /** The first index whose entry is at or after (key, version) */
    def lowerBound(key: Bytes, version: Long): Int =
      var lo = 0
      var hi = keys.length
      while lo < hi do
        val mid    = (lo + hi) >>> 1
        val c      = keys(mid).compare(key)
        val before = c < 0 || (c == 0 && versions(mid) > version)
        if before then
          lo = mid + 1
        else
          hi = mid
      lo

    def key(i: Int): Bytes           = keys(i)
    def entry(i: Int): Versioned     = Versioned(keys(i), versions(i), values(i))
    def entries: Iterator[Versioned] = Iterator.range(0, keys.length).map(entry)

  end Block

end BlockRun
