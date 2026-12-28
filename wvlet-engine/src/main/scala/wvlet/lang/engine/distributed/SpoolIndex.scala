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
import wvlet.lang.engine.exec.WireInput

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets

/** Where the spool of an attempt holds page `seq` of `bucket` */
final case class SpoolEntry(bucket: Int, seq: Long, location: SpoolLocation)

/** What an attempt wrote to one bucket: pages, rows, and page bytes */
final case class BucketStats(bucket: Int, pages: Long, rows: Long, bytes: Long)

/**
  * The bucket offset index of a finished attempt's spool: every page's location, in (bucket, seq)
  * order, and each bucket's statistics. Written under the attempt's prefix before it commits
  * (`design/distributed.md`, Task commit), so readers of the committed attempt need no listing.
  */
final case class SpoolIndex(
    task: ProducerTask,
    attempt: Int,
    entries: IndexedSeq[SpoolEntry],
    stats: IndexedSeq[BucketStats]
):
  private lazy val byBucket: Map[Int, IndexedSeq[SpoolEntry]] = entries.groupBy(_.bucket)

  /** The locations of `bucket`'s pages, by seq from 0 */
  def pagesOf(bucket: Int): IndexedSeq[SpoolEntry] = byBucket.getOrElse(bucket, IndexedSeq.empty)

  /** The index as bytes: magic `WVXI`, version, the fields, then a CRC32C of all before it */
  def encode: Array[Byte] =
    val query = task.query.getBytes(StandardCharsets.UTF_8)
    val size  =
      4 + 4 + 4 + query.length + 4 * 3 + 4 +
        entries.size *
        (4 + 8 + 4 + 8 + 4) + 4 +
        stats.size *
        (4 + 8 * 3) + 4
    val buf = ByteBuffer.allocate(size)
    buf.putInt(SpoolIndex.Magic)
    buf.putInt(SpoolIndex.Version)
    buf.putInt(query.length)
    buf.put(query)
    buf.putInt(task.stage)
    buf.putInt(task.task)
    buf.putInt(attempt)
    buf.putInt(entries.size)
    entries.foreach { e =>
      buf.putInt(e.bucket)
      buf.putLong(e.seq)
      buf.putInt(e.location.segment)
      buf.putLong(e.location.offset)
      buf.putInt(e.location.length)
    }
    buf.putInt(stats.size)
    stats.foreach { s =>
      buf.putInt(s.bucket)
      buf.putLong(s.pages)
      buf.putLong(s.rows)
      buf.putLong(s.bytes)
    }
    val bytes = buf.array()
    buf.putInt(Crc32c.of(bytes, 0, size - 4))
    bytes

  end encode

end SpoolIndex

object SpoolIndex:
  final val Magic: Int   = 0x57565849 // WVXI
  final val Version: Int = 1

  /** The index in `bytes`; throws `CORRUPTED_EXCHANGE_PAGE` when it is damaged or foreign */
  def decode(bytes: Array[Byte]): SpoolIndex =
    WireInput.reading("A spool index")(decodeFields(bytes))

  private def decodeFields(bytes: Array[Byte]): SpoolIndex =
    def corrupted(msg: String): Nothing =
      throw StatusCode.CORRUPTED_EXCHANGE_PAGE.newException(s"A spool index ${msg}")
    if bytes.length < 16 then
      corrupted("is truncated")
    val buf = ByteBuffer.wrap(bytes)
    if buf.getInt(bytes.length - 4) != Crc32c.of(bytes, 0, bytes.length - 4) then
      corrupted("failed its checksum")
    // The number of elements that follow, of at least `minBytes` each
    def count(minBytes: Int): Int =
      val n = buf.getInt()
      if n < 0 || n.toLong * minBytes > buf.remaining() - 4 then
        corrupted("has a wrong length")
      n
    if buf.getInt() != Magic then
      corrupted("has no index header")
    val version = buf.getInt()
    if version != Version then
      corrupted(s"has version ${version}, not ${Version}")
    val query = new Array[Byte](count(1))
    buf.get(query)
    val task    = ProducerTask(String(query, StandardCharsets.UTF_8), buf.getInt(), buf.getInt())
    val attempt = buf.getInt()
    val entries =
      IndexedSeq.fill(count(28)) {
        val bucket = buf.getInt()
        val seq    = buf.getLong()
        SpoolEntry(bucket, seq, SpoolLocation(buf.getInt(), buf.getLong(), buf.getInt()))
      }
    val stats =
      IndexedSeq.fill(count(28)) {
        BucketStats(buf.getInt(), buf.getLong(), buf.getLong(), buf.getLong())
      }
    SpoolIndex(task, attempt, entries, stats)

  end decodeFields

end SpoolIndex
