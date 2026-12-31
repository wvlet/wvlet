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

import java.nio.ByteBuffer
import wvlet.uni.io.CRC32

/** One write of a transaction: a put of `value`, or a delete when it is None */
case class Write(key: Bytes, value: Option[Bytes]):
  def isDelete: Boolean = value.isEmpty

/** A file with writes of a large transaction, and its first and last keys */
case class TxnFile(name: String, firstKey: Bytes, lastKey: Bytes):
  def overlaps(range: KeyRange): Boolean = lastKey >= range.from && range.until.forall(firstKey < _)

  def overlaps(o: TxnFile): Boolean = firstKey <= o.lastKey && o.firstKey <= lastKey

/**
  * A committed transaction as the log holds it: its commit version and its writes, or for a large
  * one the `files` that hold them. Only the replay of a store opens these files, which are gone
  * once a merge replaced them (`TxnFiles.lean`)
  */
case class TxnRecord(
    version: Long,
    writes: IndexedSeq[Write],
    files: IndexedSeq[TxnFile] = IndexedSeq.empty
):
  /** Whether the writes are in files */
  def isLarge: Boolean = files.nonEmpty

  /** The memory that the record takes, about */
  def sizeBytes: Long =
    writes.iterator.map(w => w.key.length + w.value.fold(0)(_.length) + 96L).sum + 64 +
      files.size * 256L

/**
  * The log's framing of a [[TxnRecord]]: the body's length and CRC32 (4 bytes each), then the body:
  * the version (8 bytes), the write count (4), and per write the key length and key, then the value
  * length (-1 for a delete) and value. Integers are big-endian.
  *
  * A large transaction has -1 for the write count, then the number of its files (4), and per file
  * its name, first key, and last key, each after its length. Older builds take such a record for a
  * torn write, so a log folder that may hold one keeps them out ([[SegmentCommitLog]]).
  */
object TxnRecordCodec:
  val headerSize = 8

  // In place of the write count, before the files of a large transaction
  private val filesInstead = -1

  /** The bytes of a framed record of `writes` */
  def encodedSize(writes: IndexedSeq[Write]): Long =
    var n = headerSize + 12L
    writes.foreach { w =>
      n += 8L + w.key.length + w.value.map(_.length).getOrElse(0)
    }
    n

  def encodedSize(r: TxnRecord): Long =
    if r.isLarge then
      headerSize + 16L +
        r.files
          .iterator
          .map(f => 12L + nameBytes(f).length + f.firstKey.length + f.lastKey.length)
          .sum
    else
      encodedSize(r.writes)

  private def nameBytes(f: TxnFile): Array[Byte] = f
    .name
    .getBytes(java.nio.charset.StandardCharsets.UTF_8)

  /** An empty buffer for `records` after `before` other bytes */
  private[oltp] def allocate(records: Seq[TxnRecord], before: Int = 0): ByteBuffer =
    val size = before + records.iterator.map(encodedSize).sum
    // The largest array of the JVM is a little shorter than Int.MaxValue
    if size > Int.MaxValue - 16 then
      throw StatusCode
        .RESOURCE_EXHAUSTED
        .newException(s"${records.size} records of ${size} bytes don't fit in one message")
    ByteBuffer.allocate(size.toInt)

  /** Writes the framed record into `buf` at its position */
  def encode(r: TxnRecord, buf: ByteBuffer): Unit =
    val start = buf.position()
    buf.position(start + headerSize)
    buf.putLong(r.version)
    if r.isLarge then
      require(r.writes.isEmpty, "A record has writes or files, not both")
      buf.putInt(filesInstead)
      buf.putInt(r.files.size)
      r.files
        .foreach { f =>
          Seq(nameBytes(f), f.firstKey.unsafeArray, f.lastKey.unsafeArray).foreach { b =>
            buf.putInt(b.length)
            buf.put(b)
          }
        }
    else
      buf.putInt(r.writes.size)
    r.writes
      .foreach { w =>
        buf.putInt(w.key.length)
        buf.put(w.key.unsafeArray)
        w.value match
          case Some(v) =>
            buf.putInt(v.length)
            buf.put(v.unsafeArray)
          case None =>
            buf.putInt(-1)
      }
    val end = buf.position()
    val crc = CRC32.compute(
      buf.array(),
      buf.arrayOffset() + start + headerSize,
      end - start - headerSize
    )
    buf.putInt(start, end - start - headerSize)
    buf.putInt(start + 4, crc)

  end encode

  def encode(records: Seq[TxnRecord]): Array[Byte] =
    val buf = allocate(records)
    records.foreach(encode(_, buf))
    buf.array()

  /** How many of the first `records` take up to `maxBytes`, encoded, but at least 1 */
  def countWithin(records: Iterator[TxnRecord], maxBytes: Long): Int =
    var bytes = 0L
    records
      .takeWhile { r =>
        bytes += encodedSize(r)
        bytes <= maxBytes
      }
      .size
      .max(1)

  /** The outcome of decoding one framed record */
  enum Decoded:
    case Record(record: TxnRecord, size: Int)

    /** Not enough bytes for the whole record: the tail of a log cut by a crash */
    case Incomplete

    /** The CRC or the body does not match: a torn or damaged write */
    case Corrupt(reason: String)

  /** Decodes the record at `offset` of `a`, reading no further than `limit` */
  def decode(a: Array[Byte], offset: Int, limit: Int): Decoded =
    if limit - offset < headerSize then
      Decoded.Incomplete
    else
      val buf     = ByteBuffer.wrap(a, offset, limit - offset)
      val bodyLen = buf.getInt()
      val crcRead = buf.getInt()
      if bodyLen < 12 then
        Decoded.Corrupt(s"body length ${bodyLen}")
      else if limit - offset - headerSize < bodyLen then
        Decoded.Incomplete
      else if CRC32.compute(a, offset + headerSize, bodyLen) != crcRead then
        Decoded.Corrupt("CRC mismatch")
      else
        try
          val version = buf.getLong()
          val n       = buf.getInt()
          val writes  = IndexedSeq.newBuilder[Write]
          val files   = IndexedSeq.newBuilder[TxnFile]
          var i       = 0
          if n == filesInstead then
            val count = readCount(buf, 12)
            while i < count do
              files +=
                TxnFile(
                  String(readBytes(buf), java.nio.charset.StandardCharsets.UTF_8),
                  Bytes.wrap(readBytes(buf)),
                  Bytes.wrap(readBytes(buf))
                )
              i += 1
          while i < n do
            val k    = readBytes(buf)
            val vLen = buf.getInt()
            val v    =
              if vLen < 0 then
                None
              else
                Some(Bytes.wrap(readBytes(buf, vLen)))
            writes += Write(Bytes.wrap(k), v)
            i += 1
          if buf.position() - offset != headerSize + bodyLen then
            Decoded.Corrupt("body length does not match its writes")
          else
            Decoded.Record(
              TxnRecord(version, writes.result(), files.result()),
              headerSize + bodyLen
            )
        catch
          case e: java.nio.BufferUnderflowException =>
            Decoded.Corrupt(e.toString)
      end if

  /** As many bytes as the number before them says */
  private[oltp] def readBytes(buf: ByteBuffer): Array[Byte] = readBytes(buf, buf.getInt())

  /** Fails before it allocates more than the buffer holds */
  private[oltp] def readBytes(buf: ByteBuffer, n: Int): Array[Byte] =
    if n < 0 || n > buf.remaining() then
      throw java.nio.BufferUnderflowException()
    val a = new Array[Byte](n)
    buf.get(a)
    a

  /** The number of elements that follow, of at least `minBytes` each */
  private[oltp] def readCount(buf: ByteBuffer, minBytes: Int): Int =
    val n = buf.getInt()
    if n < 0 || n.toLong * minBytes > buf.remaining() then
      throw java.nio.BufferUnderflowException()
    n

  /** Runs a decoder of `what`, giving bytes that end early as a damaged message */
  private[oltp] def reading[A](what: String)(body: => A): A =
    try
      body
    catch
      case e @ (
            _: java.nio.BufferUnderflowException | _: IndexOutOfBoundsException |
            _: IllegalArgumentException | _: NoSuchElementException
          ) =>
        throw StatusCode.CORRUPTED_LOG_RECORD.newException(s"${what} can't be read: ${e}", e)

  /** Every record of `a`, failing on anything but whole records */
  def decodeAll(a: Array[Byte]): IndexedSeq[TxnRecord] =
    val out = IndexedSeq.newBuilder[TxnRecord]
    var pos = 0
    while pos < a.length do
      decode(a, pos, a.length) match
        case Decoded.Record(r, size) =>
          out += r
          pos += size
        case other =>
          throw StatusCode.CORRUPTED_LOG_RECORD.newException(s"At byte ${pos}: ${other}")
    out.result()

end TxnRecordCodec
