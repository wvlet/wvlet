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

/** A committed transaction as the log holds it: its commit version and its writes */
case class TxnRecord(version: Long, writes: IndexedSeq[Write])

/**
  * The log's framing of a [[TxnRecord]]: the body's length and CRC32 (4 bytes each), then the body:
  * the version (8 bytes), the write count (4), and per write the key length and key, then the value
  * length (-1 for a delete) and value. Integers are big-endian.
  */
object TxnRecordCodec:
  val headerSize = 8

  def bodySize(r: TxnRecord): Int =
    var n = 12
    r.writes
      .foreach { w =>
        n += 8 + w.key.length + w.value.map(_.length).getOrElse(0)
      }
    n

  def encodedSize(r: TxnRecord): Int = headerSize + bodySize(r)

  /** Writes the framed record into `buf` at its position */
  def encode(r: TxnRecord, buf: ByteBuffer): Unit =
    val start = buf.position()
    buf.position(start + headerSize)
    buf.putLong(r.version)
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

  def encode(records: Seq[TxnRecord]): Array[Byte] =
    val buf = ByteBuffer.allocate(records.map(encodedSize).sum)
    records.foreach(encode(_, buf))
    buf.array()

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
          var i       = 0
          while i < n do
            val k = new Array[Byte](buf.getInt())
            buf.get(k)
            val vLen = buf.getInt()
            val v    =
              if vLen < 0 then
                None
              else
                val va = new Array[Byte](vLen)
                buf.get(va)
                Some(Bytes.wrap(va))
            writes += Write(Bytes.wrap(k), v)
            i += 1
          if buf.position() - offset != headerSize + bodyLen then
            Decoded.Corrupt("body length does not match its writes")
          else
            Decoded.Record(TxnRecord(version, writes.result()), headerSize + bodyLen)
        catch
          case e: (java.nio.BufferUnderflowException | NegativeArraySizeException) =>
            Decoded.Corrupt(e.toString)
      end if

  /** Every record of `a`, failing on anything but whole records */
  def decodeAll(a: Array[Byte]): IndexedSeq[TxnRecord] = decodeIterator(a).toIndexedSeq

  /** [[decodeAll]] decoding one record per step, failing at the first that isn't whole */
  def decodeIterator(a: Array[Byte]): Iterator[TxnRecord] =
    new Iterator[TxnRecord]:
      private var pos                = 0
      override def hasNext: Boolean  = pos < a.length
      override def next(): TxnRecord =
        if !hasNext then
          throw java.util.NoSuchElementException("No more records")
        decode(a, pos, a.length) match
          case Decoded.Record(r, size) =>
            pos += size
            r
          case other =>
            throw StatusCode.CORRUPTED_LOG_RECORD.newException(s"At byte ${pos}: ${other}")

end TxnRecordCodec
