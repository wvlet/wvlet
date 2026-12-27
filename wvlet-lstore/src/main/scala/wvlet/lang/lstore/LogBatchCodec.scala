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
package wvlet.lang.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.io.CRC32
import wvlet.uni.msgpack.spi.MessagePack
import wvlet.uni.msgpack.spi.Packer
import wvlet.uni.msgpack.spi.Unpacker
import wvlet.uni.msgpack.spi.ValueType

/**
  * The binary form of a [[LogBatch]]: the magic `WVLG`, a MessagePack body (format version, batch
  * id, committer id, time, transactions), then a big-endian CRC32 of everything before it.
  *
  * The encoding is written by hand, field by field, so that renaming a Scala field never changes
  * the log format. Golden-bytes tests fix it.
  */
object LogBatchCodec:
  /** The first bytes of every log record */
  val magic: Array[Byte] = "WVLG".getBytes("US-ASCII")

  /**
    * The envelope version this build writes and reads. A new version comes only with a new `format`
    * in the database's protocol (`design/lstore-format.md`)
    */
  val formatVersion: Int  = 1
  private val trailerSize = 4

  /** The bytes of `batch`, the same on every platform */
  def encode(batch: LogBatch): Array[Byte] =
    val p = MessagePack.newPacker()
    p.packInt(formatVersion)
    p.packString(batch.batchId)
    p.packString(batch.committerId)
    p.packLong(batch.timeMillis)
    p.packArrayHeader(batch.transactions.size)
    batch.transactions.foreach(packTransaction(p, _))
    val body = p.toByteArray

    val out = new Array[Byte](magic.length + body.length + trailerSize)
    System.arraycopy(magic, 0, out, 0, magic.length)
    System.arraycopy(body, 0, out, magic.length, body.length)
    val crcPos = out.length - trailerSize
    writeInt(out, crcPos, CRC32.compute(out, 0, crcPos))
    out

  /** The MessagePack bytes of one value, as a log record encodes it */
  def encodeValue(v: LogValue): Array[Byte] =
    val p = MessagePack.newPacker()
    packValue(p, v)
    p.toByteArray

  /** The bytes `op` takes in a log record's body */
  def encodedSize(op: LogOperation): Int =
    val p = MessagePack.newPacker()
    packTagged(p, op.tag, op.fields)
    p.toByteArray.length

  /**
    * Decodes a batch. Throws CORRUPTED_LOG_RECORD when the bytes are truncated or fail the
    * checksum, and UNSUPPORTED_LOG_FORMAT for a format this build can't read.
    */
  def decode(bytes: Array[Byte]): LogBatch =
    if bytes.length < magic.length + trailerSize + 1 then
      throw corrupted(s"${bytes.length} bytes is too short for a log record")
    val crcPos = bytes.length - trailerSize
    if CRC32.compute(bytes, 0, crcPos) != readInt(bytes, crcPos) then
      throw corrupted("checksum mismatch")
    if !magic.indices.forall(i => bytes(i) == magic(i)) then
      throw StatusCode.UNSUPPORTED_LOG_FORMAT.newException("Not a log record: bad magic")

    val u = MessagePack.newUnpacker(bytes, magic.length, crcPos - magic.length)
    try
      val version = u.unpackInt
      if version < 1 || version > formatVersion then
        throw StatusCode
          .UNSUPPORTED_LOG_FORMAT
          .newException(
            s"Log format version ${version} is not supported (this build reads ${formatVersion})"
          )
      val batch = LogBatch(
        batchId = u.unpackString,
        committerId = u.unpackString,
        timeMillis = u.unpackLong,
        transactions = unpackSeq(u)(unpackTransaction(u))
      )
      if u.hasNext then
        throw corrupted("trailing bytes after the batch")
      batch
    catch
      case e: WvletLangException =>
        throw e
      case e: Exception =>
        throw StatusCode
          .CORRUPTED_LOG_RECORD
          .newException(s"Malformed log record: ${e.getMessage}", e)
    finally
      u.close()

  end decode

  private def corrupted(msg: String): WvletLangException = StatusCode
    .CORRUPTED_LOG_RECORD
    .newException(s"Corrupted log record: ${msg}")

  private def packTransaction(p: Packer, tx: LogTransaction): Unit =
    p.packArrayHeader(5)
    p.packString(tx.txId)
    p.packString(tx.author)
    // Sorted, so that equal transactions encode to equal bytes
    val reads = tx.reads.toSeq.sortBy(_._1)
    p.packMapHeader(reads.size)
    reads.foreach { (k, v) =>
      p.packString(k)
      p.packLong(v)
    }
    p.packArrayHeader(tx.conditions.size)
    tx.conditions.foreach(c => packTagged(p, c.tag, c.fields))
    p.packArrayHeader(tx.operations.size)
    tx.operations.foreach(o => packTagged(p, o.tag, o.fields))

  private def unpackTransaction(u: Unpacker): LogTransaction =
    expectArray(u, 5, "transaction")
    val txId   = u.unpackString
    val author = u.unpackString
    val n      = u.unpackMapHeader
    val reads  = (0 until n).map(_ => u.unpackString -> u.unpackLong).toMap
    val conds  =
      unpackSeq(u) {
        val (tag, fields) = unpackTagged(u)
        LogCondition(tag, fields)
      }
    val ops =
      unpackSeq(u) {
        val (tag, fields) = unpackTagged(u)
        LogOperation(tag, fields)
      }
    LogTransaction(txId, author, reads, conds, ops)

  private def packTagged(p: Packer, tag: Int, fields: Seq[LogValue]): Unit =
    p.packArrayHeader(fields.size + 1)
    p.packInt(tag)
    fields.foreach(packValue(p, _))

  private def unpackTagged(u: Unpacker): (Int, Seq[LogValue]) =
    val n = u.unpackArrayHeader
    if n < 1 then
      throw corrupted("an operation without a tag")
    val tag = u.unpackInt
    (tag, (1 until n).map(_ => unpackValue(u)))

  private[lstore] def packValue(p: Packer, v: LogValue): Unit =
    v match
      case LogValue.NullValue =>
        p.packNil
      case LogValue.BoolValue(b) =>
        p.packBoolean(b)
      case LogValue.LongValue(l) =>
        p.packLong(l)
      case LogValue.DoubleValue(d) =>
        p.packDouble(d)
      case LogValue.StringValue(s) =>
        p.packString(s)
      case LogValue.ArrayValue(elems) =>
        p.packArrayHeader(elems.size)
        elems.foreach(packValue(p, _))

  // Writers nest a few levels. Each level of a damaged or crafted value would take stack
  private val maxDepth = 200

  private[lstore] def unpackValue(u: Unpacker): LogValue = unpackValue(u, 0)

  private def unpackValue(u: Unpacker, depth: Int): LogValue =
    if depth > maxDepth then
      throw corrupted(s"a value nests deeper than ${maxDepth} levels")
    u.getNextValueType match
      case ValueType.NIL =>
        u.unpackNil
        LogValue.NullValue
      case ValueType.BOOLEAN =>
        LogValue.BoolValue(u.unpackBoolean)
      case ValueType.INTEGER =>
        LogValue.LongValue(u.unpackLong)
      case ValueType.FLOAT =>
        LogValue.DoubleValue(u.unpackDouble)
      case ValueType.STRING =>
        LogValue.StringValue(u.unpackString)
      case ValueType.ARRAY =>
        LogValue.ArrayValue(unpackSeq(u)(unpackValue(u, depth + 1)))
      case other =>
        throw StatusCode
          .UNSUPPORTED_LOG_FORMAT
          .newException(s"Unsupported value type in a log record: ${other}")

  private def unpackSeq[A](u: Unpacker)(elem: => A): Seq[A] =
    val n = u.unpackArrayHeader
    (0 until n).map(_ => elem)

  private def expectArray(u: Unpacker, size: Int, what: String): Unit =
    val n = u.unpackArrayHeader
    if n != size then
      throw StatusCode
        .UNSUPPORTED_LOG_FORMAT
        .newException(s"A ${what} has ${n} fields, expected ${size}")

  private[lstore] def writeInt(buf: Array[Byte], pos: Int, v: Int): Unit =
    buf(pos) = (v >>> 24).toByte
    buf(pos + 1) = (v >>> 16).toByte
    buf(pos + 2) = (v >>> 8).toByte
    buf(pos + 3) = v.toByte

  private[lstore] def readInt(buf: Array[Byte], pos: Int): Int =
    ((buf(pos) & 0xff) << 24) |
      ((buf(pos + 1) & 0xff) << 16) |
      ((buf(pos + 2) & 0xff) << 8) |
      (buf(pos + 3) & 0xff)

end LogBatchCodec
