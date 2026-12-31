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

/**
  * A root (`roots/<seq>`): which files hold the store's derived state up to `seq`. A root is only
  * an access path: replaying the log gives the same state, so a lost or ignored root changes
  * nothing a reader sees. Any process may write one, put-if-absent; the consumer gives `payload`
  * its meaning and `version` its format.
  */
case class LogRoot(seq: Long, version: Int, payload: LogValue)

/**
  * A framed record: the magic, a MessagePack body, then a big-endian CRC32 of everything before it,
  * as roots and segments are stored
  */
private[lstore] object LogFrame:
  private val trailerSize = 4

  def encode(magic: Array[Byte])(pack: Packer => Unit): Array[Byte] =
    val p = MessagePack.newPacker()
    pack(p)
    val body = p.toByteArray
    val out  = new Array[Byte](magic.length + body.length + trailerSize)
    System.arraycopy(magic, 0, out, 0, magic.length)
    System.arraycopy(body, 0, out, magic.length, body.length)
    val crcPos = out.length - trailerSize
    LogBatchCodec.writeInt(out, crcPos, CRC32.compute(out, 0, crcPos))
    out

  /**
    * Unpacks the body with `unpack`; throws CORRUPTED_LOG_RECORD for bytes that fail a check, and
    * `badMagic` for intact ones that start with another magic
    */
  def decode[A](
      magic: Array[Byte],
      what: String,
      bytes: Array[Byte],
      badMagic: StatusCode = StatusCode.CORRUPTED_LOG_RECORD
  )(unpack: Unpacker => A): A =
    def corrupted(msg: String) = StatusCode
      .CORRUPTED_LOG_RECORD
      .newException(s"Corrupted ${what}: ${msg}")
    if bytes.length < magic.length + trailerSize + 1 then
      throw corrupted(s"${bytes.length} bytes is too short")
    val crcPos = bytes.length - trailerSize
    if CRC32.compute(bytes, 0, crcPos) != LogBatchCodec.readInt(bytes, crcPos) then
      throw corrupted("checksum mismatch")
    if !magic.indices.forall(i => bytes(i) == magic(i)) then
      throw badMagic.newException(s"Not a ${what}: bad magic")
    val u = MessagePack.newUnpacker(bytes, magic.length, crcPos - magic.length)
    try
      val a = unpack(u)
      if u.hasNext then
        throw corrupted("trailing bytes")
      a
    catch
      case e: WvletLangException =>
        throw e
      case e: Exception =>
        throw StatusCode.CORRUPTED_LOG_RECORD.newException(s"Malformed ${what}: ${e.getMessage}", e)
    finally
      u.close()

end LogFrame

/**
  * The binary form of a [[LogRoot]]: the magic `WVRT`, a MessagePack body (seq, the consumer's
  * format version, payload), then a big-endian CRC32 of everything before it
  */
object LogRootCodec:
  val magic: Array[Byte] = "WVRT".getBytes("US-ASCII")

  def encode(root: LogRoot): Array[Byte] =
    LogFrame.encode(magic) { p =>
      p.packLong(root.seq)
      p.packInt(root.version)
      LogBatchCodec.packValue(p, root.payload)
    }

  /** Decodes a root; throws CORRUPTED_LOG_RECORD for bytes that fail the checksum */
  def decode(bytes: Array[Byte]): LogRoot =
    LogFrame.decode(magic, "root", bytes)(u =>
      LogRoot(u.unpackLong, u.unpackInt, LogBatchCodec.unpackValue(u))
    )

  /** The seq `roots/latest` names, or None when it is missing or unreadable */
  def hint(storage: LogStorage): Option[Long] = LogStorage.readNumber(
    storage,
    LogStorage.rootHintPath
  )

  /** Points `roots/latest` at root `seq`, which must be durable */
  def putHint(storage: LogStorage, seq: Long): Unit = LogStorage.putNumber(
    storage,
    LogStorage.rootHintPath,
    seq
  )

  /** The seqs of the roots in `storage`, from the latest */
  def seqs(storage: LogStorage): Seq[Long] = seqsOf(storage.list("roots/", limit = Int.MaxValue))

  /** The seqs of the roots among `paths`, a listing of `roots/`, from the latest */
  def seqsOf(paths: Seq[String]): Seq[Long] = paths.flatMap(LogStorage.rootSeqOf).sorted.reverse

end LogRootCodec

/**
  * A segment of a root (`segments/<name>`): rows of the consumer's relations that a root names with
  * the segment's CRC32. The binary form is the magic `WVSG`, a MessagePack body (the consumer's
  * format version, payload), then a big-endian CRC32 of everything before it
  */
object LogSegmentCodec:
  val magic: Array[Byte] = "WVSG".getBytes("US-ASCII")

  def encode(version: Int, payload: LogValue): Array[Byte] =
    LogFrame.encode(magic) { p =>
      p.packInt(version)
      LogBatchCodec.packValue(p, payload)
    }

  /**
    * The format version and payload; throws CORRUPTED_LOG_RECORD for bytes that fail the checksum
    */
  def decode(bytes: Array[Byte]): (Int, LogValue) =
    LogFrame.decode(magic, "root segment", bytes)(u => (u.unpackInt, LogBatchCodec.unpackValue(u)))

end LogSegmentCodec
