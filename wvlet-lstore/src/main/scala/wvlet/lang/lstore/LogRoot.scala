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

/**
  * A root (`root/<seq>`): which files hold the store's derived state up to `seq`. A root is only an
  * access path: replaying the log gives the same state, so a lost or ignored root changes nothing a
  * reader sees. Any process may write one, put-if-absent; the consumer gives `payload` its meaning
  * and `version` its format.
  */
case class LogRoot(seq: Long, version: Int, payload: LogValue)

/**
  * The binary form of a [[LogRoot]]: the magic `WVRT`, a MessagePack body (seq, the consumer's
  * format version, payload), then a big-endian CRC32 of everything before it
  */
object LogRootCodec:
  val magic: Array[Byte]  = "WVRT".getBytes("US-ASCII")
  private val trailerSize = 4

  def encode(root: LogRoot): Array[Byte] =
    val p = MessagePack.newPacker()
    p.packLong(root.seq)
    p.packInt(root.version)
    LogBatchCodec.packValue(p, root.payload)
    val body = p.toByteArray
    val out  = new Array[Byte](magic.length + body.length + trailerSize)
    System.arraycopy(magic, 0, out, 0, magic.length)
    System.arraycopy(body, 0, out, magic.length, body.length)
    val crcPos = out.length - trailerSize
    LogBatchCodec.writeInt(out, crcPos, CRC32.compute(out, 0, crcPos))
    out

  /** Decodes a root; throws CORRUPTED_LOG_RECORD for bytes that fail the checksum */
  def decode(bytes: Array[Byte]): LogRoot =
    def corrupted(msg: String) = StatusCode
      .CORRUPTED_LOG_RECORD
      .newException(s"Corrupted root: ${msg}")
    if bytes.length < magic.length + trailerSize + 1 then
      throw corrupted(s"${bytes.length} bytes is too short")
    val crcPos = bytes.length - trailerSize
    if CRC32.compute(bytes, 0, crcPos) != LogBatchCodec.readInt(bytes, crcPos) then
      throw corrupted("checksum mismatch")
    if !magic.indices.forall(i => bytes(i) == magic(i)) then
      throw corrupted("bad magic")
    val u = MessagePack.newUnpacker(bytes, magic.length, crcPos - magic.length)
    try
      val root = LogRoot(u.unpackLong, u.unpackInt, LogBatchCodec.unpackValue(u))
      if u.hasNext then
        throw corrupted("trailing bytes")
      root
    catch
      case e: WvletLangException =>
        throw e
      case e: Exception =>
        throw corrupted(e.getMessage)
    finally
      u.close()

  /** The seqs of the roots in `storage`, from the latest */
  def seqs(storage: LogStorage): Seq[Long] =
    val found = Seq.newBuilder[Long]
    var after = Option.empty[String]
    var done  = false
    while !done do
      val page = storage.list("root/", after)
      found ++= page.flatMap(LogStorage.rootSeqOf)
      after = page.lastOption
      done = page.isEmpty
    found.result().sorted.reverse

end LogRootCodec

/**
  * A segment of a root (`segments/<name>`): rows of the consumer's relations that a root names with
  * the segment's CRC32. The binary form is the magic `WVSG`, a MessagePack body (the consumer's
  * format version, payload), then a big-endian CRC32 of everything before it
  */
object LogSegmentCodec:
  val magic: Array[Byte]  = "WVSG".getBytes("US-ASCII")
  private val trailerSize = 4

  def encode(version: Int, payload: LogValue): Array[Byte] =
    val p = MessagePack.newPacker()
    p.packInt(version)
    LogBatchCodec.packValue(p, payload)
    val body = p.toByteArray
    val out  = new Array[Byte](magic.length + body.length + trailerSize)
    System.arraycopy(magic, 0, out, 0, magic.length)
    System.arraycopy(body, 0, out, magic.length, body.length)
    val crcPos = out.length - trailerSize
    LogBatchCodec.writeInt(out, crcPos, CRC32.compute(out, 0, crcPos))
    out

  /**
    * The format version and payload; throws CORRUPTED_LOG_RECORD for bytes that fail the checksum
    */
  def decode(bytes: Array[Byte]): (Int, LogValue) =
    def corrupted(msg: String) = StatusCode
      .CORRUPTED_LOG_RECORD
      .newException(s"Corrupted root segment: ${msg}")
    if bytes.length < magic.length + trailerSize + 1 then
      throw corrupted(s"${bytes.length} bytes is too short")
    val crcPos = bytes.length - trailerSize
    if CRC32.compute(bytes, 0, crcPos) != LogBatchCodec.readInt(bytes, crcPos) then
      throw corrupted("checksum mismatch")
    if !magic.indices.forall(i => bytes(i) == magic(i)) then
      throw corrupted("bad magic")
    val u = MessagePack.newUnpacker(bytes, magic.length, crcPos - magic.length)
    try
      val r = (u.unpackInt, LogBatchCodec.unpackValue(u))
      if u.hasNext then
        throw corrupted("trailing bytes")
      r
    catch
      case e: WvletLangException =>
        throw e
      case e: Exception =>
        throw corrupted(e.getMessage)
    finally
      u.close()

end LogSegmentCodec
