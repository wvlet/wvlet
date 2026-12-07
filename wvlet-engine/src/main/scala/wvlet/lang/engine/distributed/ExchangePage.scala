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
import wvlet.lang.engine.exec.SpillBlocks
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Schema

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets

/**
  * Where a page of an exchange belongs: the producer task's (query, stage, task), the virtual
  * bucket, and the page's sequence number within (task, bucket), counted from 0
  */
final case class PageKey(query: String, stage: Int, task: Int, bucket: Int, seq: Long):
  override def toString: String = s"${query}/${stage}/${task}/${bucket}#${seq}"

/**
  * One page of an exchange as bytes: a header, then a [[SpillBlocks]] block of its rows. The same
  * bytes sit in a producer's memory buffer, in a spool, and on the wire.
  *
  * Header (big-endian): magic `WVXP`, codec version (int), query (int length + UTF-8), stage, task,
  * bucket (ints), seq (long), rows (int), payload length (int), and the CRC32C (int) of the header
  * fields before it and the payload
  */
final class ExchangePage private (
    val key: PageKey,
    val rows: Int,
    val bytes: Array[Byte],
    payloadOffset: Int
):
  /** Bytes of the whole page */
  def size: Int = bytes.length

  /** The rows of the page, read as `schema` */
  def batch(schema: Schema): Batch = SpillBlocks.decode(
    schema,
    bytes,
    payloadOffset,
    bytes.length - payloadOffset
  )

  override def toString: String = s"ExchangePage(${key}, rows=${rows}, ${size} bytes)"

end ExchangePage

object ExchangePage:
  final val Magic: Int = 0x57565850 // WVXP

  /** The codec version a page carries; a reader rejects any other */
  final val CodecVersion: Int = 1

  /** A page of the rows of `b` (deferred columns gathered) */
  def encode(key: PageKey, b: Batch, latin1Strings: Boolean = true): ExchangePage =
    val c       = b.compact()
    val payload = SpillBlocks.encode(c, latin1Strings)
    val query   = key.query.getBytes(StandardCharsets.UTF_8)
    val header  = 4 + 4 + 4 + query.length + 4 * 3 + 8 + 4 * 3
    val buf     = ByteBuffer.allocate(header + payload.length)
    buf.putInt(Magic)
    buf.putInt(CodecVersion)
    buf.putInt(query.length)
    buf.put(query)
    buf.putInt(key.stage)
    buf.putInt(key.task)
    buf.putInt(key.bucket)
    buf.putLong(key.seq)
    buf.putInt(c.size)
    buf.putInt(payload.length)
    buf.putInt(0)
    buf.put(payload)
    val bytes = buf.array()
    ByteBuffer.wrap(bytes).putInt(header - 4, checksum(bytes, header))
    ExchangePage(key, c.size, bytes, header)

  // The CRC32C of the header fields before the checksum, then the payload from `offset`
  private def checksum(bytes: Array[Byte], offset: Int): Int = Crc32c.update(
    Crc32c.of(bytes, 0, offset - 4),
    bytes,
    offset,
    bytes.length - offset
  )

  /**
    * The page in `bytes`, after checking its magic number, codec version, length, and checksum.
    * Throws `CORRUPTED_EXCHANGE_PAGE` otherwise
    */
  def read(bytes: Array[Byte]): ExchangePage =
    def corrupted(msg: String): Nothing =
      throw StatusCode.CORRUPTED_EXCHANGE_PAGE.newException(s"An exchange page ${msg}")
    val buf = ByteBuffer.wrap(bytes)
    if bytes.length < 12 || buf.getInt() != Magic then
      corrupted("has no page header")
    val version = buf.getInt()
    if version != CodecVersion then
      corrupted(s"has codec version ${version}, not ${CodecVersion}")
    val queryLength = buf.getInt()
    if queryLength < 0 || queryLength > buf.remaining() - (4 * 3 + 8 + 4 * 3) then
      corrupted("is truncated")
    val query = new Array[Byte](queryLength)
    buf.get(query)
    val key = PageKey(
      String(query, StandardCharsets.UTF_8),
      buf.getInt(),
      buf.getInt(),
      buf.getInt(),
      buf.getLong()
    )
    val rows   = buf.getInt()
    val length = buf.getInt()
    val crc    = buf.getInt()
    val offset = buf.position()
    if length != bytes.length - offset then
      corrupted(s"${key} has ${bytes.length - offset} payload bytes, not ${length}")
    if checksum(bytes, offset) != crc then
      corrupted(s"${key} failed its checksum")
    // The checksum passed: a row count other than the block's is a writer's bug
    if length < 4 || ByteBuffer.wrap(bytes).getInt(offset) != rows then
      corrupted(s"${key} says ${rows} rows, not its block's")
    ExchangePage(key, rows, bytes, offset)

  end read

end ExchangePage
