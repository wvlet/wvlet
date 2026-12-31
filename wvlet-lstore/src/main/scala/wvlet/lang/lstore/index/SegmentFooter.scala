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
package wvlet.lang.lstore.index

import wvlet.lang.lstore.LogBatchCodec
import wvlet.lang.lstore.LogFrame
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogValue

import java.util.Arrays

/**
  * The end of an index segment: a [[LogFrame]] of the footer's value, its length in 4 bytes, and
  * the magic, which the segment starts with too
  *
  * @param what
  *   the kind of index, for messages
  * @param tailBytes
  *   the bytes that the first read of a segment asks for. Most footers are smaller, so that one
  *   read finds them
  */
private[index] class SegmentFooter(val magic: Array[Byte], what: String, tailBytes: Int):
  private val TrailerSize = 4 + magic.length

  def encode(value: LogValue): Array[Byte] =
    val body = LogFrame.encode(magic)(LogBatchCodec.packValue(_, value))
    val out  = ByteSink(body.length + TrailerSize)
    out.append(body, 0, body.length)
    out.fixed(body.length, 4)
    out.append(magic, 0, magic.length)
    Arrays.copyOf(out.bytes, out.size)

  /** The size of the segment at `path` and its footer's value, or None when there is no segment */
  def read(storage: LogStorage, path: String): Option[(Long, LogValue)] =
    for
      size <- storage.info(path).map(_.size)
      tail <- storage.readRange(path, math.max(0, size - tailBytes), math.min(size, tailBytes))
    yield
      if size < magic.length + TrailerSize || tail.length != math.min(size, tailBytes) then
        throw corrupted(s"${path} is too short")
      val length = ByteReader(tail, tail.length - TrailerSize).fixed(4)
      if !Arrays.equals(tail.takeRight(magic.length), magic) || length <= 0 ||
        length > size - TrailerSize
      then
        throw corrupted(s"${path} has no footer")
      val body =
        if length + TrailerSize <= tail.length then
          Arrays.copyOfRange(tail, tail.length - TrailerSize - length, tail.length - TrailerSize)
        else
          storage
            .readRange(path, size - TrailerSize - length, length)
            .getOrElse(throw corrupted(s"${path} is gone"))
      (size, LogFrame.decode(magic, what, body)(LogBatchCodec.unpackValue))

end SegmentFooter
