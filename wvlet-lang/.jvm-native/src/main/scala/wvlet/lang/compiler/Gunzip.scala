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
package wvlet.lang.compiler

import java.io.ByteArrayOutputStream
import java.io.FileInputStream
import java.io.IOException
import java.util.zip.CRC32
import java.util.zip.DataFormatException
import java.util.zip.Inflater

/** Inflates gzip data of any size, a buffer at a time */
private[lang] object Gunzip:
  /**
    * Pass the inflated bytes of every member that `read` returns to `write`. `read` fills the start
    * of a buffer, and returns the number of bytes, or -1 at the end of the data. `write` is called
    * for every buffer, and may throw to stop. Data that isn't whole and valid throws an IOException
    */
  def run(read: Array[Byte] => Int, write: (Array[Byte], Int) => Unit): Unit =
    val in     = Input(read)
    val buffer = new Array[Byte](64 * 1024)
    member(in, buffer, write)
    while in.hasMore do
      // Zeros may pad the last member
      if in.peek == 0 then
        while in.hasMore do
          if in.next() != 0 then
            corrupt()
      else
        member(in, buffer, write)

  private object Enough extends RuntimeException(null, null, false, false)

  /** The first `bytes` bytes of the inflated text of the file at `path`, or all if it has fewer */
  def prefixOf(path: String, bytes: Int): Array[Byte] =
    val out = ByteArrayOutputStream()
    val in  = FileInputStream(path)
    try
      run(
        in.read(_),
        (buffer, n) =>
          out.write(buffer, 0, math.min(n, bytes - out.size))
          if out.size == bytes then
            throw Enough
      )
    catch
      case Enough =>
    finally
      in.close()
    out.toByteArray

  private def corrupt(): Nothing = throw IOException("Corrupt gzip data")

  private final class Input(read: Array[Byte] => Int):
    val bytes = new Array[Byte](256 * 1024)
    var pos   = 0
    var limit = 0

    def hasMore: Boolean =
      while pos == limit && limit >= 0 do
        pos = 0
        limit = read(bytes)
        if limit < 0 then
          pos = -1
          limit = -1
          return false
      limit >= 0

    def peek: Int =
      if !hasMore then
        corrupt()
      bytes(pos) & 0xff

    def next(): Int =
      val b = peek
      pos += 1
      b

    def skip(n: Int): Unit = (0 until n).foreach(_ => next())

    def skipText(): Unit =
      while next() != 0 do
        (
      )

    def int32(): Long =
      next().toLong | next().toLong << 8 | next().toLong << 16 | next().toLong << 24

  end Input

  private def member(in: Input, buffer: Array[Byte], write: (Array[Byte], Int) => Unit): Unit =
    if in.next() != 0x1f || in.next() != 0x8b || in.next() != 8 then
      corrupt()
    val flags = in.next()
    in.skip(6)
    if (flags & 4) != 0 then
      in.skip(in.next() | in.next() << 8)
    if (flags & 8) != 0 then
      in.skipText()
    if (flags & 16) != 0 then
      in.skipText()
    if (flags & 2) != 0 then
      in.skip(2)
    val inflater = Inflater(true)
    val crc      = CRC32()
    var size     = 0L
    try
      while !inflater.finished() do
        if inflater.needsInput() then
          in.peek
          inflater.setInput(in.bytes, in.pos, in.limit - in.pos)
          in.pos = in.limit
        val n =
          try
            inflater.inflate(buffer)
          catch
            case _: DataFormatException =>
              corrupt()
        if n > 0 then
          crc.update(buffer, 0, n)
          size += n
          write(buffer, n)
        else if !inflater.finished() && !inflater.needsInput() then
          corrupt()
      in.pos = in.limit - inflater.getRemaining
    finally
      inflater.end()
    if in.int32() != crc.getValue || in.int32() != (size & 0xffffffffL) then
      corrupt()

  end member

end Gunzip
