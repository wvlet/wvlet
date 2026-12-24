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
import wvlet.uni.io.FileHandle
import wvlet.uni.io.FileSystem
import wvlet.uni.io.FileSystemBase
import wvlet.uni.io.IOPath
import wvlet.uni.io.OpenOptions

import java.nio.ByteBuffer

/**
  * The run files (`.sst`) of builds that kept every run in memory: the magic, the max version, the
  * entry count, the entries (key length and key, version, value length or -1 and value), and the
  * CRC32 of everything before it. [[LsmStore.open]] converts them to [[BlockRun]]'s layout.
  */
private[oltp] object OldRunFile:
  val suffix             = ".sst"
  private val magic      = 0x57564f52 // "WVOR"
  private val chunkBytes = 1 << 20

  /**
    * Calls `body` with the max version and the entries of the file at `path`, read one chunk at a
    * time after its CRC was checked
    */
  def read[A](path: IOPath, fs: FileSystemBase = FileSystem)(
      body: (Long, Iterator[Versioned]) => A
  ): A =
    def corrupt(msg: String) = StatusCode
      .CORRUPTED_DATA_FILE
      .newException(s"Sorted run ${path}: ${msg}")
    val h = fs.openFile(path, OpenOptions.readOnly)
    try
      val size = h.size
      if size < 20 then
        throw corrupt("too short")
      // Check the CRC first, so a damaged length is never trusted
      val crc   = CRC32()
      val chunk = new Array[Byte](chunkBytes)
      var pos   = 0L
      while pos < size - 4 do
        val n = (size - 4 - pos).min(chunkBytes.toLong).toInt
        h.readFully(pos, chunk, 0, n)
        crc.update(chunk, 0, n)
        pos += n
      if ByteBuffer.wrap(h.read(size - 4, 4)).getInt() != crc.value then
        throw corrupt("CRC mismatch")
      val in = Reader(h, size - 4)
      if in.getInt() != magic then
        throw corrupt("bad magic")
      val maxVersion = in.getLong()
      val count      = in.getInt()
      body(
        maxVersion,
        Iterator
          .range(0, count)
          .map { _ =>
            val key     = Bytes.wrap(in.get(in.getInt()))
            val version = in.getLong()
            val len     = in.getInt()
            Versioned(
              key,
              version,
              if len < 0 then
                None
              else
                Some(Bytes.wrap(in.get(len)))
            )
          }
      )
    finally
      h.close()
    end try

  end read

  /** Reads `h` up to `end` through a buffer */
  private class Reader(h: FileHandle, end: Long):
    private val buf = ByteBuffer.allocate(chunkBytes)
    private var pos = 0L
    buf.limit(0)

    private def need(n: Int): Unit =
      if buf.remaining() < n then
        buf.compact()
        val want = (end - pos).min(buf.remaining().toLong).toInt
        if buf.position() + want < n then
          throw StatusCode
            .CORRUPTED_DATA_FILE
            .newException(s"Sorted run ${h.path}: an entry runs past the end")
        h.readFully(pos, buf.array(), buf.position(), want)
        pos += want
        buf.position(buf.position() + want)
        buf.flip()

    def getInt(): Int =
      need(4)
      buf.getInt()

    def getLong(): Long =
      need(8)
      buf.getLong()

    def get(n: Int): Array[Byte] =
      if n < 0 || n.toLong > end then
        throw StatusCode.CORRUPTED_DATA_FILE.newException(s"Sorted run ${h.path}: bad length ${n}")
      val a = new Array[Byte](n)
      val m = buf.remaining().min(n)
      buf.get(a, 0, m)
      if m < n then
        if pos + (n - m) > end then
          throw StatusCode
            .CORRUPTED_DATA_FILE
            .newException(s"Sorted run ${h.path}: an entry runs past the end")
        h.readFully(pos, a, m, n - m)
        pos += n - m
      a

  end Reader

end OldRunFile
