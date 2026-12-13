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
import wvlet.uni.io.IOPath
import wvlet.uni.io.OpenMode
import wvlet.uni.io.OpenOptions

import java.nio.ByteBuffer

/**
  * An immutable run of entries sorted by (key, newest version first), covering versions up to
  * `maxVersion`. The prototype keeps a run's entries in memory; its file, when it has one, is read
  * in full on open.
  */
final class SortedRun private (
    keys: Array[Bytes],
    versions: Array[Long],
    values: Array[Option[Bytes]],
    val maxVersion: Long,
    val file: Option[IOPath]
) extends VersionedSource:
  def size: Int = keys.length

  /** The first index whose entry is at or after (key, version) */
  private def lowerBound(key: Bytes, version: Long): Int =
    var lo = 0
    var hi = keys.length
    while lo < hi do
      val mid    = (lo + hi) >>> 1
      val c      = keys(mid).compare(key)
      val before = c < 0 || (c == 0 && versions(mid) > version)
      if before then
        lo = mid + 1
      else
        hi = mid
    lo

  private def entry(i: Int): Versioned = Versioned(keys(i), versions(i), values(i))

  override def get(key: Bytes, v: Long): Option[Versioned] =
    val i = lowerBound(key, v)
    if i < keys.length && keys(i) == key then
      Some(entry(i))
    else
      None

  override def scan(from: Bytes, until: Option[Bytes], v: Long): Iterator[Versioned] =
    val start = lowerBound(from, Long.MaxValue)
    val it    = Iterator
      .range(start, keys.length)
      .takeWhile(i => until.forall(u => keys(i) < u))
      .map(entry)
    VersionedSource.newestPerKey(it, v)

  override def entries: Iterator[Versioned] = Iterator.range(0, keys.length).map(entry)

  private[oltp] def withFile(path: IOPath): SortedRun = SortedRun(
    keys,
    versions,
    values,
    maxVersion,
    Some(path)
  )

  override def toString: String = s"SortedRun(${size} entries, maxVersion ${maxVersion})"

end SortedRun

object SortedRun:
  private val magic = 0x57564f52 // "WVOR"

  /** A run of `entries`, which must be in (key, newest version first) order */
  def fromSorted(entries: Iterator[Versioned], maxVersion: Long): SortedRun =
    val ks = Array.newBuilder[Bytes]
    val vs = Array.newBuilder[Long]
    val xs = Array.newBuilder[Option[Bytes]]
    entries.foreach { e =>
      ks += e.key
      vs += e.version
      xs += e.value
    }
    SortedRun(ks.result(), vs.result(), xs.result(), maxVersion, None)

  /**
    * Writes `run` to `path` and syncs it: written to a temporary file first and moved to its name,
    * so a reader never sees a partial run. The layout is the magic, the max version, the entry
    * count, the entries (key length and key, version, value length or -1 and value), and the CRC32
    * of everything before it. Entries are streamed, so a run can exceed one buffer.
    *
    * @param chunkSize
    *   the write buffer's size in bytes, at least 8
    */
  def write(run: SortedRun, path: IOPath, chunkSize: Int = defaultChunkSize): SortedRun =
    checkChunkSize(chunkSize)
    val tmp = path.parent.getOrElse(IOPath.currentDir) / s"${path.fileName}.tmp"
    val fs  = FileSystem
    val out = RunWriter(
      fs.openFile(tmp, OpenOptions.default.withMode(OpenMode.Truncate)),
      chunkSize
    )
    try
      out.putInt(magic)
      out.putLong(run.maxVersion)
      out.putInt(run.size)
      run
        .entries
        .foreach { e =>
          out.putInt(e.key.length)
          out.put(e.key.unsafeArray)
          out.putLong(e.version)
          e.value match
            case Some(v) =>
              out.putInt(v.length)
              out.put(v.unsafeArray)
            case None =>
              out.putInt(-1)
        }
      out.finish()
    finally
      out.close()
    // Run names are unique, so an existing one means a bug, not a retry
    if !fs.moveIfAbsent(tmp, path) then
      fs.deleteIfExists(tmp)
      throw StatusCode.UNEXPECTED_STATE.newException(s"Sorted run ${path} already exists")
    path.parent.foreach(fs.syncDirectory)
    run.withFile(path)

  end write

  /**
    * Reads the run at `path`, checking its CRC
    *
    * @param chunkSize
    *   the read buffer's size in bytes, at least 8
    */
  def read(path: IOPath, chunkSize: Int = defaultChunkSize): SortedRun =
    checkChunkSize(chunkSize)
    def corrupt(msg: String) = StatusCode
      .CORRUPTED_DATA_FILE
      .newException(s"Sorted run ${path}: ${msg}")
    val h = FileSystem.openFile(path, OpenOptions.readOnly)
    try
      val size = h.size
      if size < 20 then
        throw corrupt("too short")
      // Check the CRC first, so a damaged length is never trusted
      val crc   = CRC32()
      val chunk = new Array[Byte](chunkSize)
      var pos   = 0L
      while pos < size - 4 do
        val n = (size - 4 - pos).min(chunkSize.toLong).toInt
        h.readFully(pos, chunk, 0, n)
        crc.update(chunk, 0, n)
        pos += n
      if ByteBuffer.wrap(h.read(size - 4, 4)).getInt() != crc.value then
        throw corrupt("CRC mismatch")
      val in = RunReader(h, size - 4, chunkSize)
      if in.getInt() != magic then
        throw corrupt("bad magic")
      val maxVersion = in.getLong()
      val n          = in.getInt()
      val ks         = new Array[Bytes](n)
      val vs         = new Array[Long](n)
      val xs         = new Array[Option[Bytes]](n)
      var i          = 0
      while i < n do
        ks(i) = Bytes.wrap(in.get(in.getInt()))
        vs(i) = in.getLong()
        val len = in.getInt()
        xs(i) =
          if len < 0 then
            None
          else
            Some(Bytes.wrap(in.get(len)))
        i += 1
      SortedRun(ks, vs, xs, maxVersion, Some(path))
    finally
      h.close()
    end try

  end read

  private val defaultChunkSize = 1 << 20

  // A buffer must hold the widest field, a version
  private def checkChunkSize(n: Int): Unit =
    if n < 8 then
      throw StatusCode.INVALID_ARGUMENT.newException(s"A chunk size of ${n} is below 8 bytes")

  /** Appends through a buffer to `h`, keeping the CRC32 of everything written */
  private class RunWriter(h: FileHandle, chunkSize: Int) extends AutoCloseable:
    private val buf = ByteBuffer.allocate(chunkSize)
    private val crc = CRC32()

    private def flush(): Unit =
      if buf.position() > 0 then
        crc.update(buf.array(), 0, buf.position())
        h.append(buf.array(), 0, buf.position())
        buf.clear()

    private def room(n: Int): Unit =
      if buf.remaining() < n then
        flush()

    def putInt(v: Int): Unit =
      room(4)
      buf.putInt(v)

    def putLong(v: Long): Unit =
      room(8)
      buf.putLong(v)

    def put(a: Array[Byte]): Unit =
      if a.length > buf.capacity() then
        flush()
        crc.update(a)
        h.append(a)
      else
        room(a.length)
        buf.put(a)

    /** Writes the CRC32 and syncs the file */
    def finish(): Unit =
      flush()
      buf.putInt(crc.value)
      h.append(buf.array(), 0, 4)
      buf.clear()
      h.datasync()

    override def close(): Unit = h.close()

  end RunWriter

  /** Reads `h` up to `end` through a buffer */
  private class RunReader(h: FileHandle, end: Long, chunkSize: Int):
    private val buf = ByteBuffer.allocate(chunkSize)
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

  end RunReader

end SortedRun
