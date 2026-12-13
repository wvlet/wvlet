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
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.WriteOptions

import java.nio.ByteBuffer

/**
  * An immutable run of entries sorted by (key, newest version first), covering versions up to
  * `maxVersion`. The prototype keeps a run's entries in memory; its file, when it has one, is read
  * whole on open.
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
    * of everything before it.
    */
  def write(run: SortedRun, path: IOPath): SortedRun =
    val size =
      run
        .entries
        .foldLeft(20L)((n, e) => n + 16 + e.key.length + e.value.map(_.length).getOrElse(0))
    if size > Int.MaxValue then
      throw StatusCode
        .RESOURCE_EXHAUSTED
        .newException(s"A sorted run of ${size} bytes is too large")
    val buf = ByteBuffer.allocate(size.toInt)
    buf.putInt(magic)
    buf.putLong(run.maxVersion)
    buf.putInt(run.size)
    run
      .entries
      .foreach { e =>
        buf.putInt(e.key.length)
        buf.put(e.key.unsafeArray)
        buf.putLong(e.version)
        e.value match
          case Some(v) =>
            buf.putInt(v.length)
            buf.put(v.unsafeArray)
          case None =>
            buf.putInt(-1)
      }
    buf.putInt(CRC32.compute(buf.array(), 0, buf.position()))
    val tmp = path.parent.getOrElse(IOPath.currentDir) / s"${path.fileName}.tmp"
    val fs  = FileSystem
    fs.writeBytes(tmp, buf.array(), WriteOptions.default.withSync(true))
    // Run names are unique, so an existing one means a bug, not a retry
    if !fs.moveIfAbsent(tmp, path) then
      fs.deleteIfExists(tmp)
      throw StatusCode.UNEXPECTED_STATE.newException(s"Sorted run ${path} already exists")
    path.parent.foreach(fs.syncDirectory)
    run.withFile(path)

  end write

  /** Reads the run at `path`, checking its CRC */
  def read(path: IOPath): SortedRun =
    val bytes                = FileSystem.readBytes(path)
    def corrupt(msg: String) = StatusCode
      .CORRUPTED_DATA_FILE
      .newException(s"Sorted run ${path}: ${msg}")
    if bytes.length < 20 then
      throw corrupt("too short")
    val buf = ByteBuffer.wrap(bytes)
    if buf.getInt(bytes.length - 4) != CRC32.compute(bytes, 0, bytes.length - 4) then
      throw corrupt("CRC mismatch")
    if buf.getInt() != magic then
      throw corrupt("bad magic")
    val maxVersion = buf.getLong()
    val n          = buf.getInt()
    val ks         = new Array[Bytes](n)
    val vs         = new Array[Long](n)
    val xs         = new Array[Option[Bytes]](n)
    var i          = 0
    while i < n do
      val k = new Array[Byte](buf.getInt())
      buf.get(k)
      ks(i) = Bytes.wrap(k)
      vs(i) = buf.getLong()
      val len = buf.getInt()
      xs(i) =
        if len < 0 then
          None
        else
          val v = new Array[Byte](len)
          buf.get(v)
          Some(Bytes.wrap(v))
      i += 1
    SortedRun(ks, vs, xs, maxVersion, Some(path))

  end read

end SortedRun
