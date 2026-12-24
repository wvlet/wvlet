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

/**
  * An immutable run of an LSM: entries sorted by (key, newest version first), covering versions up
  * to `maxVersion`
  */
trait Run extends VersionedSource:
  def maxVersion: Long

  /** The number of entries */
  def size: Long

  /** The size in bytes */
  def bytes: Long

  /** The files that hold the run, in key order; none for a run in memory */
  def files: Vector[RunFile] = Vector.empty

/** A run kept in memory, for stores without a folder */
final class SortedRun private (
    keys: Array[Bytes],
    versions: Array[Long],
    values: Array[Option[Bytes]],
    override val maxVersion: Long
) extends Run:
  override def size: Long = keys.length

  override val bytes: Long =
    keys.iterator.map(_.length.toLong).sum + values.iterator.flatten.map(_.length.toLong).sum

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

  override def toString: String = s"SortedRun(${size} entries, maxVersion ${maxVersion})"

end SortedRun

object SortedRun:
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
    SortedRun(ks.result(), vs.result(), xs.result(), maxVersion)
