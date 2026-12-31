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

import java.util.concurrent.ConcurrentSkipListMap
import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters.*

/** A key at a version. Ordered by key, then newest version first */
case class VersionedKey(key: Bytes, version: Long)

object VersionedKey:
  given ordering: Ordering[VersionedKey] with
    override def compare(a: VersionedKey, b: VersionedKey): Int =
      val c = a.key.compare(b.key)
      if c != 0 then
        c
      else
        java.lang.Long.compare(b.version, a.version)

/** One version of a key: a value, or a tombstone (None) for a delete */
case class Versioned(key: Bytes, version: Long, value: Option[Bytes])

/**
  * A source of versioned entries: a memtable or a sorted run. Reads at version `v` see, per key,
  * the newest entry with a version of at most `v`.
  */
trait VersionedSource:
  /** The newest entry of `key` at or below version `v` */
  def get(key: Bytes, v: Long): Option[Versioned]

  /** Per key in [from, until), the newest entry at or below version `v`, tombstones included */
  def scan(from: Bytes, until: Option[Bytes], v: Long): Iterator[Versioned]

  /** Whether the first entry of a [[scan]] takes a read of a file or an object */
  def readsToScan(from: Bytes, until: Option[Bytes]): Boolean = false

  /** Every entry in (key, newest version first) order */
  def entries: Iterator[Versioned]

object VersionedSource:
  /**
    * Keeps the first entry of each key whose version is at most `v`, from `it` in (key, newest
    * version first) order
    */
  def newestPerKey(it: Iterator[Versioned], v: Long): Iterator[Versioned] =
    val in = it.filter(_.version <= v).buffered
    new Iterator[Versioned]:
      override def hasNext: Boolean  = in.hasNext
      override def next(): Versioned =
        val e = in.next()
        while in.hasNext && in.head.key == e.key do
          in.next()
        e

/** What waits for its flush: a memtable, or the files of a large transaction */
trait Frozen extends VersionedSource:
  def maxVersion: Long

/**
  * The mutable top of the LSM: a sorted map of (key, version). One writer (the sequencer) adds
  * entries in version order while readers read at their versions.
  */
final class Memtable extends Frozen:
  private val map   = ConcurrentSkipListMap[VersionedKey, Option[Bytes]](VersionedKey.ordering)
  private val bytes = AtomicLong(0)
  @volatile
  private var maxV = 0L

  def put(key: Bytes, version: Long, value: Option[Bytes]): Unit =
    map.put(VersionedKey(key, version), value)
    bytes.addAndGet(key.length + value.map(_.length).getOrElse(0) + Memtable.entryOverhead)
    maxV = version

  /** The approximate memory the entries take */
  def sizeBytes: Long = bytes.get()

  /** The version of the last entry added, or 0 */
  override def maxVersion: Long = maxV

  def isEmpty: Boolean = map.isEmpty

  override def get(key: Bytes, v: Long): Option[Versioned] =
    val e = map.ceilingEntry(VersionedKey(key, v))
    if e == null || e.getKey.key != key then
      None
    else
      Some(Versioned(key, e.getKey.version, e.getValue))

  override def scan(from: Bytes, until: Option[Bytes], v: Long): Iterator[Versioned] =
    val start = VersionedKey(from, Long.MaxValue)
    val sub   =
      until match
        case Some(u) =>
          map.subMap(start, true, VersionedKey(u, Long.MaxValue), false)
        case None =>
          map.tailMap(start, true)
    VersionedSource.newestPerKey(toVersioned(sub.entrySet().iterator().asScala), v)

  override def entries: Iterator[Versioned] = toVersioned(map.entrySet().iterator().asScala)

  private def toVersioned(
      it: Iterator[java.util.Map.Entry[VersionedKey, Option[Bytes]]]
  ): Iterator[Versioned] = it.map(e => Versioned(e.getKey.key, e.getKey.version, e.getValue))

end Memtable

object Memtable:
  // A rough per-entry cost of the skip list node, the key object, and the Option
  private val entryOverhead = 96
