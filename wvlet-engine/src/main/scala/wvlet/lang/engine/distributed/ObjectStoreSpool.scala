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

import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri

import scala.collection.mutable

/**
  * A spool of immutable segment objects `<prefix>/seg-<n>` in `store`: pages are appended to the
  * current segment in memory, which is uploaded once it holds `segmentBytes` (or on [[flush]]).
  * Pages of a segment not yet uploaded are read from memory. The index goes to `<prefix>/index`
  */
final class ObjectStoreSpool(
    store: ObjectStore,
    val prefix: ObjectUri,
    segmentBytes: Int = ObjectStoreSpool.DefaultSegmentBytes
) extends ExchangeSpool:
  private var segment = 0
  private var pending = new Array[Byte](1024)
  private var size    = 0
  private var written = 0L
  // Segments being uploaded, readable from memory until the upload lands
  private val uploading = mutable.LongMap.empty[Array[Byte]]
  private var uploaded  = List.empty[ObjectUri]

  def bytesWritten: Long = synchronized(written)

  /** The object of segment `n` */
  def segmentUri(n: Int): ObjectUri = ExchangePaths.under(prefix, f"seg-${n}%06d")

  /** The object of the index */
  def indexUri: ObjectUri = ExchangePaths.under(prefix, "index")

  def write(page: ExchangePage): SpoolLocation =
    val loc = synchronized {
      if size + page.size > pending.length then
        pending = java.util.Arrays.copyOf(pending, math.max(pending.length * 2, size + page.size))
      System.arraycopy(page.bytes, 0, pending, size, page.size)
      val l = SpoolLocation(segment, size.toLong, page.size)
      size += page.size
      written += page.size
      l
    }
    if size >= segmentBytes then
      upload()
    loc

  def read(loc: SpoolLocation): ExchangePage =
    val inMemory = synchronized {
      // A spool opened only to read a committed attempt holds nothing pending
      if loc.segment == segment && loc.offset + loc.length <= size then
        java.util.Arrays.copyOfRange(pending, loc.offset.toInt, loc.offset.toInt + loc.length)
      else
        uploading
          .get(loc.segment)
          .map(b =>
            java.util.Arrays.copyOfRange(b, loc.offset.toInt, loc.offset.toInt + loc.length)
          )
          .orNull
    }
    val bytes =
      if inMemory != null then
        inMemory
      else
        store.getRange(segmentUri(loc.segment), loc.offset, loc.length)
    ExchangePage.read(bytes)

  // Called by the writing thread only
  private def upload(): Unit =
    val (n, bytes) = synchronized {
      val b = java.util.Arrays.copyOf(pending, size)
      val n = segment
      uploading(n) = b
      segment += 1
      size = 0
      (n, b)
    }
    store.put(segmentUri(n), bytes)
    synchronized {
      uploading.remove(n)
      uploaded = segmentUri(n) :: uploaded
    }

  def flush(): Unit =
    if synchronized(size) > 0 then
      upload()

  def writeIndex(index: SpoolIndex): Unit =
    flush()
    store.put(indexUri, index.encode)

  def delete(): Unit =
    val segments = synchronized {
      val s = uploaded
      uploaded = Nil
      s
    }
    segments.foreach(store.delete)
    store.delete(indexUri)

end ObjectStoreSpool

object ObjectStoreSpool:
  /** Segment objects of about 8 MB: few requests, and a lost segment costs little */
  final val DefaultSegmentBytes: Int = 8 << 20

  /** The spool of `attempt` of `task` under `root` */
  def apply(
      store: ObjectStore,
      root: ObjectUri,
      task: ProducerTask,
      attempt: Int
  ): ObjectStoreSpool =
    new ObjectStoreSpool(store, ExchangePaths.under(root, ExchangePaths.attemptPath(task, attempt)))

  /** The committed index of `attempt` of `task` under `root` */
  def readIndex(store: ObjectStore, root: ObjectUri, task: ProducerTask, attempt: Int): SpoolIndex =
    SpoolIndex.decode(
      store.get(ExchangePaths.under(root, s"${ExchangePaths.attemptPath(task, attempt)}/index"))
    )

end ObjectStoreSpool
