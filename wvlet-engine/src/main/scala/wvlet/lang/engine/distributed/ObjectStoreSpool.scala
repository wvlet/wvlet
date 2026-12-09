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

  /**
    * The pages at `locs`, reading each run of pages of one uploaded segment at most `mergeGapBytes`
    * apart (gaps included) in one ranged GET, of at most [[ObjectStoreSpool.MaxMergedBytes]]
    */
  override def readAll(
      locs: IndexedSeq[SpoolLocation],
      mergeGapBytes: Long
  ): IndexedSeq[ExchangePage] =
    if mergeGapBytes <= 0 || locs.size < 2 || synchronized(segment > 0 || size > 0) then
      // A spool still being written reads pages one by one, from memory where they are
      locs.map(read)
    else
      val out    = new Array[ExchangePage](locs.size)
      val sorted = locs.indices.sortBy(i => (locs(i).segment, locs(i).offset))
      var i      = 0
      while i < sorted.size do
        val first = locs(sorted(i))
        var end   = first.offset + first.length
        var j     = i + 1
        while j < sorted.size && {
            val l = locs(sorted(j))
            l.segment == first.segment && l.offset - end <= mergeGapBytes &&
            l.offset + l.length - first.offset <= ObjectStoreSpool.MaxMergedBytes
          }
        do
          end = math.max(end, locs(sorted(j)).offset + locs(sorted(j)).length)
          j += 1
        val bytes = store.getRange(segmentUri(first.segment), first.offset, end - first.offset)
        for k <- i until j do
          val l   = locs(sorted(k))
          val off = (l.offset - first.offset).toInt
          out(sorted(k)) = ExchangePage.read(
            java.util.Arrays.copyOfRange(bytes, off, off + l.length)
          )
        i = j
      out.toIndexedSeq

  // Called by the writing thread only
  private def upload(): Unit =
    val (n, bytes) = synchronized {
      // A full buffer goes as it is; a fresh one takes its place
      val b =
        if size == pending.length then
          val full = pending
          pending = new Array[Byte](full.length)
          full
        else
          java.util.Arrays.copyOf(pending, size)
      val n = segment
      uploading(n) = b
      segment += 1
      size = 0
      (n, b)
    }
    store.put(segmentUri(n), bytes)
    synchronized {
      uploading.remove(n)
    }

  def flush(): Unit =
    if synchronized(size) > 0 then
      upload()

  def writeIndex(index: SpoolIndex): Unit =
    flush()
    store.put(indexUri, index.encode)

  /** Delete every object under the prefix, also those another spool of this attempt wrote */
  def delete(): Unit = store
    .list(prefix.copy(key = s"${prefix.key.stripSuffix("/")}/"), recursive = true)
    .filterNot(_.isDirectory)
    .foreach(o => store.delete(o.uri))

end ObjectStoreSpool

object ObjectStoreSpool:
  /** Segment objects of about 8 MB: few requests, and a lost segment costs little */
  final val DefaultSegmentBytes: Int = 8 << 20

  /** The most bytes one merged read takes */
  final val MaxMergedBytes: Long = 16L << 20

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
    SpoolIndex.decode(store.get(ObjectStoreSpool(store, root, task, attempt).indexUri))

end ObjectStoreSpool
