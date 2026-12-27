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

import wvlet.lang.engine.vector.*

/**
  * The output end of a producer task: routes each batch's rows to buckets by `partitioning` and
  * cuts each bucket's rows into pages of exactly `pageRows` rows (the last page of a bucket may
  * have fewer) in `buffer`.
  *
  * Page cuts depend only on the rows and their order, not on input batch sizes, so a replayable
  * task's attempts make the same pages (`design/distributed.md`, Determinism). Each row is copied
  * once into its bucket's page arrays ([[BucketRows]]) and once into the page's bytes. With
  * `scatter` (`distributed_exchange_scatter`), a batch of at least [[BucketRows.ScatterRows]] rows
  * has its deferred columns gathered in row order and is copied a column at a time across buckets
  * ([[BucketRows.scatter]]) rather than a bucket at a time. Used by one thread
  */
final class ExchangeSink(
    schema: Schema,
    partitioning: ExchangePartitioning,
    buffer: ExchangeBuffer,
    pageRows: Int = ExchangeSink.DefaultPageRows,
    scatter: Boolean = true
):
  require(
    buffer.buckets == partitioning.buckets,
    s"A buffer of ${buffer.buckets} buckets for ${partitioning.buckets}"
  )

  private val router = partitioning.router(schema)
  // Each bucket's rows until they fill a page, created on the bucket's first row
  private val pending = new Array[BucketRows](partitioning.buckets)

  // Each row's bucket, and per bucket the rows of the current run and its position in the routed
  // rows (scatter only)
  private var ids    = Array.emptyIntArray
  private var pos    = Array.emptyIntArray
  private val counts = new Array[Int](partitioning.buckets)
  private val cursor = new Array[Int](partitioning.buckets)

  /** Route the rows of `b` */
  def add(b: Batch): Unit =
    if b.size > 0 then
      val idx = router.route(b)
      if scatter && b.size >= BucketRows.ScatterRows then
        // Gathered once in row order, rather than read in place once per bucket
        b.compact()
        addScattered(b, idx)
      else
        addGathered(b, idx)

  private def addGathered(b: Batch, idx: Array[Array[Int]]): Unit =
    var p = 0
    while p < idx.length do
      val rows = idx(p)
      if rows != null && rows.length > 0 then
        val bucket = bucketRows(p)
        var from   = 0
        while from < rows.length do
          val until = math.min(rows.length, from + bucket.room)
          bucket.append(b, rows, from, until)
          from = until
          if bucket.room == 0 then
            emit(p, bucket)
      p += 1

  // Rows in runs that fill no bucket past its page: a run ends at the row that fills one
  private def addScattered(b: Batch, idx: Array[Array[Int]]): Unit =
    val n = b.size
    if ids.length < n then
      ids = new Array[Int](n)
      pos = new Array[Int](n)
    var p = 0
    while p < idx.length do
      val rows = idx(p)
      if rows != null then
        var j = 0
        while j < rows.length do
          ids(rows(j)) = p
          j += 1
      cursor(p) = 0
      p += 1
    var start = 0
    var i     = 0
    while i < n do
      val q = ids(i)
      counts(q) += 1
      i += 1
      if counts(q) == bucketRows(q).room || i == n then
        BucketRows.scatter(b, ids, start, i, pending, counts, idx, cursor, pos)
        p = 0
        while p < counts.length do
          if counts(p) > 0 then
            cursor(p) += counts(p)
            counts(p) = 0
            if pending(p).room == 0 then
              emit(p, pending(p))
          p += 1
        start = i

  end addScattered

  private def bucketRows(p: Int): BucketRows =
    var bucket = pending(p)
    if bucket == null then
      bucket = BucketRows(schema, pageRows)
      pending(p) = bucket
    bucket

  // The page is encoded by `add` before the bucket's arrays are reused
  private def emit(p: Int, bucket: BucketRows): Unit =
    buffer.add(p, bucket.page())
    bucket.clear()

  /** Write each bucket's remaining rows as its last page, and finish the buffer */
  def finish(): Unit =
    var p = 0
    while p < pending.length do
      if pending(p) != null && pending(p).size > 0 then
        emit(p, pending(p))
      p += 1
    buffer.finish()

end ExchangeSink

object ExchangeSink:
  /** Rows per page unless the stage sets another count */
  final val DefaultPageRows = 8192
