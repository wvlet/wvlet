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

import scala.collection.mutable.ArrayBuffer

/**
  * The output end of a producer task: routes each batch's rows to buckets by `partitioning` and
  * cuts each bucket's rows into pages of exactly `pageRows` rows (the last page of a bucket may
  * have fewer) in `buffer`.
  *
  * Page cuts depend only on the rows and their order, not on input batch sizes, so a replayable
  * task's attempts make the same pages (`design/distributed.md`, Determinism). Used by one thread
  */
final class ExchangeSink(
    schema: Schema,
    partitioning: ExchangePartitioning,
    buffer: ExchangeBuffer,
    pageRows: Int = ExchangeSink.DefaultPageRows
):
  require(
    buffer.buckets == partitioning.buckets,
    s"A buffer of ${buffer.buckets} buckets for ${partitioning.buckets}"
  )

  private val router      = partitioning.router(schema)
  private val pending     = Array.fill(partitioning.buckets)(ArrayBuffer.empty[Batch])
  private val pendingRows = new Array[Int](partitioning.buckets)

  /** Route the rows of `b` */
  def add(b: Batch): Unit =
    val c = b.compact()
    if c.size > 0 then
      val idx = router.route(c)
      var p   = 0
      while p < idx.length do
        val rows = idx(p)
        if rows != null && rows.length > 0 then
          val piece =
            if rows.length == c.size then
              c
            else
              c.gather(rows, rows.length)
          pending(p) += piece
          pendingRows(p) += rows.length
          if pendingRows(p) >= pageRows then
            emitFull(p)
        p += 1

  // Every full page of the bucket's rows; the rest stays pending
  private def emitFull(p: Int): Unit =
    val all  = Batch.concat(schema, pending(p).toSeq)
    var from = 0
    while all.size - from >= pageRows do
      buffer.add(p, all.slice(from, from + pageRows))
      from += pageRows
    pending(p).clear()
    val rest = all.size - from
    // A copy, so the pending rows don't hold the whole concatenation
    if rest > 0 then
      pending(p) += all.gather(Array.tabulate(rest)(from + _), rest)
    pendingRows(p) = all.size - from

  private def emit(p: Int): Unit =
    buffer.add(p, Batch.concat(schema, pending(p).toSeq))
    pending(p).clear()
    pendingRows(p) = 0

  /** Write each bucket's remaining rows as its last page, and finish the buffer */
  def finish(): Unit =
    var p = 0
    while p < pending.length do
      if pendingRows(p) > 0 then
        emit(p)
      p += 1
    buffer.finish()

end ExchangeSink

object ExchangeSink:
  /** Rows per page unless the stage sets another count */
  final val DefaultPageRows = 8192
