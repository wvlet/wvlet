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
package wvlet.lang.engine.exec

import wvlet.lang.engine.vector.*

import java.util.concurrent.atomic.AtomicLong
import scala.collection.mutable

/**
  * The rows of a result computed once and read by several readers (a shared CTE result): batches
  * held in memory, or the blocks of one spill file once they would take the query past its spill
  * threshold (`spill_cte_results`)
  */
sealed trait SharedRows:
  /** The rows held */
  def rows: Long

  /** Every row, in order */
  def iterator: Iterator[Batch]

  /** Independently readable non-empty parts, in order, each with its row count */
  def parts: IndexedSeq[(() => Iterator[Batch], Long)]

  /** The batches, when held in memory */
  def inMemory: Option[Seq[Batch]]

  /** Whether the rows are in a spill file */
  def isSpilled: Boolean = inMemory.isEmpty

  /** Drop the spill file, if any. Idempotent; reads afterwards return nothing */
  def free(): Unit

object SharedRows:
  /** Batches held in memory */
  final case class InMemory(batches: Seq[Batch]) extends SharedRows:
    def rows: Long                                       = batches.iterator.map(_.size.toLong).sum
    def iterator: Iterator[Batch]                        = batches.iterator
    def parts: IndexedSeq[(() => Iterator[Batch], Long)] =
      batches
        .iterator
        .filter(_.size > 0)
        .map(b => (() => Iterator.single(b), b.size.toLong))
        .toIndexedSeq

    def inMemory: Option[Seq[Batch]] = Some(batches)
    def free(): Unit                 = ()

  /** The blocks of a finished spill file, each a part */
  final class Spilled(val file: SpillFile) extends SharedRows:
    private lazy val blockRows = file.blockRows

    def rows: Long                                       = file.rows
    def iterator: Iterator[Batch]                        = file.readBlocks(0, blockRows.size)
    def parts: IndexedSeq[(() => Iterator[Batch], Long)] = blockRows
      .indices
      .filter(blockRows(_) > 0)
      .map(i => (() => file.readBlocks(i, i + 1), blockRows(i).toLong))

    def inMemory: Option[Seq[Batch]] = None
    def free(): Unit                 = file.delete()
    override def toString: String    = s"SharedRows.Spilled(${file})"

  /** The estimated in-memory bytes of a spill block: small batches are appended together */
  private[exec] val BlockBytes: Long = 4L << 20

  /** Results written to spill files, for tests */
  val resultsSpilled = AtomicLong(0L)

  /**
    * Drain every batch of `op`, compacted, reserving each in `ctx` ([[MemoryContext.tryReserve]]
    * with `spill`). Once a batch would take the query past its spill threshold, the batches held so
    * far and every later one go to one spill file, and `ctx` is released. A result of unspillable
    * columns (`AnyT`), or a query that can't spill, reserves as [[MemoryContext.drain]]
    *
    * The batches are encoded by tasks of `runner`, appended in order ([[SpillBlockWriter]]); with
    * [[TaskRunner.Sequential]], by this thread
    */
  def drain(
      ctx: MemoryContext,
      op: Operator,
      spill: Boolean,
      runner: TaskRunner = TaskRunner.Sequential
  ): SharedRows =
    if !spill || !ctx.canSpill || !SpillBlocks.spillable(op.schema) then
      InMemory(ctx.drain(op))
    else
      val held                     = mutable.ArrayBuffer.empty[Batch]
      var file: SpillFile          = null
      var writer: SpillBlockWriter = null
      // Batches not appended yet, cut into or appended together as blocks of about BlockBytes
      val pending       = mutable.ArrayBuffer.empty[Batch]
      var pendingBytes  = 0L
      def flush(): Unit =
        if pending.nonEmpty then
          writer.add(pending.toSeq)
          pending.clear()
          pendingBytes = 0L
      def write(b: Batch, bytes: Long): Unit =
        if b.size > 1 && bytes > 2 * BlockBytes then
          // A large batch (e.g. an aggregation's output) as several blocks, so readers split it
          flush()
          val n = math.min(b.size.toLong, (bytes + BlockBytes - 1) / BlockBytes).toInt
          (0 until n).foreach { i =>
            val from = (b.size.toLong * i / n).toInt
            val size = (b.size.toLong * (i + 1) / n).toInt - from
            writer.add(Seq(b.take(Array.tabulate(size)(from + _), size)))
          }
        else if b.size > 0 then
          pending += b
          pendingBytes += bytes
          if pendingBytes >= BlockBytes then
            flush()
      try
        var x = op.next()
        while x != null do
          val c     = x.compact()
          val bytes = MemoryContext.estimatedBytes(c)
          if file != null then
            write(c, bytes)
          else if ctx.tryReserve(bytes) then
            held += c
          else
            file = ctx.spillSpace.newFile(op.schema)
            writer = SpillBlockWriter(file, op.schema, runner)
            resultsSpilled.incrementAndGet()
            // Each held batch is dropped once handed to its block; their reservation returns when
            // the blocks are written, so the rows still held are counted until then
            var i = 0
            while i < held.size do
              val b = held(i)
              held(i) = null
              write(b, MemoryContext.estimatedBytes(b))
              i += 1
            held.clear()
            flush()
            writer.flush()
            ctx.release()
            write(c, bytes)
          x = op.next()
        if file == null then
          InMemory(held.toSeq)
        else
          flush()
          writer.flush()
          file.finish()
          Spilled(file)
      catch
        case e: Throwable =>
          // No task may encode after the file is deleted
          if writer != null then
            writer.abort()
          if file != null then
            file.delete()
          throw e
      end try

    end if

  end drain

end SharedRows
