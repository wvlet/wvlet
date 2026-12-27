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

import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.ScanSplits
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.vector.*

import scala.collection.mutable

/**
  * The positions of a uniform random sample of at most `n` rows of an input, drawn without
  * replacement as its row count is found out (Li's Algorithm L: about n * ln(N / n) draws for N
  * rows). The sample depends only on `n`, `seed`, and the total row count, not on how the rows are
  * split into batches
  */
private[engine] class Reservoir(n: Long, seed: Long):
  private val capacity           = math.max(0L, math.min(n, (Int.MaxValue - 8).toLong)).toInt
  private val random             = scala.util.Random(seed)
  private var slots: Array[Long] = new Array[Long](math.min(capacity, 1024))
  private var filled             = 0
  private var seen               = 0L
  private var weight             = 1.0
  // The position of the next row to take once every slot is filled
  private var nextTake = Long.MaxValue

  /** The number of rows in the sample so far */
  def size: Int = filled

  /** The positions of the sample so far, in ascending order */
  def positions: Array[Long] =
    val a = java.util.Arrays.copyOf(slots, filled)
    java.util.Arrays.sort(a)
    a

  /** A uniform value in (0, 1] */
  private def uniform(): Double = 1.0 - random.nextDouble()

  /** Draw the position after `from` of the next row to take */
  private def skip(from: Long): Unit =
    weight *= math.exp(math.log(uniform()) / capacity)
    val gap = math.floor(math.log(uniform()) / math.log1p(-weight))
    nextTake =
      if gap < (Long.MaxValue - from - 1).toDouble then
        from + 1 + gap.toLong
      else
        // Also for NaN (a weight of 0)
        Long.MaxValue

  /**
    * Take the next `count` rows of the input into account. Returns the positions (ascending) of the
    * rows taken into the sample, some of which a later row may replace, also one of these
    */
  def add(count: Long): Array[Long] =
    val taken = mutable.ArrayBuilder.ofLong()
    draw(count, taken += _)
    taken.result()

  /** [[add]], passing each position to `take` */
  def draw(count: Long, take: Long => Unit): Unit =
    val end = seen + count
    if filled < capacity && seen < end then
      val m = math.min((capacity - filled).toLong, end - seen).toInt
      if filled + m > slots.length then
        val grown = math.min(capacity.toLong, math.max((filled + m).toLong, slots.length * 2L))
        slots = java.util.Arrays.copyOf(slots, grown.toInt)
      var i = 0
      while i < m do
        slots(filled + i) = seen + i
        take(seen + i)
        i += 1
      filled += m
      if filled == capacity then
        skip(seen + m - 1)
    while nextTake < end do
      slots(random.nextInt(capacity)) = nextTake
      take(nextTake)
      skip(nextTake)
    seen = end

end Reservoir

private[engine] object Reservoir:
  /** The bytes a sampled row's position takes: its slot and the sorted copy */
  val BytesPerRow: Long = 16

/**
  * A uniform random sample of `limit` rows of `child` (every row of a smaller input), in input
  * order. It reads its whole input before the first row. Only the sampled rows are held, reserved
  * from the query's memory budget; rows replaced in the sample are dropped once they are as many as
  * the sampled ones.
  *
  * With `parts` (`sample_scan_parts`), the rows come from `parts` instead of `child` when the parts
  * of its scan carry their row counts
  */
class SampleOp(
    val child: Operator,
    val limit: Long,
    val seed: Long,
    val parts: Option[SampleOp.Parts] = None
) extends Operator:
  def schema: Schema                   = child.schema
  override def children: Seq[Operator] = Seq(child)
  override protected def details       =
    s"(${limit} rows${
        if parts.isDefined then
          ", scan parts"
        else
          ""
      })"

  // An alternative to the child rather than another input, but walks must reach its operators
  override def sharedInputs: Seq[Operator] = parts.map(_.op).toSeq

  // The query's memory budget, captured where the sample is planned
  private val budget                  = MemoryContext.current
  private val slots                   = budget.child()
  private var result: Iterator[Batch] = null
  private var fromParts               = false

  /** Whether the rows came from a sampled scan's parts (for tests) */
  def readsParts: Boolean = fromParts

  /** Rows taken, with their positions in the input (ascending), reserved in `memory` */
  private class Chunk(val positions: Array[Long], val rows: Batch):
    val memory = budget.child()
    memory.reserve(rows)
    memory.reserve(positions.length * 8L)

  private val taken     = mutable.ArrayBuffer.empty[Chunk]
  private var takenRows = 0L

  protected def nextBatch(): Batch =
    if result == null then
      fromParts = parts.exists(_.source.open())
      result = SampleOp.coalesce(
        schema,
        if fromParts then
          Iterator.continually(parts.get.op.next()).takeWhile(_ != null)
        else
          sample()
          taken.iterator.map(_.rows)
      )
    if result.hasNext then
      result.next()
    else
      release()
      null

  private def release(): Unit =
    result = Iterator.empty
    taken.foreach(_.memory.release())
    taken.clear()
    slots.release()

  override def close(): Unit =
    release()
    parts.foreach { p =>
      p.op.close()
      p.source.close()
    }
    super.close()

  private def sample(): Unit =
    if limit > 0 then
      val reservoir = Reservoir(limit, seed)
      val growing   = slots.growing(Reservoir.BytesPerRow)
      var start     = 0L
      var b         = child.next()
      while b != null do
        growing.ensure(math.min(limit, start + b.size))
        val at = reservoir.add(b.size)
        if at.length > 0 then
          add(at, SampleOp.pick(b, at.map(p => (p - start).toInt)))
          if takenRows > reservoir.size * 2L + SampleOp.SlackRows then
            keep(reservoir.positions)
        start += b.size
        b = child.next()
      keep(reservoir.positions)

  private def add(positions: Array[Long], rows: Batch): Unit =
    taken += Chunk(positions, rows)
    takenRows += positions.length

  /** Keep only the rows at `positions` (ascending), which are all taken */
  private def keep(positions: Array[Long]): Unit =
    if takenRows > positions.length then
      val chunks = taken.toArray
      taken.clear()
      takenRows = 0L
      var k = 0
      chunks.foreach { c =>
        val at  = c.positions
        val idx = Array.newBuilder[Int]
        var i   = 0
        while i < at.length && k < positions.length do
          if at(i) == positions(k) then
            idx += i
            k += 1
          i += 1
        val kept = idx.result()
        if kept.length == at.length then
          taken += c
          takenRows += at.length
        else
          c.memory.release()
          if kept.length > 0 then
            add(kept.map(at(_)), SampleOp.pick(c.rows, kept))
      }

end SampleOp

object SampleOp:
  /** `op`, which reads the sampled rows through `source` */
  case class Parts(source: SampledSource, op: Operator)

  /** Replaced rows held before they are dropped, besides as many as the sampled ones */
  private val SlackRows: Long = 4096

  /** The seed of the `ordinal`-th sample of a query, so that each draws its own rows */
  def seedOf(ordinal: Int): Long = ordinal * 0x9e3779b97f4a7c15L

  /**
    * The rows of `b` at `idx`. A few rows don't keep the strings' source (a row group's bytes or
    * dictionary) alive
    */
  private[exec] def pick(b: Batch, idx: Array[Int]): Batch =
    if idx.length == b.size then
      b.compact()
    else
      val rows = b.gather(idx, idx.length)
      val cols = rows
        .columns
        .map {
          case s: StrVec =>
            s.detached
          case v =>
            v
        }
      Batch(cols, rows.size)

  /** Consecutive batches joined until they hold [[Batch.DefaultSize]] rows or more */
  private def coalesce(schema: Schema, in: Iterator[Batch]): Iterator[Batch] =
    new Iterator[Batch]:
      def hasNext: Boolean = in.hasNext
      def next(): Batch    =
        val first = in.next()
        if first.size >= Batch.DefaultSize || !in.hasNext then
          first
        else
          val group = mutable.ArrayBuffer(first)
          var rows  = first.size
          while rows < Batch.DefaultSize && in.hasNext do
            val b = in.next()
            group += b
            rows += b.size
          Batch.concat(schema, group.toSeq)

  /** The number of the ascending `positions` before `x` */
  private[exec] def lowerBound(positions: Array[Long], x: Long): Int =
    val i = java.util.Arrays.binarySearch(positions, x)
    if i >= 0 then
      i
    else
      -i - 1

  /** The sampled `positions` (ascending) in the `count` rows from `start`, relative to it */
  private[exec] def within(positions: Array[Long], start: Long, count: Int): Array[Int] =
    val from = lowerBound(positions, start)
    val to   = lowerBound(positions, start + count)
    Array.tabulate(to - from)(i => (positions(from + i) - start).toInt)

end SampleOp

/**
  * The rows of `scan`'s source that [[SampleOp]] would sample from it, as a source
  * (`sample_scan_parts`). When the parts of the scan carry their row counts, the positions are
  * drawn before reading, and only the parts holding one are read. The scan must have no filter: the
  * counts are those of the unfiltered parts
  */
class SampledSource(val scan: ScanOp, limit: Long, seed: Long) extends TableSource:
  private val source                       = scan.source
  private var splits: ScanSplits           = null
  private val memory                       = MemoryContext.current.child()
  def name: String                         = s"${source.name} sample=${limit}"
  def schema: Schema                       = source.schema
  override def canSplit: Boolean           = true
  override def estimatedRows: Option[Long] = source.estimatedRows.map(math.min(_, limit))

  /** Open the scan's parts. Returns false when it has none, or they don't carry row counts */
  def open(): Boolean =
    val spec = scan.spec
    if spec.filter.isEmpty && spec.rowFilter.isEmpty then
      source
        .scanSplits(spec)
        .foreach { s =>
          if s.exactRows && s.rows.size == s.parts.size then
            splits = s
          else
            s.close()
        }
    splits != null

  /** Close the parts if no reader took them */
  def close(): Unit =
    memory.release()
    if splits != null then
      splits.close()
      splits = null

  def scan(spec: ScanSpec): Iterator[Batch] = scanSplits(spec)
    .iterator
    .flatMap(_.parts.iterator.flatMap(_()))

  override def scanSplits(spec: ScanSpec): Option[ScanSplits] =
    val s = splits
    splits = null
    Option(s).map { s =>
      val reservoir = Reservoir(limit, seed)
      memory.reserve(math.min(math.max(0L, limit), s.rows.sum) * Reservoir.BytesPerRow)
      s.rows.foreach(reservoir.draw(_, _ => ()))
      val positions = reservoir.positions
      val starts    = s.rows.scanLeft(0L)(_ + _)
      val hits      = s
        .parts
        .indices
        .map { k =>
          val from = SampleOp.lowerBound(positions, starts(k))
          k -> (SampleOp.lowerBound(positions, starts(k + 1)) - from).toLong
        }
        .filter(_._2 > 0)
      ScanSplits(
        hits.map((k, _) => () => SampledSource.pick(s.parts(k)(), positions, starts(k), s.rows(k))),
        s.close,
        hits.map(_._2),
        if s.bytes.size == s.parts.size then
          hits.map((k, _) => s.bytes(k))
        else
          IndexedSeq.empty
        ,
        remote = s.remote
      )
    }

end SampledSource

object SampledSource:
  /** The rows at `positions` of a part of `rows` rows that starts at position `start` */
  private def pick(
      part: Iterator[Batch],
      positions: Array[Long],
      start: Long,
      rows: Long
  ): Iterator[Batch] =
    var at = start
    part
      .map { b =>
        val idx = SampleOp.within(positions, at, b.size)
        at += b.size
        if at > start + rows then
          throw IllegalStateException(s"A scan part has more than its ${rows} rows")
        SampleOp.pick(b, idx)
      }
      .filter(_.size > 0)

end SampledSource
