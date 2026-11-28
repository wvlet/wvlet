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
    val end   = seen + count
    val taken = mutable.ArrayBuilder.ofLong()
    if filled < capacity && seen < end then
      val m = math.min((capacity - filled).toLong, end - seen).toInt
      if filled + m > slots.length then
        val grown = math.min(capacity.toLong, math.max((filled + m).toLong, slots.length * 2L))
        slots = java.util.Arrays.copyOf(slots, grown.toInt)
      var i = 0
      while i < m do
        slots(filled + i) = seen + i
        taken += seen + i
        i += 1
      filled += m
      if filled == capacity then
        skip(seen + m - 1)
    while nextTake < end do
      slots(random.nextInt(capacity)) = nextTake
      taken += nextTake
      skip(nextTake)
    seen = end
    taken.result()

end Reservoir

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
  private var memory                  = budget.child()
  private var result: Iterator[Batch] = null
  private var fromParts               = false

  /** Whether the rows came from a sampled scan's parts (for tests) */
  def readsParts: Boolean = fromParts

  // The rows taken so far: their positions in the input (ascending), and the rows
  private val taken     = mutable.ArrayBuffer.empty[(Array[Long], Batch)]
  private var takenRows = 0L

  def next(): Batch =
    if result == null then
      fromParts = parts.exists(_.source.open())
      result =
        if fromParts then
          Iterator.continually(parts.get.op.next()).takeWhile(_ != null)
        else
          sample()
          taken.iterator.map(_._2)
    if result.hasNext then
      result.next()
    else
      release()
      null

  private def release(): Unit =
    result = Iterator.empty
    taken.clear()
    memory.release()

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
      var start     = 0L
      var b         = child.next()
      while b != null do
        val at = reservoir.add(b.size)
        if at.length > 0 then
          // Every row is taken until the sample is full
          val rows =
            if at.length == b.size then
              b.compact()
            else
              b.gather(at.map(p => (p - start).toInt), at.length)
          add(at, rows)
          if takenRows > reservoir.size * 2L + SampleOp.SlackRows then
            keep(reservoir.positions)
        start += b.size
        b = child.next()
      keep(reservoir.positions)

  private def add(positions: Array[Long], rows: Batch): Unit =
    memory.reserve(rows)
    taken += ((positions, rows))
    takenRows += positions.length

  /** Keep only the rows at `positions` (ascending), which are all taken */
  private def keep(positions: Array[Long]): Unit =
    if takenRows > positions.length then
      val chunks = taken.toArray
      val old    = memory
      taken.clear()
      takenRows = 0L
      memory = budget.child()
      var k = 0
      var c = 0
      while c < chunks.length do
        val (at, rows) = chunks(c)
        val idx        = new Array[Int](at.length)
        var m          = 0
        var i          = 0
        while i < at.length && k < positions.length do
          if at(i) == positions(k) then
            idx(m) = i
            m += 1
            k += 1
          i += 1
        if m > 0 then
          val kept =
            if m == at.length then
              rows
            else
              rows.gather(java.util.Arrays.copyOf(idx, m), m)
          add(Array.tabulate(m)(j => at(idx(j))), kept)
        c += 1
      old.release()

end SampleOp

object SampleOp:
  /** `op`, which reads the sampled rows through `source` */
  case class Parts(source: SampledSource, op: Operator)

  /** Replaced rows held before they are dropped, besides as many as the sampled ones */
  private val SlackRows: Long = 4096

  /** The seed of the `ordinal`-th sample of a query, so that each draws its own rows */
  def seedOf(ordinal: Int): Long = ordinal * 0x9e3779b97f4a7c15L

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
          if s.rows.size == s.parts.size then
            splits = s
          else
            s.close()
        }
    splits != null

  /** Close the parts if no reader took them */
  def close(): Unit =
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
      s.rows.foreach(reservoir.add(_))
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
        b.gather(idx, idx.length)
      }
      .filter(_.size > 0)

end SampledSource
