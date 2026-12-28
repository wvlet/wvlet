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

import wvlet.lang.engine.expr.Const
import wvlet.lang.engine.vector.*

import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.mutable

/**
  * The chunked input of a window under a rank bound ([[WindowOp.streamTopN]]): each chunk keeps
  * only the rows within the top of their partitions
  */
object WindowTopN:
  /** Input rows per chunk of a streamed top-N */
  val ChunkRows: Int = 64 * 1024

  /**
    * A partition is pruned only when it has over this many times the rows a bound keeps, as the
    * heap and the copy of the kept rows cost more than they save otherwise (the paper's delta)
    */
  val PruneFactor: Int = 5

  /**
    * Whether a partition of n rows is left whole under the bound t. Only for the windows
    * `window_top_n_prefix` bounds: streamed rankings already dropped the rows chunk by chunk
    */
  def keepsWhole(t: WindowOp.TopN, n: Int): Boolean = !t.streamable && t.limit >= n / PruneFactor

  /** The largest dense_rank() bound that keeps a sorted array of the distinct keys */
  val MaxDenseLimit: Long = 1024

  /**
    * Whether the values of `c` (a call with ORDER BY) for the first rows of a partition, up to the
    * last row tied with them, are the same without the rows after them: rankings that count the
    * rows before, lag, and calls whose frame ends at the current row, its peers, or before it. Not
    * percent_rank, cume_dist, and ntile, which read the partition's size, nor lead
    */
  def prefixCall(c: WindowCall): Boolean =
    val name = c.name.toLowerCase
    name match
      case "row_number" | "rank" | "dense_rank" =>
        true
      case "percent_rank" | "cume_dist" | "ntile" | "lead" =>
        false
      case "lag" =>
        c.args.drop(1).headOption match
          case None =>
            true
          case Some(Const(k: (Int | Long), _)) =>
            k.asInstanceOf[Number].longValue >= 0
          case _ =>
            false
      case _ =>
        c.frame match
          case None =>
            true
          case Some(f) =>
            // A frame that ends at the current row, its last peer, or before
            f.end.exists(_ <= 0)

  /**
    * The rows of `part` whose ORDER BY keys are among its `k` first distinct keys, in input order:
    * one row per key, kept sorted. Every row when moving the sorted keys costs more than sorting
    * the partition would save (keys that arrive in descending order): a filter above drops the
    * others
    */
  def denseTopRows(part: Array[Int], k: Int, cmp: SortOp.RowComparator): Array[Int] =
    if k <= 0 then
      return Array.emptyIntArray
    val firsts = new Array[Int](k)
    // Rows moved so far, against the budget of a few per input row
    var moved  = 0L
    val budget = 8L * part.length
    var size   = 0
    var i      = 0
    while i < part.length do
      val row = part(i)
      if size < k || cmp.compareRows(row, firsts(size - 1)) < 0 then
        // The first key not before the row's
        var lo = 0
        var hi = size
        while lo < hi do
          val mid = (lo + hi) >>> 1
          if cmp.compareRows(firsts(mid), row) < 0 then
            lo = mid + 1
          else
            hi = mid
        if lo == size || cmp.compareRows(firsts(lo), row) != 0 then
          val last = math.min(size, k - 1)
          System.arraycopy(firsts, lo, firsts, lo + 1, last - lo)
          firsts(lo) = row
          size = last + 1
          moved += last - lo
          if moved > budget then
            return part
      i += 1
    if size < k then
      part
    else
      val bound = firsts(size - 1)
      part.filter(cmp.compareRows(_, bound) <= 0)

  end denseTopRows

  /**
    * The rows of `b` within the top `t` of their partitions of the window of `c`
    * ([[WindowOp.topRows]]), in the order of `b`, or `b` itself when every row is
    */
  def keepTop(b: Batch, c: WindowCall, t: WindowOp.TopN): Batch =
    val n = b.size
    if n <= t.limit then
      return b
    val keyVecs = c.orderBy.map(_.expr.eval(b)).toArray
    val cmp     = SortOp.comparator(keyVecs, c.orderBy)
    val kept    = new Array[Boolean](n)
    var count   = 0
    val groups  =
      if c.partitionBy.isEmpty then
        new Array[Int](n)
      else
        GroupTable(c.partitionBy.map(_.ptype).toIndexedSeq).groupIds(
          c.partitionBy.map(_.eval(b)).toArray,
          n
        )
    groupRows(groups, null, n).foreach { part =>
      val top = WindowOp.topRows(part, t, cmp)
      var k   = 0
      while k < top.length do
        kept(top(k)) = true
        k += 1
      count += top.length
    }
    if count == n then
      b
    else
      val rows = new Array[Int](count)
      var j    = 0
      var i    = 0
      while i < n do
        if kept(i) then
          rows(j) = i
          j += 1
        i += 1
      b.gather(rows, count)

  end keepTop

  /**
    * `rows` (0 until n when null) grouped by their `groups` (ids from 0), in the order of `rows`
    * within a group: a counting sort by group id. Also groups the window partitions of [[WindowOp]]
    */
  private[exec] def groupRows(groups: Array[Int], rows: Array[Int], n: Int): Array[Array[Int]] =
    var numGroups = 0
    var i         = 0
    while i < n do
      if groups(i) >= numGroups then
        numGroups = groups(i) + 1
      i += 1
    val start = new Array[Int](numGroups + 1)
    i = 0
    while i < n do
      start(groups(i) + 1) += 1
      i += 1
    var g = 0
    while g < numGroups do
      start(g + 1) += start(g)
      g += 1
    val pos     = java.util.Arrays.copyOf(start, numGroups)
    val ordered = new Array[Int](n)
    i = 0
    while i < n do
      val gi = groups(i)
      ordered(pos(gi)) =
        if rows == null then
          i
        else
          rows(i)
      pos(gi) += 1
      i += 1
    val out = new Array[Array[Int]](numGroups)
    g = 0
    while g < numGroups do
      out(g) = java.util.Arrays.copyOfRange(ordered, start(g), start(g + 1))
      g += 1
    out

  end groupRows

end WindowTopN

/**
  * The rows of `child` that can rank within `t` (see [[WindowTopN.keepTop]]), in input order:
  * chunks of about `chunkRows` input rows keep their own top rows in tasks of `runner` while the
  * next chunk is read. A row outside its chunk's top is outside the top of the whole input, as the
  * rows ranked before it in the chunk are ranked before it in the input too. Once a chunk keeps
  * most of its rows (many small partitions), the later chunks are kept whole. At most
  * `runner.parallelism` chunks are held here, and one that no task has started is ranked by the
  * thread that reads it, so that an input faster than a busy runner doesn't pile up in memory.
  * Closing leaves `child` open
  */
private[exec] class WindowTopNInput(
    child: Operator,
    c: WindowCall,
    t: WindowOp.TopN,
    runner: TaskRunner,
    chunkRows: Int
) extends Operator:
  private final class Chunk(input: Seq[Batch]):
    // Dropped once ranked, as a finished chunk may wait for those before it
    private var rows = input
    private val top  = ComputeOnce { () =>
      val in = rows
      rows = null
      keep(in)
    }

    private val handle = runner.submit(() => top.runUnless(() => closed))

    def get(): Seq[Batch] =
      try top.get()
      finally handle.cancel()

    def stop(): Unit =
      handle.cancel()
      top.awaitIfStarted()

  private val chunks                 = mutable.Queue.empty[Chunk]
  private var ready: Iterator[Batch] = Iterator.empty
  private var inputEnded             = false
  @volatile
  private var closed = false

  // Set by the chunk tasks
  private val pruning = AtomicBoolean(true)

  def schema: Schema = child.schema

  private def keep(chunk: Seq[Batch]): Seq[Batch] =
    if !pruning.get() then
      chunk
    else
      val in   = chunk.map(_.size).sum
      val tops = chunk.map(b => WindowTopN.keepTop(b, c, t))
      val top  =
        if tops.size > 1 then
          // Each batch's top rows, then their top together
          Seq(WindowTopN.keepTop(Batch.concat(schema, tops), c, t))
        else
          tops
      if top.map(_.size).sum * 2 > in then
        pruning.set(false)
      top

  private def readChunk(): Unit =
    val rows = Seq.newBuilder[Batch]
    var n    = 0
    while n < chunkRows && !inputEnded do
      val b = child.next()
      if b == null then
        inputEnded = true
      else if b.size > 0 then
        rows += b.compact()
        n += b.size
    if n > 0 then
      chunks += Chunk(rows.result())

  protected def nextBatch(): Batch =
    while !ready.hasNext && (chunks.nonEmpty || !inputEnded) do
      while !inputEnded && chunks.size < runner.parallelism do
        readChunk()
      if chunks.nonEmpty then
        // Stays queued if the wait is interrupted, so that closing waits for its task
        ready = chunks.head.get().iterator.filter(_.size > 0)
        chunks.dequeue()
    if ready.hasNext then
      ready.next()
    else
      null

  override def close(): Unit =
    closed = true
    chunks.foreach(_.stop())
    chunks.clear()
    ready = Iterator.empty

end WindowTopNInput
