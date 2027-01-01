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

import wvlet.lang.engine.catalog.ColumnPartRange
import wvlet.lang.engine.catalog.ScanSplits
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.*

import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import scala.collection.mutable

/**
  * A [[MergeJoinOp]] run as tasks over ranges of its first key (`parallel_merge_join`). The scans
  * of both inputs are cut into their parts (row groups) once; each task reads the parts whose key
  * range overlaps its range, keeps the rows in it, and merges them through the operators above each
  * scan. A part several tasks read is read once and shared. Its rows with a NULL key, which match
  * nothing, go to the first task that reads it, for the outer and anti joins that emit them. Rows
  * come out in range order. A part whose range the source doesn't know is read by every task. When
  * a scan doesn't split, the join runs as one merge.
  *
  * `bounds` are the ascending first keys at which a range starts, after the first range (which
  * holds every key below `bounds(0)`); `leftColumn` and `rightColumn` are the scans' source columns
  * of the first keys.
  */
class ParallelMergeJoinOp(
    val join: MergeJoinOp,
    val left: MorselOp.Segment,
    val leftColumn: String,
    val right: MorselOp.Segment,
    val rightColumn: String,
    val bounds: IndexedSeq[Long],
    runner: TaskRunner,
    bounded: Boolean = true
) extends Operator:
  override def schema: Schema            = join.schema
  override def children: Seq[Operator]   = Seq(left.pipeline(left.scan), right.pipeline(right.scan))
  override def name: String              = s"${join.name}[ranges=${ranges}]"
  override protected def details: String = join.details

  /** The number of key ranges */
  def ranges: Int = bounds.size + 1

  private val queryMemory = MemoryContext.current
  // Ranges in order, run ahead by tasks or, when none is running one, by the calling thread
  private val pending = mutable.Queue.empty[KeyRange]
  @volatile
  private var stopped = false

  private var started             = false
  private var nextTask            = 0
  private var sides: (Side, Side) = null
  private var serial: Operator    = null
  private val opened              = mutable.ArrayBuffer.empty[ScanSplits]
  private val window              = math.max(2, runner.parallelism * 2)

  /** The output bytes one range buffers before its task stops, for the caller to take them */
  val rangeBytes: Long =
    if !bounded then
      Long.MaxValue
    else
      val budget =
        if queryMemory.canSpill then
          queryMemory.spillThresholdBytes / 4
        else
          ParallelMergeJoinOp.BufferBytes
      math.max(ParallelMergeJoinOp.MinRangeBytes, budget / window)

  /** Whether keys in [min, max] fall in range k */
  private def overlaps(r: ColumnPartRange, k: Int): Boolean =
    (k == 0 || r.max >= bounds(k - 1)) && (k == bounds.size || r.min < bounds(k))

  /** Whether every key in [min, max] falls in range k */
  private def within(r: ColumnPartRange, k: Int): Boolean =
    (k == 0 || r.min >= bounds(k - 1)) && (k == bounds.size || r.max < bounds(k))

  /** The parts of one input's scan, as the tasks read them */
  private final class Side(seg: MorselOp.Segment, column: String, splits: ScanSplits):
    private val scan = seg.scan
    private val n    = splits.parts.size
    // Each part's key range: None when unknown, Some(None) for a part holding only NULL keys
    private val partRanges: IndexedSeq[Option[Option[ColumnPartRange]]] =
      splits.ranges(column) match
        case Some(rs) if rs.size == n =>
          rs.map(Some(_))
        case _ =>
          IndexedSeq.fill(n)(None)

    private def reads(p: Int, k: Int): Boolean =
      partRanges(p) match
        case Some(Some(r)) =>
          overlaps(r, k)
        case Some(None) =>
          k == 0
        case None =>
          true

    private val readers: IndexedSeq[IndexedSeq[Int]] =
      IndexedSeq.tabulate(n)(p => (0 until ranges).filter(reads(p, _)))

    private val partsOf: IndexedSeq[IndexedSeq[Int]] =
      IndexedSeq.tabulate(ranges)(k => (0 until n).filter(readers(_).contains(k)))

    // The parts several tasks read: read once, held until the last of them has taken it
    private val shared: Array[ComputeOnce[Seq[Batch]]] =
      Array.tabulate(n)(p =>
        if readers(p).size > 1 then
          // The tasks that read the part must not gather its columns at the same time
          ComputeOnce(() => read(p).map(_.compact()))
        else
          null
      )

    private val left: Array[AtomicInteger] = Array.tabulate(n)(p => AtomicInteger(readers(p).size))

    private val key = scan.schema.fields.indices.find(scan.sourceColumnName(_) == column).get
    private val t   = scan.schema(key).ptype
    private val c   = ColRef(key, t, column)

    private def const(v: Long): Const = Const(
      if t == PType.Int64 then
        v
      else
        v.toInt
      ,
      t
    )

    private def read(p: Int): Seq[Batch] = scan.metered(splits.parts(p)()).map(scan.narrow).toSeq

    private def take(p: Int): Seq[Batch] =
      val s = shared(p)
      if s == null then
        read(p)
      else
        val b = s.get()
        if left(p).decrementAndGet() == 0 then
          shared(p) = null
        b

    /** The condition keeping task k's rows of part p; None to keep every row */
    private def cond(p: Int, k: Int): Option[VExpr] =
      val owner = readers(p).head == k
      partRanges(p) match
        case Some(Some(r)) if owner && within(r, k) =>
          None
        case Some(None) =>
          None
        case _ =>
          val lo             = Option.when(k > 0)(Compare(CmpOp.Ge, c, const(bounds(k - 1))))
          val hi             = Option.when(k < bounds.size)(Compare(CmpOp.Lt, c, const(bounds(k))))
          val inRange: VExpr = (lo ++ hi)
            .map(e => e: VExpr)
            .reduceOption(AndExpr(_, _))
            .getOrElse(IsNullExpr(c, negate = true))
          Some(
            if owner then
              OrExpr(inRange, IsNullExpr(c, negate = false))
            else
              inRange
          )

    private def filtered(b: Batch, e: VExpr): Iterator[Batch] =
      val op = FilterOp(IteratorOp(scan.schema, () => Iterator.single(b), scan.name), e)
      Iterator.continually(op.next()).takeWhile(_ != null)

    /** The input of task k: its parts' rows, through the operators above the scan */
    def input(k: Int): Operator =
      val rows = partsOf(k)
        .iterator
        .flatMap { p =>
          val bs = take(p)
          cond(p, k) match
            case None =>
              bs.iterator
            case Some(e) =>
              bs.iterator.flatMap(filtered(_, e))
        }
      val op = seg.pipeline(IteratorOp(scan.schema, () => rows, scan.name).withStatsOf(scan))
      // Gathered once per batch, as a morsel's output is, before the merge slices it
      IteratorOp(
        op.schema,
        () => Iterator.continually(op.next()).takeWhile(_ != null).map(_.compact()),
        op.name
      )

  end Side

  private def start(): Unit =
    started = true
    val ls = left.scan.charge(left.scan.source.scanSplits(left.scan.spec))
    opened ++= ls
    val rs = right.scan.charge(right.scan.source.scanSplits(right.scan.spec))
    opened ++= rs
    (ls, rs) match
      case (Some(l), Some(r)) =>
        left.scan.countAll(l)
        right.scan.countAll(r)
        sides = (Side(left, leftColumn, l), Side(right, rightColumn, r))
      case _ =>
        // A scan of a single part: one merge
        serial = join.withInputs(left.pipeline(left.scan), right.pipeline(right.scan))

  /**
    * One key range's merge. Pool tasks run it ahead into a buffer until the buffer holds
    * [[rangeBytes]] or the query nears its spill threshold, and run it again once the caller has
    * taken half; the caller pulls it itself when it reads the range and no task is running it.
    * Buffered batches are reserved in the query's [[MemoryContext]] until the caller takes them
    */
  private final class KeyRange(k: Int):
    private val memory       = queryMemory.child()
    private var op: Operator = null
    private val buffered     = mutable.Queue.empty[(Batch, Long, MemoryContext)]
    private var bytes        = 0L
    // Guarded by this: a submitted run that hasn't started, a thread pulling, the merge ended
    private var scheduled                       = false
    private var running                         = false
    private var done                            = false
    private var failure: Throwable              = null
    private var handle: TaskRunner.Handle[Unit] = null

    // Only by the thread that set `running`
    private def pull(): Batch =
      queryMemory.checkKilled()
      MemoryContext.withCurrent(memory) {
        if op == null then
          op = join.withInputs(sides._1.input(k), sides._2.input(k))
        val b = op.next()
        if b == null then
          null
        else
          b.compact()
      }

    // Only by the thread that set `running`, or by close once none runs
    private def end(e: Throwable): Unit =
      val o = op
      op = null
      try
        if o != null then
          o.close()
      finally
        memory.release()
        synchronized {
          done = true
          running = false
          if e != null && failure == null then
            failure = e
          notifyAll()
        }

    /** Submit a run ahead unless one is pending or running, the merge ended, or there is no room */
    def resume(): Unit =
      val go = synchronized {
        val idle = !scheduled && !running && !done && !stopped
        if idle && bytes <= rangeBytes / 2 && hasRoom then
          scheduled = true
        idle && scheduled
      }
      if go then
        val h = runner.submit(() => runAhead())
        synchronized {
          handle = h
        }

    private def runAhead(): Unit =
      val mine = synchronized {
        val m = scheduled && !stopped
        scheduled = false
        if m then
          running = true
        m
      }
      if mine then
        try
          var more = true
          while more do
            val b = pull()
            if b == null then
              more = false
              end(null)
            else
              val n = MemoryContext.estimatedBytes(b)
              val m = keep(n)
              more = synchronized {
                buffered.enqueue((b, n, m))
                notifyAll()
                val go =
                  !stopped && bytes < rangeBytes && hasRoom &&
                    (m == null || m.reservedBytes > 0 || n == 0)
                if !go then
                  running = false
                  notifyAll()
                go
              }
        catch
          case e: Throwable =>
            end(e)

    end runAhead

    // Reserve a batch of `n` bytes to buffer: a child context released when the caller takes it.
    // Unreserved (and the task stops) when the query or the pool has no room left
    private def keep(n: Long): MemoryContext =
      val m =
        if bounded then
          val c = queryMemory.child()
          c.reserveIfRoom(n)
          c
        else
          null
      synchronized {
        bytes += n
      }
      peakBuffered.accumulateAndGet(totalBuffered.addAndGet(n), math.max(_, _))
      m

    /** The range's next batch, waiting for a running task or pulling it here; null at its end */
    def take(): Batch =
      var out: Batch = null
      var pullHere   = false
      var finished   = false
      while out == null && !pullHere && !finished do
        synchronized {
          if failure != null then
            throw failure
          if buffered.nonEmpty then
            val (b, n, m) = buffered.dequeue()
            bytes -= n
            totalBuffered.addAndGet(-n)
            if m != null then
              m.release()
            out = b
          else if done then
            finished = true
          else if running then
            TaskRunner.awaitNotify(this)
          else
            scheduled = false
            running = true
            pullHere = true
        }
      if pullHere then
        try
          out = pull()
        catch
          case e: Throwable =>
            end(e)
            throw e
        if out == null then
          end(null)
        else
          synchronized {
            running = false
          }
      out

    end take

    /** Stop: a pending run never starts, a running one is waited for */
    def close(): Unit =
      val h = synchronized {
        scheduled = false
        handle
      }
      if h != null then
        h.cancel()
      val ended = synchronized {
        while running do
          TaskRunner.awaitNotify(this)
        done
      }
      if !ended then
        end(null)
      synchronized {
        buffered.foreach { (_, n, m) =>
          totalBuffered.addAndGet(-n)
          if m != null then
            m.release()
        }
        buffered.clear()
        bytes = 0L
      }

  end KeyRange

  private val totalBuffered = AtomicLong(0L)
  private val peakBuffered  = AtomicLong(0L)

  /** The most estimated output bytes the ranges buffered at once, waiting for the caller */
  def peakBufferedBytes: Long = peakBuffered.get()

  private def hasRoom: Boolean = !bounded || queryMemory.spillHeadroom > 0

  private def fill(): Unit =
    while nextTask < ranges && pending.size < window do
      val r = KeyRange(nextTask)
      pending.enqueue(r)
      r.resume()
      nextTask += 1

  protected def nextBatch(): Batch =
    if !started then
      start()
    if serial != null then
      return serial.next()
    var b: Batch = null
    while b == null && (pending.nonEmpty || nextTask < ranges) do
      fill()
      b = pending.head.take()
      if b == null then
        pending.dequeue()
    if b == null then
      closeSplits()
    else
      // Ranges that stopped for room run again once the caller has taken their batches
      pending.foreach(_.resume())
    b

  private def closeSplits(): Unit =
    opened.foreach(_.close())
    opened.clear()

  /** Ranges not started never start; started ones stop at their next batch and are waited for */
  override def close(): Unit =
    stopped = true
    pending.foreach(_.close())
    pending.clear()
    if serial != null then
      serial.close()
    closeSplits()

end ParallelMergeJoinOp

object ParallelMergeJoinOp:
  /** The input rows of a range at most, unless that makes fewer ranges than the parallelism */
  val RangeRows: Long = 4_000_000

  /**
    * With `bounded_merge_join_output`, the output bytes all ranges buffer at once when the query
    * has no spill threshold; with one, a quarter of it
    */
  val BufferBytes: Long = 512L * 1024 * 1024

  /** The fewest output bytes a range buffers before its task stops */
  val MinRangeBytes: Long = 4L * 1024 * 1024

  /**
    * The keys at which ranges start, after the first, from the row groups of an input (`parts`, in
    * any order), whose row groups are then each read by one range: about equal rows per range, at
    * least `parallelism` * 4 ranges when there are as many row groups, and at most [[RangeRows]]
    * rows each. Empty for a single range
    */
  def bounds(parts: Seq[ColumnPartRange], parallelism: Int): IndexedSeq[Long] =
    val total = parts.map(_.rows).sum
    if total == 0 then
      return IndexedSeq.empty
    val ranges  = math.max(parallelism.toLong * 4, (total + RangeRows - 1) / RangeRows)
    val perPart = math.max(1L, total / ranges)
    val b       = IndexedSeq.newBuilder[Long]
    var rows    = 0L
    var last    = Long.MinValue
    parts
      .sortBy(_.min)
      .foreach { p =>
        if rows >= perPart && p.min > last then
          b += p.min
          last = p.min
          rows = 0L
        rows += p.rows
      }
    b.result()

end ParallelMergeJoinOp
