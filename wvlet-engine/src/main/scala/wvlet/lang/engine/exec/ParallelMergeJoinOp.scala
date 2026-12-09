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
    runner: TaskRunner
) extends Operator:
  override def schema: Schema            = join.schema
  override def children: Seq[Operator]   = Seq(left.pipeline(left.scan), right.pipeline(right.scan))
  override def name: String              = s"${join.name}[ranges=${ranges}]"
  override protected def details: String = join.details

  /** The number of key ranges */
  def ranges: Int = bounds.size + 1

  private val queryMemory = MemoryContext.current
  // Tasks in range order, each run by a worker or, when none has started it, the calling thread
  private val pending = mutable.Queue.empty[(ComputeOnce[Seq[Batch]], TaskRunner.Handle[Unit])]
  @volatile
  private var stopped = false

  private val out                 = mutable.Queue.empty[Batch]
  private var started             = false
  private var nextTask            = 0
  private var sides: (Side, Side) = null
  private var serial: Operator    = null
  private val opened              = mutable.ArrayBuffer.empty[ScanSplits]
  private val window              = math.max(2, runner.parallelism * 2)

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
          ComputeOnce(() => read(p))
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

    private def read(p: Int): Seq[Batch] = splits.parts(p)().map(scan.narrow).toSeq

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
      val op = seg.pipeline(IteratorOp(scan.schema, () => rows, scan.name))
      // Gathered once per batch, as a morsel's output is, before the merge slices it
      IteratorOp(
        op.schema,
        () => Iterator.continually(op.next()).takeWhile(_ != null).map(_.compact()),
        op.name
      )

  end Side

  private def start(): Unit =
    started = true
    val ls = left.scan.source.scanSplits(left.scan.spec)
    val rs = right.scan.source.scanSplits(right.scan.spec)
    opened ++= ls ++= rs
    (ls, rs) match
      case (Some(l), Some(r)) =>
        sides = (Side(left, leftColumn, l), Side(right, rightColumn, r))
      case _ =>
        // A scan of a single part: one merge
        serial = join.withInputs(left.pipeline(left.scan), right.pipeline(right.scan))

  private def runTask(k: Int): Seq[Batch] =
    queryMemory.checkKilled()
    val memory = queryMemory.child()
    val op     =
      MemoryContext.withCurrent(memory)(join.withInputs(sides._1.input(k), sides._2.input(k)))
    try
      val b = Seq.newBuilder[Batch]
      var x = op.next()
      while x != null && !stopped do
        b += x.compact()
        queryMemory.checkKilled()
        x = op.next()
      b.result()
    finally
      op.close()
      memory.release()

  private def fill(): Unit =
    while nextTask < ranges && pending.size < window do
      val k    = nextTask
      val task = ComputeOnce(() => runTask(k))
      pending.enqueue((task, runner.submit(() => task.run())))
      nextTask += 1

  def next(): Batch =
    if !started then
      start()
    if serial != null then
      return serial.next()
    while out.isEmpty && (pending.nonEmpty || nextTask < ranges) do
      fill()
      val (task, _) = pending.dequeue()
      task.run()
      out ++= task.get()
    if out.isEmpty then
      closeSplits()
      null
    else
      out.dequeue()

  private def closeSplits(): Unit =
    opened.foreach(_.close())
    opened.clear()

  /** Tasks not started never start; started ones stop at their next batch and are waited for */
  override def close(): Unit =
    stopped = true
    pending.foreach { (task, handle) =>
      handle.cancel()
      task.runUnless(() => true)
      task.awaitIfStarted()
    }
    pending.clear()
    out.clear()
    if serial != null then
      serial.close()
    closeSplits()

end ParallelMergeJoinOp

object ParallelMergeJoinOp:
  /** The input rows of a range at most, unless that makes fewer ranges than the parallelism */
  val RangeRows: Long = 4_000_000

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
