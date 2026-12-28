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

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.catalog.*
import wvlet.lang.engine.vector.*

/**
  * The output of a pipeline breaker (e.g. a partitioned aggregation), read as a table whose parts
  * are its batches, so that the operators above it run as morsels over the batches. The breaker is
  * drained once, by the first scan of this source: a [[MorselOp]] does this on the calling thread
  * before any part starts, so that tasks never wait for it. Its output order is kept: parts are
  * emitted in batch order. `name` labels the source in EXPLAIN.
  */
class BreakerSource(val op: Operator, val name: String) extends TableSource:
  def schema: Schema = op.schema

  override def isInput: Boolean = false

  private var drained: IndexedSeq[Batch] = null
  private var closed                     = false
  // The query's memory budget, captured where the source is planned, the bytes of the drained rows
  // held in it, and those the breaker still reserves itself
  private val memory       = MemoryContext.current
  private var heldBytes    = 0L
  private var pendingBytes = 0L

  private def holdPending(): Unit =
    val bytes = pendingBytes
    pendingBytes = 0L
    heldBytes += bytes
    memory.holdUnspillable(bytes)

  private def holdOnRelease(o: Operator): Unit =
    o match
      case a: PartitionedAggOp =>
        a.onGroupsReleased = () => holdPending()
      case p: ProjectOp =>
        holdOnRelease(p.child)
      case _ =>

  private def batches: IndexedSeq[Batch] =
    if drained == null then
      holdOnRelease(op)
      val kept = IndexedSeq.newBuilder[Batch]
      var b    = op.next()
      while b != null do
        if b.size > 0 then
          val c = b.compact()
          pendingBytes += MemoryContext.estimatedBytes(c)
          kept += c
        b = op.next()
      // A breaker returns its reservations with its last row
      holdPending()
      drained = kept.result()
    drained

  protected def selector(spec: ScanSpec): Batch => Batch =
    spec.columns match
      case None =>
        b => b
      case Some(cols) =>
        val idx = cols.map(c => schema.names.indexOf(c)).toArray
        b => b.select(idx)

  def scan(spec: ScanSpec): Iterator[Batch] = batches.iterator.map(selector(spec))

  override def canSplit: Boolean = true

  override def scanSplits(spec: ScanSpec): Option[ScanSplits] =
    val bs = batches
    if bs.size <= 1 then
      None
    else
      val sel = selector(spec)
      Some(ScanSplits(bs.map(b => () => Iterator.single(sel(b))), () => (), bs.map(_.size.toLong)))

  override def sliceSplits(spec: ScanSpec, parts: Int): Option[ScanSplits] =
    batches match
      case IndexedSeq(b) =>
        ScanSplits.slices(selector(spec)(b), parts)
      case _ =>
        None

  override def explainDetail(indent: Int): Option[String] = Some(op.explain(indent))

  /** Close the breaker and drop its output */
  def close(): Unit =
    if !closed then
      closed = true
      drained = null
      memory.returnUnspillable(heldBytes)
      heldBytes = 0L
      op.close()

end BreakerSource

/**
  * The output of a window, read in row ranges of `partRows` rows, whose columns are copied by the
  * tasks that read them. A window that spilled is read in one part, one spill file at a time
  */
class WindowSource(window: WindowOp, partRows: Int = WindowSource.PartRows)
    extends BreakerSource(window, "Window"):
  // Null when the window streams its output
  private var output: Batch = null
  private var computed      = false
  private var streamed      = false

  private def whole: Batch =
    if !computed then
      output = window.wholeOutput()
      computed = true
    output

  private def ranges(b: Batch, from: Int, until: Int): Iterator[Batch] = Iterator
    .range(from, until, Batch.DefaultSize)
    .map { start =>
      val n = math.min(Batch.DefaultSize, until - start)
      b.take(Array.tabulate(n)(start + _), n)
    }

  override def scan(spec: ScanSpec): Iterator[Batch] =
    val in = whole
    if in == null then
      if streamed then
        throw StatusCode.UNEXPECTED_STATE.newException("The output of a window was read twice")
      streamed = true
      Iterator.continually(window.next()).takeWhile(_ != null).map(selector(spec))
    else
      ranges(selector(spec)(in), 0, in.size)

  override def scanSplits(spec: ScanSpec): Option[ScanSplits] =
    val in = whole
    Option.when(in != null && in.size > partRows) {
      val b     = selector(spec)(in)
      val from  = (0 until b.size by partRows)
      val until = from.map(f => math.min(f.toLong + partRows, b.size.toLong).toInt)
      ScanSplits(
        from.zip(until).map((f, u) => () => ranges(b, f, u)),
        () => (),
        from.zip(until).map((f, u) => (u - f).toLong)
      )
    }

  override def sliceSplits(spec: ScanSpec, parts: Int): Option[ScanSplits] = Option(whole).flatMap(
    b => ScanSplits.slices(selector(spec)(b), parts)
  )

  /** Drop the output, once every task that reads it is done */
  def finish(): Unit =
    output = null
    window.releaseOutput()

  override def close(): Unit =
    output = null
    super.close()

end WindowSource

object WindowSource:
  /**
    * The rows of a part: outputs of at most this many rows stay on the calling thread, where they
    * cost less than starting tasks. The wvlet.engine.windowPartRows system property overrides it
    * (tests use it to split small outputs)
    */
  def PartRows: Int = sys
    .props
    .get("wvlet.engine.windowPartRows")
    .flatMap(_.toIntOption)
    .getOrElse(8 * Batch.DefaultSize)
