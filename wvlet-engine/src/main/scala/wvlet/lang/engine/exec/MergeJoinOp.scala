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
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.*

import scala.collection.mutable

/**
  * A merge join of two inputs that come in non-decreasing order of their first key (`leftKeys(0)`,
  * `rightKeys(0)`, integer or date values), as a sorted scan emits them (`merge_join`). Neither
  * input is hashed or held: the join reads both once, holding only the run of right rows that share
  * the current key, so a build too large to hash streams instead of spilling.
  *
  * Output: the columns of left, then those of right; a semi or anti join outputs left's only. Rows
  * with a NULL key never match; outer joins emit them padded with NULLs. The other keys and the
  * residual (over left ++ right) are checked per pair of rows with equal first keys, so a row
  * matches when some pair passes both. Rows come out in key order within each kind of output
  * (pairs, then each left batch's unmatched rows), not in one global order.
  *
  * Each batch's first keys are checked to continue the order; an input out of order fails the query
  * rather than missing matches.
  */
class MergeJoinOp(
    val left: Operator,
    val right: Operator,
    val leftKeys: IndexedSeq[VExpr],
    val rightKeys: IndexedSeq[VExpr],
    val kind: JoinKind,
    val residual: Option[VExpr],
    val schema: Schema
) extends Operator:
  require(leftKeys.nonEmpty && leftKeys.size == rightKeys.size, "Merge join needs equal keys")
  require(MergeJoinOp.supports(kind), s"Merge join does not run ${kind} joins")

  override def children: Seq[Operator] = Seq(left, right)

  /** The same join over other inputs */
  def withInputs(l: Operator, r: Operator): MergeJoinOp = MergeJoinOp(
    l,
    r,
    leftKeys,
    rightKeys,
    kind,
    residual,
    schema
  )

  override def name: String = s"MergeJoin[${kind}]"

  override def details: String =
    val keys =
      s"${leftKeys.map(_.display).mkString(",")} = ${rightKeys.map(_.display).mkString(",")}"
    residual.fold(s"(${keys})")(r => s"(${keys}, ${r.display})")

  private val probeOnly = kind.outputsProbeOnly
  // Pairs need checking beyond the first key
  private val checked            = residual.nonEmpty || leftKeys.size > 1
  private val emitsLeftUnmatched =
    kind == JoinKind.Left || kind == JoinKind.Full || kind == JoinKind.Anti

  private val emitsRightUnmatched = kind == JoinKind.Right || kind == JoinKind.Full
  private val tracksLeft          = emitsLeftUnmatched || kind == JoinKind.Semi

  private val out      = mutable.Queue.empty[Batch]
  private val l        = MergeJoinOp.Side(left, leftKeys, "left")
  private val r        = MergeJoinOp.Side(right, rightKeys, "right")
  private var finished = false

  // The left batch being joined, and whether each of its rows matched (semi, anti, outer joins)
  private var current: Batch              = null
  private var leftMatched: Array[Boolean] = null

  // The run of right rows with key runKey: rows [runStart, runEnd) of runBatch, or null
  private var runBatch: Batch = null
  private var runStart        = 0
  private var runEnd          = 0
  private var runKey          = 0L

  // With checked pairs of a right or full join: per row of stateBatch, 1 for a run row no pair
  // has passed yet, 2 for a matched one
  private var stateBatch: Batch     = null
  private var runState: Array[Byte] = null
  private var pairLeft: Batch       = null
  private var pairRun: Batch        = null
  private var pl: Array[Int]        = new Array[Int](1024)
  private var pr: Array[Int]        = new Array[Int](1024)
  private var np                    = 0
  // Left rows [pairI, pairTo) still to pair with the run, from run row pairJ on: a run's pairs
  // are emitted an output batch at a time, so two long runs of one key don't queue their product
  private var pairI                      = 0
  private var pairJ                      = 0
  private var pairTo                     = 0
  private var unmatchedRight: Batch      = null
  private var ur: Array[Int]             = new Array[Int](1024)
  private var nur                        = 0
  private val onLeftNulls: Batch => Unit =
    b =>
      if emitsLeftUnmatched then
        out += leftOnly(b)

  private val onRightNulls: Batch => Unit =
    b =>
      if emitsRightUnmatched then
        out += rightOnly(b)

  protected def nextBatch(): Batch =
    while out.isEmpty && !finished do
      step()
    if out.isEmpty then
      null
    else
      out.dequeue()

  /** Join the next run of left rows with equal keys */
  private def step(): Unit =
    if pairI < pairTo then
      continuePairs()
      return
    if current != null && l.pos >= current.size then
      completeLeftBatch()
    if !l.ensure(onLeftNulls) then
      finish()
    else
      if current ne l.batch then
        current = l.batch
        leftMatched =
          if tracksLeft then
            new Array[Boolean](current.size)
          else
            null
      val keys = l.key
      val from = l.pos
      val k    = keys(from)
      var to   = from + 1
      while to < current.size && keys(to) == k do
        to += 1
      if runBatch != null && runKey < k then
        runBatch = null
      if runBatch == null then
        seekRun(k)
      if runBatch != null && runKey == k then
        pairRows(from, to)
      l.pos = to

  /** Skip the right rows with keys below k, then take the run of rows with key k when any */
  private def seekRun(k: Long): Unit =
    var found = false
    while !found && r.ensure(onRightNulls) do
      val b    = r.batch
      val keys = r.key
      var p    = r.pos
      while p < b.size && keys(p) < k do
        p += 1
      if emitsRightUnmatched && p > r.pos then
        addUnmatchedRight(b, r.pos, p)
      r.pos = p
      if p < b.size then
        found = true
        if keys(p) == k then
          collectRun(k)

  /** The right rows with key k from the cursor on, which may continue in the next batches */
  private def collectRun(k: Long): Unit =
    val b     = r.batch
    val start = r.pos
    var p     = start
    while p < b.size && r.key(p) == k do
      p += 1
    r.pos = p
    if p < b.size then
      setRun(b, start, p)
    else
      val slices = mutable.ArrayBuffer(b.slice(start, p))
      var more   = true
      while more && r.ensure(onRightNulls) do
        val nb = r.batch
        var q  = r.pos
        while q < nb.size && r.key(q) == k do
          q += 1
        if q > r.pos then
          slices += nb.slice(r.pos, q)
        r.pos = q
        more = q >= nb.size
      if slices.size == 1 then
        setRun(b, start, p)
      else
        val run = Batch.concat(right.schema, slices.toSeq)
        setRun(run, 0, run.size)
    runKey = k

  private def setRun(b: Batch, from: Int, until: Int): Unit =
    runBatch = b
    runStart = from
    runEnd = until
    if emitsRightUnmatched && checked then
      if stateBatch ne b then
        closeRunState()
        stateBatch = b
        runState = new Array[Byte](b.size)
      var i = from
      while i < until do
        runState(i) = 1
        i += 1

  /** Pair the left rows [from, to) of the current batch with every row of the run */
  private def pairRows(from: Int, to: Int): Unit =

    if !checked then
      if leftMatched != null then
        java.util.Arrays.fill(leftMatched, from, to, true)
    if probeOnly && !checked then
      return
    if (pairLeft ne current) || (pairRun ne runBatch) then
      flushPairs()
      pairLeft = current
      pairRun = runBatch
    pairI = from
    pairJ = runStart
    pairTo = to
    continuePairs()

  /** Add the pending pairs, stopping after a full output batch is flushed */
  private def continuePairs(): Unit =
    while pairI < pairTo do
      while pairJ < runEnd do
        if np == pl.length then
          if np >= MergeJoinOp.OutputRows then
            flushPairs()
            return
          pl = java.util.Arrays.copyOf(pl, np * 2)
          pr = java.util.Arrays.copyOf(pr, np * 2)
        pl(np) = pairI
        pr(np) = pairJ
        np += 1
        pairJ += 1
      pairI += 1
      pairJ = runStart

  private def flushPairs(): Unit =
    if np == 0 then
      return
    val li    = java.util.Arrays.copyOf(pl, np)
    val ri    = java.util.Arrays.copyOf(pr, np)
    val n     = np
    val lt    = pairLeft.take(li, n)
    val rt    = pairRun.take(ri, n)
    val pairs = lt ++ rt
    np = 0
    if !checked then
      out += pairs
    else
      val mask = passing(lt, rt, pairs, n)
      var i    = 0
      while i < n do
        if mask(i) then
          if leftMatched != null && (pairLeft eq current) then
            leftMatched(li(i)) = true
          if runState != null && (pairRun eq stateBatch) then
            runState(ri(i)) = 2
        i += 1
      if !probeOnly then
        if mask.exists(identity) then
          out += pairs.takeWhere(mask)

  /** Whether each pair has equal other keys and passes the residual */
  private def passing(lt: Batch, rt: Batch, pairs: Batch, n: Int): Array[Boolean] =
    val mask = Array.fill(n)(true)
    var k    = 1
    while k < leftKeys.size do
      val lv = leftKeys(k).eval(lt)
      val rv = rightKeys(k).eval(rt)
      var i  = 0
      while i < n do
        if mask(i) && (lv.isNull(i) || rv.isNull(i) || ValueOps.compare(lv.get(i), rv.get(i)) != 0)
        then
          mask(i) = false
        i += 1
      k += 1
    residual.foreach { e =>
      e.eval(pairs) match
        case v: BoolVec =>
          var i = 0
          while i < n do
            if v.isNull(i) || !v.values(i) then
              mask(i) = false
            i += 1
        case other =>
          var i = 0
          while i < n do
            if other.get(i) != true then
              mask(i) = false
            i += 1
    }
    mask

  end passing

  /** Emit the current left batch's unmatched rows (or a semi join's matched ones) */
  private def completeLeftBatch(): Unit =
    flushPairs()
    if tracksLeft then
      val keep =
        if kind == JoinKind.Semi then
          leftMatched
        else
          leftMatched.map(!_)
      if keep.exists(identity) then
        out += leftOnly(current.takeWhere(keep))
    current = null
    leftMatched = null

  private def finish(): Unit =
    flushPairs()
    runBatch = null
    closeRunState()
    if emitsRightUnmatched then
      while r.ensure(onRightNulls) do
        addUnmatchedRight(r.batch, r.pos, r.batch.size)
        r.pos = r.batch.size
      flushUnmatchedRight()
    finished = true

  /** Emit the run rows of stateBatch that no pair passed */
  private def closeRunState(): Unit =
    if runState != null then
      flushPairs()
      var i = 0
      while i < runState.length do
        if runState(i) == 1 then
          addUnmatchedRight(stateBatch, i, i + 1)
        i += 1
      flushUnmatchedRight()
      stateBatch = null
      runState = null

  private def addUnmatchedRight(b: Batch, from: Int, until: Int): Unit =
    if b ne unmatchedRight then
      flushUnmatchedRight()
      unmatchedRight = b
    var i = from
    while i < until do
      if nur == ur.length then
        ur = java.util.Arrays.copyOf(ur, nur * 2)
      ur(nur) = i
      nur += 1
      i += 1

  private def flushUnmatchedRight(): Unit =
    if nur > 0 then
      out += rightOnly(unmatchedRight.take(java.util.Arrays.copyOf(ur, nur), nur))
      nur = 0

  /** Left rows as output: alone for a semi or anti join, else padded with NULL right columns */
  private def leftOnly(rows: Batch): Batch =
    if probeOnly then
      rows
    else
      rows ++ MergeJoinOp.nullRows(right.schema, rows.size)

  /** Right rows as output, padded with NULL left columns */
  private def rightOnly(rows: Batch): Batch = MergeJoinOp.nullRows(left.schema, rows.size) ++ rows

end MergeJoinOp

object MergeJoinOp:
  /** Input batches merge joins read (for tests and stats) */
  private[engine] val batchesRead = java.util.concurrent.atomic.AtomicLong(0L)

  /** Pairs emitted per output batch at most */
  val OutputRows: Int = HashJoinProbe.OutputRows

  /** The join kinds a merge join runs */
  def supports(kind: JoinKind): Boolean =
    kind match
      case JoinKind.Inner | JoinKind.Left | JoinKind.Right | JoinKind.Full | JoinKind.Semi |
          JoinKind.Anti =>
        true
      case _ =>
        false

  /** The key types a merge join orders by: integers and dates, compared as Longs */
  def supportsKey(t: PType): Boolean =
    t match
      case PType.Int32 | PType.Int64 | PType.Date =>
        true
      case _ =>
        false

  /**
    * The estimated rows of a hash join's build from which a merge join over sorted inputs is
    * chosen: smaller builds hash in parallel and filter the other input by their keys at less cost
    * (TPC-H SF10 builds of 15M-38M rows hashed 1.1-1.7x faster; SF100 builds of 150M-380M rows
    * merged as fast or faster, at less CPU)
    */
  val MinBuildRows: Double = 64_000_000

  private def nullRows(schema: Schema, n: Int): Batch = Batch(
    schema.fields.map(f => Vec.nullVec(f.ptype, n)).toArray,
    n
  )

  /**
    * A cursor over one sorted input: the current batch (rows with a NULL key removed) and its first
    * keys as Longs
    */
  private final class Side(op: Operator, keys: IndexedSeq[VExpr], label: String):
    var batch: Batch     = null
    var key: Array[Long] = null
    var pos              = 0
    private var done     = false
    private var last     = Long.MinValue

    /**
      * Whether a row is at pos, reading batches as needed. `onNulls` takes each batch's rows with a
      * NULL key, which never match
      */
    def ensure(onNulls: Batch => Unit): Boolean =
      while !done && (batch == null || pos >= batch.size) do
        fetch(onNulls)
      !done

    private def fetch(onNulls: Batch => Unit): Unit =
      val b = op.next()
      if b == null then
        done = true
        batch = null
        key = null
      else
        batchesRead.incrementAndGet()
        val vecs                    = keys.map(_.eval(b)).toArray
        var nonNull: Array[Boolean] = null
        var count                   = b.size
        var i                       = 0
        while i < b.size do
          if GroupKey.hasNull(vecs, i) then
            if nonNull == null then
              nonNull = Array.fill(b.size)(true)
            nonNull(i) = false
            count -= 1
          i += 1
        val k0 =
          if nonNull == null then
            vecs(0)
          else
            onNulls(b.takeWhere(nonNull.map(!_)))
            vecs(0).filter(nonNull, count)
        batch =
          if nonNull == null then
            b
          else
            b.takeWhere(nonNull)
        key = longs(k0, count)
        pos = 0
        var j = 0
        while j < count do
          val v = key(j)
          if v < last then
            throw StatusCode
              .UNEXPECTED_STATE
              .newException(
                s"The ${label} input of a merge join is not sorted on ${keys(0)
                    .display}: ${v} after ${last}"
              )
          last = v
          j += 1
      end if

    end fetch

    private def longs(v: Vec, n: Int): Array[Long] =
      v match
        case lv: LongVec =>
          lv.values
        case iv: IntVec =>
          val a = new Array[Long](n)
          var i = 0
          while i < n do
            a(i) = iv.values(i).toLong
            i += 1
          a
        case other =>
          throw StatusCode
            .UNEXPECTED_STATE
            .newException(s"Merge join keys must be integers or dates: ${other.ptype}")

  end Side

end MergeJoinOp
