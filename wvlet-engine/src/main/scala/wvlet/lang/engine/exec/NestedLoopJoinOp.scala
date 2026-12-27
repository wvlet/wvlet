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

import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.*

import scala.collection.mutable

/**
  * Nested-loop join for non-equi conditions and cross joins (right input materialized). With an
  * inequality between the inputs, only the pairs a [[RangeJoinIndex]] finds are tested
  * (`range_join_index`)
  */
class NestedLoopJoinOp(
    val left: Operator,
    val right: Operator,
    val cond: Option[VExpr],
    val kind: JoinKind,
    val schema: Schema
) extends Operator:
  override def children: Seq[Operator] = Seq(left, right)
  override def name: String            = s"NestedLoopJoin[${kind}]"
  override protected def details       =
    val index =
      if bounds.isEmpty then
        ""
      else
        s" range_index=[${bounds.map(_.compare.display).mkString(", ")}]"
    val candidates =
      if searchOnly then
        " candidates"
      else
        ""
    cond.map(c => s"(${c.display})").getOrElse("") + index + candidates

  private var build: Batch                 = null
  private var buildMatched: Array[Boolean] = null
  private var emittedUnmatched             = false
  private var finished                     = false
  // The probe batch being joined
  private var probing: NestedLoopProbe = null
  // The query's memory budget, captured where the join is planned: the build rows
  private val memory = MemoryContext.current.child()

  // Over the index of the build rows, null while every pair is tested
  private var search: RangeJoinSearch = null

  // The index of the build rows, which the parts of a pipeline share
  private var lazyIndex: LazyRangeIndex = null

  // Where the operator that shares its build rows keeps their index
  private var sharedIndex: () => LazyRangeIndex = null

  private[engine] def withSharedIndex(index: () => LazyRangeIndex): this.type =
    sharedIndex = index
    this

  /** Whether this join tests only the pairs that a [[RangeJoinIndex]] finds */
  private[engine] def searchesRanges: Boolean = bounds.nonEmpty

  /** The index over the join's build rows, reserved in `memory` */
  private[engine] def indexOver(rows: Batch, memory: MemoryContext): LazyRangeIndex =
    LazyRangeIndex(rows, bounds, memory)

  private var indexed = true

  /** Whether the inequalities of the condition find the pairs to test (`range_join_index`) */
  def rangeIndex: Boolean = indexed

  def withRangeIndex(enabled: Boolean): this.type =
    indexed = enabled
    this

  private var computed = true

  /** Whether an inequality's side may be an expression that can throw (`range_join_expressions`) */
  def computedBounds: Boolean = computed

  def withComputedBounds(enabled: Boolean): this.type =
    computed = enabled
    this

  private var searchOnly = false

  /**
    * Emit every pair that the index finds, or all pairs without one, untested: a filter above tests
    * the whole condition, so that a bound that can throw does so only where it did in the filter
    */
  def withSearchOnly(enabled: Boolean): this.type =
    searchOnly = enabled
    this

  def isSearchOnly: Boolean = searchOnly

  /** This join's flags on the join that rebuilds it */
  def withFlagsOf(o: NestedLoopJoinOp): this.type = withBoundedOutput(o.boundedOutput)
    .withRangeIndex(o.rangeIndex)
    .withComputedBounds(o.computedBounds)
    .withSearchOnly(o.isSearchOnly)

  private lazy val rangeBounds: Seq[RangeBound] = cond
    .map(RangeJoinIndex.boundsOf(_, left.schema.size, computed))
    .getOrElse(Nil)

  private def bounds: Seq[RangeBound] =
    if indexed then
      rangeBounds
    else
      Nil

  private var bounded = true

  /** Whether output batches are bounded (`bound_nested_loops`) */
  def boundedOutput: Boolean = bounded

  def withBoundedOutput(b: Boolean): this.type =
    bounded = b
    this

  protected def nextBatch(): Batch =
    if finished then
      return null
    if build == null then
      build = memory.materialize(right).held
      if kind == JoinKind.Right || kind == JoinKind.Full then
        buildMatched = new Array[Boolean](build.size)
      lazyIndex =
        if sharedIndex == null then
          indexOver(build, memory)
        else
          sharedIndex()
    val outputRows =
      if bounded then
        NestedLoopProbe.OutputRows
      else
        Int.MaxValue
    var out: Batch = null
    while out == null do
      if probing == null then
        val probe = left.next()
        if probe != null then
          if search == null then
            search = lazyIndex.searchFor(probe.size)
          probing = NestedLoopProbe(
            probe,
            build,
            if searchOnly then
              None
            else
              cond
            ,
            kind,
            buildMatched,
            outputRows,
            search
          )
      if probing == null then
        val rest = emitUnmatchedBuild()
        if rest == null then
          // Probed and emitted: the build is dropped
          finished = true
          build = null
          closeSearch()
          lazyIndex = null
          buildMatched = null
          memory.release()
        return rest
      out = probing.next()
      if out == null then
        probing = null
    end while
    out

  end nextBatch

  private def closeSearch(): Unit =
    if search != null then
      search.close()
      search = null

  override def close(): Unit =
    closeSearch()
    super.close()

  private def emitUnmatchedBuild(): Batch =
    if buildMatched == null || emittedUnmatched then
      return null
    emittedUnmatched = true
    val idx = HashJoinOp.positionsOf(buildMatched, build.size, false)
    if idx.isEmpty then
      return null
    val n       = idx.length
    val leftPad = left.schema.types.map(t => Vec.nullVec(t, n)).toArray
    Batch(leftPad ++ build.gather(idx, n).columns, n)

end NestedLoopJoinOp

/**
  * The join of one probe batch with the build rows. The pairs are joined in probe order and emitted
  * once about [[NestedLoopProbe.OutputRows]] have matched, so a batch never holds its whole cross
  * product: a row group of 100K rows joined with 100K rows has 10 billion pairs
  */
private[exec] class NestedLoopProbe(
    probe: Batch,
    build: Batch,
    cond: Option[VExpr],
    kind: JoinKind,
    buildMatched: Array[Boolean],
    outputRows: Int = NestedLoopProbe.OutputRows,
    search: RangeJoinSearch = null
):
  import NestedLoopProbe.*

  private val nl = probe.size
  private val nr = build.size
  // The next pair: r counts the build rows, or with an index the candidates of probe row l
  private var l = 0
  private var r = 0

  private val bounds: Seq[RangeBound] =
    if search == null then
      Nil
    else
      search.bounds

  // The probe values of the index's bounds, without those from the first one that throws on
  private val probeVecs: Seq[Vec] = RangeJoinIndex.valuesOf(bounds.map(_.probe), probe)

  // The codes of those values, null where every pair is tested
  private val probeCodes: Seq[Array[Long]] =
    val codes = probeVecs.zip(bounds).map((v, b) => RangeJoinIndex.codesOf(v, !b.buildBelow))
    if codes.isEmpty || codes.contains(null) then
      null
    else
      // Every build row passes a bound whose probe values could not be computed
      codes.padTo(bounds.size, Array.fill(nl)(Long.MaxValue))

  // The candidates of probe row l, -1 before they are searched
  private var found = -1
  // The probe rows that matched, for the kinds that emit the others or each row once
  private val probeMatched: Array[Boolean] =
    kind match
      case JoinKind.Left | JoinKind.Full | JoinKind.Semi | JoinKind.Anti =>
        new Array[Boolean](nl)
      case JoinKind.RightSemi | JoinKind.RightAnti =>
        // Only hash joins swap semi / anti inputs
        throw IllegalStateException(s"Unsupported nested-loop join kind: ${kind}")
      case _ =>
        null

  private var tailEmitted = false

  /** The next non-empty output batch, or null when the probe batch is done */
  def next(): Batch =
    val emitsPairs = !kind.outputsProbeOnly
    while l < nl && nr > 0 do
      val li = mutable.ArrayBuilder.make[Int]
      val ri = mutable.ArrayBuilder.make[Int]
      var n  = 0
      while l < nl && n < outputRows do
        n += joinChunk(li, ri, emitsPairs)
      if emitsPairs && n > 0 then
        return Batch(
          probe.gather(li.result(), n).columns ++ build.gather(ri.result(), n).columns,
          n
        )
    if tailEmitted || probeMatched == null then
      null
    else
      tailEmitted = true
      val rest = tail()
      if rest.size == 0 then
        null
      else
        rest

  /** The probe rows emitted once all their pairs are known */
  private def tail(): Batch =
    if kind == JoinKind.Semi then
      probe.filter(probeMatched)
    else
      val unmatched = HashJoinOp.positionsOf(probeMatched, nl, false)
      val n         = unmatched.length
      if kind == JoinKind.Anti then
        probe.gather(unmatched, n)
      else
        Batch(
          probe.gather(unmatched, n).columns ++ build.gather(Vec.filledInts(n, -1), n).columns,
          n
        )

  /** Join the next pairs, adding the matching ones to li and ri; returns how many matched */
  private def joinChunk(
      li: mutable.ArrayBuilder[Int],
      ri: mutable.ArrayBuilder[Int],
      emitsPairs: Boolean
  ): Int =
    QueryToken.check()
    if probeCodes == null then
      allPairs(li, ri, emitsPairs)
    else
      candidatePairs(li, ri, emitsPairs)

  /** Join the next candidates of the index */
  private def candidatePairs(
      li: mutable.ArrayBuilder[Int],
      ri: mutable.ArrayBuilder[Int],
      emitsPairs: Boolean
  ): Int =
    val first  = probeCodes.head
    val second = probeCodes.last
    var lIdx   = new Array[Int](1024)
    var rIdx   = new Array[Int](1024)
    var n      = 0
    while l < nl && n < ChunkPairs do
      if found < 0 then
        found =
          if probeVecs.exists(v => v.nulls != null && v.nulls(l)) then
            0
          else
            search.find(first(l), second(l))
      val k = math.min(found - r, ChunkPairs - n)
      if n + k > lIdx.length then
        val size = math.min(ChunkPairs, math.max(n + k, 2 * lIdx.length))
        lIdx = java.util.Arrays.copyOf(lIdx, size)
        rIdx = java.util.Arrays.copyOf(rIdx, size)
      java.util.Arrays.fill(lIdx, n, n + k, l)
      System.arraycopy(search.candidates, r, rIdx, n, k)
      n += k
      r += k
      if r == found then
        r = 0
        l += 1
        found = -1
    if n == 0 then
      0
    else
      testPairs(lIdx, rIdx, n, li, ri, emitsPairs)

  end candidatePairs

  /** Join the next pairs of the cross product */
  private def allPairs(
      li: mutable.ArrayBuilder[Int],
      ri: mutable.ArrayBuilder[Int],
      emitsPairs: Boolean
  ): Int =
    // Whole probe rows, or a range of the build rows for one probe row
    val rows = math.min(nl - l, math.max(1, ChunkPairs / nr))
    val cols = math.min(nr - r, ChunkPairs)
    val n    = rows * cols
    val lIdx = new Array[Int](n)
    val rIdx = new Array[Int](n)
    var k    = 0
    var i    = 0
    while i < rows do
      var j = 0
      while j < cols do
        lIdx(k) = l + i
        rIdx(k) = r + j
        k += 1
        j += 1
      i += 1
    r += cols
    if r == nr then
      r = 0
      l += rows
    testPairs(lIdx, rIdx, n, li, ri, emitsPairs)

  end allPairs

  /** Test n pairs, adding the matching ones to li and ri; returns how many matched */
  private def testPairs(
      lIdx: Array[Int],
      rIdx: Array[Int],
      n: Int,
      li: mutable.ArrayBuilder[Int],
      ri: mutable.ArrayBuilder[Int],
      emitsPairs: Boolean
  ): Int =
    cond match
      case Some(c) =>
        val joined  = Batch(probe.gather(lIdx, n).columns ++ build.gather(rIdx, n).columns, n)
        val mask    = Kernels.trueMask(c.eval(joined))
        var matches = 0
        var x       = 0
        while x < n do
          if mask(x) then
            matches += 1
            matched(lIdx(x), rIdx(x))
            if emitsPairs then
              li += lIdx(x)
              ri += rIdx(x)
          x += 1
        matches
      case None =>
        if probeMatched != null || buildMatched != null then
          var x = 0
          while x < n do
            matched(lIdx(x), rIdx(x))
            x += 1
        if emitsPairs then
          li.addAll(lIdx, 0, n)
          ri.addAll(rIdx, 0, n)
        n

  end testPairs

  private def matched(left: Int, right: Int): Unit =
    if probeMatched != null then
      probeMatched(left) = true
    if buildMatched != null then
      buildMatched(right) = true

end NestedLoopProbe

private[exec] object NestedLoopProbe:
  /** The pairs joined at once */
  val ChunkPairs: Int = 65536

  /** The matched pairs after which a batch is emitted; it can hold up to ChunkPairs more */
  val OutputRows: Int = 1 << 18
