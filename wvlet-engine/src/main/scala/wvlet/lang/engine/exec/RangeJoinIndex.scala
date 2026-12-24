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
import wvlet.lang.engine.plan.ScanFilters
import wvlet.lang.engine.plan.VExprs
import wvlet.lang.engine.vector.*

import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * An inequality between the inputs of a nested-loop join: `build <= probe` with `buildBelow`,
  * otherwise `build >= probe`. A strict one counts as its non-strict form. `probe` reads the left
  * input's batches and `build` the right one's; `compare` is the comparison it comes from
  */
private[engine] case class RangeBound(
    probe: VExpr,
    build: VExpr,
    buildBelow: Boolean,
    compare: VExpr
)

/**
  * The build rows of a nested-loop join that may match a probe row, for a condition with one or two
  * inequalities between the inputs (`range_join_index`): `ts >= lo and ts < hi` over 100K x 100K
  * rows tests about as many pairs as it returns instead of 10 billion.
  *
  * The rows are sorted by the first bound's build value, so those that pass it are a prefix found
  * by binary search. A binary tree over the prefix order holds the largest second build value below
  * each node, so a search skips the subtrees whose rows all fail the second bound, and visits O(log
  * n) nodes per row found.
  *
  * It finds a superset of the matches (strict bounds count as non-strict, other conjuncts aren't
  * looked at), in the order of the build rows: the join tests the whole condition on each pair
  */
private[engine] final class RangeJoinIndex private (
    bounds: Seq[RangeBound],
    // The first bound's codes in ascending order, and the build row of each
    codes: Array[Long],
    rows: Array[Int],
    // A binary heap of maxima, the leaves from `leaves` on; null with one bound
    tree: Array[Long],
    leaves: Int,
    buildSize: Int
):
  /** A search of this index by one thread; the index itself is shared by the parts of a pipeline */
  private[exec] def newSearch(memory: MemoryContext): RangeJoinSearch = RangeJoinSearch(
    bounds,
    codes,
    rows,
    tree,
    leaves,
    buildSize,
    memory
  )

end RangeJoinIndex

/**
  * The index over the build rows of a join, made by the first of the join's parts to probe it with
  * enough rows. There is none, and every pair is tested, for a few rows on either side, whose pairs
  * take less time than the sort, or when `memory` has no room for it
  */
private[engine] final class LazyRangeIndex(
    build: Batch,
    bounds: Seq[RangeBound],
    memory: MemoryContext
):
  private var probed                = 0L
  private var decided               = bounds.isEmpty || build.size < RangeJoinIndex.MinBuildRows
  private var index: RangeJoinIndex = null

  /**
    * A search for a part about to probe with `probeRows` more rows, which the part closes; null to
    * test every pair
    */
  def searchFor(probeRows: Int): RangeJoinSearch = synchronized {
    probed += probeRows
    if !decided && probed >= RangeJoinIndex.MinProbeRows then
      decided = true
      val held   = memory.child()
      val making = memory.child()
      try
        if held.reserveIfRoom(build.size * RangeJoinIndex.BytesPerRow) &&
          making.reserveIfRoom(build.size * RangeJoinIndex.BuildBytesPerRow)
        then
          index = RangeJoinIndex.of(build, bounds).orNull
      finally
        making.release()
        if index == null then
          held.release()
    if index == null then
      null
    else
      index.newSearch(memory.child())
  }

end LazyRangeIndex

/** Finds the candidates of one probe row at a time in a [[RangeJoinIndex]] */
private[exec] final class RangeJoinSearch(
    // The one or two bounds the index was made of
    val bounds: Seq[RangeBound],
    codes: Array[Long],
    rows: Array[Int],
    tree: Array[Long],
    leaves: Int,
    buildSize: Int,
    memory: MemoryContext
):
  import RangeJoinIndex.upperBound

  // The rows found for the current probe row
  private var found = new Array[Int](math.min(buildSize, 1024))
  private var n     = 0
  private val stack = new Array[Int](64)
  // Orders many rows in one pass over the build's positions
  private lazy val marks = new Array[Long]((buildSize + 63) >>> 6)

  /** Return the memory reserved for the rows found, once nothing reads [[candidates]] any more */
  def close(): Unit = memory.release()

  /** The rows of the last [[find]] are the first `find(..)` elements */
  def candidates: Array[Int] = found

  /**
    * Find the build rows that may match a probe row with the codes `first` and `second` of its
    * bounds, and return their count
    */
  def find(first: Long, second: Long): Int =
    n = 0
    val prefix = upperBound(codes, first)
    if tree == null then
      ensure(prefix)
      System.arraycopy(rows, 0, found, 0, prefix)
      n = prefix
    else if prefix > 0 then
      // The first codes are at most the probe's, the tree's (their complements) at least
      searchTree(prefix, ~second)
    sortFound()
    n

  /** The rows at positions below `prefix` whose second code is at least `min` */
  private def searchTree(prefix: Int, min: Long): Unit =
    var top = 0
    stack(0) = 1
    while top >= 0 do
      val node = stack(top)
      top -= 1
      if tree(node) >= min then
        if node >= leaves then
          // Positions past the prefix are only reached below a node that starts in it
          val p = node - leaves
          if p < prefix then
            if n == found.length then
              ensure(n + 1)
            found(n) = rows(p)
            n += 1
        else
          val right = 2 * node + 1
          // The first position below the right child
          val level = Integer.numberOfLeadingZeros(right) - Integer.numberOfLeadingZeros(leaves)
          if ((right << level) - leaves) < prefix then
            top += 1
            stack(top) = right
          top += 1
          stack(top) = right - 1

  private def ensure(size: Int): Unit =
    if size > found.length then
      val newSize = math.min(buildSize, math.max(size, found.length * 2))
      memory.reserve(4L * (newSize - found.length))
      found = java.util.Arrays.copyOf(found, newSize)

  private def sortFound(): Unit =
    if n > ((buildSize + 63) >>> 6) then
      var i = 0
      while i < n do
        marks(found(i) >>> 6) |= 1L << found(i)
        i += 1
      var k = 0
      var w = 0
      while w < marks.length do
        var word = marks(w)
        marks(w) = 0L
        while word != 0L do
          found(k) = (w << 6) + java.lang.Long.numberOfTrailingZeros(word)
          k += 1
          word &= word - 1
        w += 1
    else if n > 1 then
      java.util.Arrays.sort(found, 0, n)

end RangeJoinSearch

private[engine] object RangeJoinIndex:
  /** Builds of fewer rows join every pair */
  inline val MinBuildRows = 8

  /** Joins of fewer probe rows test every pair, which takes less time than sorting the build */
  inline val MinProbeRows = 64

  /** The most bytes per build row an index takes: codes, rows, and the tree at half fill */
  inline val BytesPerRow = 8L + 4L + 32L

  /**
    * The bytes per build row that making an index takes besides: values and codes of both bounds,
    * positions
    */
  inline val BuildBytesPerRow = 16L + 16L + 8L + 4L + 4L

  /**
    * The bounds an index over `cond` uses, none when it has no inequality between the inputs, whose
    * columns are those below `leftWidth` and the others. Only conjuncts before the first one that
    * can throw count, so a pair skipped for a value out of its bounds would not have failed the
    * query (one skipped for a NULL bound might have). The second bound is one of the other
    * direction if there is one: `x >= lo and x < hi`.
    *
    * With `computed`, a bound may be an expression that can throw, such as `lo + 10`: the join
    * computes it for every row of its input first, and doesn't search by it when that throws
    */
  private[exec] def boundsOf(
      cond: VExpr,
      leftWidth: Int,
      computed: Boolean = false
  ): Seq[RangeBound] = chosen(ScanFilters.conjuncts(cond), leftWidth, computed).map(_._2)

  /**
    * The conjuncts whose bounds an index over them uses ([[boundsOf]]); with a bound that can
    * throw, also the ones before it, for which the index was chosen
    */
  private[engine] def searchedBy(
      conjuncts: List[VExpr],
      leftWidth: Int,
      computed: Boolean = false
  ): Searched =
    val used = chosen(conjuncts, leftWidth, computed)
    if used.forall((_, b) => Selection.isSafe(b.compare)) then
      Searched(used.map(_._1).toSet, canThrow = false)
    else
      Searched((0 to used.map(_._1).max).toSet, canThrow = true)

  /** Positions of the conjuncts an index searches by, and whether computing a bound can throw */
  private[engine] case class Searched(positions: Set[Int], canThrow: Boolean)

  private def chosen(
      conjuncts: List[VExpr],
      leftWidth: Int,
      computed: Boolean
  ): List[(Int, RangeBound)] =
    def comparisons(e: VExpr): List[Compare] =
      e match
        case c: Compare =>
          List(c)
        case b: BetweenExpr if !b.negate =>
          List(
            Compare(CmpOp.Ge, BetweenExpr.comparedIn(b.child, b.loType), b.lo),
            Compare(CmpOp.Le, BetweenExpr.comparedIn(b.child, b.hiType), b.hi)
          )
        case _ =>
          Nil
    // Whether e reads the left input only (true), the right one only (false), or neither (None)
    def side(e: VExpr): Option[Boolean] =
      val refs = mutable.BitSet()
      VExprs.collectRefs(e, refs)
      if refs.isEmpty then
        None
      else if refs.last < leftWidth then
        Some(true)
      else if refs.head >= leftWidth then
        Some(false)
      else
        None
    // The build batch holds the columns from leftWidth on
    def overBuild(e: VExpr): VExpr = VExprs.mapRefs(e, c => c.copy(index = c.index - leftWidth))
    def boundOf(op: CmpOp, l: VExpr, r: VExpr, compare: VExpr): Option[RangeBound] =
      (side(l), side(r)) match
        case (Some(true), Some(false)) if l.ptype == r.ptype && isIndexed(l.ptype) =>
          op match
            case CmpOp.Ge | CmpOp.Gt =>
              Some(RangeBound(l, overBuild(r), buildBelow = true, compare))
            case CmpOp.Le | CmpOp.Lt =>
              Some(RangeBound(l, overBuild(r), buildBelow = false, compare))
            case _ =>
              None
        case (Some(false), Some(true)) =>
          boundOf(op.flip, r, l, compare)
        case _ =>
          None
    def isSafe(e: VExpr): Boolean =
      comparisons(e) match
        case Nil =>
          Selection.isSafe(e)
        case cs =>
          cs.forall(Selection.isSafe)
    // Whether the inputs' sides of e's comparisons can be computed before any pair is tested
    def isComputed(e: VExpr): Boolean =
      val cs = comparisons(e)
      computed && cs.nonEmpty &&
      cs.forall(c => boundOf(c.op, c.left, c.right, c).isDefined && !RowFn.callsVolatile(c))
    val bounds =
      for
        (e, i) <- conjuncts.zipWithIndex.takeWhile((e, _) => isSafe(e) || isComputed(e))
        c      <- comparisons(e)
        b      <- boundOf(c.op, c.left, c.right, c)
      yield i -> b
    // No comparison that can throw may precede a used bound without being computed as one itself
    def isComplete(used: List[(Int, RangeBound)]): Boolean =
      val last = used.map(_._1).max
      bounds.forall((i, b) =>
        i > last || Selection.isSafe(b.compare) || used.exists(_._2.compare eq b.compare)
      )
    bounds match
      case first :: rest =>
        val second = rest.find(_._2.buildBelow != first._2.buildBelow).orElse(rest.headOption)
        List(first :: second.toList, List(first)).find(isComplete).getOrElse(Nil)
      case Nil =>
        Nil

  end chosen

  /** Types whose vectors hold an Int, a Long, or a Double per row, in the order of comparisons */
  private def isIndexed(t: PType): Boolean =
    t match
      case PType.Int32 | PType.Int64 | PType.Float64 | PType.Date | PType.Timestamp | PType
            .TimestampTz | PType.TimeT | _: PType.Decimal =>
        true
      case _ =>
        false

  /**
    * An index over the rows of `build` for one or two `bounds`, whose build expressions read its
    * columns; None when a value's vector has no codes ([[codesOf]]) or computing the first bound
    * throws. When the second one throws, the index has the first alone
    */
  private[exec] def of(build: Batch, candidates: Seq[RangeBound]): Option[RangeJoinIndex] =
    val vecs = valuesOf(candidates.map(_.build), build)
    if vecs.isEmpty then
      return None
    val bounds = candidates.take(vecs.size)
    val keys   = bounds.zip(vecs).map((b, v) => codesOf(v, negate = !b.buildBelow))
    if keys.contains(null) then
      return None
    // A NULL bound matches nothing
    val valid = Array
      .range(0, build.size)
      .filter(i => vecs.forall(v => v.nulls == null || !v.nulls(i)))
    val first = valid.map(keys(0)(_))
    val codes = first.clone()
    QueryToken.check()
    java.util.Arrays.sort(codes)
    QueryToken.check()
    // Each row's position is the first one of its code plus the rows of that code before it
    val rows = new Array[Int](valid.length)
    val used = new Array[Int](valid.length)
    var i    = 0
    while i < valid.length do
      val p = lowerBound(codes, first(i))
      rows(p + used(p)) = valid(i)
      used(p) += 1
      i += 1
    if bounds.size < 2 then
      return Some(RangeJoinIndex(bounds, codes, rows, null, 0, build.size))
    QueryToken.check()
    // Complements, so that a code of at most the probe's is one of at least its complement
    val second = keys(1)
    val leaves = Integer.highestOneBit(math.max(1, valid.length * 2 - 1))
    val tree   = Array.fill(2 * leaves)(Long.MinValue)
    i = 0
    while i < rows.length do
      tree(leaves + i) = ~second(rows(i))
      i += 1
    i = leaves - 1
    while i > 0 do
      tree(i) = math.max(tree(2 * i), tree(2 * i + 1))
      i -= 1
    Some(RangeJoinIndex(bounds, codes, rows, tree, leaves, build.size))

  end of

  /**
    * The values of a join input's bounds, up to the first one that throws: testing the pairs may
    * not compute it for the row it throws for
    */
  private[exec] def valuesOf(bounds: Seq[VExpr], rows: Batch): Seq[Vec] =
    bounds
      .iterator
      .map { b =>
        try
          b.eval(rows)
        catch
          case NonFatal(_) =>
            null
      }
      .takeWhile(_ != null)
      .toList

  /**
    * The values of `v` as longs in the order of their comparison, or in the reverse one with
    * `negate`; null for a vector of another kind. NULL rows have any code
    */
  private[exec] def codesOf(v: Vec, negate: Boolean): Array[Long] =
    val flip =
      if negate then
        -1L
      else
        0L
    v match
      case x: IntVec =>
        x.values.map(_.toLong ^ flip)
      case x: LongVec =>
        x.values.map(_ ^ flip)
      case x: DoubleVec =>
        x.values.map(doubleCode(_) ^ flip)
      case _ =>
        null

  /** The order of [[Doubles.compare]]: NaN above every number, and -0.0 equal to 0.0 */
  private def doubleCode(d: Double): Long =
    val bits = Doubles.keyBits(d)
    bits ^ ((bits >> 63) & Long.MaxValue)

  /** The number of elements of the ascending `a` that are at most x */
  private[exec] def upperBound(a: Array[Long], x: Long): Int =
    var lo = 0
    var hi = a.length
    while lo < hi do
      val m = (lo + hi) >>> 1
      if a(m) <= x then
        lo = m + 1
      else
        hi = m
    lo

  /** The number of elements of the ascending `a` that are below x */
  private def lowerBound(a: Array[Long], x: Long): Int =
    if x == Long.MinValue then
      0
    else
      upperBound(a, x - 1)

end RangeJoinIndex
