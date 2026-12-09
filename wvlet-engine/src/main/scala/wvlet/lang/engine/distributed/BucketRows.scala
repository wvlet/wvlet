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
package wvlet.lang.engine.distributed

import wvlet.lang.engine.vector.*

/**
  * The rows of one bucket of an [[ExchangeSink]] until they fill a page: each column's values are
  * copied once, from the routed batch (its deferred columns read in place), into arrays of at most
  * `pageRows` rows that the next page reuses. Used by one thread
  */
private[distributed] final class BucketRows(schema: Schema, pageRows: Int):
  private val cols     = new Array[ColumnRows](schema.size)
  private var capacity = 0
  private var n        = 0

  /** Rows held */
  def size: Int = n

  /** Rows that still fit in the page */
  def room: Int = pageRows - n

  /** Append the rows of `b` at positions `rows(from until until)`, at most [[room]] of them */
  def append(b: Batch, rows: Array[Int], from: Int, until: Int): Unit =
    val m = until - from
    if n + m > capacity then
      capacity = math.min(pageRows, math.max(n + m, math.max(1024, capacity * 2)))
      var c = 0
      while c < cols.length do
        if cols(c) != null then
          cols(c).grow(capacity)
        c += 1
    var c = 0
    while c < cols.length do
      val src      = b.deferredSource(c)
      val (v, sel) =
        if src != null then
          (src, b.deferredPositions(c))
        else
          (b.column(c), null)
      if cols(c) == null then
        cols(c) = ColumnRows.of(v, capacity)
      if !cols(c).append(v, sel, rows, from, until, n) then
        // Another vector class than earlier rows' (a decimal that no longer fits a Long): box
        val g = ColumnRows.Boxed(schema(c).ptype, cols(c), n, capacity)
        g.append(v, sel, rows, from, until, n)
        cols(c) = g
      c += 1
    n += m

  end append

  /**
    * The rows held as a batch. A full page's vectors share the arrays that the next page reuses
    * after [[clear]], so the batch must be encoded before then
    */
  def page(): Batch = Batch(Array.tabulate[Vec](cols.length)(c => cols(c).vec(n)), n)

  /** Forget the rows, keeping the arrays for the next page */
  def clear(): Unit =
    var c = 0
    while c < cols.length do
      cols(c) match
        // The next page picks typed values again from its first vector
        case _: ColumnRows.Boxed =>
          cols(c) = null
        case col =>
          col.clear()
      c += 1
    n = 0

end BucketRows

/** One column's values of a [[BucketRows]] */
private[distributed] abstract class ColumnRows:
  // NULL flags, allocated on the first NULL; `hasNull` says whether the page has any
  protected var nulls: Array[Boolean] = null
  protected var hasNull               = false

  /** Resize the arrays to hold `capacity` rows */
  def grow(capacity: Int): Unit

  protected def capacity: Int

  protected def growNulls(capacity: Int): Unit =
    if nulls != null then
      nulls = java.util.Arrays.copyOf(nulls, capacity)

  protected final def isNullAt(k: Int): Boolean = hasNull && nulls(k)

  protected final def setNull(k: Int): Unit =
    if nulls == null then
      nulls = new Array[Boolean](capacity)
    nulls(k) = true
    hasNull = true

  /**
    * Copy the rows of `v` at `sel(rows(j))` (`rows(j)` without `sel`; -1 is NULL) for j in [from,
    * until) to rows `at`, ... Returns false, copying nothing, when `v` is of another class
    */
  def append(v: Vec, sel: Array[Int], rows: Array[Int], from: Int, until: Int, at: Int): Boolean

  /** The value at row k (null for NULL) */
  def get(k: Int): Any

  /** A vector of the first n rows: the arrays themselves when they hold exactly n rows */
  def vec(n: Int): Vec

  /** Forget the rows, keeping the arrays */
  def clear(): Unit =
    if hasNull then
      java.util.Arrays.fill(nulls, false)
      hasNull = false

  protected final def nullsOf(n: Int): Array[Boolean] =
    if !hasNull then
      null
    else if n == nulls.length then
      nulls
    else
      java.util.Arrays.copyOf(nulls, n)

end ColumnRows

private[distributed] object ColumnRows:
  /** Values for vectors of the class of `v` */
  def of(v: Vec, capacity: Int): ColumnRows =
    v match
      case l: LongVec =>
        Longs(l.ptype, capacity)
      case i: IntVec =>
        Ints(i.ptype, capacity)
      case _: DoubleVec =>
        Doubles(capacity)
      case _: BoolVec =>
        Bools(capacity)
      case _: StrVec =>
        Strs(capacity)
      case o: ObjVec =>
        Objs(o.ptype, capacity)

  // The source row of the j-th routed row: -1 for NULL
  private inline def position(sel: Array[Int], rows: Array[Int], j: Int): Int =
    if sel == null then
      rows(j)
    else
      sel(rows(j))

  // Copy rows with `put(k, p)` for non-NULL source rows p
  private inline def copyRows(
      self: ColumnRows,
      srcNulls: Array[Boolean],
      sel: Array[Int],
      rows: Array[Int],
      from: Int,
      until: Int,
      at: Int
  )(inline put: (Int, Int) => Unit)(inline setNull: Int => Unit): Unit =
    var j = from
    var k = at
    while j < until do
      val p = position(sel, rows, j)
      if p < 0 || (srcNulls != null && srcNulls(p)) then
        setNull(k)
      else
        put(k, p)
      j += 1
      k += 1

  final class Longs(ptype: PType, cap: Int) extends ColumnRows:
    private var values            = new Array[Long](cap)
    protected def capacity: Int   = values.length
    def grow(capacity: Int): Unit =
      values = java.util.Arrays.copyOf(values, capacity)
      growNulls(capacity)

    def get(k: Int): Any =
      if isNullAt(k) then
        null
      else
        ptype match
          case PType.Decimal(_, scale) =>
            java.math.BigDecimal.valueOf(values(k), scale)
          case _ =>
            values(k)

    def vec(n: Int): Vec =
      val v =
        if n == values.length then
          values
        else
          java.util.Arrays.copyOf(values, n)
      LongVec(ptype, v, nullsOf(n))

    def append(v: Vec, sel: Array[Int], rows: Array[Int], from: Int, until: Int, at: Int): Boolean =
      v match
        case l: LongVec if l.ptype == ptype =>
          val src = l.values
          copyRows(this, l.nulls, sel, rows, from, until, at)((k, p) => values(k) = src(p))(setNull)
          true
        case _ =>
          false

  end Longs

  final class Ints(ptype: PType, cap: Int) extends ColumnRows:
    private var values            = new Array[Int](cap)
    protected def capacity: Int   = values.length
    def grow(capacity: Int): Unit =
      values = java.util.Arrays.copyOf(values, capacity)
      growNulls(capacity)

    def get(k: Int): Any =
      if isNullAt(k) then
        null
      else
        values(k)

    def vec(n: Int): Vec =
      val v =
        if n == values.length then
          values
        else
          java.util.Arrays.copyOf(values, n)
      IntVec(ptype, v, nullsOf(n))

    def append(v: Vec, sel: Array[Int], rows: Array[Int], from: Int, until: Int, at: Int): Boolean =
      v match
        case i: IntVec if i.ptype == ptype =>
          val src = i.values
          copyRows(this, i.nulls, sel, rows, from, until, at)((k, p) => values(k) = src(p))(setNull)
          true
        case _ =>
          false

  final class Doubles(cap: Int) extends ColumnRows:
    private var values            = new Array[Double](cap)
    protected def capacity: Int   = values.length
    def grow(capacity: Int): Unit =
      values = java.util.Arrays.copyOf(values, capacity)
      growNulls(capacity)

    def get(k: Int): Any =
      if isNullAt(k) then
        null
      else
        values(k)

    def vec(n: Int): Vec =
      val v =
        if n == values.length then
          values
        else
          java.util.Arrays.copyOf(values, n)
      DoubleVec(v, nullsOf(n))

    def append(v: Vec, sel: Array[Int], rows: Array[Int], from: Int, until: Int, at: Int): Boolean =
      v match
        case d: DoubleVec =>
          val src = d.values
          copyRows(this, d.nulls, sel, rows, from, until, at)((k, p) => values(k) = src(p))(setNull)
          true
        case _ =>
          false

  final class Bools(cap: Int) extends ColumnRows:
    private var values            = new Array[Boolean](cap)
    protected def capacity: Int   = values.length
    def grow(capacity: Int): Unit =
      values = java.util.Arrays.copyOf(values, capacity)
      growNulls(capacity)

    def get(k: Int): Any =
      if isNullAt(k) then
        null
      else
        values(k)

    def vec(n: Int): Vec =
      val v =
        if n == values.length then
          values
        else
          java.util.Arrays.copyOf(values, n)
      BoolVec(v, nullsOf(n))

    def append(v: Vec, sel: Array[Int], rows: Array[Int], from: Int, until: Int, at: Int): Boolean =
      v match
        case b: BoolVec =>
          val src = b.values
          copyRows(this, b.nulls, sel, rows, from, until, at)((k, p) => values(k) = src(p))(setNull)
          true
        case _ =>
          false

  final class Strs(cap: Int) extends ColumnRows:
    private var values            = new Array[String](cap)
    protected def capacity: Int   = values.length
    def grow(capacity: Int): Unit =
      values = java.util.Arrays.copyOf(values, capacity)
      growNulls(capacity)

    def get(k: Int): Any =
      if isNullAt(k) then
        null
      else
        values(k)

    def vec(n: Int): Vec =
      val v =
        if n == values.length then
          values
        else
          java.util.Arrays.copyOf(values, n)
      StrVec(v, nullsOf(n))

    override def clear(): Unit =
      super.clear()
      // Don't keep the strings of sent pages
      java.util.Arrays.fill(values.asInstanceOf[Array[AnyRef]], null)

    def append(v: Vec, sel: Array[Int], rows: Array[Int], from: Int, until: Int, at: Int): Boolean =
      v match
        case s: StrVec =>
          val src = s.values
          copyRows(this, s.nulls, sel, rows, from, until, at)((k, p) => values(k) = src(p)) { k =>
            values(k) = null
            setNull(k)
          }
          true
        case _ =>
          false

  end Strs

  final class Objs(ptype: PType, cap: Int) extends ColumnRows:
    private var values            = new Array[AnyRef](cap)
    protected def capacity: Int   = values.length
    def grow(capacity: Int): Unit =
      values = java.util.Arrays.copyOf(values, capacity)
      growNulls(capacity)

    def get(k: Int): Any =
      if isNullAt(k) then
        null
      else
        values(k)

    def vec(n: Int): Vec =
      val v =
        if n == values.length then
          values
        else
          java.util.Arrays.copyOf(values, n)
      ObjVec(ptype, v, nullsOf(n))

    override def clear(): Unit =
      super.clear()
      java.util.Arrays.fill(values, null)

    def append(v: Vec, sel: Array[Int], rows: Array[Int], from: Int, until: Int, at: Int): Boolean =
      v match
        case o: ObjVec if o.ptype == ptype =>
          val src = o.values
          copyRows(this, o.nulls, sel, rows, from, until, at)((k, p) => values(k) = src(p)) { k =>
            values(k) = null
            setNull(k)
          }
          true
        case _ =>
          false

  end Objs

  /**
    * Boxed values through a [[VecBuilder]], for a page whose rows came in vectors of different
    * classes, starting with the first `n` rows of `before`
    */
  final class Boxed(ptype: PType, before: ColumnRows, n: Int, cap: Int) extends ColumnRows:
    private val b = VecBuilder(ptype, cap)
    locally {
      var k = 0
      while k < n do
        b.add(before.get(k))
        k += 1
    }

    protected def capacity: Int   = b.size
    def grow(capacity: Int): Unit = ()
    def get(k: Int): Any          = throw UnsupportedOperationException("Boxed.get")
    def vec(n: Int): Vec          = b.result()
    def append(v: Vec, sel: Array[Int], rows: Array[Int], from: Int, until: Int, at: Int): Boolean =
      var j = from
      while j < until do
        val p = position(sel, rows, j)
        if p < 0 then
          b.addNull()
        else
          b.add(v.get(p))
        j += 1
      true

end ColumnRows
