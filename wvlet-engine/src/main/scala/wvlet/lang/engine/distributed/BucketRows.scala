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
    reserve(until - from)
    var c = 0
    while c < cols.length do
      val (v, sel) = BucketRows.source(b, c)
      appendColumn(c, v, sel, rows, from, until)
      c += 1
    n += until - from

  // Make room for m more rows in every column's arrays
  private def reserve(m: Int): Unit =
    if n + m > capacity then
      capacity = math.min(pageRows, math.max(n + m, math.max(1024, capacity * 2)))
      var c = 0
      while c < cols.length do
        if cols(c) != null then
          cols(c).grow(capacity)
        c += 1

  // Column c's rows of `v` at `sel(rows(j))` for j in [from, until), at rows n, ...
  private def appendColumn(
      c: Int,
      v: Vec,
      sel: Array[Int],
      rows: Array[Int],
      from: Int,
      until: Int
  ): Unit =
    if cols(c) == null then
      cols(c) = ColumnRows.of(v, capacity)
    if !cols(c).append(v, sel, rows, from, until, n) then
      // Another vector class than earlier rows' (a decimal that no longer fits a Long): box
      val g = ColumnRows.Boxed(schema(c).ptype, cols(c), n, capacity)
      g.append(v, sel, rows, from, until, n)
      cols(c) = g

  // Column c's values for rows of `v`, made on the column's first rows
  private def columnFor(c: Int, v: Vec): ColumnRows =
    if cols(c) == null then
      cols(c) = ColumnRows.of(v, capacity)
    cols(c)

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

private[distributed] object BucketRows:
  // Column c of `b` and the positions it is read at (null for its own rows)
  private def source(b: Batch, c: Int): (Vec, Array[Int]) =
    val src = b.deferredSource(c)
    if src != null then
      (src, b.deferredPositions(c))
    else
      (b.column(c), null)

  /** Rows of a run from which its columns are scattered rather than gathered per bucket */
  final val ScatterRows = 65536

  /**
    * Append rows [from, until) of `b` to `buckets`, row i to `buckets(ids(i))`. `counts(p)` is the
    * number of these rows in bucket p, at most its [[room]], and `rows(p)(cursor(p) until cursor(p)
    * + counts(p))` are their positions. A run of at least [[ScatterRows]] rows is scattered a
    * column at a time: each column read once in row order, each row copied to its bucket. A shorter
    * run is copied per bucket ([[append]]), faster while its columns stay in cache. `pos` holds,
    * from `from`, each row's position in its bucket
    */
  def scatter(
      b: Batch,
      ids: Array[Int],
      from: Int,
      until: Int,
      buckets: Array[BucketRows],
      counts: Array[Int],
      rows: Array[Array[Int]],
      cursor: Array[Int],
      pos: Array[Int]
  ): Unit =
    val nb = buckets.length
    var p  = 0
    while p < nb do
      if counts(p) > 0 then
        buckets(p).reserve(counts(p))
      p += 1
    var positioned = false
    val dst        = new Array[ColumnRows](nb)
    val ncols      = b.numColumns
    var c          = 0
    while c < ncols do
      val v     = b.column(c)
      var first = -1
      var typed = until - from >= ScatterRows
      p = 0
      while p < nb do
        if counts(p) > 0 then
          val col = buckets(p).columnFor(c, v)
          dst(p) = col
          if first < 0 then
            first = p
          typed &&= col.accepts(v) && col.getClass == dst(first).getClass
        else
          dst(p) = null
        p += 1
      if typed then
        if !positioned then
          positionRows(ids, from, until, buckets, pos)
          positioned = true
        dst(first).scatter(v, ids, pos, from, until, dst)
      else
        p = 0
        while p < nb do
          if counts(p) > 0 then
            buckets(p).appendColumn(c, v, null, rows(p), cursor(p), cursor(p) + counts(p))
          p += 1
      c += 1
    p = 0
    while p < nb do
      if counts(p) > 0 then
        buckets(p).n += counts(p)
      p += 1

  end scatter

  // Each row's position in its bucket's arrays
  private def positionRows(
      ids: Array[Int],
      from: Int,
      until: Int,
      buckets: Array[BucketRows],
      pos: Array[Int]
  ): Unit =
    val at = new Array[Int](buckets.length)
    var p  = 0
    while p < buckets.length do
      if buckets(p) != null then
        at(p) = buckets(p).n
      p += 1
    var i = from
    while i < until do
      val q = ids(i)
      pos(i) = at(q)
      at(q) += 1
      i += 1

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

  private[distributed] final def setNull(k: Int): Unit =
    if nulls == null then
      nulls = new Array[Boolean](capacity)
    nulls(k) = true
    hasNull = true

  /**
    * Copy the rows of `v` at `sel(rows(j))` (`rows(j)` without `sel`; -1 is NULL) for j in [from,
    * until) to rows `at`, ... Returns false, copying nothing, when `v` is of another class
    */
  def append(v: Vec, sel: Array[Int], rows: Array[Int], from: Int, until: Int, at: Int): Boolean

  /** Whether [[append]] and [[scatter]] take the rows of `v` without boxing */
  def accepts(v: Vec): Boolean

  /**
    * Copy row i of `v` to row `pos(i)` of `dst(ids(i))` for i in [from, until). Each such
    * `dst(ids(i))` is of this class and accepts `v`
    */
  def scatter(
      v: Vec,
      ids: Array[Int],
      pos: Array[Int],
      from: Int,
      until: Int,
      dst: Array[ColumnRows]
  ): Unit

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

  // Scatter rows with `put(p, k, i)` for non-NULL rows i going to row k of bucket p
  private inline def scatterRows(
      dst: Array[ColumnRows],
      srcNulls: Array[Boolean],
      ids: Array[Int],
      pos: Array[Int],
      from: Int,
      until: Int
  )(inline put: (Int, Int, Int) => Unit): Unit =
    var i = from
    while i < until do
      val p = ids(i)
      if srcNulls != null && srcNulls(i) then
        dst(p).setNull(pos(i))
      else
        put(p, pos(i), i)
      i += 1

  // Each bucket's array among `dst`, null for buckets without rows
  private inline def arraysOf[A](dst: Array[ColumnRows], out: Array[A])(
      inline get: ColumnRows => A
  ): Array[A] =
    var p = 0
    while p < dst.length do
      if dst(p) != null then
        out(p) = get(dst(p))
      p += 1
    out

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

    def accepts(v: Vec): Boolean =
      v match
        case l: LongVec =>
          l.ptype == ptype
        case _ =>
          false

    def scatter(
        v: Vec,
        ids: Array[Int],
        pos: Array[Int],
        from: Int,
        until: Int,
        dst: Array[ColumnRows]
    ): Unit =
      val x   = v.asInstanceOf[LongVec]
      val src = x.values
      val out = arraysOf(dst, new Array[Array[Long]](dst.length))(_.asInstanceOf[Longs].values)
      scatterRows(dst, x.nulls, ids, pos, from, until)((p, k, r) => out(p)(k) = src(r))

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

    def accepts(v: Vec): Boolean =
      v match
        case i: IntVec =>
          i.ptype == ptype
        case _ =>
          false

    def scatter(
        v: Vec,
        ids: Array[Int],
        pos: Array[Int],
        from: Int,
        until: Int,
        dst: Array[ColumnRows]
    ): Unit =
      val x   = v.asInstanceOf[IntVec]
      val src = x.values
      val out = arraysOf(dst, new Array[Array[Int]](dst.length))(_.asInstanceOf[Ints].values)
      scatterRows(dst, x.nulls, ids, pos, from, until)((p, k, r) => out(p)(k) = src(r))

    def append(v: Vec, sel: Array[Int], rows: Array[Int], from: Int, until: Int, at: Int): Boolean =
      v match
        case i: IntVec if i.ptype == ptype =>
          val src = i.values
          copyRows(this, i.nulls, sel, rows, from, until, at)((k, p) => values(k) = src(p))(setNull)
          true
        case _ =>
          false

  end Ints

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

    def accepts(v: Vec): Boolean =
      v match
        case _: DoubleVec =>
          true
        case _ =>
          false

    def scatter(
        v: Vec,
        ids: Array[Int],
        pos: Array[Int],
        from: Int,
        until: Int,
        dst: Array[ColumnRows]
    ): Unit =
      val x   = v.asInstanceOf[DoubleVec]
      val src = x.values
      val out = arraysOf(dst, new Array[Array[Double]](dst.length))(_.asInstanceOf[Doubles].values)
      scatterRows(dst, x.nulls, ids, pos, from, until)((p, k, r) => out(p)(k) = src(r))

    def append(v: Vec, sel: Array[Int], rows: Array[Int], from: Int, until: Int, at: Int): Boolean =
      v match
        case d: DoubleVec =>
          val src = d.values
          copyRows(this, d.nulls, sel, rows, from, until, at)((k, p) => values(k) = src(p))(setNull)
          true
        case _ =>
          false

  end Doubles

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

    def accepts(v: Vec): Boolean =
      v match
        case _: BoolVec =>
          true
        case _ =>
          false

    def scatter(
        v: Vec,
        ids: Array[Int],
        pos: Array[Int],
        from: Int,
        until: Int,
        dst: Array[ColumnRows]
    ): Unit =
      val x   = v.asInstanceOf[BoolVec]
      val src = x.values
      val out = arraysOf(dst, new Array[Array[Boolean]](dst.length))(_.asInstanceOf[Bools].values)
      scatterRows(dst, x.nulls, ids, pos, from, until)((p, k, r) => out(p)(k) = src(r))

    def append(v: Vec, sel: Array[Int], rows: Array[Int], from: Int, until: Int, at: Int): Boolean =
      v match
        case b: BoolVec =>
          val src = b.values
          copyRows(this, b.nulls, sel, rows, from, until, at)((k, p) => values(k) = src(p))(setNull)
          true
        case _ =>
          false

  end Bools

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

    def accepts(v: Vec): Boolean =
      v match
        case _: StrVec =>
          true
        case _ =>
          false

    def scatter(
        v: Vec,
        ids: Array[Int],
        pos: Array[Int],
        from: Int,
        until: Int,
        dst: Array[ColumnRows]
    ): Unit =
      val x   = v.asInstanceOf[StrVec]
      val src = x.values
      val out = arraysOf(dst, new Array[Array[String]](dst.length))(_.asInstanceOf[Strs].values)
      scatterRows(dst, x.nulls, ids, pos, from, until)((p, k, r) => out(p)(k) = src(r))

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

    def accepts(v: Vec): Boolean =
      v match
        case o: ObjVec =>
          o.ptype == ptype
        case _ =>
          false

    def scatter(
        v: Vec,
        ids: Array[Int],
        pos: Array[Int],
        from: Int,
        until: Int,
        dst: Array[ColumnRows]
    ): Unit =
      val x   = v.asInstanceOf[ObjVec]
      val src = x.values
      val out = arraysOf(dst, new Array[Array[AnyRef]](dst.length))(_.asInstanceOf[Objs].values)
      scatterRows(dst, x.nulls, ids, pos, from, until)((p, k, r) => out(p)(k) = src(r))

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
    def accepts(v: Vec): Boolean  = false
    def scatter(
        v: Vec,
        ids: Array[Int],
        pos: Array[Int],
        from: Int,
        until: Int,
        dst: Array[ColumnRows]
    ): Unit = throw UnsupportedOperationException("Boxed.scatter")

    def vec(n: Int): Vec = b.result()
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

  end Boxed

end ColumnRows
