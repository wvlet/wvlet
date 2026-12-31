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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.exec.RowKeyFilter
import wvlet.lang.engine.incremental.ZSet
import wvlet.lang.engine.vector.*

import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

/** The keys of a delete file, for finding the rows it deletes. Keys with a null are left out */
trait DeleteKeySet:
  def size: Int

  /**
    * Sets `out(i)` for each row `i` whose key, its values in the key columns `vecs`, is in the set
    */
  def mark(vecs: Array[Vec], out: Array[Boolean]): Unit

object DeleteKeySet:
  /** The keys in `batches`, whose columns are the key columns */
  def of(batches: Seq[Batch]): DeleteKeySet = PackedKeys
    .of(batches)
    .getOrElse(BoxedKeys.of(batches))

  /** One set of the keys in any of `sets`, or None when some of them aren't packed */
  def merged(sets: Seq[DeleteKeySet]): Option[DeleteKeySet] =
    val packed = sets.collect { case p: PackedKeys =>
      p
    }
    if packed.size < sets.size then
      None
    else
      PackedKeys.of(packed.map(_.keys))

/**
  * The keys of several delete files. Rows are looked up in each of `sets` until those lookups have
  * cost about as much as merging the sets, and from then on in one merged set: a scan of few rows
  * never pays for a merge, and one thread merges while the others go on
  */
class MergingKeySet(sets: Seq[DeleteKeySet], room: MergingKeySet.Room) extends DeleteKeySet:
  import MergingKeySet.*

  private val keys     = sets.map(_.size.toLong).sum
  private val rows     = AtomicLong(0L)
  private val building = AtomicBoolean(false)

  @volatile
  private var merged: Option[DeleteKeySet] = None

  /** The keys of all sets, those in several counted for each */
  def size: Int = keys.min(Int.MaxValue).toInt

  /** Whether lookups use one merged set (for tests) */
  def isMerged: Boolean = merged.isDefined

  def mark(vecs: Array[Vec], out: Array[Boolean]): Unit =
    val seen = rows.addAndGet(out.length)
    merged match
      case Some(m) =>
        m.mark(vecs, out)
      case None =>
        sets.foreach(_.mark(vecs, out))
        if seen *
            (sets.size - 1) >= keys * LookupsPerMergedKey && building.compareAndSet(false, true)
        then
          merge(seen)

  // Sets that don't merge aren't tried again
  private def merge(seen: Long): Unit =
    if room.admits(this, seen) then
      room.publish(this, DeleteKeySet.merged(sets))
    else
      rows.set(0L)
      building.set(false)

  private def drop(): Unit =
    merged = None
    rows.set(0L)
    building.set(false)

end MergingKeySet

object MergingKeySet:
  // Merging a key costs about as much as this many lookups
  private val LookupsPerMergedKey = 4L

  /** Bounds how many merged sets a table holds, to those that rows are looked up in most */
  class Room(max: Int = 8):
    private var held = Vector.empty[MergingKeySet]

    private[MergingKeySet] def admits(s: MergingKeySet, seen: Long): Boolean = synchronized {
      if held.size < max then
        held :+= s
        true
      else
        val least = held.minBy(_.rows.get)
        val fits  = least.rows.get < seen
        // Those of table versions no longer read make room in time
        held.foreach(h => h.rows.set(h.rows.get / 2))
        if fits then
          least.drop()
          held = held.filterNot(_ eq least) :+ s
        fits
    }

    // Unless `s` lost its place while it merged. A set that doesn't merge gives its place back
    private[MergingKeySet] def publish(s: MergingKeySet, merged: Option[DeleteKeySet]): Unit =
      synchronized {
        if held.exists(_ eq s) then
          s.merged = merged
          if merged.isEmpty then
            held = held.filterNot(_ eq s)
      }

end MergingKeySet

/** Keys of any type: one value per key column for a single key column, else a list of the values */
class BoxedKeys(keys: java.util.HashSet[Any]) extends DeleteKeySet:
  def size: Int = keys.size

  def mark(vecs: Array[Vec], out: Array[Boolean]): Unit =
    var i = 0
    while i < out.length do
      if !out(i) then
        val k = BoxedKeys.keyOf(vecs, i)
        if k != null && keys.contains(k) then
          out(i) = true
      i += 1

object BoxedKeys:
  def of(batches: Seq[Batch]): BoxedKeys =
    val set = java.util.HashSet[Any]()
    batches.foreach { b =>
      val vecs = b.columns
      var i    = 0
      while i < b.size do
        val k = keyOf(vecs, i)
        if k != null then
          set.add(k)
        i += 1
    }
    BoxedKeys(set)

  // The key of row `i` of `vecs`, or null when one of its values is null
  private def keyOf(vecs: Array[Vec], i: Int): Any =
    if vecs.length == 1 then
      // The two zeros are equal, but not as boxed numbers
      ZSet.valueKey(vecs(0).get(i)) match
        case d: Double if d == 0.0 =>
          0.0
        case v =>
          v
    else
      val vs = vecs.map(v => ZSet.valueKey(v.get(i)))
      if vs.contains(null) then
        null
      else
        vs.toList

end BoxedKeys

/**
  * Keys of integer, date, timestamp, and Long-backed decimal columns, each as one Long: its
  * position in the box of the columns' ranges `[mins(c), mins(c) + widths(c))`, or the value itself
  * for a single column without `mins`. They are a bitmap of the box when that is no larger than a
  * hash table of the keys, else an open-addressing table with [[PackedKeys.Absent]] in its empty
  * slots
  */
class PackedKeys private (
    mins: Array[Long],
    widths: Array[Long],
    bitmap: Array[Long],
    table: Array[Long],
    val size: Int
) extends DeleteKeySet:
  import PackedKeys.*

  /** Whether the keys are a bitmap (for tests) */
  def isBitmap: Boolean = bitmap != null

  def mark(vecs: Array[Vec], out: Array[Boolean]): Unit =
    val codes = codesOf(vecs, out.length, mins, widths)
    var i     = 0
    if bitmap != null then
      while i < codes.length do
        val k = codes(i)
        if k != Absent && (bitmap((k >>> 6).toInt) & (1L << k)) != 0 then
          out(i) = true
        i += 1
    else
      while i < codes.length do
        val k = codes(i)
        if k != Absent && table(slotOf(table, k)) == k then
          out(i) = true
        i += 1

  /** The keys, as columns of longs */
  private[lstore] def keys: Batch =
    val cols =
      Array.fill(
        if mins == null then
          1
        else
          mins.length
      )(new Array[Long](size))
    var n               = 0
    def add(code: Long) =
      if mins == null then
        cols(0)(n) = code
      else
        var rest = code
        var c    = mins.length - 1
        while c >= 0 do
          cols(c)(n) = mins(c) + rest % widths(c)
          rest /= widths(c)
          c -= 1
      n += 1
    if bitmap != null then
      var w = 0
      while w < bitmap.length do
        var bits = bitmap(w)
        while bits != 0 do
          add((w.toLong << 6) + java.lang.Long.numberOfTrailingZeros(bits))
          bits &= bits - 1
        w += 1
    else
      var i = 0
      while i < table.length do
        if table(i) != Absent then
          add(table(i))
        i += 1
    Batch(cols.map(LongVec(PType.Int64, _, null)), size)

  end keys

end PackedKeys

object PackedKeys:
  // No key is this value, so that it can mark empty slots and rows with a null
  private val Absent = Long.MinValue
  // The codes of a box stay under this
  private val MaxBox = 1L << 62

  /** The keys in `batches`, or None when they don't pack */
  def of(batches: Seq[Batch]): Option[PackedKeys] =
    val cols = batches.map(_.columns)
    if !cols.forall(_.forall(isLongs)) then
      None
    else
      val ranges =
        cols.headOption.fold(0)(_.length) match
          case 0 =>
            Nil
          case n =>
            (0 until n).flatMap(c => rangeOf(cols.map(_(c))))
      if ranges.isEmpty || ranges.size < cols.head.length then
        None // No key without a null
      else
        // Negative when the difference overflows
        val widths = ranges.map((lo, hi) => hi - lo + 1).toArray
        val box    =
          widths.foldLeft(1L)((b, w) =>
            if b < 0 || w <= 0 || w > MaxBox / b then
              -1L
            else
              b * w
          )
        if box > 0 then
          Some(build(batches, ranges.map(_._1).toArray, widths, box))
        else if ranges.size == 1 && ranges.head._1 != Absent then
          Some(build(batches, null, null, Long.MaxValue))
        else
          None

  end of

  private def build(
      batches: Seq[Batch],
      mins: Array[Long],
      widths: Array[Long],
      box: Long
  ): PackedKeys =
    val codes = batches.map(b => codesOf(b.columns, b.size, mins, widths))
    val rows  = codes.map(_.length.toLong).sum
    var slots = 16
    while slots < 2 * rows && slots < (1 << 30) do
      slots *= 2
    var size = 0
    if box / 64 < slots then
      val bits = new Array[Long]((box / 64 + 1).toInt)
      codes.foreach(
        _.foreach { k =>
          if k != Absent then
            val w = (k >>> 6).toInt
            if (bits(w) & (1L << k)) == 0 then
              bits(w) |= 1L << k
              size += 1
        }
      )
      PackedKeys(mins, widths, bits, null, size)
    else
      val table = Array.fill(slots)(Absent)
      codes.foreach(
        _.foreach { k =>
          if k != Absent then
            val s = slotOf(table, k)
            if table(s) == Absent then
              table(s) = k
              size += 1
        }
      )
      PackedKeys(mins, widths, null, table, size)

  end build

  /** The slot of `k`, or the empty one where it would go */
  private def slotOf(table: Array[Long], k: Long): Int =
    val mask = table.length - 1
    var s    = RowKeyFilter.mix(k).toInt & mask
    while table(s) != k && table(s) != Absent do
      s = (s + 1) & mask
    s

  private def isLongs(v: Vec): Boolean =
    v match
      // Wider decimals are Long-backed only in batches where each value fits
      case l: LongVec =>
        l.ptype match
          case PType.Decimal(p, _) =>
            p <= 18
          case _ =>
            true
      case _: IntVec =>
        true
      case _ =>
        false

  // The [min, max] of the non-null values
  private def rangeOf(vecs: Seq[Vec]): Option[(Long, Long)] =
    var (lo, hi, any) = (Long.MaxValue, Long.MinValue, false)
    vecs.foreach { v =>
      eachLong(v, v.size) { (i, x) =>
        any = true
        lo = math.min(lo, x)
        hi = math.max(hi, x)
      }
    }
    Option.when(any)((lo, hi))

  private inline def eachLong(v: Vec, n: Int)(inline f: (Int, Long) => Unit): Unit =
    eachRow(v, n)(f, _ => ())

  // `f` for each value of `v`, and `ifNull` for each null
  private inline def eachRow(v: Vec, n: Int)(
      inline f: (Int, Long) => Unit,
      inline ifNull: Int => Unit
  ): Unit =
    val nulls = v.nulls
    var i     = 0
    v match
      case l: LongVec =>
        val values = l.values
        while i < n do
          if nulls == null || !nulls(i) then
            f(i, values(i))
          else
            ifNull(i)
          i += 1
      case t: IntVec =>
        val values = t.values
        while i < n do
          if nulls == null || !nulls(i) then
            f(i, values(i).toLong)
          else
            ifNull(i)
          i += 1
      case other =>
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(s"A key column of type ${other.ptype} can't be compared with integer keys")

  // Each row's code, or Absent for a row with a null or with a value outside the box
  private def codesOf(
      vecs: Array[Vec],
      n: Int,
      mins: Array[Long],
      widths: Array[Long]
  ): Array[Long] =
    val codes = new Array[Long](n)
    if mins == null then
      eachRow(vecs(0), n)((i, x) => codes(i) = x, i => codes(i) = Absent)
    else
      var c = 0
      while c < vecs.length do
        val min   = mins(c)
        val width = widths(c)
        eachRow(vecs(c), n)(
          (i, x) =>
            // Negative or past the width also when the difference overflows
            val d      = x - min
            val before = codes(i)
            codes(i) =
              if before == Absent || d < 0 || d >= width then
                Absent
              else
                before * width + d
          ,
          i => codes(i) = Absent
        )
        c += 1
    codes

  end codesOf

end PackedKeys
