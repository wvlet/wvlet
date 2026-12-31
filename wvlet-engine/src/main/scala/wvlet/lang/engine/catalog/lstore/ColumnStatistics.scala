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

import wvlet.lang.engine.expr.CompiledBytes
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LogValue
import wvlet.lang.lstore.LogValue.*
import wvlet.uni.cloud.parquet.ParquetFilter

import java.math.BigDecimal as JBigDecimal
import java.math.RoundingMode
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.time.LocalDate

/**
  * The column statistics an L-Store catalog keeps per data file, and the column ranges a scan
  * filter implies, both in one encoding: integers, dates (epoch days), timestamps (micros), and
  * decimals of up to 18 digits (unscaled) as longs; doubles; strings; booleans. Pruning by them is
  * [[CatalogSemantics.mayMatch]], proved never to drop a file holding a matching row
  * (formal/WvletFormal/LogCatalog/Pruning.lean) as long as the bounds hold for every value.
  */
object ColumnStatistics:

  /** Strings keep at most this many UTF-16 units; a longer max is rounded up */
  val MaxStringLength = 64

  /**
    * Statistics of each column of `schema` over `batches`, for the columns `columnIds` names. A
    * column of another type, a double column holding NaN, and a decimal too wide for a long get
    * none, so that every file can match on them
    */
  def of(
      schema: Schema,
      columnIds: IndexedSeq[Option[Int]],
      batches: Seq[Batch]
  ): Seq[ColumnStats] =
    val c = Collector(schema, columnIds)
    batches.foreach(c.add)
    c.result

  /** Collects the statistics that [[of]] gives, from one batch at a time */
  class Collector(schema: Schema, columnIds: IndexedSeq[Option[Int]]):
    private val columns = schema
      .fields
      .indices
      .flatMap(i => columnIds(i).map(id => i -> ColumnCollector(id, schema(i).ptype)))

    def add(b: Batch): Unit      = columns.foreach((i, c) => c.add(b.column(i)))
    def result: Seq[ColumnStats] = columns.flatMap(_._2.result)

  private class ColumnCollector(id: Int, ptype: PType):
    private var nulls  = 0L
    private var usable = supported(ptype)
    // Integers and doubles are tracked unboxed; strings and booleans as values
    private var longs   = false
    private var lMin    = Long.MaxValue
    private var lMax    = Long.MinValue
    private var doubles = false
    private var dMin    = Double.PositiveInfinity
    private var dMax    = Double.NegativeInfinity
    private var lo: Any = null
    private var hi: Any = null

    private def addLong(x: Long): Unit =
      longs = true
      if x < lMin then
        lMin = x
      if x > lMax then
        lMax = x

    private def addValue(v: Any): Unit =
      if lo == null || less(v, lo) then
        lo = v
      if hi == null || less(hi, v) then
        hi = v

    // `lo` and `hi` of a string column
    private var loText: Bound = null
    private var hiText: Bound = null

    private def addString(s: String): Unit =
      if lo == null then
        loText = Bound(stored(s))
        hiText = loText
        lo = loText.text
        hi = lo
      else
        if loText.order(s) < 0 then
          loText = Bound(stored(s))
          lo = loText.text
        if hiText.order(s) > 0 then
          hiText = Bound(stored(s))
          hi = hiText.text

    def add(v: Vec): Unit =
      var i = 0
      while usable && i < v.size do
        if v.isNull(i) then
          nulls += 1
        else
          v match
            case l: LongVec =>
              addLong(l.values(i))
            case n: IntVec =>
              addLong(n.values(i).toLong)
            case d: DoubleVec =>
              val x = d.values(i)
              if x.isNaN then
                usable = false
              else
                doubles = true
                if x < dMin then
                  dMin = x
                if x > dMax then
                  dMax = x
            case _: ObjVec =>
              usable = false
            case other =>
              other.get(i) match
                case s: String =>
                  addString(s)
                case b: Boolean =>
                  addValue(b)
                case _ =>
                  usable = false
        i += 1
      end while

    end add

    def result: Option[ColumnStats] =
      if longs then
        addValue(lMin)
        addValue(lMax)
      if doubles then
        addValue(dMin)
        addValue(dMax)
      Option.when(usable)(ColumnStats(id, minValue(lo), maxValue(hi), nulls))

  end ColumnCollector

  // The string that a file and the log hold for `s`: UTF-8 has no form for half a surrogate pair, so
  // it becomes another character, which sorts elsewhere
  private def stored(s: String): String =
    if CompiledBytes.validText(s) then
      s
    else
      String(s.getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8)

  // A stored string that others are compared with
  private class Bound(val text: String):
    private val isLow = !text.exists(_ >= 0x4000)

    /**
      * How `stored(s)` compares with this. A difference to half a pair in `s`, 0xd800 or more, is
      * large when all units here are below 0x4000, so any other result of `compareTo` holds
      */
    def order(s: String): Int =
      val c = s.compareTo(text)
      if isLow && c < 0xd800 - 0x4000 then
        c
      else
        storedOrder(s, text)

  // How `stored(s)` compares with `x`, a stored string, without a look at all of `s`: the units up to
  // the first difference decide, and only half a pair at or right before it is stored as another one
  private def storedOrder(s: String, x: String): Int =
    val n = math.min(s.length, x.length)
    var i = 0
    while i < n && s.charAt(i) == x.charAt(i) do
      i += 1
    if (i < s.length && Character.isSurrogate(s.charAt(i))) ||
      (i > 0 && Character.isSurrogate(s.charAt(i - 1)))
    then
      stored(s).compareTo(x)
    else if i < n then
      s.charAt(i) - x.charAt(i)
    else
      s.length - x.length

  private def supported(t: PType): Boolean =
    t match
      case PType.Int32 | PType.Int64 | PType.Date | PType.Timestamp | PType.TimestampTz | PType
            .Float64 | PType.Str | PType.Bool =>
        true
      case d: PType.Decimal =>
        d.precision <= 18
      case _ =>
        false

  private def less(a: Any, b: Any): Boolean =
    (a, b) match
      case (x: Long, y: Long) =>
        x < y
      case (x: Double, y: Double) =>
        x < y
      case (x: Boolean, y: Boolean) =>
        !x && y
      case _ =>
        false

  private def value(v: Any): LogValue =
    v match
      case null =>
        NullValue
      case x: Long =>
        LongValue(x)
      case x: Double =>
        DoubleValue(x)
      case x: Boolean =>
        BoolValue(x)
      case x: String =>
        StringValue(x)
      case _ =>
        NullValue

  private def minValue(v: Any): LogValue =
    v match
      case s: String =>
        StringValue(truncated(s))
      case other =>
        value(other)

  // A truncated prefix sorts at or above every string that starts with it once its last unit is
  // incremented; unknown when that unit can't be incremented to a valid string
  private def maxValue(v: Any): LogValue =
    v match
      case s: String if s.length > MaxStringLength =>
        val prefix = truncated(s)
        val last   = prefix.charAt(prefix.length - 1)
        if last == Char.MaxValue || Character.isSurrogate(last) ||
          Character.isSurrogate((last + 1).toChar)
        then
          NullValue
        else
          StringValue(prefix.dropRight(1) + (last + 1).toChar)
      case other =>
        value(other)

  // At most MaxStringLength units, without splitting a surrogate pair
  private def truncated(s: String): String =
    if s.length <= MaxStringLength then
      s
    else if Character.isHighSurrogate(s.charAt(MaxStringLength - 1)) then
      s.substring(0, MaxStringLength - 1)
    else
      s.substring(0, MaxStringLength)

  /**
    * The column ranges that `filter` implies: every row the filter keeps is in all of them. A part
    * that doesn't translate is left out, which only keeps more files. `column(name)` is the catalog
    * id and type of a column, None for a column the catalog doesn't know
    */
  def ranges(filter: ParquetFilter, column: String => Option[(Int, PType)]): Seq[ColumnRange] =
    filter match
      case ParquetFilter.And(a, b) =>
        ranges(a, column) ++ ranges(b, column)
      case ParquetFilter.Or(a, b) =>
        (hull(ranges(a, column)), hull(ranges(b, column))) match
          case (Some(x), Some(y)) if x.columnId == y.columnId =>
            Seq(ColumnRange(x.columnId, lower(x.lo, y.lo), upper(x.hi, y.hi)))
          case _ =>
            Nil
      case ParquetFilter.IsNotNull(c) =>
        column(c).map((id, _) => ColumnRange(id, NullValue, NullValue)).toSeq
      case ParquetFilter.Compare(c, op, k) =>
        column(c)
          .flatMap { (id, t) =>
            (bound(k, t, up = false), bound(k, t, up = true)) match
              case (Some(lo), Some(hi)) =>
                Some(
                  op match
                    case ParquetFilter.Op.Eq =>
                      ColumnRange(id, lo, hi)
                    case ParquetFilter.Op.Lt | ParquetFilter.Op.LtEq =>
                      ColumnRange(id, NullValue, hi)
                    case _ =>
                      ColumnRange(id, lo, NullValue)
                )
              case _ =>
                None
          }
          .toSeq
      case ParquetFilter.In(c, set) =>
        // An integer set, of engine values: epoch days for a date, micros for a timestamp
        column(c)
          .collect {
            case (
                  id,
                  PType.Int32 | PType.Int64 | PType.Date | PType.Timestamp | PType.TimestampTz
                ) =>
              ColumnRange(id, LongValue(set.min), LongValue(set.max))
          }
          .toSeq
      case _ =>
        Nil

  // Ranges on one column as their intersection; None for no ranges or ranges on several columns
  private def hull(rs: Seq[ColumnRange]): Option[ColumnRange] = rs
    .headOption
    .filter(h => rs.forall(_.columnId == h.columnId))
    .map(h =>
      ColumnRange(h.columnId, rs.map(_.lo).reduce(tighterLo), rs.map(_.hi).reduce(tighterHi))
    )

  private def tighterLo(a: LogValue, b: LogValue): LogValue =
    if a == NullValue then
      b
    else if b == NullValue then
      a
    else if CatalogSemantics.below(a, b) then
      b
    else
      a

  private def tighterHi(a: LogValue, b: LogValue): LogValue =
    if a == NullValue then
      b
    else if b == NullValue then
      a
    else if CatalogSemantics.below(a, b) then
      a
    else
      b

  // The smaller of two lower bounds; an open side stays open
  private def lower(a: LogValue, b: LogValue): LogValue =
    if a == NullValue || b == NullValue then
      NullValue
    else if CatalogSemantics.below(b, a) then
      b
    else
      a

  private def upper(a: LogValue, b: LogValue): LogValue =
    if a == NullValue || b == NullValue then
      NullValue
    else if CatalogSemantics.below(a, b) then
      b
    else
      a

  /**
    * A filter constant as a bound of a column of type `t`, rounded down for a lower bound and up
    * for an upper one when the encoding is coarser than the constant
    */
  private def bound(k: Any, t: PType, up: Boolean): Option[LogValue] =
    (k, t) match
      case (
            x: Long,
            PType.Int32 | PType.Int64 | PType.Date | PType.Timestamp | PType.TimestampTz
          ) =>
        Some(LongValue(x))
      case (x: Int, PType.Int32 | PType.Int64 | PType.Date) =>
        Some(LongValue(x.toLong))
      case (d: LocalDate, PType.Date) =>
        Some(LongValue(d.toEpochDay))
      case (i: Instant, PType.Timestamp | PType.TimestampTz) =>
        val micros = Math.addExact(
          Math.multiplyExact(i.getEpochSecond, 1000000L),
          (i.getNano / 1000).toLong
        )
        Some(
          LongValue(
            if up && i.getNano % 1000 != 0 then
              micros + 1
            else
              micros
          )
        )
      case (x: Double, PType.Float64) if !x.isNaN =>
        Some(DoubleValue(x))
      case (x: Boolean, PType.Bool) =>
        Some(BoolValue(x))
      case (s: String, PType.Str) =>
        Some(StringValue(s))
      case (d: JBigDecimal, PType.Decimal(p, scale)) if p <= 18 =>
        val unscaled =
          d.setScale(
              scale,
              if up then
                RoundingMode.CEILING
              else
                RoundingMode.FLOOR
            )
            .unscaledValue
        Option.when(unscaled.bitLength < 64)(LongValue(unscaled.longValue))
      case _ =>
        None

end ColumnStatistics
