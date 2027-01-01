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
package wvlet.lang.engine.expr

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.plan.TypeCasts
import wvlet.lang.engine.vector.*

import scala.collection.immutable.ListMap

/**
  * The registry of the row functions that the binder and the planner's passes make outside
  * [[ScalarFunctions]]: each entry makes a function of its parameters, which are plain values
  * (strings, numbers, booleans, types, intervals, and sequences of them), so that a [[FnRef.Named]]
  * holding them makes the same function in another process. Lambda entries ([[LambdaFns]]) also
  * take the bound lambda body as a [[VExpr]]
  */
object RowFns:
  private type Entry = Seq[Any] => (Array[Any] => Any)

  /**
    * A row function named `name` over `args`, whose function the entry `entry` makes of `params`
    */
  def apply(name: String, args: Seq[VExpr], ptype: PType, nullSafe: Boolean = false)(
      entry: String,
      params: Any*
  ): RowFn =
    val ps = params.toList
    RowFn(name, args, ptype, resolve(entry, ps), nullSafe, FnRef.Named(entry, ps))

  /** The function the entry `entry` makes of `params` */
  def resolve(entry: String, params: Seq[Any]): Array[Any] => Any =
    entries.get(entry) match
      case Some(make) =>
        make(params)
      case None =>
        throw StatusCode.NOT_IMPLEMENTED.newException(s"Unknown row function entry: ${entry}")

  /** The names of the entries */
  def entryNames: Set[String] = entries.keySet

  private def str(p: Any): String        = p.asInstanceOf[String]
  private def bool(p: Any): Boolean      = p.asInstanceOf[Boolean]
  private def ptype(p: Any): PType       = p.asInstanceOf[PType]
  private def seq[A](p: Any): Seq[A]     = p.asInstanceOf[Seq[A]]
  private def interval(p: Any): Interval = p.asInstanceOf[Interval]

  /** Micros of a date, timestamp, or timestamp string value */
  private def timestampMicros(t: PType, v: Any): Long =
    t match
      case PType.Date =>
        ValueOps.dateToTimestamp(v.asInstanceOf[Int])
      case PType.Str =>
        ValueOps.parseFiniteTimestamp(v.asInstanceOf[String])
      case _ =>
        ValueOps.toLong(v)

  /**
    * The list `v` with each element cast to `to` (through `range` for a narrow integer type), down
    * `levels` nested lists; text (JSON too) fails, and a VARIANT value is kept
    */
  private def castList(
      v: Any,
      levels: List[Int],
      from: PType,
      to: PType,
      range: Option[TypeCasts.IntegerRange],
      tryCast: Boolean
  ): Any =
    v match
      case s: Seq[?] =>
        s.map { x =>
            if x == null then
              null
            else if levels.tail.nonEmpty then
              castList(x, levels.tail, from, to, range, tryCast)
            else
              val f =
                if from == PType.AnyT then
                  valueType(x)
                else
                  from
              if from == PType.AnyT &&
                (f == PType.Int32 || f == PType.Int64) && NestedCasts.readsTime(to)
              then
                // A DATE, TIME, or TIMESTAMP element is held as an Int or Long: don't guess which
                throw StatusCode
                  .NOT_IMPLEMENTED
                  .newException(
                    s"A cast of a list of unknown element type to ${to
                        .name}[] is not supported by the wvlet engine yet"
                  )
              try
                range.fold(NestedCasts.castScalar(x, f, to))(_.cast(x, f, tryCast))
              catch
                case e: Exception if tryCast =>
                  null
          }
          .toList
      case _: String =>
        // Reading a list from its text isn't supported: fail rather than keep the text
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException("A cast of text to a list type is not supported by the wvlet engine yet")
      case other =>
        other

  /** The type of an element value of a list */
  private[engine] def valueType(v: Any): PType =
    v match
      case _: Boolean =>
        PType.Bool
      case _: Int =>
        PType.Int32
      case _: Long =>
        PType.Int64
      case _: Double =>
        PType.Float64
      case _: String =>
        PType.Str
      case d: java.math.BigDecimal =>
        PType.decimal(math.max(d.precision, d.scale).max(1).min(38), math.max(0, d.scale).min(38))
      case _ =>
        PType.AnyT

  private def toMicros(t: PType, v: Any): Long =
    t match
      case PType.Date =>
        ValueOps.dateToTimestamp(v.asInstanceOf[Int])
      case _ =>
        v.asInstanceOf[Long]

  /** Add an interval to a timestamp's microseconds. An infinite timestamp stays infinite */
  private def addToTimestamp(micros: Long, iv: Interval): Long =
    if ValueOps.isInfinite(micros) then
      micros
    else
      ValueOps.addDaysAndMicros(
        ValueOps.addMonthsToTimestamp(micros, iv.months),
        iv.days,
        iv.micros
      )

  /** The concatenation of values of `types`, with NULL as an empty string */
  private def concatStrings(types: Array[PType]): Array[Any] => Any =
    a =>
      val sb = StringBuilder()
      var i  = 0
      while i < a.length do
        val x = a(i)
        if x != null then
          sb.append(ValueOps.toStr(x, types(i)))
        i += 1
      sb.toString

  /** The error of a field or function `name` that a value of type `typeName` doesn't have */
  private[engine] def fieldError(name: String, typeName: String): Exception = StatusCode
    .INVALID_ARGUMENT
    .newException(
      s"Unknown field or function '${name}' for a value of type ${typeName}. If it is a function, check its name, arguments, and the type of the value"
    )

  private def tupleIn(
      key: String,
      negate: Boolean,
      subqueryRows: Seq[IndexedSeq[Any]]
  ): Array[Any] => Any =
    // NaN equals NaN, as in joins and groups
    val rows            = subqueryRows.map(_.map(Doubles.boxedKey))
    val (full, partial) = rows.partition(_.forall(_ != null))
    val exact           = full.toSet
    val withNull        = partial.distinct
    KeyedFn.ofSubquery(key) { a =>
      val t       = a.iterator.map(Doubles.boxedKey).toIndexedSeq
      val isFull  = t.forall(_ != null)
      val in: Any =
        if isFull && exact.contains(t) then
          true
        else
          // NULL when some row could match except for NULLs
          val candidates =
            if isFull then
              withNull
            else
              rows
          val unknown = candidates.exists(r =>
            r.indices.forall(i => r(i) == null || t(i) == null || r(i) == t(i))
          )
          if unknown then
            null
          else
            false
      in match
        case b: Boolean if negate =>
          !b
        case other =>
          other
    }

  end tupleIn

  private def extract(field: String, t: PType, year: Boolean): Array[Any] => Any =
    val f: Array[Any] => Any =
      a =>
        ScalarFunctions
          .build(field, Seq(Materialized(Vec.constant(t, a(0), 1))))
          .get
          .eval(Batch.ofRows(1))
          .get(0)
    if year then
      DateBucket.ofPart("year")(f)
    else
      f

  /**
    * The value of a correlated scalar subquery without an aggregate call (args: the row count of
    * the outer row's group, NULL when unmatched, and the value), which SQL rejects for several rows
    */
  private val singleRow: Array[Any] => Any =
    x =>
      if x(0) != null && ValueOps.toLong(x(0)) > 1 then
        throw severalRows()
      x(1)

  /** The error of a scalar subquery that returns several rows */
  def severalRows(): Exception = StatusCode
    .INVALID_ARGUMENT
    .newException("A scalar subquery returned more than one row")

  private val entries: Map[String, Entry] = Map(
    "single_row" -> (_ => singleRow),
    "grouping"   -> { p =>
      val bits = seq[Int](p(0))
      KeyedFn(bits*) { v =>
        val mask = v(0).asInstanceOf[Long]
        bits.foldLeft(0L)((acc, k) => (acc << 1) | ((mask >> k) & 1L))
      }
    },
    "integer_range_cast" -> { p =>
      val r       = TypeCasts.rangeNamed(str(p(0)))
      val from    = ptype(p(1))
      val tryCast = bool(p(2))
      if bool(p(3)) then
        IntegerRangeKernel(r, from, tryCast)
      else
        args => r.cast(args(0), from, tryCast)
    },
    "timestamp_unit_cast" -> { p =>
      val u       = TypeCasts.timestampUnitNamed(str(p(0)))
      val from    = ptype(p(1))
      val tryCast = bool(p(2))
      args => u.cast(args(0), from, tryCast)
    },
    "interval_negate" -> (_ => a => a(0).asInstanceOf[Interval].negate),
    // Text to JSON: the text, once it parses
    "json_cast" -> { p =>
      val tryCast = bool(p(0))
      a => JsonPath.validated(str(a(0)), tryCast)
    },
    // Each text element of a list, at any depth, to JSON once it parses, and a binary one as text
    "json_list_cast" -> { p =>
      val tryCast            = bool(p(0))
      def check(v: Any): Any =
        v match
          case null =>
            null
          case s: Seq[?] =>
            s.map(check)
          case b: Blob =>
            JsonText.of(b, PType.BinaryT)
          case x =>
            JsonPath.validated(str(x), tryCast)
      a => check(a(0))
    },
    "concat_strings" -> (p => concatStrings(seq[PType](p(0)).toArray)),
    "to_list"        -> (_ => x => x.toList),
    // A FLOAT (REAL) value: the double rounded to 32 bits, as stored in double vectors
    "float32" -> (
      _ =>
        x =>
          val d = x(0).asInstanceOf[Number].doubleValue
          val f = d.toFloat
          // Past the FLOAT range fails, as in DuckDB; infinities and NaN stay
          if f.isInfinite && !d.isInfinite then
            throw ArithmeticException(s"${d} is out of the range of FLOAT")
          f.toDouble
    ),
    // The text of a FLOAT: the shortest digits of the 32-bit value, as DuckDB prints it
    "float32_text" -> (
      _ =>
        x =>
          ValueOps.toStr(
            java.lang.Double.parseDouble(x(0).asInstanceOf[Number].doubleValue.toFloat.toString)
          )
    ),
    "nested_json" -> (
      p =>
        val t = ptype(p(0))
        x =>
          x(0) match
            case v @ (
                  _: Seq[?] | _: scala.collection.Map[?, ?] | _: java.math.BigDecimal | _: Blob
                ) =>
              JsonText.of(v, t)
            case v =>
              ValueOps.toStr(v)
    ),
    // The micros of a date or timestamp, as a decimal (`exact`) or a double
    "temporal_micros" -> { p =>
      val t     = ptype(p(0))
      val exact = bool(p(1))
      x =>
        val micros = toMicros(t, x(0))
        if exact then
          java.math.BigDecimal.valueOf(micros)
        else
          micros
    },
    // The average of dates or timestamps: a decimal sum of micros over a count, truncated as in
    // DuckDB. The least and the greatest value tell whether an infinite one is among them, which
    // then is the average, or NULL with both
    "micros_timestamp" -> { p =>
      val t = ptype(p(0))
      x =>
        val least    = ValueOps.isInfiniteTime(t, x(2)) && ValueOps.toLong(x(2)) < 0
        val greatest = ValueOps.isInfiniteTime(t, x(3)) && ValueOps.toLong(x(3)) > 0
        if least && greatest then
          null
        else if least then
          -Long.MaxValue
        else if greatest then
          Long.MaxValue
        else
          ValueOps
            .toBigDecimal(x(0))
            .divide(
              java.math.BigDecimal.valueOf(ValueOps.toLong(x(1))),
              java.math.RoundingMode.DOWN
            )
            .longValueExact()
    },
    // The i-th code point of a text, from the end when negative; '' at 0 or past the ends
    "string_at" -> { _ => x =>
      CollectionArguments.charAt(x(0).asInstanceOf[String], x(1).asInstanceOf[Long])
    },
    "list_cast" -> { p =>
      val levels  = seq[Long](p(0)).map(_.toInt).toList
      val from    = ptype(p(1))
      val to      = ptype(p(2))
      val range   = Option(str(p(3))).filter(_.nonEmpty).map(TypeCasts.rangeNamed)
      val tryCast = bool(p(4))
      // From a VARIANT, a TRY_CAST is NULL when any element fails
      if p.size > 5 && bool(p(5)) && tryCast then
        x => NestedCasts.attempt(tryCast = true)(castList(x(0), levels, from, to, range, false))
      else
        x => castList(x(0), levels, from, to, range, tryCast)
    },
    "nested_cast" -> { p =>
      val shape   = NestedCasts.Shape.fromParam(p(0))
      val tryCast = bool(p(1))
      val whole   = bool(p(2))
      x => NestedCasts.cast(x(0), shape, tryCast, whole)
    },
    "element_at" -> { _ => x =>
      x(0) match
        case s: Seq[?] =>
          CollectionArguments.at(s, ValueOps.toLong(x(1)))
        case m: Map[?, ?] =>
          CollectionArguments.entry(m.asInstanceOf[Map[Any, Any]], x(1)).orNull
        case _ =>
          null
    },
    "struct" -> { p =>
      val names = seq[String](p(0))
      KeyedFn(names*)(x => ListMap.from(names.zip(x)))
    },
    "map" -> { p =>
      val n = p(0).asInstanceOf[Int]
      x =>
        CollectionArguments.checkKeys(x.take(n))
        ListMap.from((0 until n).map(i => x(i) -> x(n + i)))
    },
    "extract"  -> (p => extract(str(p(0)), ptype(p(1)), bool(p(2)))),
    "to_local" -> (_ => a => TimeZones.toLocal(a(0).asInstanceOf[Long], a(1).asInstanceOf[String])),
    "to_instant" ->
      (_ => a => TimeZones.toInstant(a(0).asInstanceOf[Long], a(1).asInstanceOf[String])),
    "struct_field" -> { p =>
      val name = str(p(0))
      a =>
        a(0) match
          case m: Map[?, ?] =>
            m.asInstanceOf[Map[Any, Any]].getOrElse(name, null)
          case null =>
            null
          case _: Seq[?] =>
            throw fieldError(name, "array")
          case other =>
            throw fieldError(name, other.getClass.getSimpleName)
    },
    "interval_add" -> { p =>
      val sub = bool(p(0))
      KeyedFn(sub) { a =>
        val x = a(0).asInstanceOf[Interval]
        val y = a(1).asInstanceOf[Interval]
        if sub then
          x.minus(y)
        else
          x.plus(y)
      }
    },
    "date_add_days" -> { p =>
      val sign = p(0).asInstanceOf[Int]
      KeyedFn(sign)(a =>
        ValueOps.addDays(a(0).asInstanceOf[Int], Math.multiplyExact(sign, ValueOps.toLong(a(1))))
      )
    },
    // DuckDB adds only an interval's time part to a TIME, wrapping around the day
    "time_add_interval" -> { p =>
      val sub = bool(p(0))
      KeyedFn(sub) { a =>
        val t      = a(0).asInstanceOf[Long]
        val micros = a(1).asInstanceOf[Interval].micros
        // DuckDB negates the interval to subtract it
        if sub && micros == Long.MinValue then
          throw StatusCode.INVALID_ARGUMENT.newException("Interval micros value out of range")
        val d = Math.floorMod(micros, ValueOps.MicrosPerDay)
        if sub then
          Math.floorMod(t - d, ValueOps.MicrosPerDay)
        else
          Math.floorMod(t + d, ValueOps.MicrosPerDay)
      }
    },
    "date_add_time" -> (
      _ =>
        a =>
          val midnight = ValueOps.dateToTimestamp(a(0).asInstanceOf[Int])
          if ValueOps.isInfinite(midnight) then
            midnight
          else
            ValueOps.addDaysAndMicros(midnight, 0L, a(1).asInstanceOf[Long])
    ),
    "date_diff_days" -> (_ => a => a(0).asInstanceOf[Int].toLong - a(1).asInstanceOf[Int]),
    "timestamp_diff" -> { p =>
      val lt = ptype(p(0))
      val rt = ptype(p(1))
      a =>
        if ValueOps.isInfiniteTime(lt, a(0)) || ValueOps.isInfiniteTime(rt, a(1)) then
          throw StatusCode.INVALID_ARGUMENT.newException("Cannot subtract infinite timestamps")
        Interval.difference(Math.subtractExact(toMicros(lt, a(0)), toMicros(rt, a(1))))
    },
    "interval_mul" ->
      (_ => a => Interval.times(a(0).asInstanceOf[Interval], a(1).asInstanceOf[Long])),
    "interval_mul_double" -> { p =>
      val divide = bool(p(0))
      KeyedFn(divide) { a =>
        val i = a(0).asInstanceOf[Interval]
        val d = a(1).asInstanceOf[Double]
        if divide then
          Interval.divide(i, d)
        else
          Interval.times(i, d)
      }
    },
    "add_interval" -> { p =>
      val iv = interval(p(0))
      KeyedFn(iv)(a => addToTimestamp(a(0).asInstanceOf[Long], iv))
    },
    "add_dynamic_interval" -> { p =>
      val negate = bool(p(0))
      KeyedFn(negate) { a =>
        val iv0 = a(1).asInstanceOf[Interval]
        val iv  =
          if negate then
            iv0.negate
          else
            iv0
        addToTimestamp(a(0).asInstanceOf[Long], iv)
      }
    },
    "like" -> { p =>
      val negate = bool(p(0))
      val escape = str(p(1)).headOption
      KeyedFn((negate, escape)) { a =>
        LikeMatcher.compile(ValueOps.toStr(a(1)), false, escape)(ValueOps.toStr(a(0))) != negate
      }
    },
    "date_sub" -> { p =>
      val part = str(p(0))
      val t1   = ptype(p(1))
      val t2   = ptype(p(2))
      KeyedFn(part)(
        ScalarFunctions.ofFinite(t1, t2)(a =>
          DateTimeFunctions.dateSub(part, timestampMicros(t1, a(0)), timestampMicros(t2, a(1)))
        )
      )
    },
    "date_add_unit" -> { p =>
      val unit = str(p(0))
      val t    = ptype(p(1))
      KeyedFn(unit)(a => ScalarFunctions.addInterval(t, a(1), unit, ValueOps.toLong(a(0))))
    },
    "constant" -> { p =>
      val v = p(0)
      _ => v
    },
    "interval_of" -> { p =>
      val unit = str(p(0))
      KeyedFn(unit)(a => Interval.of(unit, a(0).asInstanceOf[Double]))
    },
    "tuple_in"     -> (p => tupleIn(str(p(0)), bool(p(1)), seq[IndexedSeq[Any]](p(2)))),
    "interval_avg" -> { _ => a =>
      if a(1).asInstanceOf[Long] == 0L then
        null
      else
        Interval.average(a(0).asInstanceOf[Interval], a(1).asInstanceOf[Long])
    },
    "rendezvous_sample" -> (
      p =>
        DuckDBHash.sampleFn(
          p(0).asInstanceOf[Double],
          p(1).asInstanceOf[Long],
          seq[PType](p(2)).toIndexedSeq
        )
    ),
    "rendezvous_row_hash" ->
      (p => DuckDBHash.rowHashFn(p(0).asInstanceOf[Long], seq[PType](p(1)).toIndexedSeq)),
    "list_lambda"        -> LambdaFns.overList,
    "list_reduce_lambda" -> LambdaFns.reduce,
    "zip_with_lambda"    -> LambdaFns.zipWith
  )

end RowFns
