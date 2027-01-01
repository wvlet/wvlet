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
import wvlet.lang.engine.vector.*

import scala.collection.immutable.NumericRange

/**
  * DuckDB's `range` and, with `inclusive`, `generate_series`: a list of integers up to a stop, or
  * of timestamps that step by an interval. A list of a fixed step is computed as it is read, so a
  * long one takes no memory
  */
class SeriesFunction(name: String, inclusive: Boolean) extends (Seq[VExpr] => VExpr):

  def apply(args: Seq[VExpr]): VExpr =
    args.map(_.ptype) match
      case Seq(PType.TimestampTz, _*) if !args.exists(_.ptype == PType.Null) =>
        // Its days and months depend on the time zone
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"${name} of TIMESTAMP WITH TIME ZONE values is not supported in the engine"
          )
      case Seq(t, _*) if t == PType.Date || t.isTimestamp =>
        timestamps(
          if t == PType.TimestampTz then
            t
          else
            // As DuckDB, a range of dates is one of timestamps
            PType.Timestamp
          ,
          args
        )
      // Text counts as a number only when written as a literal, as in DuckDB
      case types
          if types.forall(isLongLike) && !args.exists(a => a.ptype == PType.Str && !a.isConstant) =>
        RowFn(name, args.map(ScalarFunctions.toLong), PType.ListT(PType.Int64), longs)
      case types =>
        noFunction(types)

  private def noFunction(types: Seq[PType]): Nothing =
    throw StatusCode
      .INVALID_ARGUMENT
      .newException(
        s"${name}(${types
            .map(_.name)
            .mkString(", ")}) needs integers, or two timestamps and an interval"
      )

  private def isLongLike(t: PType): Boolean =
    t.isIntegral || t == PType.Str || t == PType.Null || t == PType.AnyT

  private def longs(a: Array[Any]): Any =
    val n     = a.map(_.asInstanceOf[Long])
    val start =
      if n.length == 1 then
        0L
      else
        n(0)
    val stop =
      if n.length == 1 then
        n(0)
      else
        n(1)
    val step =
      if n.length == 3 then
        n(2)
      else
        1L
    series(start, stop, step)

  private def series(start: Long, stop: Long, step: Long): IndexedSeq[Any] =
    if step == 0 then
      throw StatusCode.INVALID_ARGUMENT.newException(s"${name} step must not be 0")
    val size = (BigInt(stop) - start) / step
    if size >= Int.MaxValue then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"${name}(${start}, ${stop}, ${step}) has more than ${Int.MaxValue} values")
    if inclusive then
      NumericRange.inclusive(start, stop, step)
    else
      NumericRange(start, stop, step)

  private def timestamps(t: PType, args: Seq[VExpr]): VExpr =
    def isTime(p: PType) = p == PType.Date || p.isTimestamp || p == PType.Str || p == PType.Null
    args.map(_.ptype) match
      case Seq(_, stop, PType.IntervalT | PType.Null) if isTime(stop) =>
        val casted = args
          .take(2)
          .map(a =>
            if a.ptype == t then
              a
            else
              CastExpr(a, t)
          )
        RowFn(
          name,
          casted :+ args(2),
          PType.ListT(t),
          a => steps(a(0).asInstanceOf[Long], a(1).asInstanceOf[Long], a(2).asInstanceOf[Interval])
        )
      case types =>
        noFunction(types)

  private def steps(start: Long, stop: Long, by: Interval): Any =
    if ValueOps.isInfinite(start) || ValueOps.isInfinite(stop) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"${name} with infinite bounds is not supported")
    val signs = Seq(by.months.sign, by.days.sign, by.micros.sign.toInt).filter(_ != 0).distinct
    if signs.isEmpty then
      throw StatusCode.INVALID_ARGUMENT.newException(s"${name} step must not be 0")
    if signs.size > 1 then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"${name} by an interval of mixed signs is not supported: ${by}")
    if by.months == 0 then
      val micros = Math.addExact(
        Math.multiplyExact(by.days.toLong, Interval.MicrosPerDay),
        by.micros
      )
      series(start, stop, micros)
    else
      // Each value adds the interval to the one before it: Jan 31, Feb 29, Mar 29
      val forward = signs.head > 0
      val b       = Vector.newBuilder[Any]
      var x       = start
      while (
          if forward then
            x < stop
          else
            x > stop
        ) || (inclusive && x == stop)
      do
        b += x
        x = ValueOps.addDaysAndMicros(
          ValueOps.addMonthsToTimestamp(x, by.months),
          by.days,
          by.micros
        )
      b.result()

  end steps

end SeriesFunction
