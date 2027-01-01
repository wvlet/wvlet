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

import wvlet.lang.engine.vector.*

import CompiledExpr.*

/**
  * Date parts of DATE and TIMESTAMP values in compiled expressions: the parts of `year`, `month`,
  * ..., `date_part`, and EXTRACT over a date or timestamp leaf, read from a long register as
  * [[ScalarFunctions.DatePartFn]] computes them
  */
object DateParts:
  final val Year         = 0
  final val Month        = 1
  final val Day          = 2
  final val Quarter      = 3
  final val Hour         = 4
  final val Minute       = 5
  final val Second       = 6
  final val Millisecond  = 7
  final val Microsecond  = 8
  final val DayOfWeek    = 9
  final val IsoDayOfWeek = 10
  final val DayOfYear    = 11
  final val Week         = 12

  /** The part of a name the kernels accept, or -1 */
  def partOf(name: String): Int =
    name.toLowerCase match
      case "year" | "years" | "y" =>
        Year
      case "month" | "months" | "mon" =>
        Month
      case "day" | "days" | "d" | "dayofmonth" =>
        Day
      case "quarter" =>
        Quarter
      case "hour" | "hours" | "h" =>
        Hour
      case "minute" | "minutes" | "m" =>
        Minute
      case "second" | "seconds" | "s" =>
        Second
      case "millisecond" | "milliseconds" | "ms" =>
        Millisecond
      case "microsecond" | "microseconds" | "us" =>
        Microsecond
      case "dow" | "dayofweek" =>
        DayOfWeek
      case "isodow" =>
        IsoDayOfWeek
      case "doy" | "dayofyear" =>
        DayOfYear
      case "week" | "weeks" | "w" | "weekofyear" =>
        Week
      case _ =>
        -1

  /** Whether values of type `t` load into long registers for their parts */
  def isTemporal(t: PType): Boolean =
    t == PType.Date || t == PType.Timestamp || t == PType.TimestampTz

  // EXTRACT fields bound as `extract_<field>`, which call the function of the field's name
  private val extractFields = Set(
    "year",
    "quarter",
    "month",
    "week",
    "day",
    "hour",
    "minute",
    "second"
  )

  /** The part `r` computes over its temporal argument, or -1 */
  def of(r: RowFn): Int =
    if r.nullSafe || r.ptype != PType.Int64 || r.args.size != 1 || !isTemporal(r.args.head.ptype) ||
      r.args.head.isInstanceOf[Const]
    then
      -1
    else
      val f =
        r.f match
          case b: DateBucket =>
            b.f
          case other =>
            other
      f match
        case p: ScalarFunctions.DatePartFn if p.t == r.args.head.ptype =>
          partOf(p.part)
        case _ if r.name.startsWith("extract_") =>
          val field = r.name.stripPrefix("extract_")
          if extractFields.contains(field) then
            partOf(field)
          else
            -1
        case _ =>
          -1

  /**
    * The part of each row's date (days) or timestamp (microseconds) in src, into dst. An infinite
    * one has no parts, so it gives NULL
    */
  final class PartStep(src: Int, dst: Int, part: Int, date: Boolean) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      copyNulls(f, src, dst, n)
      val v        = f.longs(src)
      val o        = f.longs(dst)
      val infinite =
        if date then
          Int.MaxValue.toLong
        else
          Long.MaxValue
      var i = 0
      while i < n do
        val x = v(i)
        if x == infinite || x == -infinite then
          setNull(f, dst, i, n)
        else
          // The microseconds of a far date don't fit in a long
          o(i) =
            if date then
              partOfDay(x.toInt, 0L)
            else
              partOfDay(
                Math.floorDiv(x, ValueOps.MicrosPerDay).toInt,
                Math.floorMod(x, ValueOps.MicrosPerDay)
              )
        i += 1

    private def setNull(f: Frame, reg: Int, i: Int, n: Int): Unit =
      val nulls = f.nulls(reg)
      if !f.has(reg) then
        java.util.Arrays.fill(nulls, 0, n, false)
        f.has(reg) = true
      nulls(i) = true

    private def partOfDay(day: Int, rest: Long): Long =
      part match
        case Year =>
          ValueOps.civilFromDays(day)._1
        case Month =>
          ValueOps.civilFromDays(day)._2
        case Day =>
          ValueOps.civilFromDays(day)._3
        case Quarter =>
          (ValueOps.civilFromDays(day)._2 - 1) / 3 + 1
        case Hour =>
          rest / (3600L * ValueOps.MicrosPerSecond)
        case Minute =>
          (rest / (60L * ValueOps.MicrosPerSecond)) % 60
        case Second =>
          (rest / ValueOps.MicrosPerSecond) % 60
        case Millisecond =>
          (rest / 1000L) % 60000L
        case Microsecond =>
          rest % (60L * ValueOps.MicrosPerSecond)
        case DayOfWeek =>
          Math.floorMod(day + 4, 7).toLong
        case IsoDayOfWeek =>
          Math.floorMod(day + 3, 7) + 1L
        case DayOfYear =>
          day - ValueOps.daysFromCivil(ValueOps.civilFromDays(day)._1, 1, 1) + 1L
        case _ =>
          val isoDow   = Math.floorMod(day + 3, 7) + 1
          val thursday = day - isoDow + 4
          val y        = ValueOps.civilFromDays(thursday)._1
          ((thursday - ValueOps.daysFromCivil(y, 1, 1)) / 7 + 1).toLong
      end match

    end partOfDay

  end PartStep

end DateParts
