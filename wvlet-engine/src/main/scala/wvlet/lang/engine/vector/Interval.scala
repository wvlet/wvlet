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
package wvlet.lang.engine.vector

import wvlet.lang.api.StatusCode

/**
  * An interval value as DuckDB stores it: months, days, and microseconds, kept as written (`36
  * hours` is not `1 day 12 hours`). Equality of this class is by fields; values compare, group, and
  * join by [[Interval.key]], where a day is 24 hours and a month 30 days, as in DuckDB
  */
case class Interval(months: Int, days: Int, micros: Long):
  def negate: Interval = Interval(
    Interval.negateExact(months),
    Interval.negateExact(days),
    Math.negateExact(micros)
  )

  def plus(o: Interval): Interval = Interval(
    Interval.addInt(months, o.months),
    Interval.addInt(days, o.days),
    Interval.addLong(micros, o.micros)
  )

  def minus(o: Interval): Interval = plus(o.negate)

  /** DuckDB's text form, e.g. `1 year 2 months 3 days 04:05:06.5` */
  override def toString: String = Interval.format(this)

end Interval

object Interval:
  val MonthsPerYear  = 12
  val DaysPerMonth   = 30
  val DaysPerWeek    = 7
  val MicrosPerMilli = 1000L
  val MicrosPerSec   = 1000000L
  val MicrosPerMin   = 60L * MicrosPerSec
  val MicrosPerHour  = 60L * MicrosPerMin
  val MicrosPerDay   = 24L * MicrosPerHour
  val SecsPerDay     = 86400.0

  val zero: Interval = Interval(0, 0, 0L)

  /**
    * The normalized form intervals compare by: micros carried into days at 24 hours and days into
    * months at 30, borrowing so the remainders are never negative (DuckDB's `Normalize`)
    */
  case class Key(months: Long, days: Long, micros: Long) extends Ordered[Key]:
    override def toString: String = format(Interval(months.toInt, days.toInt, micros))
    def compare(o: Key): Int      =
      var c = java.lang.Long.compare(months, o.months)
      if c == 0 then
        c = java.lang.Long.compare(days, o.days)
      if c == 0 then
        c = java.lang.Long.compare(micros, o.micros)
      c

  def key(i: Interval): Key =
    val (months, days, micros) = normalize(i)
    Key(months, days, micros)

  private def normalize(i: Interval): (Long, Long, Long) =
    var micros    = i.micros
    var carryDays = micros / MicrosPerDay
    micros -= carryDays * MicrosPerDay
    if micros < 0 then
      carryDays -= 1
      micros += MicrosPerDay
    var days        = i.days.toLong + carryDays
    var carryMonths = days / DaysPerMonth
    days -= carryMonths * DaysPerMonth
    if days < 0 then
      carryMonths -= 1
      days += DaysPerMonth
    (i.months.toLong + carryMonths, days, micros)

  def compare(a: Interval, b: Interval): Int =
    if a == b then
      0
    else if a.days == b.days && a.months == b.months then
      java.lang.Long.compare(a.micros, b.micros)
    else
      key(a).compare(key(b))

  /** An interval of only microseconds, as DuckDB's `to_microseconds` */
  def ofMicros(micros: Long): Interval = Interval(0, 0, micros)

  /** `timestamp - timestamp`: whole days and the rest in microseconds, both truncated toward 0 */
  def difference(micros: Long): Interval = Interval(
    0,
    (micros / MicrosPerDay).toInt,
    micros % MicrosPerDay
  )

  /** `amount * unit` microseconds, rounded as DuckDB casts a double to BIGINT */
  def ofFraction(amount: Double, microsPerUnit: Long, unitName: String): Interval =
    val m = amount * microsPerUnit.toDouble
    if m.isNaN || m < -9.223372036854776e18 || m >= 9.223372036854776e18 then
      throw outOfRange(s"Interval value ${ValueOps.formatDouble(amount)} ${unitName} out of range")
    ofMicros(Math.rint(m).toLong)

  /** `n` months (to_months, to_years, ...), with the int32 range check of DuckDB */
  def ofMonths(n: Long, monthsPerUnit: Int): Interval = Interval(
    toInt(Math.multiplyExact(toInt(n).toLong, monthsPerUnit.toLong)),
    0,
    0L
  )

  /** `n` days (to_days, to_weeks) */
  def ofDays(n: Long, daysPerUnit: Int): Interval = Interval(
    0,
    toInt(Math.multiplyExact(toInt(n).toLong, daysPerUnit.toLong)),
    0L
  )

  /** `n` units of a fixed number of microseconds (to_hours, to_minutes) */
  def ofUnits(n: Long, microsPerUnit: Long): Interval =
    try
      ofMicros(Math.multiplyExact(n, microsPerUnit))
    catch
      case _: ArithmeticException =>
        throw outOfRange("Interval value is out of range")

  /**
    * `n` units, with a fraction cascaded into smaller units (`INTERVAL (n) unit` in templates); SQL
    * literals drop it before this call
    */
  def of(unit: String, n: Double): Interval =
    val whole = n.toLong
    val frac  = n - whole
    parts(unit) match
      case Some(p) =>
        p.make(whole, frac)
      case None =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"Unsupported interval unit: ${unit}")

  /** interval * integer, exactly per field */
  def times(i: Interval, n: Long): Interval =
    try
      val n32 = toInt(n)
      Interval(
        Math.multiplyExact(i.months, n32),
        Math.multiplyExact(i.days, n32),
        Math.multiplyExact(i.micros, n)
      )
    catch
      case _: ArithmeticException =>
        throw outOfRange("Overflow in multiplication of INTERVAL")

  /**
    * interval * double, as DuckDB (from PostgreSQL's interval_mul): the fraction of the months
    * product cascades into days, and of the days product into microseconds
    */
  def times(i: Interval, f: Double): Interval =
    def overflow                = outOfRange("Overflow in multiplication of INTERVAL")
    def toInt32(d: Double): Int =
      if d.isNaN || d < Int.MinValue || d > Int.MaxValue then
        throw overflow
      d.toInt
    val monthsD        = i.months * f
    val months         = toInt32(monthsD)
    val daysD          = i.days * f
    var days           = toInt32(daysD)
    val monthRemainder = tsRound((monthsD - months) * DaysPerMonth)
    val dayRemainder   = monthRemainder.toInt
    var secRemainder   = tsRound((daysD - days + monthRemainder - dayRemainder) * SecsPerDay)
    if Math.abs(secRemainder) >= SecsPerDay then
      val extraDays = (secRemainder / SecsPerDay).toInt
      days = addInt(days, extraDays)
      secRemainder -= extraDays * SecsPerDay
    days = addInt(days, dayRemainder)
    val m = Math.rint(i.micros.toDouble * f + secRemainder * MicrosPerSec)
    if m.isNaN || m < -9.223372036854776e18 || m >= 9.223372036854776e18 then
      throw overflow
    Interval(months, days, m.toLong)

  /** interval / double: multiplies by the reciprocal, as DuckDB does */
  def divide(i: Interval, d: Double): Interval =
    if d == 0.0 then
      throw StatusCode.INVALID_ARGUMENT.newException("Division by zero")
    times(i, 1.0 / d)

  private def tsRound(d: Double): Double = Math.rint(d * MicrosPerSec) / MicrosPerSec

  /**
    * The average of intervals from their field sums and count, as DuckDB's avg: each field divided,
    * with the months remainder carried into days and the days remainder into microseconds
    */
  def average(sum: Interval, count: Long): Interval =
    val months      = sum.months / count
    val monthsRem   = (sum.months % count) * DaysPerMonth
    val days        = sum.days / count + monthsRem / count
    val daysRem     = sum.days    % count + monthsRem % count
    val micros      = sum.micros / count
    val microsRem   = sum.micros  % count
    val shiftedDays = BigInt(daysRem) * BigInt(MicrosPerDay) / BigInt(count)
    Interval(months.toInt, days.toInt, micros + microsRem + shiftedDays.toLong)

  /**
    * Seconds in an interval as a double, as DuckDB's epoch: a whole year counts 365.25 days, other
    * months 30 days
    */
  def epochSeconds(i: Interval): Double =
    val years  = i.months / MonthsPerYear
    val months = i.months % MonthsPerYear
    val secs   =
      years.toLong * 31557600L +
        (months.toLong * DaysPerMonth + i.days) * 86400L + i.micros / MicrosPerSec
    secs.toDouble + (i.micros % MicrosPerSec).toDouble / MicrosPerSec

  def format(i: Interval): String =
    val sb                               = StringBuilder()
    def part(v: Int, name: String): Unit =
      if v != 0 then
        if sb.nonEmpty then
          sb.append(' ')
        sb.append(v).append(' ').append(name)
        if v != 1 && v != -1 then
          sb.append('s')
    if i.months != 0 then
      part(i.months / MonthsPerYear, "year")
      part(i.months % MonthsPerYear, "month")
    part(i.days, "day")
    if i.micros != 0 then
      if sb.nonEmpty then
        sb.append(' ')
      if i.micros < 0 then
        sb.append('-')
      // Work in negative numbers, which hold Long.MinValue
      var m    = -Math.abs(i.micros)
      val hour = -(m / MicrosPerHour)
      m += hour * MicrosPerHour
      val min = -(m / MicrosPerMin)
      m += min * MicrosPerMin
      val sec = -(m / MicrosPerSec)
      m += sec * MicrosPerSec
      val frac = -m
      if hour < 10 then
        sb.append('0')
      sb.append(hour).append(':')
      twoDigits(sb, min)
      sb.append(':')
      twoDigits(sb, sec)
      if frac != 0 then
        val digits = (frac + MicrosPerSec).toString.substring(1)
        var end    = digits.length
        while digits.charAt(end - 1) == '0' do
          end -= 1
        sb.append('.').append(digits.substring(0, end))
    else if sb.isEmpty then
      sb.append("00:00:00")
    sb.toString

  end format

  private def twoDigits(sb: StringBuilder, v: Long): Unit =
    if v < 10 then
      sb.append('0')
    sb.append(v)

  /** Parse DuckDB's interval text (`1 year 2 months`, `1:30`, `1.5 days`, `2 days ago`) */
  def parse(s: String): Interval = tryParse(s).getOrElse(
    throw StatusCode.INVALID_ARGUMENT.newException(s"Could not convert string '${s}' to INTERVAL")
  )

  def tryParse(s: String): Option[Interval] =
    try
      IntervalParser(s).parse()
    catch
      case _: ArithmeticException | _: NumberFormatException =>
        None

  private[vector] def outOfRange(msg: String) = StatusCode.INVALID_ARGUMENT.newException(msg)

  private[vector] def toInt(n: Long): Int =
    if n < Int.MinValue || n > Int.MaxValue then
      throw outOfRange(s"Interval value ${n} is out of range")
    n.toInt

  private[vector] def addInt(a: Int, b: Int): Int =
    try
      Math.addExact(a, b)
    catch
      case _: ArithmeticException =>
        throw outOfRange("Overflow in addition of INTERVAL")

  private def addLong(a: Long, b: Long): Long =
    try
      Math.addExact(a, b)
    catch
      case _: ArithmeticException =>
        throw outOfRange("Overflow in addition of INTERVAL")

  private def negateExact(v: Int): Int =
    if v == Int.MinValue then
      throw outOfRange("Interval value out of range")
    -v

  /** How `n` of a unit, and its fraction, add to an interval (DuckDB's interval parser) */
  private[vector] case class Part(make: (Long, Double) => Interval)

  private def fracOf(frac: Double, multiplier: Long): Long =
    if Math.abs(frac) > 1e-10 then
      Math.round(frac * multiplier.toDouble)
    else
      0L

  private def monthsPart(perUnit: Int): Part = Part { (n, frac) =>
    Interval(toInt(Math.multiplyExact(n, perUnit.toLong) + fracOf(frac, perUnit)), 0, 0L)
  }

  private def microsPart(perUnit: Long): Part = Part { (n, frac) =>
    ofMicros(Math.addExact(Math.multiplyExact(n, perUnit), fracOf(frac, perUnit)))
  }

  private[vector] def parts(unit: String): Option[Part] =
    unit.toLowerCase match
      case "millennium" | "millennia" | "millenniums" | "mil" | "mils" =>
        Some(monthsPart(12000))
      case "century" | "centuries" | "c" | "cent" =>
        Some(monthsPart(1200))
      case "decade" | "decades" | "dec" | "decs" =>
        Some(monthsPart(120))
      case "year" | "years" | "y" | "yr" | "yrs" =>
        Some(monthsPart(MonthsPerYear))
      case "quarter" | "quarters" =>
        Some(
          Part { (n, frac) =>
            val m    = (frac * 3).toInt
            val rest = frac * 3 - m
            Interval(toInt(Math.multiplyExact(n, 3L) + m), toInt(fracOf(rest, DaysPerMonth)), 0L)
          }
        )
      case "month" | "months" | "mon" | "mons" =>
        Some(
          Part { (n, frac) =>
            val d = (frac * DaysPerMonth).toInt
            Interval(toInt(n), d, fracOf(frac * DaysPerMonth - d, MicrosPerDay))
          }
        )
      case "week" | "weeks" | "w" =>
        Some(
          Part { (n, frac) =>
            val d = (frac * DaysPerWeek).toInt
            Interval(
              0,
              toInt(Math.multiplyExact(n, DaysPerWeek.toLong) + d),
              fracOf(frac * DaysPerWeek - d, MicrosPerDay)
            )
          }
        )
      case "day" | "days" | "d" | "dayofmonth" =>
        Some(Part((n, frac) => Interval(0, toInt(n), fracOf(frac, MicrosPerDay))))
      case "hour" | "hours" | "h" | "hr" | "hrs" =>
        Some(microsPart(MicrosPerHour))
      case "minute" | "minutes" | "m" | "min" | "mins" =>
        Some(microsPart(MicrosPerMin))
      case "second" | "seconds" | "s" | "sec" | "secs" =>
        Some(microsPart(MicrosPerSec))
      case "millisecond" | "milliseconds" | "ms" | "msec" | "msecs" | "msecond" | "mseconds" =>
        Some(microsPart(MicrosPerMilli))
      case "microsecond" | "microseconds" | "us" | "usec" | "usecs" | "usecond" | "useconds" =>
        Some(Part((n, _) => ofMicros(n)))
      case _ =>
        None

end Interval

/** DuckDB's interval text parser (`Interval::FromCString`) */
private class IntervalParser(s: String):
  private var pos    = 0
  private val len    = s.length
  private var result = Interval.zero
  private var found  = false

  private def isSpace(c: Char): Boolean = c == ' ' || c == '\t' || c == '\n'

  def parse(): Option[Interval] =
    if len == 0 then
      return None
    if s.charAt(0) == '@' then
      pos += 1
    else if s.charAt(0) == 'P' || s.charAt(0) == 'p' then
      return None
    while pos < len do
      val c = s.charAt(pos)
      if isSpace(c) then
        pos += 1
      else if c >= '0' && c <= '9' then
        if !number(negative = false) then
          return None
      else if c == '-' then
        pos += 1
        if !number(negative = true) then
          return None
      else if c == 'a' || c == 'A' then
        return ago()
      else
        return None
    end while
    if found then
      Some(result)
    else
      None

  end parse

  private def number(negative: Boolean): Boolean =
    val start = pos
    while pos < len && s.charAt(pos).isDigit do
      pos += 1
    if pos < len && s.charAt(pos) == ':' then
      return time(start, negative)
    if pos == start then
      return false
    var n    = s.substring(start, pos).toLong
    var frac = 0.0
    if pos < len && s.charAt(pos) == '.' then
      pos += 1
      val fs = pos
      while pos < len && s.charAt(pos).isDigit do
        pos += 1
      if pos > fs then
        frac = s"0.${s.substring(fs, pos)}".toDouble
    if negative then
      n = -n
      frac = -frac
    while pos < len && isSpace(s.charAt(pos)) do
      pos += 1
    val us = pos
    while pos < len && s.charAt(pos).isLetter do
      pos += 1
    val unit = s.substring(us, pos)
    if unit.isEmpty && !found then
      // A bare number is seconds
      result = result.plus(Interval.ofMicros(Math.multiplyExact(n, Interval.MicrosPerSec)))
      if Math.abs(frac) > 1e-10 then
        result = result.plus(Interval.ofMicros(Math.round(frac * Interval.MicrosPerSec)))
      found = true
      while pos < len do
        if !isSpace(s.charAt(pos)) then
          return false
        pos += 1
      return true
    Interval.parts(unit) match
      case Some(p) =>
        result = result.plus(p.make(n, frac))
        found = true
        true
      case None =>
        false

  end number

  private def time(start: Int, negative: Boolean): Boolean =
    var end = len
    while end > start && isSpace(s.charAt(end - 1)) do
      end -= 1
    val trimmed       = s.substring(start, end)
    val trailingSpace = end < len
    // As in DuckDB: one trailing `:` is dropped (`1:` is one hour), and a space may follow only a
    // time with seconds
    val text =
      if !trailingSpace && trimmed.endsWith(":") then
        trimmed.dropRight(1)
      else
        trimmed
    val fields = text.split(":", -1)
    if fields.length > 3 || (trailingSpace && fields.length < 3) then
      return false
    val (secText, fracText) =
      if fields.length == 3 then
        fields(2).split("\\.", -1) match
          case Array(a) =>
            (a, "")
          case Array(a, b) =>
            (a, b)
          case _ =>
            return false
      else
        ("0", "")
    def digits(t: String) = t.nonEmpty && t.forall(_.isDigit)
    if !digits(fields(0)) ||
      (fields.length > 1 && !digits(fields(1))) || !digits(secText) ||
      !(fracText.isEmpty || digits(fracText))
    then
      return false
    val h = fields(0).toLong
    val m =
      if fields.length > 1 then
        fields(1).toLong
      else
        0L
    val sec = secText.toLong
    if m >= 60 || sec >= 60 then
      return false
    val f =
      if fracText.isEmpty then
        0L
      else
        (fracText + "000000").substring(0, 6).toLong
    var micros = Math.addExact(
      Math.multiplyExact(h, Interval.MicrosPerHour),
      m * Interval.MicrosPerMin + sec * Interval.MicrosPerSec + f
    )
    if negative then
      micros = -micros
    result = result.plus(Interval.ofMicros(micros))
    found = true
    pos = len
    true

  end time

  private def ago(): Option[Interval] =
    if len - pos < 3 || !s.substring(pos, pos + 3).equalsIgnoreCase("ago") then
      return None
    pos += 3
    while pos < len do
      if !isSpace(s.charAt(pos)) then
        return None
      pos += 1
    if found then
      Some(result.negate)
    else
      None

end IntervalParser
