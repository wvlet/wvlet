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
import wvlet.lang.engine.vector.TimeZones
import wvlet.lang.engine.vector.ValueOps

/** Date and time kernels matching DuckDB 2.0.1 (timestamps as microseconds since the epoch) */
object DateTimeFunctions:
  /** The timestamp `v`, a value of a list or map whose type isn't known before the query runs */
  def untypedTimestamp(function: String, v: Any): Long =
    v match
      case micros: Long =>
        micros
      case other =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"${function} needs a date or timestamp, but got ${other}")

  /** Whether `unit` is of whole days, so that adding it to a DATE gives a DATE */
  def isDateUnit(unit: String): Boolean =
    unit.toLowerCase.stripSuffix("s") match
      case "year" | "quarter" | "month" | "week" | "day" =>
        true
      case _ =>
        false

  private val MicrosPerDay    = ValueOps.MicrosPerDay
  private val MicrosPerSecond = ValueOps.MicrosPerSecond

  private val dayNames = IndexedSeq(
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
    "Sunday"
  )

  private val monthNames = IndexedSeq(
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December"
  )

  private def dayOf(micros: Long): Int = Math.floorDiv(micros, MicrosPerDay).toInt

  /** ISO day of week, 1 = Monday through 7 = Sunday */
  private def isoDow(day: Int): Int = Math.floorMod(day + 3, 7) + 1

  /** A part of a time of day; 24:00:00 is hour 24, as DuckDB extracts it */
  def timePart(part: String, micros: Long): Long =
    val seconds = micros / ValueOps.MicrosPerSecond
    part.toLowerCase match
      case "hour" | "hours" | "h" =>
        seconds / 3600L
      case "minute" | "minutes" | "m" =>
        Math.floorMod(seconds / 60L, 60L)
      case "second" | "seconds" | "s" =>
        Math.floorMod(seconds, 60L)
      case "millisecond" | "milliseconds" | "ms" =>
        Math.floorMod(micros / 1000L, 60000L)
      case "microsecond" | "microseconds" | "us" =>
        Math.floorMod(micros, 60L * ValueOps.MicrosPerSecond)
      case other =>
        val unit = other.toUpperCase
        throw StatusCode.INVALID_ARGUMENT.newException(s"time units ${unit} not recognized")

  /** The full English day name (Monday, ...) */
  def dayName(day: Int): String = dayNames(isoDow(day) - 1)

  /** The full English month name (January, ...) */
  def monthName(day: Int): String = monthNames(ValueOps.civilFromDays(day)._2 - 1)

  /** The ISO-8601 week, 1 to 53, of the year that [[isoYear]] gives */
  def isoWeek(day: Int): Long =
    // Thursday of the same ISO week decides the year
    val thursday  = day - isoDow(day) + 4
    val (y, _, _) = ValueOps.civilFromDays(thursday)
    val jan1      = ValueOps.daysFromCivil(y, 1, 1)
    ((thursday - jan1) / 7 + 1).toLong

  /** The ISO-8601 week-numbering year: the year of the Thursday in the same ISO week */
  def isoYear(day: Int): Long = ValueOps.civilFromDays(day - isoDow(day) + 4)._1.toLong

  /**
    * DuckDB's `date_sub(part, start, end)`: the number of complete parts from start to end
    * (negative when end is before start). Months count as DuckDB's `age` does, after moving a start
    * day past the end of a shorter end month back to that month's last day
    */
  def dateSub(part: String, start: Long, end: Long): Long =
    def micros(unit: Long): Long = (end - start) / unit
    part.toLowerCase match
      case "year" | "years" | "y" | "yr" | "yrs" | "isoyear" =>
        monthsBetween(start, end) / 12
      case "quarter" | "quarters" =>
        monthsBetween(start, end) / 3
      case "month" | "months" | "mon" | "mons" =>
        monthsBetween(start, end)
      case "decade" | "decades" =>
        monthsBetween(start, end) / 120
      case "century" | "centuries" =>
        monthsBetween(start, end) / 1200
      case "millennium" | "millennia" =>
        monthsBetween(start, end) / 12000
      case "week" | "weeks" | "w" | "yearweek" =>
        micros(7 * MicrosPerDay)
      case "day" | "days" | "d" | "dayofmonth" | "dow" | "dayofweek" | "isodow" | "doy" |
          "dayofyear" =>
        micros(MicrosPerDay)
      case "hour" | "hours" | "h" | "hr" | "hrs" =>
        micros(3600L * MicrosPerSecond)
      case "minute" | "minutes" | "m" | "min" | "mins" =>
        micros(60L * MicrosPerSecond)
      case "second" | "seconds" | "s" | "sec" | "secs" =>
        micros(MicrosPerSecond)
      case "millisecond" | "milliseconds" | "ms" | "msec" | "msecs" =>
        micros(1000L)
      case "microsecond" | "microseconds" | "us" | "usec" | "usecs" =>
        micros(1L)
      case other =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"Unsupported date_sub part: ${part}")
    end match

  end dateSub

  private def monthsBetween(start0: Long, end: Long): Long =
    if start0 > end then
      -monthsBetween(end, start0)
    else
      val endDay          = dayOf(end)
      val endTime         = Math.floorMod(end, MicrosPerDay)
      val (ey, em, ed)    = ValueOps.civilFromDays(endDay)
      val startTime       = Math.floorMod(start0, MicrosPerDay)
      val (sy0, sm0, sd0) = ValueOps.civilFromDays(dayOf(start0))
      val endDays         = ValueOps.daysInMonth(ey, em)
      var sd              = sd0
      if endDays == ed && (sd0 > endDays || (sd0 == endDays && startTime < endTime)) then
        // Move back to the same time on the last day of the (shorter) end month
        sd = endDays
      val months = (ey - sy0) * 12L + (em - sm0)
      // age() borrows a month when the end's day and time come before the start's
      if ed < sd || (ed == sd && endTime < startTime) then
        months - 1
      else
        months

  /** True when the strptime format reads a UTC offset or zone name, so it returns TIMESTAMPTZ */
  def hasZone(format: String): Boolean =
    var i     = 0
    var found = false
    while i < format.length - 1 && !found do
      if format.charAt(i) == '%' then
        val c = format.charAt(i + 1)
        if c == 'z' || c == 'Z' then
          found = true
        i += 2
      else
        i += 1
    found

  /**
    * A timestamp in the codes that DuckDB's `strftime` knows, failing for others. `zoned` says that
    * it is an instant, whose zone %Z names
    */
  def strftime(micros: Long, format: String, zoned: Boolean): String =
    val day         = dayOf(micros)
    val rest        = Math.floorMod(micros, MicrosPerDay)
    val (y, m, d)   = ValueOps.civilFromDays(day)
    val yearDay     = day - ValueOps.daysFromCivil(y, 1, 1)
    val seconds     = (rest / ValueOps.MicrosPerSecond).toInt
    val fraction    = (rest        % ValueOps.MicrosPerSecond).toInt
    val hour        = seconds / 3600
    val minute      = seconds / 60 % 60
    val second      = seconds      % 60
    val monday      = isoDow(day)
    def two(x: Int) = ValueOps.pad(x, 2)
    // A year before 0 keeps its sign, without zeros
    def year(x: Int) =
      if x < 0 then
        x.toString
      else
        ValueOps.pad(x, 4)
    def date = s"${year(y)}-${two(m)}-${two(d)}"
    def time = s"${two(hour)}:${two(minute)}:${two(second)}"

    def unknown(code: String) = StatusCode
      .INVALID_ARGUMENT
      .newException(s"strftime: unknown format code ${code}")

    // The value of a code that %- writes without leading zeros, or -1 for another code
    def number(c: Char): Int =
      c match
        case 'y' =>
          math.abs(y % 100)
        case 'm' =>
          m
        case 'd' =>
          d
        case 'j' =>
          yearDay + 1
        case 'H' =>
          hour
        case 'I' =>
          (hour + 11) % 12 + 1
        case 'M' =>
          minute
        case 'S' =>
          second
        case _ =>
          -1

    def text(c: Char): String =
      c match
        case 'Y' =>
          year(y)
        case 'g' =>
          ValueOps.pad(fraction / 1000, 3)
        case 'f' =>
          ValueOps.pad(fraction, 6)
        case 'n' =>
          ValueOps.pad(fraction * 1000, 9)
        case 'p' =>
          if hour < 12 then
            "AM"
          else
            "PM"
        case 'B' =>
          monthName(day)
        case 'b' =>
          monthName(day).take(3)
        case 'A' =>
          dayName(day)
        case 'a' =>
          dayName(day).take(3)
        case 'u' =>
          monday.toString
        case 'w' =>
          (monday % 7).toString
        case 'G' =>
          year(isoYear(day).toInt)
        case 'V' =>
          two(isoWeek(day).toInt)
        case 'U' =>
          two((yearDay + 7 - monday % 7) / 7)
        case 'W' =>
          two((yearDay + 8 - monday) / 7)
        case 'x' =>
          date
        case 'X' | 'T' =>
          time
        case 'c' =>
          s"${date} ${time}"
        case 'z' =>
          "+00"
        case 'Z' =>
          if zoned then
            "UTC"
          else
            ""
        case '%' =>
          "%"
        case other =>
          throw unknown(s"%${other}")

    val sb = StringBuilder()
    var i  = 0
    while i < format.length do
      val c = format.charAt(i)
      if c != '%' then
        sb.append(c)
        i += 1
      else if i + 1 == format.length then
        throw unknown("%")
      else if format.charAt(i + 1) == '-' then
        val code = format.slice(i, i + 3)
        val n    = number(code.last)
        if n < 0 then
          throw unknown(code)
        sb.append(n)
        i += 3
      else
        val code = format.charAt(i + 1)
        val n    = number(code)
        if n < 0 then
          sb.append(text(code))
        else
          if code == 'j' && n < 100 then
            sb.append('0')
          if n < 10 then
            sb.append('0')
          sb.append(n)
        i += 2
    sb.toString

  end strftime

  /**
    * Parse `s` with strftime codes, as DuckDB's `strptime`: the whole string must match. Returns
    * microseconds since the epoch: an instant when the format has `%z` or `%Z`, a wall-clock time
    * otherwise. Returns None when the string does not match. `infinity`, `-infinity`, and `epoch`
    * match every format
    */
  def strptime(s: String, format: String): Option[Long] = specialTime(s.trim).orElse(
    strptimeByFormat(s, format)
  )

  private def specialTime(t: String): Option[Long] =
    val infinite = ValueOps.infinitySign(t)
    if infinite != 0 then
      Some(infinite * Long.MaxValue)
    else if t.equalsIgnoreCase("epoch") then
      Some(0L)
    else
      None

  private def strptimeByFormat(s: String, format: String): Option[Long] =
    var pos                     = 0
    var year                    = 1900
    var month                   = 1
    var day                     = 1
    var doy                     = -1
    var hour                    = 0
    var minute                  = 0
    var second                  = 0
    var micros                  = 0L
    var pm: Option[Boolean]     = None
    var offsetSec: Option[Long] = None
    var zone: Option[String]    = None
    var ok                      = true
    // Digits read by the last readInt
    var digitsRead = 0

    def digit(i: Int): Boolean = i < s.length && s.charAt(i) >= '0' && s.charAt(i) <= '9'

    def skipSpaces(): Unit =
      while pos < s.length && s.charAt(pos).isWhitespace do
        pos += 1

    def readInt(maxDigits: Int): Option[Int] =
      val start = pos
      while pos - start < maxDigits && digit(pos) do
        pos += 1
      digitsRead = pos - start
      Option.when(digitsRead > 0)(s.substring(start, pos).toInt)

    def readName(names: IndexedSeq[String], abbreviated: Boolean): Option[Int] =
      val candidates = names
        .zipWithIndex
        .map { (n, i) =>
          (
            if abbreviated then
              n.take(3)
            else
              n
            ,
            i
          )
        }
      candidates.find((n, _) => s.regionMatches(true, pos, n, 0, n.length)) match
        case Some((n, i)) =>
          pos += n.length
          Some(i)
        case None =>
          None

    def set(v: Option[Int])(f: Int => Unit): Unit =
      v match
        case Some(x) =>
          f(x)
        case None =>
          ok = false

    // DuckDB skips spaces around the text and where the format has one, and nowhere else
    skipSpaces()
    var i = 0
    while ok && i < format.length do
      val c = format.charAt(i)
      if c == '%' && i + 1 < format.length then
        format.charAt(i + 1) match
          case 'Y' =>
            set(readInt(4))(year = _)
          case 'y' =>
            set(readInt(2)) { y =>
              year =
                if y < 69 then
                  2000 + y
                else
                  1900 + y
            }
          case 'm' =>
            set(readInt(2))(month = _)
          case 'd' =>
            set(readInt(2))(day = _)
          case 'j' =>
            set(readInt(3))(doy = _)
          case 'H' =>
            set(readInt(2))(hour = _)
          case 'I' =>
            set(readInt(2)) { h =>
              hour = h
              ok = h >= 1 && h <= 12
            }
          case 'M' =>
            set(readInt(2))(minute = _)
          case 'S' =>
            set(readInt(2))(second = _)
          case 'f' =>
            set(readInt(6)) { v =>
              micros = v.toLong * math.pow(10, 6 - digitsRead).toLong
            }
          case 'g' =>
            set(readInt(3)) { v =>
              micros = v.toLong * math.pow(10, 3 - digitsRead).toLong * 1000L
            }
          case 'b' | 'h' =>
            set(readName(monthNames, abbreviated = true))(m => month = m + 1)
          case 'B' =>
            set(readName(monthNames, abbreviated = false))(m => month = m + 1)
          case 'a' =>
            set(readName(dayNames, abbreviated = true))(_ => ())
          case 'A' =>
            set(readName(dayNames, abbreviated = false))(_ => ())
          case 'p' =>
            if s.regionMatches(true, pos, "AM", 0, 2) then
              pm = Some(false)
              pos += 2
            else if s.regionMatches(true, pos, "PM", 0, 2) then
              pm = Some(true)
              pos += 2
            else
              ok = false
          case 'z' =>
            if pos < s.length && (s.charAt(pos) == '+' || s.charAt(pos) == '-') then
              val sign =
                if s.charAt(pos) == '-' then
                  -1L
                else
                  1L
              pos += 1
              // As in DuckDB: +HH, +HHMM, or +HH:MM, each part of exactly two digits
              def twoDigits: Option[Int] =
                if pos + 1 < s.length && s.charAt(pos).isDigit && s.charAt(pos + 1).isDigit then
                  pos += 2
                  Some(s.substring(pos - 2, pos).toInt)
                else
                  None
              set(twoDigits) { hh =>
                var mm = 0
                if pos < s.length && s.charAt(pos) == ':' then
                  pos += 1
                  set(twoDigits)(mm = _)
                else if pos < s.length && s.charAt(pos).isDigit then
                  set(twoDigits)(mm = _)
                offsetSec = Some(sign * (hh * 3600L + mm * 60L))
              }
            else
              ok = false
          case 'Z' =>
            val start = pos
            while pos < s.length && !s.charAt(pos).isWhitespace do
              pos += 1
            if pos == start then
              ok = false
            else
              zone = Some(s.substring(start, pos))
          case '%' =>
            if pos < s.length && s.charAt(pos) == '%' then
              pos += 1
            else
              ok = false
          case other =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"Unsupported strptime format specifier: %${other}")
        end match
        i += 2
      else
        if c == ' ' then
          // Spaces of the format match one or more of the text, also tabs and newlines
          ok = pos < s.length && s.charAt(pos).isWhitespace
          skipSpaces()
          while i + 1 < format.length && format.charAt(i + 1) == ' ' do
            i += 1
        else if pos < s.length && s.charAt(pos) == c then
          pos += 1
        else
          ok = false
        i += 1
      end if
    end while
    skipSpaces()

    if !ok || pos != s.length then
      None
    else
      pm.foreach { isPm =>
        if hour < 1 || hour > 12 then
          ok = false
        else if isPm && hour != 12 then
          hour += 12
        else if !isPm && hour == 12 then
          hour = 0
      }
      val days: Option[Int] =
        if doy >= 0 then
          if doy < 1 ||
            doy >
              365 + (
                if ValueOps.isLeapYear(year) then
                  1
                else
                  0
              )
          then
            None
          else
            Some(ValueOps.daysFromCivil(year, 1, 1) + doy - 1)
        else if month < 1 || month > 12 || day < 1 || day > ValueOps.daysInMonth(year, month) then
          None
        else
          Some(ValueOps.daysFromCivil(year, month, day))
      if !ok || hour > 23 || minute > 59 || second > 59 then
        None
      else
        days.map { d =>
          val local =
            d.toLong * MicrosPerDay +
              (hour * 3600L + minute * 60L + second) * MicrosPerSecond + micros
          offsetSec match
            case Some(off) =>
              local - off * MicrosPerSecond
            case None =>
              zone match
                case Some(z) =>
                  TimeZones.toInstant(local, z)
                case None =>
                  local
        }
    end if

  end strptimeByFormat

end DateTimeFunctions
