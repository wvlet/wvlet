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

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets

/**
  * The rules of one time zone of the system's database (`/usr/share/zoneinfo`), which Scala Native
  * reads because it has none of its own.
  *
  * @param transitions
  *   the epoch seconds at which the offset changes
  * @param offsets
  *   the UTC offset in seconds from each transition on
  * @param first
  *   the offset before the first transition
  * @param rule
  *   the yearly rule from the last transition on
  */
private[vector] class TimeZoneFile(
    transitions: Array[Long],
    offsets: Array[Int],
    first: Int,
    rule: Option[TimeZoneRule]
):
  def offsetAt(epochSecond: Long): Int =
    val i = java.util.Arrays.binarySearch(transitions, epochSecond)
    // The last transition at or before the instant
    val last =
      if i >= 0 then
        i
      else
        -i - 2
    if last == transitions.length - 1 && rule.isDefined then
      rule.get.offsetAt(epochSecond)
    else if last < 0 then
      first
    else
      offsets(last)

private[vector] object TimeZoneFile:
  private val HeaderSize = 44

  /** Read the TZif format of RFC 9636, whose second part has 64-bit times. None: not such a file */
  def parse(bytes: Array[Byte]): Option[TimeZoneFile] =
    val b                 = ByteBuffer.wrap(bytes)
    def isHeader(at: Int) =
      bytes.length >= at + HeaderSize && String(bytes, at, 4, StandardCharsets.US_ASCII) == "TZif"
    // The six counts: UT indicators, standard indicators, leap seconds, transitions, types, names
    def counts(at: Int)                    = Array.tabulate(6)(i => b.getInt(at + 20 + i * 4))
    def bodySize(c: Array[Int], time: Int) =
      c(3) * (time + 1) + c(4) * 6 + c(5) + c(2) * (time + 4) + c(1) + c(0)
    if !isHeader(0) || bytes(4) < '2' then
      None
    else
      val second = HeaderSize + bodySize(counts(0), 4)
      Option.when(isHeader(second)) {
        val c              = counts(second)
        val times          = second + HeaderSize
        val indexes        = times + c(3) * 8
        val types          = indexes + c(3)
        def typeOf(i: Int) = b.getInt(types + i * 6)
        val footer         =
          String(bytes.drop(second + HeaderSize + bodySize(c, 8)), StandardCharsets.US_ASCII).trim
        TimeZoneFile(
          Array.tabulate(c(3))(i => b.getLong(times + i * 8)),
          Array.tabulate(c(3))(i => typeOf(bytes(indexes + i) & 0xff)),
          typeOf(0),
          TimeZoneRule.parse(footer)
        )
      }

  private val OffsetName = """(?:UTC|GMT|UT)?([+-])(\d{1,2})(?::?(\d{2})(?::?(\d{2}))?)?""".r

  /** The seconds of a zone written as an offset, such as `+09:00` or `UTC-3` */
  def offsetOfName(zone: String): Option[Int] =
    zone match
      case OffsetName(sign, h, m, s) =>
        def number(text: String) = Option(text).fold(0)(_.toInt)
        val seconds              = number(h) * 3600 + number(m) * 60 + number(s)
        Option.when(seconds <= 18 * 3600 && number(m) < 60 && number(s) < 60)(
          if sign == "-" then
            -seconds
          else
            seconds
        )
      case _ =>
        None

  /** A zone whose offset never changes */
  def fixed(offset: Int): TimeZoneFile = TimeZoneFile(Array.empty, Array.empty, offset, None)

end TimeZoneFile

/**
  * A yearly rule in the format of the POSIX `TZ` variable, such as `EST5EDT,M3.2.0,M11.1.0`
  *
  * @param summer
  *   the offset of daylight saving time, and the days and times at which it starts and ends
  */
private[vector] case class TimeZoneRule(
    standard: Int,
    summer: Option[(Int, TimeZoneRule.Change, TimeZoneRule.Change)]
):
  def offsetAt(epochSecond: Long): Int =
    summer match
      case None =>
        standard
      case Some((offset, start, end)) =>
        val day          = Math.floorDiv(epochSecond + standard, 86400L).toInt
        val (year, _, _) = ValueOps.civilFromDays(day)
        val from         = start.localSecond(year) - standard
        val to           = end.localSecond(year) - offset
        val isSummer     =
          if from < to then
            epochSecond >= from && epochSecond < to
          else
            epochSecond >= from || epochSecond < to
        if isSummer then
          offset
        else
          standard

private[vector] object TimeZoneRule:
  /** The day of a year on which the clock changes */
  enum Day:
    /** Weekday `weekday` (0: Sunday) of week `week` of a month; week 5 is the last one */
    case OfMonth(month: Int, week: Int, weekday: Int)

    /** Counts from 1, and never counts February 29 */
    case Julian(n: Int)

    /** Counts from 0, with February 29 */
    case ZeroBased(n: Int)

  /** A change on a day of the year at `seconds` after its midnight, by the clock before it */
  case class Change(day: Day, seconds: Int):
    def localSecond(year: Int): Long =
      val date =
        day match
          case Day.OfMonth(month, week, weekday) =>
            val start = ValueOps.daysFromCivil(year, month, 1)
            val next  =
              if month == 12 then
                ValueOps.daysFromCivil(year + 1, 1, 1)
              else
                ValueOps.daysFromCivil(year, month + 1, 1)
            // 1970-01-01 was a Thursday
            val shift = Math.floorMod(weekday - (start + 4), 7)
            val found = start + shift + (week - 1) * 7
            if found >= next then
              found - 7
            else
              found
          case Day.Julian(n) =>
            val firstDay = ValueOps.daysFromCivil(year, 1, 1)
            val isLeap   = ValueOps.daysFromCivil(year + 1, 1, 1) - firstDay == 366
            firstDay + n - 1 + (
              if isLeap && n >= 60 then
                1
              else
                0
            )
          case Day.ZeroBased(n) =>
            ValueOps.daysFromCivil(year, 1, 1) + n
      date * 86400L + seconds

    end localSecond

  end Change

  private val MonthDay  = """M(\d+)\.(\d)\.(\d)""".r
  private val JulianDay = """J(\d+)""".r
  private val Name      = """(?:<[^>]+>|[A-Za-z]+)"""
  private val Time      = """[+-]?\d+(?::\d+(?::\d+)?)?"""
  private val Rule      =
    s"${Name}(${Time})(?:${Name}(${Time})?,([^,/]+)(?:/(${Time}))?,([^,/]+)(?:/(${Time}))?)?".r

  private def secondsOf(time: String): Int =
    val parts   = time.stripPrefix("-").stripPrefix("+").split(":").map(_.toInt)
    val seconds = parts.zip(Seq(3600, 60, 1)).map(_ * _).sum
    if time.startsWith("-") then
      -seconds
    else
      seconds

  private def dayOf(text: String): Day =
    text match
      case MonthDay(month, week, weekday) =>
        Day.OfMonth(month.toInt, week.toInt, weekday.toInt)
      case JulianDay(n) =>
        Day.Julian(n.toInt)
      case n =>
        Day.ZeroBased(n.toInt)

  def parse(text: String): Option[TimeZoneRule] =
    text match
      case Rule(std, dst, startDay, startTime, endDay, endTime) =>
        // POSIX counts offsets west of UTC
        val standard                          = -secondsOf(std)
        def change(day: String, time: String) = Change(
          dayOf(day),
          Option(time).map(secondsOf).getOrElse(2 * 3600)
        )
        Some(
          TimeZoneRule(
            standard,
            Option(startDay).map(_ =>
              (
                Option(dst).map(t => -secondsOf(t)).getOrElse(standard + 3600),
                change(startDay, startTime),
                change(endDay, endTime)
              )
            )
          )
        )
      case _ =>
        None

end TimeZoneRule
