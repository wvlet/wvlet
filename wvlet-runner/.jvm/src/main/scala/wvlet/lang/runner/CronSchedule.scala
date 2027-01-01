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
package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.transform.CronExpression

import java.time.LocalDate
import java.time.LocalDateTime
import java.time.ZoneId
import java.time.ZonedDateTime
import java.time.temporal.ChronoUnit

/**
  * Finds the times at which a cron expression fires. When the clocks change, it follows cron:
  *
  *   - A schedule at fixed times fires once for each of them. For a time that the clocks skip, it
  *     fires right after the change, and for one that comes twice, the first time
  *   - A schedule with `*` for its minutes or hours, such as an hourly one, goes on in real time
  */
case class CronSchedule(cron: CronExpression):
  export cron.*

  private val hasFixedTimes: Boolean =
    hours.size < 24 && !expression.trim.split("\\s+").take(2).exists(_.startsWith("*"))

  /** True if the given time (truncated to the minute) matches this schedule */
  def matches(t: ZonedDateTime): Boolean =
    val local = t.toLocalDateTime.truncatedTo(ChronoUnit.MINUTES)
    if hasFixedTimes then
      (fieldsMatch(local) && t.withEarlierOffsetAtOverlap() == t) ||
      skippedBefore(local, t.getZone).exists(fieldsMatch)
    else
      fieldsMatch(local)

  // The times that the clocks skipped, if they were changed to `local`
  private def skippedBefore(local: LocalDateTime, zone: ZoneId): Iterator[LocalDateTime] =
    Option(zone.getRules.getTransition(local.minusMinutes(1))).filter(_.isGap) match
      case Some(gap) =>
        Iterator.iterate(gap.getDateTimeBefore)(_.plusMinutes(1)).takeWhile(_.isBefore(local))
      case None =>
        Iterator.empty

  private def fieldsMatch(t: LocalDateTime): Boolean =
    minutes.contains(t.getMinute) && hours.contains(t.getHour) && dateMatches(t.toLocalDate)

  // The offset of `near`, if a day has two midnights: a search that went to the first one could go
  // back in time
  private def startOf(d: LocalDate, near: ZonedDateTime): ZonedDateTime = ZonedDateTime.ofLocal(
    d.atStartOfDay,
    near.getZone,
    near.getOffset
  )

  private def dateMatches(d: LocalDate): Boolean = months.contains(d.getMonthValue) && dayMatches(d)

  private def dayMatches(d: LocalDate): Boolean =
    val domMatch = daysOfMonth.contains(d.getDayOfMonth)
    // java.time: MONDAY=1 .. SUNDAY=7; cron: SUNDAY=0
    val dowMatch = daysOfWeek.contains(d.getDayOfWeek.getValue % 7)
    if eitherDay then
      domMatch || dowMatch
    else
      domMatch && dowMatch

  /** The first matching time strictly after the given time */
  def nextAfter(t: ZonedDateTime): ZonedDateTime =
    var candidate = t.truncatedTo(ChronoUnit.MINUTES).plusMinutes(1)
    val limit     = t.plusYears(CronSchedule.searchYears)
    while !matches(candidate) do
      // Skip in day steps while the date cannot match to keep the scan cheap
      candidate =
        if !dateMatches(candidate.toLocalDate) then
          startOf(candidate.toLocalDate.plusDays(1), candidate)
        else
          candidate.plusMinutes(1)
      if candidate.isAfter(limit) then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Cron expression '${expression}' never fires")
    candidate

  /** The most recent matching time at or before the given time */
  def prevAtOrBefore(t: ZonedDateTime): ZonedDateTime =
    var candidate = t.truncatedTo(ChronoUnit.MINUTES)
    val limit     = t.minusYears(CronSchedule.searchYears)
    while !matches(candidate) do
      // Skip in day steps while the date cannot match to keep the scan cheap
      candidate =
        val startOfDay = startOf(candidate.toLocalDate, candidate)
        if !dateMatches(candidate.toLocalDate) && candidate.isAfter(startOfDay) then
          startOfDay
        else
          candidate.minusMinutes(1)
      if candidate.isBefore(limit) then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Cron expression '${expression}' never fires")
    candidate

end CronSchedule

object CronSchedule:
  // February 29 falls on a given weekday every 28 years, or 40 around a year such as 2100
  private val searchYears = 40

  /** Parse a five-field cron expression, e.g. `0 2 * * *` */
  def parse(expression: String): CronSchedule = CronSchedule(CronExpression.parse(expression))
