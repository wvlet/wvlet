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

import java.time.ZonedDateTime
import java.time.temporal.ChronoUnit

/** Finds the times at which a cron expression fires */
case class CronSchedule(cron: CronExpression):
  export cron.*

  /** True if the given time (truncated to the minute) matches this schedule */
  def matches(t: ZonedDateTime): Boolean =
    minutes.contains(t.getMinute) && hours.contains(t.getHour) &&
      months.contains(t.getMonthValue) && dayMatches(t)

  private def dayMatches(t: ZonedDateTime): Boolean =
    val domMatch = daysOfMonth.contains(t.getDayOfMonth)
    // java.time: MONDAY=1 .. SUNDAY=7; cron: SUNDAY=0
    val dowMatch = daysOfWeek.contains(t.getDayOfWeek.getValue % 7)
    (domRestricted, dowRestricted) match
      case (true, true) =>
        domMatch || dowMatch
      case (true, false) =>
        domMatch
      case (false, true) =>
        dowMatch
      case (false, false) =>
        true

  /** The first matching time strictly after the given time */
  def nextAfter(t: ZonedDateTime): ZonedDateTime =
    var candidate = t.truncatedTo(ChronoUnit.MINUTES).plusMinutes(1)
    val limit     = t.plusYears(4)
    while !matches(candidate) do
      // Skip in day steps while the date cannot match to keep the scan cheap
      candidate =
        if !months.contains(candidate.getMonthValue) || !dayMatches(candidate) then
          candidate.plusDays(1).truncatedTo(ChronoUnit.DAYS)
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
    val limit     = t.minusYears(4)
    while !matches(candidate) do
      // Skip in day steps while the date cannot match to keep the scan cheap
      candidate =
        if !months.contains(candidate.getMonthValue) || !dayMatches(candidate) then
          // The last minute of the previous day
          candidate.truncatedTo(ChronoUnit.DAYS).minusMinutes(1)
        else
          candidate.minusMinutes(1)
      if candidate.isBefore(limit) then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Cron expression '${expression}' never fires")
    candidate

end CronSchedule

object CronSchedule:
  /** Parse a five-field cron expression, e.g. `0 2 * * *` */
  def parse(expression: String): CronSchedule = CronSchedule(CronExpression.parse(expression))
