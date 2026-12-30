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
package wvlet.lang.embedded

import java.time.LocalDateTime
import java.time.LocalTime
import java.time.ZoneId
import java.time.ZoneOffset

/** Getters of [[WvletEmbedRow]] whose types only the JVM has */
trait WvletEmbedRowCompat:
  self: WvletEmbedRow =>

  /**
    * The value of a timestamp column. One whose text has a time zone, as those of the Wvlet engine
    * with a time zone do, is in UTC
    */
  def getTimestamp(column: String): LocalDateTime =
    read(column, "a timestamp", WvletEmbedRowCompat.Timestamps)(v =>
      WvletEmbedRowCompat.timestampOf(v.toString)
    )

private object WvletEmbedRowCompat:
  private val Timestamps = Set("timestamp")

  // The zone is written as +00, +05:30, UTC, or Asia/Tokyo
  private val Timestamp = """(\S+?)[T ](\d\d:\d\d(?::\d\d(?:\.\d+)?)?) ?(\S+)?""".r

  private def timestampOf(s: String): LocalDateTime =
    s match
      case Timestamp(date, time, zone) =>
        val t = WvletEmbedRow.dateOf(date).atTime(LocalTime.parse(time))
        if zone == null then
          t
        else
          t.atZone(ZoneId.of(zone)).withZoneSameInstant(ZoneOffset.UTC).toLocalDateTime
      case _ =>
        WvletEmbedRow.dateOf(s).atStartOfDay
