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
package wvlet.lang.runner.compat

import wvlet.lang.engine.vector.TimeZones
import wvlet.lang.engine.vector.ValueOps

private[runner] trait LocalTimeCompat:
  /** The UTC offset of the system's time zone at a time */
  protected def systemOffsetSeconds(epochMillis: Long): Int

/** Times as text, without the time zones of `java.time`, which only the JVM has */
private[runner] object LocalTime extends LocalTimeCompatImpl:
  /** The time in the zone, the system's by default, as `yyyy-MM-dd HH:mm:ss` */
  def format(epochMillis: Long, zone: Option[String]): String =
    val seconds = Math.floorDiv(epochMillis, 1000L)
    val micros  = seconds * ValueOps.MicrosPerSecond
    val local   =
      zone.fold(micros + systemOffsetSeconds(epochMillis) * ValueOps.MicrosPerSecond.toLong)(
        TimeZones.toLocal(micros, _)
      )
    ValueOps.formatTimestamp(local)
