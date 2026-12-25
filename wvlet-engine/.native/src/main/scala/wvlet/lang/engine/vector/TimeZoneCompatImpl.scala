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

import wvlet.uni.io.FileSystem

import java.util.concurrent.ConcurrentHashMap

/** Time zone rules from the system's IANA database, since Scala Native has none */
trait TimeZoneCompatImpl extends TimeZoneCompat:
  private val zones = ConcurrentHashMap[String, TimeZoneFile]()

  def zoneOffsetSeconds(zone: String, epochSecond: Long): Int =
    TimeZoneFile.offsetOfName(zone) match
      case Some(offset) =>
        offset
      case None =>
        zones.computeIfAbsent(zone, readZone).offsetAt(epochSecond)

  private def readZone(zone: String): TimeZoneFile =
    val file = s"/usr/share/zoneinfo/${zone}"
    // The name comes from data: keep it inside the database
    val isName = zone.matches("[A-Za-z][A-Za-z0-9_+-]*(/[A-Za-z0-9_+-]+)*")
    Option
      .when(isName && FileSystem.isFile(file))(FileSystem.readBytes(file))
      .flatMap(TimeZoneFile.parse)
      .getOrElse(throw TimeZones.unknownZone(zone))
