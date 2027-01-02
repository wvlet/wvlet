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
  private val database = "/usr/share/zoneinfo"
  private val zones    = ConcurrentHashMap[String, TimeZoneFile]()

  def zoneOffsetSeconds(zone: String, epochSecond: Long): Int = zones
    .computeIfAbsent(
      zone,
      z => TimeZoneFile.offsetOfName(z).map(TimeZoneFile.fixed).getOrElse(readZone(z))
    )
    .offsetAt(epochSecond)

  /** The file of a zone, whose name may have another case than its file */
  private def fileOf(zone: String): Option[String] =
    val exact = s"${database}/${zone}"
    if FileSystem.isFile(exact) then
      Some(exact)
    else
      zone
        .split('/')
        .foldLeft(Option(database)) { (dir, name) =>
          dir
            .filter(FileSystem.isDirectory(_))
            .flatMap(d => FileSystem.list(d).find(_.fileName.equalsIgnoreCase(name)).map(_.path))
        }
        .filter(FileSystem.isFile(_))

  private def readZone(zone: String): TimeZoneFile =
    // The name comes from data: keep it inside the database
    val isName = zone.matches("[A-Za-z][A-Za-z0-9_+-]*(/[A-Za-z0-9_+-]+)*")
    Option
      .when(isName)(fileOf(zone))
      .flatten
      .map(FileSystem.readBytes(_))
      .flatMap(TimeZoneFile.parse)
      .getOrElse(throw TimeZones.unknownZone(zone))

end TimeZoneCompatImpl
