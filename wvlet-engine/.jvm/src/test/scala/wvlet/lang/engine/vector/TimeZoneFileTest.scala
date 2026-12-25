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

import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneId
import java.time.ZoneOffset

/** Compares the time zone rules that Scala Native reads from system files with the JDK's */
class TimeZoneFileTest extends UniTest:
  private def zoneFile(name: String) = Path.of("/usr/share/zoneinfo", name)

  // Zones whose rules differ in kind: none, both hemispheres, a half-hour shift, a change on
  // another day than Sunday, times past midnight, and a rule with a negative summer time
  private val names = List(
    "Asia/Tokyo",
    "Asia/Kolkata",
    "America/New_York",
    "America/Sao_Paulo",
    "Europe/London",
    "Europe/Dublin",
    "Australia/Sydney",
    "Australia/Lord_Howe",
    "Pacific/Chatham",
    "America/St_Johns",
    "Asia/Jerusalem",
    "Asia/Kathmandu"
  )

  private def second(year: Int) =
    LocalDate.of(year, 1, 1).atStartOfDay(ZoneOffset.UTC).toEpochSecond

  test("should give the offsets of the JDK before, during, and after the listed transitions") {
    if !Files.exists(zoneFile("Asia/Tokyo")) then
      skip("no time zone database on this machine")
    names.foreach { name =>
      val zone                 = TimeZoneFile.parse(Files.readAllBytes(zoneFile(name))).get
      val rules                = ZoneId.of(name).getRules
      def check(t: Long): Unit =
        val expected = rules.getOffset(Instant.ofEpochSecond(t)).getTotalSeconds
        if zone.offsetAt(t) != expected then
          fail(s"${name} at ${Instant.ofEpochSecond(t)}: ${zone.offsetAt(t)}, not ${expected}")
      (second(1970) until second(2100) by 86400L * 5 + 3599).foreach(check)
      // The seconds around each change
      Iterator
        .iterate(rules.nextTransition(Instant.ofEpochSecond(second(1970))))(t =>
          rules.nextTransition(t.getInstant)
        )
        .takeWhile(t => t != null && t.toEpochSecond < second(2100))
        .foreach { t =>
          check(t.toEpochSecond - 1)
          check(t.toEpochSecond)
        }
    }
  }

  test("should read zones written as offsets") {
    List("+09:00", "-0330", "UTC+9", "GMT-3", "+18", "UTC+05:45").foreach { name =>
      TimeZoneFile.offsetOfName(name) shouldBe
        Some(ZoneId.of(name).getRules.getOffset(Instant.EPOCH).getTotalSeconds)
    }
    List("+19", "+09:75", "Asia/Tokyo", "").foreach(TimeZoneFile.offsetOfName(_) shouldBe None)
  }

  test("should refuse what is not a time zone file") {
    TimeZoneFile.parse("# a text file".getBytes) shouldBe None
    TimeZoneFile.parse(Array.emptyByteArray) shouldBe None
  }

end TimeZoneFileTest
