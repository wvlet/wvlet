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

import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

/** Interval text, comparison, and arithmetic, with the results DuckDB (duckdb_jdbc 2.0.1) gives */
class IntervalTest extends UniTest:
  private def iv(s: String): Interval = Interval.parse(s)

  test("should print intervals in DuckDB's format") {
    Seq(
      "2 months 3 days 4 hours"    -> "2 months 3 days 04:00:00",
      "1 day"                      -> "1 day",
      "-1 day 2 hours"             -> "-1 day 02:00:00",
      "1 year 14 months"           -> "2 years 2 months",
      "36 hours"                   -> "36:00:00",
      "00:00:01.5"                 -> "00:00:01.5",
      "-00:00:01.5"                -> "-00:00:01.5",
      "00:00:00.000001"            -> "00:00:00.000001",
      "1 day -1 hour"              -> "1 day -01:00:00",
      "100 hours 1 microsecond"    -> "100:00:00.000001",
      "1 y 2 mon 3 d 4 h 5 m 6 s"  -> "1 year 2 months 3 days 04:05:06",
      "2 weeks"                    -> "14 days",
      "1 decade"                   -> "10 years",
      "3 quarters"                 -> "9 months",
      "1 millennium"               -> "1000 years",
      "1.5 months"                 -> "1 month 15 days",
      "1.5 hours"                  -> "01:30:00",
      "0.5 years"                  -> "6 months",
      "1.5 days"                   -> "1 day 12:00:00",
      "1h"                         -> "01:00:00",
      "90 minutes"                 -> "01:30:00",
      "1 day ago"                  -> "-1 day",
      "1:30"                       -> "01:30:00",
      "1 day 01:02:03.5"           -> "1 day 01:02:03.5",
      "-1 year -2 months"          -> "-1 year -2 months",
      "1 year -2 months"           -> "10 months",
      "0 seconds"                  -> "00:00:00",
      "2 months 3 days 04:00:00"   -> "2 months 3 days 04:00:00",
      "1 month 2 days 00:00:01.25" -> "1 month 2 days 00:00:01.25"
    ).foreach { (in, out) =>
      iv(in).toString shouldBe out
    }
  }

  test("should reject text that is not an interval") {
    Seq("abc", "+1 day", "P1Y2M3DT4H5M6S", "", "1 fortnight", "99999999999999999999 seconds")
      .foreach { s =>
        Interval.tryParse(s) shouldBe None
      }
    intercept[WvletLangException] {
      Interval.parse("abc")
    }
  }

  test("should read a time with a trailing colon or space as DuckDB does") {
    Seq(
      "00:00:"    -> "00:00:00",
      "1:"        -> "01:00:00",
      "-1:"       -> "-01:00:00",
      "1:2:"      -> "01:02:00",
      "1:2:3:"    -> "01:02:03",
      "1:2:3 "    -> "01:02:03",
      "2 days 1:" -> "2 days 01:00:00"
    ).foreach { (in, out) =>
      iv(in).toString shouldBe out
    }
    Seq("1::", "1::3", "1: ", "1:2 ", "1:2: ", "1:60:", "1:.5", "1:2:.5").foreach { s =>
      Interval.tryParse(s) shouldBe None
    }
  }

  test("should compare intervals after normalizing days and months") {
    iv("1 day") shouldNotBe iv("24 hours")
    Interval.compare(iv("1 day"), iv("24 hours")) shouldBe 0
    Interval.compare(iv("1 month"), iv("30 days")) shouldBe 0
    Interval.compare(iv("1 month"), iv("720 hours")) shouldBe 0
    Interval.compare(iv("1 day"), iv("25 hours")) shouldBe -1
    Interval.compare(iv("1 month"), iv("29 days 23 hours")) shouldBe 1
    // Borrowing keeps remainders non-negative: 1 month -1 hour is 29 days 23 hours
    Interval.compare(iv("1 month -1 hour"), iv("29 days 23 hours")) shouldBe 0
    Interval.compare(iv("1 month -1 hour"), iv("30 days 23 hours")) shouldBe -1
    Interval.key(iv("1 month")) shouldBe Interval.key(iv("720 hours"))
    Doubles.boxedKey(iv("1 day")) shouldBe Doubles.boxedKey(iv("24 hours"))
    ValueOps.compare(iv("1 day"), iv("30 hours")) shouldBe -1
  }

  test("should multiply and divide as DuckDB does") {
    Seq(
      Interval.times(iv("1 day"), 3L)                      -> "3 days",
      Interval.times(iv("1 day"), 1.5)                     -> "1 day 12:00:00",
      Interval.times(iv("1 month"), 1.5)                   -> "1 month 15 days",
      Interval.times(iv("1 month"), 0.1)                   -> "3 days",
      Interval.times(iv("1 microsecond"), 0.5)             -> "00:00:00",
      Interval.times(iv("3 microseconds"), 0.5)            -> "00:00:00.000002",
      Interval.times(iv("-3 microseconds"), 0.5)           -> "-00:00:00.000002",
      Interval.times(iv("1 day"), -0.5)                    -> "-12:00:00",
      Interval.divide(iv("1 day 1 hour"), 2)               -> "12:30:00",
      Interval.divide(iv("1 day"), 7)                      -> "03:25:42.857143",
      Interval.divide(iv("2 months"), 3)                   -> "20 days",
      Interval.divide(iv("1 month"), 7)                    -> "4 days 06:51:25.6896",
      Interval.divide(iv("7 days"), 2.5)                   -> "2 days 19:12:00",
      iv("1 day").plus(iv("30 hours"))                     -> "1 day 30:00:00",
      iv("1 day").minus(iv("30 hours"))                    -> "1 day -30:00:00",
      iv("1 day").negate                                   -> "-1 day",
      Interval.difference(-(25L * Interval.MicrosPerHour)) -> "-1 day -01:00:00",
      Interval.difference(59L * Interval.MicrosPerDay + 23L * Interval.MicrosPerHour) ->
        "59 days 23:00:00"
    ).foreach { (v, out) =>
      v.toString shouldBe out
    }
    intercept[WvletLangException] {
      Interval.divide(iv("1 day"), 0)
    }
    intercept[WvletLangException] {
      Interval.times(iv("1 day"), 1e20)
    }
    intercept[WvletLangException] {
      iv("2147483647 months").plus(iv("1 month"))
    }
  }

  test("should average and take epoch seconds as DuckDB does") {
    def avg(xs: String*): String = Interval.average(xs.map(iv).reduce(_.plus(_)), xs.size).toString
    avg("1 day", "30 hours", "1 month") shouldBe "10 days 18:00:00"
    avg("1 month", "1 day", "1 hour") shouldBe "10 days 08:20:00"
    avg("1 day", "2 days") shouldBe "1 day 12:00:00"
    avg("1 microsecond", "0 microseconds") shouldBe "00:00:00.000001"
    avg("1 month -1 hour", "30 days 23 hours") shouldBe "30 days 11:00:00"

    Interval.epochSeconds(iv("1 day 1.5 seconds")) shouldBe 86401.5
    Interval.epochSeconds(iv("1 month")) shouldBe 2592000.0
    Interval.epochSeconds(iv("1 year")) shouldBe 31557600.0
    Interval.epochSeconds(iv("13 months")) shouldBe 34149600.0
    Interval.epochSeconds(iv("-13 months")) shouldBe -34149600.0
    Interval.epochSeconds(iv("1 month 2 days 00:00:01.25")) shouldBe 2764801.25
  }

  test("should build intervals of units") {
    Interval.ofFraction(1.5, Interval.MicrosPerSec, "seconds").toString shouldBe "00:00:01.5"
    Interval.ofFraction(90061.5, Interval.MicrosPerSec, "seconds").toString shouldBe "25:01:01.5"
    Interval.ofFraction(1500, Interval.MicrosPerMilli, "milliseconds").toString shouldBe
      "00:00:01.5"
    Interval.ofFraction(-1.25, Interval.MicrosPerSec, "seconds").toString shouldBe "-00:00:01.25"
    Interval.ofMicros(1500).toString shouldBe "00:00:00.0015"
    Interval.ofMonths(1, 12).toString shouldBe "1 year"
    Interval.ofDays(2, 7).toString shouldBe "14 days"
    Interval.of("day", 1.5).toString shouldBe "1 day 12:00:00"
    Interval.of("week", 2).toString shouldBe "14 days"
    intercept[WvletLangException] {
      Interval.ofFraction(Double.NaN, Interval.MicrosPerSec, "seconds")
    }
    intercept[WvletLangException] {
      Interval.ofFraction(1e300, Interval.MicrosPerSec, "seconds")
    }
  }

  test("should map the interval type to and from the compiler's type") {
    PType.fromDataType(PType.IntervalT.toDataType) shouldBe PType.IntervalT
    PType.common(PType.IntervalT, PType.Str) shouldBe PType.IntervalT
    ValueOps.cast("1 day", PType.Str, PType.IntervalT) shouldBe iv("1 day")
    ValueOps.toExternal(iv("36 hours"), PType.IntervalT) shouldBe "36:00:00"
  }

end IntervalTest
