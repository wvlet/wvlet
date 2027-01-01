package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

import java.time.LocalDate
import java.time.ZoneId
import java.time.ZonedDateTime

class CronScheduleTest extends UniTest:

  private val utc = ZoneId.of("UTC")

  private def at(s: String): ZonedDateTime = ZonedDateTime.parse(s)

  test("fire a daily schedule at the configured time") {
    val cron = CronSchedule.parse("0 2 * * *")
    cron.nextAfter(at("2026-01-01T00:00:00Z")) shouldBe at("2026-01-01T02:00:00Z")
    cron.nextAfter(at("2026-01-01T02:00:00Z")) shouldBe at("2026-01-02T02:00:00Z")
    cron.nextAfter(at("2026-01-01T03:15:00Z")) shouldBe at("2026-01-02T02:00:00Z")
  }

  test("fire step schedules from the range start") {
    val cron = CronSchedule.parse("*/15 * * * *")
    cron.nextAfter(at("2026-01-01T00:07:00Z")) shouldBe at("2026-01-01T00:15:00Z")
    cron.nextAfter(at("2026-01-01T00:45:00Z")) shouldBe at("2026-01-01T01:00:00Z")
  }

  test("combine lists, ranges, and steps") {
    val cron = CronSchedule.parse("0 9-17/4 * * *")
    cron.nextAfter(at("2026-01-01T08:00:00Z")) shouldBe at("2026-01-01T09:00:00Z")
    cron.nextAfter(at("2026-01-01T09:00:00Z")) shouldBe at("2026-01-01T13:00:00Z")
    cron.nextAfter(at("2026-01-01T17:00:00Z")) shouldBe at("2026-01-02T09:00:00Z")

    val listed = CronSchedule.parse("5,35 0 * * *")
    listed.nextAfter(at("2026-01-01T00:05:00Z")) shouldBe at("2026-01-01T00:35:00Z")
  }

  test("match day-of-week schedules with 0 and 7 as Sunday") {
    // 2026-01-01 is a Thursday; the next Sunday is 2026-01-04
    CronSchedule.parse("0 0 * * 0").nextAfter(at("2026-01-01T00:00:00Z")) shouldBe
      at("2026-01-04T00:00:00Z")
    CronSchedule.parse("0 0 * * 7").nextAfter(at("2026-01-01T00:00:00Z")) shouldBe
      at("2026-01-04T00:00:00Z")
  }

  test("match either day field when both are restricted") {
    // Standard cron: day-of-month 1 OR Monday. From Jan 2, Monday Jan 5 comes before Feb 1
    val cron = CronSchedule.parse("0 0 1 * 1")
    cron.nextAfter(at("2026-01-02T00:00:00Z")) shouldBe at("2026-01-05T00:00:00Z")
    // From Jan 27 (after Monday Jan 26), day-of-month 1 (Feb 1, a Sunday) comes first
    cron.nextAfter(at("2026-01-27T00:00:00Z")) shouldBe at("2026-02-01T00:00:00Z")
  }

  test("match both day fields when one starts with *") {
    def next(cron: String, t: String, n: Int): List[ZonedDateTime] =
      Iterator
        .iterate(CronSchedule.parse(cron).nextAfter(at(t)))(CronSchedule.parse(cron).nextAfter)
        .take(n)
        .toList
    // Mondays that are odd days
    next("0 3 */2 * 1", "2026-01-01T03:00:00Z", 3) shouldBe
      List(at("2026-01-05T03:00:00Z"), at("2026-01-19T03:00:00Z"), at("2026-02-09T03:00:00Z"))
    // Days 1 and 15 that are a Sunday, Tuesday, Thursday, or Saturday
    next("0 3 1,15 * */2", "2026-01-02T00:00:00Z", 3) shouldBe
      List(at("2026-01-15T03:00:00Z"), at("2026-02-01T03:00:00Z"), at("2026-02-15T03:00:00Z"))
    next("0 3 */2 * *", "2026-01-30T03:00:00Z", 3) shouldBe
      List(at("2026-01-31T03:00:00Z"), at("2026-02-01T03:00:00Z"), at("2026-02-03T03:00:00Z"))
    next("0 3 * * */2", "2026-01-01T03:00:00Z", 2) shouldBe
      List(at("2026-01-03T03:00:00Z"), at("2026-01-04T03:00:00Z"))
    // February 29 on a Sunday or Saturday
    next("0 0 29 2 */6", "2032-03-01T00:00:00Z", 1) shouldBe List(at("2048-02-29T00:00:00Z"))
    CronSchedule.parse("0 0 30 2 */2").canFire shouldBe false
  }

  test("refuse a step after a single value") {
    def message(cron: String) = intercept[WvletLangException](CronSchedule.parse(cron)).getMessage
    message("5/15 * * * *") shouldContain
      "write '5-59/15' to start at 5, or '5' for only that value"
    message("0 0 * * 1/2") shouldContain "write '1-6/2'"
    message("0 23/2 * * *") shouldContain "write '23'"
    CronSchedule.parse("5-59/15 * * * *").minutes shouldBe Set(5, 20, 35, 50)
  }

  test("evaluate schedules in the given time zone") {
    val cron  = CronSchedule.parse("0 2 * * *")
    val tokyo = ZoneId.of("Asia/Tokyo")
    val next  = cron.nextAfter(ZonedDateTime.of(2026, 1, 1, 0, 0, 0, 0, tokyo))
    next shouldBe ZonedDateTime.of(2026, 1, 1, 2, 0, 0, 0, tokyo)
  }

  test("reject malformed cron expressions") {
    List("0 2 * *", "x * * * *", "99 * * * *", "* 30-2 * * *", "*/0 * * * *").foreach { expr =>
      val e = intercept[WvletLangException] {
        CronSchedule.parse(expr)
      }
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    }
  }

  test("report schedules that can never fire") {
    // February 30 does not exist
    val e = intercept[WvletLangException] {
      CronSchedule.parse("0 0 30 2 *").nextAfter(at("2026-01-01T00:00:00Z"))
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("find the most recent fire at or before a time") {
    val cron = CronSchedule.parse("0 2 * * *")
    cron.prevAtOrBefore(at("2026-01-01T10:00:00Z")) shouldBe at("2026-01-01T02:00:00Z")
    // A time before today's fire returns yesterday's fire
    cron.prevAtOrBefore(at("2026-01-01T01:59:00Z")) shouldBe at("2025-12-31T02:00:00Z")
    // An exact fire time returns itself (seconds are truncated to the minute)
    cron.prevAtOrBefore(at("2026-01-01T02:00:45Z")) shouldBe at("2026-01-01T02:00:00Z")
    // Month-restricted schedules skip back across months
    CronSchedule.parse("30 6 15 3 *").prevAtOrBefore(at("2026-01-10T00:00:00Z")) shouldBe
      at("2025-03-15T06:30:00Z")
  }

  test("report schedules that never fired in the past") {
    val e = intercept[WvletLangException] {
      CronSchedule.parse("0 0 30 2 *").prevAtOrBefore(at("2026-01-01T00:00:00Z"))
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  // The clocks of Los Angeles skip 02:00-03:00 on 2026-03-08, and 01:00-02:00 of 2026-11-01 comes
  // twice
  private val losAngeles = ZoneId.of("America/Los_Angeles")

  /** The local times and offsets at which a schedule fires on a day */
  private def firesOn(expr: String, day: String, zone: ZoneId = losAngeles): List[String] =
    val cron  = CronSchedule.parse(expr)
    val start = LocalDate.parse(day).atStartOfDay(zone)
    val end   = LocalDate.parse(day).plusDays(1).atStartOfDay(zone)
    val fires =
      Iterator
        .iterate(cron.nextAfter(start.minusMinutes(1)))(cron.nextAfter)
        .takeWhile(_.isBefore(end))
        .toList
    // The other searches agree
    val minutes = Iterator.iterate(start)(_.plusMinutes(1)).takeWhile(_.isBefore(end)).toList
    minutes.filter(cron.matches) shouldBe fires
    minutes.foreach { t =>
      fires.findLast(!_.isAfter(t)).foreach(f => cron.prevAtOrBefore(t) shouldBe f)
    }
    fires.map(t => s"${t.toLocalTime}${t.getOffset}")

  test("fire once for a time that the clocks skip or repeat") {
    firesOn("0 2 * * *", "2026-03-08") shouldBe List("03:00-07:00")
    firesOn("15,45 2 * * *", "2026-03-08") shouldBe List("03:00-07:00")
    firesOn("30 1-3 * * *", "2026-03-08") shouldBe List("01:30-08:00", "03:00-07:00", "03:30-07:00")
    firesOn("30 1 * * *", "2026-11-01") shouldBe List("01:30-07:00")
    firesOn("0 2 * * *", "2026-11-01") shouldBe List("02:00-08:00")
    // On the days around the change, nothing is special
    firesOn("0 2 * * *", "2026-03-09") shouldBe List("02:00-07:00")
    firesOn("0 2 * * 1", "2026-03-08") shouldBe Nil
  }

  test("follow real time with * for the minutes or hours when the clocks change") {
    firesOn("0 * * * *", "2026-03-08").size shouldBe 23
    firesOn("0 * * * *", "2026-11-01").size shouldBe 25
    firesOn("0 0-23 * * *", "2026-11-01").size shouldBe 25
    firesOn("*/15 * * * *", "2026-03-08").size shouldBe 92
    firesOn("*/30 1 * * *", "2026-11-01") shouldBe
      List("01:00-07:00", "01:30-07:00", "01:00-08:00", "01:30-08:00")
  }

  test("fire on days whose midnight the clocks skip or repeat") {
    val santiago = ZoneId.of("America/Santiago")
    firesOn("0 0 * * *", "2026-09-06", santiago) shouldBe List("01:00-03:00")
    val havana = ZoneId.of("America/Havana")
    firesOn("30 0 1 11 *", "2026-11-01", havana) shouldBe List("00:30-04:00")
    CronSchedule
      .parse("30 0 1 11 *")
      .nextAfter(at("2026-01-01T12:00:00Z").withZoneSameInstant(havana)) shouldBe
      ZonedDateTime.of(2026, 11, 1, 0, 30, 0, 0, havana)
  }

  test("search over a repeated hour that crosses midnight") {
    // At 00:01 of 2010-11-07, the clocks went back to 23:01 of the day before
    val stJohns = ZoneId.of("America/St_Johns")
    val sunday  = ZonedDateTime.of(2010, 11, 7, 5, 0, 0, 0, stJohns)
    CronSchedule.parse("0 5 * * 0").nextAfter(sunday.minusDays(2)) shouldBe sunday
    val beforeMidnight = CronSchedule.parse("*/59 23 * * 6")
    beforeMidnight.prevAtOrBefore(sunday) shouldBe
      ZonedDateTime.ofLocal(LocalDate.parse("2010-11-06").atTime(23, 59), stJohns, sunday.getOffset)
  }

end CronScheduleTest
