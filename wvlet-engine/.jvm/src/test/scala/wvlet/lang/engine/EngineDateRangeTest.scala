package wvlet.lang.engine

import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.KnownDifferences
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.TimeZones
import wvlet.lang.engine.vector.ValueOps
import wvlet.lang.engine.generated.DuckDB
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.nio.file.Files

/** Dates and timestamps that the calendar or their type doesn't have fail, as in DuckDB */
class EngineDateRangeTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def results(x: String): (String, String) =
    // Over rows too, so that the functions don't run on constants only
    val q = s"select (${x})::varchar as x from range(1) t(i)"
    runner.results(KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", ""))

  private def same(xs: String*): Unit =
    val wrong = xs.flatMap { x =>
      val (d, e) = results(x)
      Option.when(d != e || d.startsWith("error:"))(s"${x}\n  duckdb: ${d}\n  engine: ${e}")
    }
    wrong.mkString("\n") shouldBe ""

  private def fails(xs: String*): Unit =
    val wrong = xs.flatMap { x =>
      val (d, e) = results(x)
      Option.unless(
        d.startsWith("error:") && (e.contains("out of range") || e.contains("not in timestamp"))
      )(s"${x}\n  duckdb: ${d}\n  engine: ${e}")
    }
    wrong.mkString("\n") shouldBe ""

  test("should add days to a date only within the range of dates") {
    same("date '2024-01-01' + 100000", "date '2024-01-01' - 30", "date '2024-02-28' + (i::int + 2)")
    fails(
      "date '2024-01-01' + 2147483647",
      "date '2024-01-01' + (i::int + 2147463924)",
      "date '2024-01-01' - (-2147483648)"
    )
  }

  test("should read the parts of a date past the range of timestamps") {
    for d <- Seq("(date '2000-01-15' + (i::int + 1800000000))", "(date '2000-01-15' - 800000000)")
    do
      same(
        s"year(${d})",
        s"year(${d}) * 100 + month(${d})",
        s"extract(day from ${d})",
        s"quarter(${d})",
        s"dayofweek(${d})",
        s"isodow(${d})",
        s"dayofyear(${d})",
        s"week(${d})",
        s"isoyear(${d})",
        s"monthname(${d})",
        s"dayname(${d})"
      )
    same("last_day(date '2000-01-15' + (i::int + 1800000000))")
    // These go through the microseconds of a timestamp: DuckDB has a value for most of them
    for f <- Seq("date_diff('day', date '1970-01-01', x)", "strftime(x, '%Y')", "epoch(x)") do
      results(f.replace("x", "(date '2000-01-15' + (i::int + 1800000000))"))._2 shouldContain
        "not in timestamp range"
  }

  test("should make only dates that the calendar has") {
    same(
      "make_date(2024, 2, 29)",
      "make_date(2000, 2, 29 + i::int)",
      "make_date(5881580, 7, 10)",
      "make_date(1969, 12, 31)",
      "make_date(1970, 1, 1)"
    )
    fails(
      "make_date(2024, 2, 30)",
      "make_date(2023, 2, 29 + i::int)",
      "make_date(1900, 2, 29)",
      "make_date(2024, 13, 1)",
      "make_date(2024, 2, 0)",
      "make_date(5881580, 7, 11)",
      "make_date(5881580, 12, 31)",
      "make_date(-5877641, 6, 24)"
    )
  }

  test("should make only times that a day has") {
    same(
      "make_timestamp(2024, 1, 1, 23, 59, 59.5)",
      "make_timestamp(2024, 1, 1, 24, 0, 0)",
      "make_timestamp(2024, 1, 1, 0, 0, 60)",
      "make_timestamp(2024, 1, 1, 0, 0, 60.5)",
      "make_timestamp(2024, 1, 1, 0, 0, 59.9999999)",
      "make_timestamp(2024, 1, 1, 0, 0, 60.9999999)"
    )
    fails(
      "make_timestamp(2024, 1, 1, 25 + i::int, 0, 0)",
      "make_timestamp(2024, 1, 1, 24, 0, 0.5)",
      "make_timestamp(2024, 1, 1, 0, 60, 0)",
      "make_timestamp(2024, 1, 1, 0, 0, 61.0)",
      "make_timestamp(2024, 1, 1, 0, 0, 61.5)",
      "make_timestamp(2024, 1, 1, 0, 0, -1)",
      "make_timestamp(2024, 2, 30, 0, 0, 0)",
      "make_timestamp(300000, 1, 1, 0, 0, 0)",
      "make_timestamp(9223372036854775807)"
    )
  }

  test("should read epochs only within the range of timestamps") {
    same("epoch_ms(9223372036854775)", "epoch_ms(-1)", "epoch_ms(i)")
    fails(
      "epoch_ms(1704067200123456789)",
      "to_timestamp('nan'::double)",
      "to_timestamp(1e300)",
      "to_timestamp('infinity'::double)"
    )
  }

  test("should read only whole offsets of a time zone, within the range of timestamps") {
    def cast(text: String) = s"try_cast(case when i = 0 then '${text}' end as timestamptz) is null"
    same(
      Seq(
        "+9:30",
        "-5:30",
        "+930",
        "+09:3",
        "+09:",
        "+093",
        "+0:930",
        "+09",
        "+0930",
        "+09:30",
        "-05",
        "+09:75"
      ).map(z => cast(s"2024-01-01 10:00:00${z}"))*
    )
    same(
      cast("294247-01-10 04:00:54.775806-01"),
      cast("294247-01-10 04:00:54.775807"),
      cast("294247-01-10 04:00:54.775806"),
      "'2024-01-01 10:00:00+09:30'::timestamptz"
    )
  }

  test("should convert times of a zone only within the range of timestamps") {
    val last = "'294247-01-10 00:00:00'::timestamp"
    same(
      s"${last} at time zone 'America/Caracas'",
      "'294247-01-10 04:00:00 UTC'::timestamptz",
      "('294247-01-10 04:00:00+00'::timestamptz) at time zone 'America/New_York'",
      "timestamp '2024-03-10 02:30:00' at time zone 'America/New_York'",
      "timestamp '2024-11-03 01:30:00' at time zone 'America/New_York'",
      "timestamp '2024-07-01 12:00:00' at time zone 'America/New_York'"
    )
    fails(
      "'294247-01-10 04:00:00 America/New_York'::timestamptz",
      s"${last} at time zone 'America/New_York'",
      "('294247-01-10 04:00:00+00'::timestamptz) at time zone 'Asia/Tokyo'"
    )
    TimeZones.toInstant(Long.MaxValue, "America/New_York") shouldBe Long.MaxValue
    TimeZones.toLocal(-Long.MaxValue, "Asia/Tokyo") shouldBe -Long.MaxValue
  }

  test("should read the names of time zones in any case") {
    same(
      "timestamptz '2024-01-01 00:00:00+00' at time zone 'utc'",
      "timestamptz '2024-01-01 00:00:00+00' at time zone 'asia/tokyo'",
      "timestamptz '2024-01-01 00:00:00+00' at time zone 'etc/gmt+9'",
      "timestamptz '2024-01-01 00:00:00+00' at time zone 'UTC+9'",
      "'2024-01-01 10:00:00 gmt'::timestamptz",
      "try_cast('2024-01-01 10:00:00 asia/nowhere' as timestamptz) is null"
    )
  }

  test("should compute with dates past the timestamps only where days are enough") {
    same("date '2024-02-29' - timestamp '2024-01-01'")
    fails(
      "date_trunc('month', make_date(300000, 1, 1 + i::int))",
      "date_trunc('hour', make_date(300000, 1, 1 + i::int))",
      "make_date(300000, 1, 1 + i::int) - timestamp '2024-01-01'"
    )
  }

  test("should cast dates and timestamps only within the range of the other type") {
    fails("'294247-01-11'::date::timestamp")
    same("'294247-01-10'::date::timestamp", "'294247-01-10 04:00:54'::timestamp::date")
    ValueOps.cast(Int.MaxValue, PType.Date, PType.Timestamp) shouldBe Long.MaxValue
    ValueOps.cast(-Int.MaxValue, PType.Date, PType.TimestampTz) shouldBe -Long.MaxValue
    ValueOps.cast(Long.MaxValue, PType.Timestamp, PType.Date) shouldBe Int.MaxValue
  }

  test("should name the value of a DECIMAL that a BIGINT can't hold") {
    results("cast((i + 1)::decimal(38,0) * 100000000000000000000 as bigint)")._2 shouldContain
      "Could not convert '100000000000000000000'"
  }

  test("should fail for an interval past the range in Trino's date_add") {
    def engine(x: String) =
      val q = s"select ${x} as x from range(1) t(i)"
      runner
        .results(
          KnownDifferences.Entry(
            q,
            "",
            KnownDifferences.Language.Sql,
            q,
            "",
            "",
            oracle = Some("select 1")
          )
        )
        ._2
    engine("date_add('month', 1, date '2024-01-31')") shouldContain "2024-02-29"
    engine("date_add('day', 1, date '2024-01-31')") shouldContain "2024-02-01"
    engine("date_add('hour', 1, timestamp '2024-01-31 00:00:00')") shouldContain "01:00"
    for unit <- Seq("year", "month", "week", "day", "hour", "second") do
      (unit, engine(s"date_add('${unit}', 4611686018427387904 + i, date '2024-01-31')")) shouldMatch {
        case (_, s: String) if s.contains("range") =>
      }
  }

  test("should tell infinite dates and timestamps of a file from finite ones") {
    val dir  = Files.createTempDirectory("wvlet-infinite-dates")
    val file = dir.resolve("t.parquet")
    try
      val conn = DuckDB.connect()
      try DuckDB.execute(
          conn,
          s"""copy (select i, v::date as d, v::timestamp as ts, v::timestamptz as tz
             |from (values (1, 'infinity'), (2, '-infinity'), (3, '2024-01-05'), (4, null)) t(i, v))
             |to '${file}' (format parquet)""".stripMargin
        )
      finally conn.close()
      same(
        (
          for
            f <- Seq("isfinite", "isinf")
            c <- Seq("d", "ts", "tz")
          yield s"(select string_agg(coalesce(${f}(${c})::varchar, 'null'), ',' order by i) from '${file}')"
        )*
      )
    finally
      FileSystem.deleteRecursively(IOPath.parse(dir.toString))
  }

end EngineDateRangeTest
