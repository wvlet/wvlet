package wvlet.lang.engine

import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.KnownDifferences
import wvlet.lang.engine.plan.ScanFilters
import wvlet.lang.engine.udf.UdfTimeCompatImpl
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

  /** Runs `body` with a file of DuckDB that has both infinities, a finite value, and NULL */
  private def withDuckDB(sql: String): Unit =
    val conn = DuckDB.connect()
    try DuckDB.execute(conn, sql)
    finally conn.close()

  /** Writes `rows` of a number and a time, which the file holds in each type and unit */
  private def writeTimes(file: String, rows: String): Unit = withDuckDB(
    s"""copy (select i, v::date as d, v::timestamp as ts, v::timestamptz as tz,
       |  v::timestamp_s as s, v::timestamp_ms as ms, v::timestamp_ns as ns
       |from (values ${rows}) t(i, v)) to ${file} (format parquet)""".stripMargin
  )

  private def withInfinities(body: String => Unit): Unit =
    val dir  = Files.createTempDirectory("wvlet-infinite-dates")
    val file = dir.resolve("t.parquet")
    try
      writeTimes(s"'${file}'", "(1, 'infinity'), (2, '-infinity'), (3, '2024-01-05'), (4, null)")
      body(s"'${file}'")
    finally
      FileSystem.deleteRecursively(IOPath.parse(dir.toString))

  private val infiniteColumns = Seq("d", "ts", "tz", "s", "ms", "ns")

  /** The values of `x` in the order of the rows, as one text */
  private def listed(x: String, file: String) =
    s"(select string_agg(coalesce((${x})::varchar, 'null'), ',' order by i) from ${file})"

  test("should tell infinite dates and timestamps of a file from finite ones") {
    withInfinities { file =>
      same(
        (
          for
            f <- Seq("isfinite", "isinf")
            c <- infiniteColumns
          yield listed(s"${f}(${c})", file)
        )*
      )
    }
  }

  test("should give NULL for the parts of infinite dates and timestamps") {
    withInfinities { file =>
      val parts = Seq(
        "year(x)",
        "quarter(x)",
        "month(x)",
        "day(x)",
        "dayofmonth(x)",
        "dayofweek(x)",
        "isodow(x)",
        "dayofyear(x)",
        "week(x)",
        "weekofyear(x)",
        "isoyear(x)",
        "hour(x)",
        "minute(x)",
        "second(x)",
        "year(x) * 100 + month(x)",
        "case when year(x) > 2000 then 'late' else 'other' end",
        "date_part('year', x)",
        "date_part('ms', x)",
        "extract(year from x)",
        "extract(week from x)",
        "epoch(x)",
        "epoch_ms(x)",
        "dayname(x)",
        "monthname(x)",
        "last_day(x)",
        "date_diff('day', x, x)",
        "date_diff('month', x, date '2024-03-01')",
        "date_diff('hour', timestamp '2024-01-01 00:00:00', x)",
        "date_sub('day', x, x)"
      )
      same(
        (
          for
            p <- parts
            c <- infiniteColumns
            // DuckDB has no epoch_ms of TIMESTAMP_NS
            if p != "epoch_ms(x)" || c != "ns"
          yield listed(p.replace("x", c).replace(s"e${c}tract", "extract"), file)
        )*
      )
    }
  }

  test("should keep infinite dates and timestamps when they are truncated or printed") {
    withInfinities { file =>
      same(
        (
          for
            f <- Seq(
              "date_trunc('year', x)::timestamp",
              "date_trunc('week', x)::timestamp",
              "date_trunc('hour', x)",
              "strftime(x, '%Y-%m')",
              "x"
            )
            c <- infiniteColumns
          yield listed(f.replace("x", c), file)
        )*
      )
    }
  }

  test("should filter infinite timestamps of a file by any bound") {
    withInfinities { file =>
      val wrong =
        for
          op    <- Seq("<", "<=", "=", ">=", ">")
          bound <- Seq(
            "1500-01-01 00:00:00",
            "1677-09-21 00:12:43.145224",
            "2024-01-05 00:00:00",
            "2262-04-11 23:47:16.854775",
            "2500-01-01 00:00:00",
            "infinity",
            "-infinity"
          )
          c <- infiniteColumns
          // DuckDB fails on a TIMESTAMP that TIMESTAMP_NS can't hold, so the rows are those of ts
          q =
            (c: String) =>
              s"(select string_agg(i::varchar, ',' order by i) from ${file} where ${c} ${op} timestamp '${bound}')"
          duckdb = results(q("ts"))._1
          engine = results(q(c))._2
          if duckdb != engine
        yield s"${c} ${op} ${bound}: ${engine} instead of ${duckdb}"
      wrong.mkString("\n") shouldBe ""
      same(
        (
          for
            c  <- infiniteColumns
            op <- Seq("in", "not in")
          yield s"""(select string_agg(i::varchar, ',' order by i) from ${file}
                   |where ${c} ${op} (timestamp 'infinity', timestamp '2024-01-05'))""".stripMargin
        )*
      )
      // The keys of the other side filter the scan of a join too
      same(
        infiniteColumns.map(c =>
          s"""(select string_agg(l.i::varchar, ',' order by l.i) from ${file} l
             |join (select ts from ${file} where i < 3 and not isfinite(ts)) r on l.${c} = r.ts)"""
            .stripMargin
        )*
      )
    }
  }

  test("should find the infinite timestamps of a file by a range of keys up to them") {
    withInfinities { file =>
      Seq("infinity" -> Long.MaxValue, "-infinity" -> -Long.MaxValue).foreach { (v, micros) =>
        // No finite value, whose statistics would keep the rows
        val one = file.replace("t.parquet", s"${v}.parquet")
        writeTimes(one, s"(1, '${v}')")
        val source = ParquetSource("one", one.replace("'", ""))
        for
          c    <- infiniteColumns.filter(_ != "d")
          keys <- Seq(Seq(micros), Seq(0L, micros))
        do
          val t      = source.schema.fields.find(_.name == c).get.ptype
          val filter = ScanFilters.valuesFilter(c, t, keys)
          (c, source.scan(ScanSpec(filter = filter)).map(_.size).sum) shouldBe (c, 1)
      }
    }
  }

  test("should keep the partition of infinite dates whole below a window") {
    withInfinities { file =>
      same(
        (
          for
            c     <- Seq("d", "ts")
            key   <- Seq("year(x)", "date_trunc('year', x)", "date_trunc('month', x)")
            where <- Seq(
              "x >= date '2024-01-02'",
              "x > date '2023-12-31'",
              "x <= date '2024-01-07'",
              "x < date '2025-01-01'",
              "x = date '2024-01-05'",
              "x between date '2024-01-02' and date '2024-02-01'",
              "date_trunc('year', x) > date '2024-01-01'",
              "year(x) = 2024",
              "year(x) is null"
            )
          yield s"""(select string_agg(concat(i, ':', n), ',' order by i) from (
                   |  select i, ${c}, count(*) over (partition by ${key.replace("x", c)}) as n
                   |  from ${file}) t where ${where.replace("x", c)})""".stripMargin
        )*
      )
    }
  }

  // Constants, and texts of rows
  private val infiniteTexts = Seq("infinity", "-infinity", "INFINITY", " -Infinity ")

  test("should read infinity as a date or timestamp") {
    same(
      (
        for
          t <- Seq(
            "date",
            "timestamp",
            "timestamptz",
            "timestamp_s",
            "timestamp_ms",
            "timestamp_ns"
          )
          s <- infiniteTexts
          x <- Seq(
            s"cast('${s}' as ${t})",
            s"try_cast(concat('${s}', repeat('x', i::int)) as ${t})"
          )
        yield x
      )*
    )
    same(
      "date 'infinity'",
      "timestamp '-infinity'",
      "'infinity'::date::timestamp",
      "'-infinity'::timestamp::date",
      "'infinity'::timestamptz::timestamp",
      "date '2020-01-01' < 'infinity'",
      "'infinity'::date = 'infinity'::timestamp",
      "(select count(distinct d) from (values (date 'infinity'), ('INFINITY'::date)) t(d))",
      "cast(['infinity', null, '2020-01-01'] as date[])",
      "(select string_agg(d::varchar, ',' order by d) from (values ('infinity'::date), ('2020-01-01'), ('-infinity')) t(d))"
    )
    // Other texts around the word are still malformed, and a time of day has no infinity
    same(
      (
        for
          t <- Seq("date", "timestamp", "timestamptz")
          s <- Seq(
            "+infinity",
            "- infinity",
            "infinit",
            "infinity x",
            "infinity UTC",
            "infinity+00"
          )
        yield s"try_cast('${s}' as ${t})"
      )*
    )
    same("try_cast('infinity' as time)", "try_cast(timestamp 'infinity' as time)")
  }

  test("should read infinity and epoch by any format of strptime") {
    same(
      (
        for
          s <- infiniteTexts ++ Seq("epoch", " EPOCH ", "x", "-epoch", "infinity x", "2020-01-02")
          f <- Seq("'%Y-%m-%d'", "'%Y-%m-%d %z'", "['%Y', '%d/%m/%Y']")
        yield s"try_strptime(concat('${s}', repeat('x', i::int)), ${f})"
      )*
    )
    same("strptime('-infinity', '%Y')", "strptime('epoch', '%d.%m.%Y')")
  }

  test("should give a user-defined function infinite timestamps and take them back") {
    val udfTime = new UdfTimeCompatImpl {}
    Seq(-Long.MaxValue, -Long.MaxValue + 1, -1500001L, -1000000L, -1L, 0L, 1L, Long.MaxValue)
      .foreach { micros =>
        udfTime.hostTimestampMicros(udfTime.timestampToHost(micros)) shouldBe Some(micros)
      }
  }

  test("should keep infinite dates and timestamps in arithmetic") {
    same(
      (
        for
          v <- Seq("infinity", "-infinity")
          t <- Seq("date", "timestamp", "timestamptz")
          x <- Seq(
            "x + interval 1 day",
            "x - interval 1 day",
            "x + interval 1 month",
            "x - interval 13 month",
            "x + interval 5 hour",
            "x - interval 5 hour",
            "date_add(x, interval 1 year)",
            "greatest(x, '2020-01-01')",
            "year(x)"
          )
        yield x.replace("x", s"(concat('${v}', repeat('x', i::int))::${t})")
      )*
    )
    same(
      "date 'infinity' + 1",
      "date 'infinity' - 1",
      "date '-infinity' + (i::int + 1)",
      "date '-infinity' - (i::int + 1)",
      "date 'infinity' + time '01:00:00'",
      "'-infinity'::date + time '01:00:00'",
      "(select median(d) from (values (date 'infinity'), (date '2020-01-01'), (date '-infinity')) t(d))",
      "(select median(d) from (values (timestamp 'infinity'), (timestamp '2020-01-01')) t(d))",
      "(select quantile_disc(d, 0.5) from (values (timestamp 'infinity'), (timestamp '2020-01-01')) t(d))"
    )
    val noValue =
      for
        x <- Seq(
          "timestamp 'infinity' - timestamp '2020-01-01'",
          "timestamp '2020-01-01' - timestamp '-infinity'",
          "timestamp '2020-01-01' - date 'infinity'",
          "timestamptz 'infinity' - timestamptz 'infinity'",
          "len(range(timestamp '2020-01-01', timestamp 'infinity', interval 1 day))",
          "len(generate_series(timestamp 'infinity', timestamp '2020-01-01', interval 1 month))",
          "len(generate_series(timestamp '-infinity', timestamp '2020-01-01', interval 1 month))",
          "(select count(*) from range(timestamp '2020-01-01', timestamp 'infinity', interval 1 day))",
          "timestamp 'infinity'::time"
        )
        (d, e) = results(x)
        if !d.startsWith("error:") || !e.startsWith("error:")
      yield s"${x}: ${d}, ${e}"
    noValue.mkString("\n") shouldBe ""
  }

  test("should average dates and timestamps to the infinity among them") {
    val rows =
      "(values (1, '2000-01-01'), (2, '-infinity'), (3, '2000-01-03'), (4, '2000-01-05')," +
        " (5, null), (6, 'infinity'), (7, 'infinity'), (8, '2000-01-08')) v(i, s)"
    same(
      (
        for
          t <- Seq("date", "timestamp", "timestamptz")
          x <- Seq(
            "(select avg(d) from t)",
            "(select avg(d) from t where i < 6)",
            "(select avg(d) from t where i > 2)",
            "(select avg(d) from t where i = 5)",
            "(select avg(d) filter (where i in (1, 3)) from t)",
            "(select avg(distinct d) from t where i in (6, 7, 8))",
            "(select string_agg(coalesce(a::varchar, 'null'), ',' order by g) from (select i % 3 as g, avg(d) as a from t group by 1) u)",
            "(select string_agg(coalesce(a::varchar, 'null'), ',' order by i) from (select i, avg(d) over (order by i rows between 1 preceding and current row) as a from t) u)",
            "(select string_agg(coalesce(a::varchar, 'null'), ',' order by i) from (select i, avg(d) over (partition by i % 2) as a from t) u)",
            "(select string_agg(coalesce(a::varchar, 'null'), ',' order by i) from (select i, median(d) over (partition by i % 2) as a from t where i in (1, 3, 4)) u)"
          )
        yield s"(with t as (select i, s::${t} as d from ${rows}) select ${x})"
      )*
    )
    same(
      "cast(timestamptz '2020-01-01 01:02:03.456789+00' as timestamptz_ns)",
      "cast(timestamptz 'infinity' as timestamptz_ns)",
      "try_cast(timestamptz '-infinity' as timestamptz_ns)"
    )
    // Each part of the average draws its own values of a volatile argument
    val drawn = "avg(case when random() < 0.5 then timestamp '2020-01-01' end)"
    Seq(
      s"${drawn} as a from range(500) t(n) group by n",
      s"${drawn} over (partition by n) as a from range(500) t(n)"
    ).foreach(q => results(s"(select count(*) from (select ${q}) u)")._2 shouldContain "500")
    // A time of day has no infinity
    same(
      "(select avg(d) from (values (time '01:00:00'), (time '03:00:00')) t(d))",
      "(select max(a) from (select avg(d) over () as a from (values (time '01:00:00'), (time '03:00:00')) t(d)) u)"
    )
  }

end EngineDateRangeTest
