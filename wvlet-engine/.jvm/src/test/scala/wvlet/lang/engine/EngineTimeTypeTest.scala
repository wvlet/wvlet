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
package wvlet.lang.engine

import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.KnownDifferences
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.sql.DriverManager

/** TIME values: microseconds since midnight, compared with DuckDB */
class EngineTimeTypeTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def results(q: String): (String, String) = runner.results(
    KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
  )

  private def same(queries: String*): Unit = queries.foreach { q =>
    val (d, e) = results(q)
    e shouldBe d
  }

  test("should read and print TIME as DuckDB does") {
    same(
      "SELECT '16:15:03.5'::TIME",
      "SELECT TIME '10:00'",
      "SELECT '2023-08-20 16:15:03.5'::TIME",
      "SELECT '10:00:00+05'::TIME",
      "SELECT '10:00:00.1234567'::TIME",
      "SELECT TIMESTAMP '2024-01-01 10:20:30.5'::TIME",
      "SELECT CAST(TIME '10:00' AS VARCHAR)",
      "SELECT '24:00:00'::TIME::VARCHAR",
      "SELECT typeof(TIME '10:00')",
      "SELECT TRY_CAST('xx' AS TIME)"
    )
  }

  test("should read the lenient forms and offsets DuckDB reads, and reject other text") {
    same(
      "SELECT try_cast('11:' as time), try_cast('11:11:' as time), try_cast('12:00:00.' as time), " +
        "try_cast('11/11/11' as time)",
      "SELECT s, TRY_CAST(s AS TIME) FROM (VALUES (1, '12:00:00 xyz'), (2, '12:00:00a'), " +
        "(3, '12:00:00.5xyz'), (4, '12:00:00.x'), (5, '12:00:00+05xyz'), (6, '12:00:00+05:30.5'), " +
        "(7, '11:xyz'), (8, '12:00:00 12:00:00')) v(i, s) ORDER BY i",
      "SELECT s, TRY_CAST(s AS TIME) FROM (VALUES (1, '12:00:00+05:30'), (2, '12:00:00 +05:30'), " +
        "(3, '12:00:00-0530'), (4, '12:00:00+05:30:15'), (5, '12:00:00+15:59:59'), " +
        "(6, '12:00:00.5Z'), (7, '12:00:00 Z '), (8, '12:00:00+16:00'), (9, '12:00:00+5'), " +
        "(10, '12:00:00z'), (11, '12:00:00 UTC')) v(i, s) ORDER BY i",
      "SELECT i, TRY_CAST(s AS TIME) FROM (VALUES (1, '  12:00:00  '), " +
        "(2, '12:00:00.123456789 ')) v(i, s) ORDER BY i"
    )
  }

  test("should average and take the median of times as times, as DuckDB does") {
    same(
      "SELECT AVG(t) FROM (VALUES (TIME '10:00'), (TIME '13:55')) v(t)",
      "SELECT median(x)::VARCHAR FROM (VALUES (TIME '12:34:56.123457'), (TIME '12:34:56.123457')) t(x)",
      "SELECT median(x), quantile_cont(x, 0.25) FROM (VALUES (TIME '10:00'), (TIME '11:00'), " +
        "(TIME '12:00:01')) t(x)"
    )
  }

  test("should fail on text that isn't a time, and on what DuckDB doesn't do with a time") {
    Seq(
      "SELECT '25:00:00'::TIME",
      "SELECT '10'::TIME",
      "SELECT -TIME '10:00'",
      "SELECT +TIME '10:00'",
      "SELECT dayname(TIME '10:00')",
      "SELECT strftime(TIME '10:00', '%H')",
      "SELECT date_trunc('hour', TIME '10:20')",
      "SELECT TIME '10:00'::BIGINT",
      "SELECT TIME '10:00'::TIMESTAMP",
      "SELECT TIMESTAMPTZ '2024-01-01 10:00+00'::TIME"
    ).foreach { q =>
      val (d, e) = results(q)
      d shouldContain "error:"
      e shouldContain "error:"
    }
  }

  test("should order, compare, and group TIME values") {
    same(
      "SELECT TIME '10:00' = '10:00:00'",
      "SELECT TIME '10:00' > '09:00'",
      "SELECT TIME '10:00' BETWEEN TIME '09:00' AND TIME '11:00'",
      "SELECT max(t), min(t) FROM (VALUES (TIME '10:00'), (TIME '09:00:00.5'), (NULL)) v(t)",
      "SELECT t FROM (VALUES (TIME '10:00'), (TIME '09:00:00.5'), (TIME '23:59:59.999999')) v(t) " +
        "ORDER BY t",
      "SELECT t, count(*) FROM (VALUES (TIME '10:00'), (TIME '10:00'), (TIME '11:00')) v(t) " +
        "GROUP BY t ORDER BY t",
      "SELECT a.t FROM (VALUES (TIME '10:00')) a(t) JOIN (VALUES (TIME '10:00')) b(t) ON a.t = b.t",
      "SELECT TIME '10:00' UNION ALL SELECT 'x'",
      "SELECT [TIME '10:00', TIME '11:00']"
    )
  }

  test("should extract the parts of a time of day") {
    same(
      "SELECT extract(hour from time '24:00:00')",
      "SELECT extract(minute from time '10:20:30.5')",
      "SELECT extract(second from time '10:20:30.5')",
      "SELECT extract(epoch from time '10:20:30.5')",
      "SELECT date_part('hour', time '10:20')",
      "SELECT hour(time '10:20')"
    )
    val (d, e) = results("SELECT extract(year from time '10:20')")
    d shouldContain "error:"
    e shouldContain "error:"
  }

  test("should read Parquet TIME columns") {
    val path = Files.createTempDirectory("wvlet-time").resolve("t.parquet")
    val c    = DriverManager.getConnection("jdbc:duckdb:")
    try c
        .createStatement()
        .execute(s"""copy (select t, i, case when t is not null then map {t: 'x'} end m, {'t': t} s
             |  from (values (time '10:20:30.5', 1), (time '00:00:01', 2), (null, 3)) v(t, i))
             |  to '${path}' (format parquet)""".stripMargin)
    finally c.close()
    same(
      s"SELECT t, i FROM '${path}' ORDER BY i",
      s"SELECT typeof(t) FROM '${path}' LIMIT 1",
      s"SELECT count(*) FROM '${path}' WHERE t > TIME '01:00'",
      s"SELECT i, m[TIME '10:20:30.5'], s.t FROM '${path}' ORDER BY i"
    )
  }

  test("should fail a cast of an infinite TIMESTAMP to TIME, as DuckDB does") {
    val path = Files.createTempDirectory("wvlet-time").resolve("inf.parquet")
    val c    = DriverManager.getConnection("jdbc:duckdb:")
    try c
        .createStatement()
        .execute(s"""copy (select 'infinity'::timestamp ts union all select '-infinity'::timestamp)
             |  to '${path}' (format parquet)""".stripMargin)
    finally c.close()
    Seq(s"SELECT max(ts)::TIME FROM '${path}'", s"SELECT min(ts)::TIME FROM '${path}'").foreach {
      q =>
        val (d, e) = results(q)
        d shouldContain "error:"
        e shouldContain "error:"
    }
  }

  test("should add intervals to TIME around the day, and a TIME to a DATE, as DuckDB does") {
    same(
      "SELECT TIME '10:00' + INTERVAL 3 HOUR, TIME '23:00' + INTERVAL 2 HOUR",
      "SELECT INTERVAL 2 HOUR + TIME '23:00', TIME '01:00' - INTERVAL 2 HOUR",
      "SELECT TIME '10:00' + INTERVAL 1 DAY, TIME '10:00' + INTERVAL 1 MONTH",
      "SELECT TIME '10:00' + INTERVAL '1 day 2 hours 30 minutes 1.5 seconds'",
      "SELECT TIME '24:00:00' + INTERVAL 1 SECOND, TIME '24:00:00' + INTERVAL 0 SECOND",
      "SELECT TIME '10:00' - INTERVAL '-25 hours', TIME '10:00' + INTERVAL '-1 day 1 hour'",
      "SELECT TIME '10:00' + INTERVAL 30 MINUTE > TIME '10:15'",
      "SELECT t + i FROM (VALUES (1, TIME '23:30', INTERVAL 1 HOUR), (2, NULL, INTERVAL 1 HOUR), " +
        "(3, TIME '01:00', NULL), (4, TIME '00:00', INTERVAL '-1 microsecond')) v(k, t, i) ORDER BY k",
      "SELECT DATE '2024-01-01' + TIME '10:00', TIME '10:00' + DATE '2024-01-01'",
      "SELECT DATE '2024-01-01' + TIME '24:00:00', typeof(DATE '2024-01-01' + TIME '10:00')"
    )
    for q <- Seq(
        "SELECT TIME '10:00' - TIME '09:30'",
        "SELECT TIME '10:00' + 1",
        "SELECT DATE '2024-01-01' - TIME '10:00'",
        "SELECT TIME '12:00:00' - " +
          "INTERVAL '-4611686018427387904 microseconds -4611686018427387904 microseconds'"
      )
    do
      val (d, e) = results(q)
      d shouldContain "error:"
      e shouldContain "error:"
  }

end EngineTimeTypeTest
