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

/** INTERVAL literals, interval arithmetic, and Parquet INTERVAL columns, compared with DuckDB */
class EngineIntervalTextTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def results(q: String): (String, String) = runner.results(
    KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
  )

  test("should read the units in the text, as DuckDB does") {
    Seq(
      "SELECT INTERVAL '1 month'::VARCHAR",
      "SELECT INTERVAL '1 day' d",
      "SELECT INTERVAL '2' days",
      "SELECT INTERVAL '3 hours' hrs",
      "SELECT INTERVAL '1.5 seconds'",
      "SELECT INTERVAL '1 year 2 months 3 days 04:05:06'",
      "SELECT INTERVAL '5'",
      "SELECT DATE '2020-01-01' + INTERVAL '1 month'",
      "SELECT count(*) FILTER (WHERE x::VARCHAR = '1 month'), " +
        "count(*) FILTER (WHERE x::VARCHAR = '30 days') " +
        "FROM (VALUES (INTERVAL '1 month'), (INTERVAL '30 days')) t(x)"
    ).foreach { q =>
      val (d, e) = results(q)
      e shouldBe d
    }
  }

  test("should fail on text that isn't an interval") {
    results("SELECT INTERVAL 'x'")._2 shouldContain "Could not convert string 'x' to INTERVAL"
  }

  test("should reject interval ranges, as DuckDB does") {
    results("SELECT INTERVAL '12:30' HOURS TO MINUTES")._2 shouldContain
      "HOUR TO MINUTE is not supported"
  }

  test("should fail when adding an interval leaves the timestamp range") {
    results(
      "SELECT DATE '294247-01-10' + INTERVAL '2147483647 days 9223372036854775807 microseconds'"
    )._2 shouldContain "not in timestamp range"
    results("SELECT TIMESTAMP '1900-01-01 00:00:00' + INTERVAL '2147483647 months 5 days 3 hours'")
      ._2 shouldContain "out of range"
    results("SELECT TIMESTAMP '294246-06-01' + INTERVAL '12 months'")._2 shouldContain
      "not in timestamp range"
    val (d, e) = results(
      "SELECT TIMESTAMP '2020-01-31 10:00:00' + INTERVAL '1 month 2 days 3 hours'"
    )
    e shouldBe d
  }

  test("should read Parquet INTERVAL columns") {
    val path = Files.createTempDirectory("wvlet-interval").resolve("iv.parquet")
    val c    = DriverManager.getConnection("jdbc:duckdb:")
    try c
        .createStatement()
        .execute(
          s"""copy (select * from (values (interval '1 year 2 months 3 days 04:05:06.789', 1),
             |  (interval '3 days', 2), (null, 3), (interval '3 days', 4)) t(iv, i))
             |  to '${path}' (format parquet)""".stripMargin
        )
    finally c.close()
    Seq(
      s"SELECT iv, i FROM '${path}' ORDER BY i",
      s"SELECT typeof(iv) FROM '${path}' LIMIT 1",
      s"SELECT count(*) FROM '${path}' WHERE iv = INTERVAL '3 days'",
      s"SELECT count(*) FROM '${path}' WHERE iv > INTERVAL '1 day'"
    ).foreach { q =>
      val (d, e) = results(q)
      e shouldBe d
    }
  }

  test("should read INTERVAL keys and fields of Parquet maps and structs") {
    val path = Files.createTempDirectory("wvlet-interval").resolve("ik.parquet")
    val c    = DriverManager.getConnection("jdbc:duckdb:")
    try c
        .createStatement()
        .execute(s"""copy (select map_from_entries([(interval '1 day 01:00:00', 'x'),
             |  (interval '366 days 01:00:00', 'y')]) m, {'iv': interval '3 days'} s,
             |  [interval '2 hours'] l, {'iv': interval '3 days', 'u': 1::ubigint} su)
             |  to '${path}' (format parquet)""".stripMargin)
    finally c.close()
    Seq(
      s"SELECT m[interval '1 day 01:00:00'] FROM '${path}'",
      s"SELECT m[('2022-01-02 01:00:00'::TIMESTAMP - '2021-01-01'::TIMESTAMP)] FROM '${path}'",
      s"SELECT m[interval '2 days'] FROM '${path}'",
      s"SELECT s.iv FROM '${path}'",
      s"SELECT s.iv = interval '3 days' FROM '${path}'",
      s"SELECT len(l) FROM '${path}'"
    ).foreach { q =>
      val (d, e) = results(q)
      e shouldBe d
    }
    // The scan doesn't convert a struct with a UBIGINT field, so its INTERVAL stays untyped
    val types = wvlet.lang.engine.catalog.ParquetSource("t", path.toString).columnDataTypes.toMap
    types("s").toString shouldBe "record(iv:duration)"
    types("su").toString shouldNotContain "duration"
  }

end EngineIntervalTextTest
