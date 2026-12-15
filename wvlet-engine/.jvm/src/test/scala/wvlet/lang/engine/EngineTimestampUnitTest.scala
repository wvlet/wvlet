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

/** Casts to TIMESTAMP_S, _MS, _US, _NS, and TIMESTAMPTZ_NS, compared with DuckDB */
class EngineTimestampUnitTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  // The engine holds these types as TIMESTAMP, so only the values are compared
  private def values(q: String): (String, String) =
    val (d, e) = runner.results(
      KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
    )
    def strip(s: String) =
      if s.startsWith("error:") then
        "error"
      else
        s.replaceFirst("^timestamp(_s|_ms|_ns|_us)?(tz)?: ", "")
    (strip(d), strip(e))

  test("should round to the unit of the type, half away from zero, as DuckDB does") {
    Seq(
      "SELECT '2026-04-09 11:48:07.123456'::TIMESTAMP::TIMESTAMP_S",
      "SELECT '2026-04-09 11:48:07.123456'::TIMESTAMP::TIMESTAMP_MS",
      "SELECT '2024-05-10 11:06:33.5'::TIMESTAMP_S",
      "SELECT '2024-05-10 23:59:59.9996'::TIMESTAMP_MS",
      "SELECT '1969-12-31 23:59:59.4'::TIMESTAMP_S",
      "SELECT '1969-12-31 23:59:59.6'::TIMESTAMP::TIMESTAMP_S",
      "SELECT '1969-12-31 23:59:59.9995'::TIMESTAMP_MS",
      "SELECT TIMESTAMP_MS '2024-05-10 11:06:33.4567'",
      "SELECT DATE '1992-01-01'::TIMESTAMP_S",
      "SELECT '2024-05-10 11:06:33.5'::TIMESTAMPTZ::TIMESTAMP_S",
      "SELECT '2024-05-10 11:06:33.123'::TIMESTAMP_US",
      "SELECT '2020-01-01 01:23:45.5'::TIMESTAMP(0)",
      "SELECT '2020-01-01 01:23:45.123456'::TIMESTAMP(2)",
      "SELECT '2020-01-01 01:23:45.123456'::TIMESTAMP(5)",
      "SELECT '2020-01-01 01:23:45.123456'::TIMESTAMP(9)",
      "SELECT '2024-05-10 11:06:33.9'::TIMESTAMP_S = '2024-05-10 11:06:34'::TIMESTAMP",
      "SELECT TIMESTAMP '294247-01-10 04:00:54.775806'::TIMESTAMP_S",
      "SELECT TIMESTAMP '294247-01-10 04:00:54.775806'::TIMESTAMP_MS",
      "SELECT TRY_CAST(TIMESTAMP '294247-01-10 04:00:54.775806' AS TIMESTAMP_S)",
      "SELECT TIMESTAMP '294247-01-10 04:00:54.4'::TIMESTAMP_S",
      "SELECT TIMESTAMPTZ '294247-01-10 04:00:54.775806+00'::TIMESTAMP_S",
      "SELECT x::TIMESTAMP_S FROM (VALUES ('2024-05-10 11:06:33.5'), " +
        "('1969-12-31 23:59:59.4'), (NULL)) t(x)"
    ).foreach { q =>
      val (d, e) = values(q)
      e shouldBe d
    }
  }

  test("should keep TIMESTAMP_NS within the range of nanoseconds, as DuckDB does") {
    Seq(
      "SELECT '2026-04-09 11:48:07.123456'::TIMESTAMP::TIMESTAMP_NS",
      "SELECT '1677-09-21 00:12:43.145225'::TIMESTAMP::TIMESTAMP_NS",
      "SELECT '1677-09-21 00:12:43.145224'::TIMESTAMP::TIMESTAMP_NS",
      "SELECT '2024-05-10 11:06:33.123456000'::TIMESTAMP_NS",
      "SELECT TRY_CAST(TIMESTAMP '2262-04-11 23:47:16.854776' AS TIMESTAMP_NS)",
      "SELECT CAST(TIMESTAMP '2262-04-11 23:47:16.854776' AS TIMESTAMP_NS)",
      "SELECT CAST(TIMESTAMPTZ '2262-04-11 23:47:16.854776+00' AS TIMESTAMPTZ_NS)",
      "SELECT TRY_CAST(x AS TIMESTAMP_NS) FROM (VALUES " +
        "(TIMESTAMP '2262-04-11 23:47:16.854776'), (TIMESTAMP '2000-01-01')) t(x)"
    ).foreach { q =>
      val (d, e) = values(q)
      e shouldBe d
    }
  }

  test("should refuse nanoseconds, which the engine can't hold") {
    val (_, e) = values("SELECT '2024-05-10 11:06:33.123456789'::TIMESTAMP_NS")
    e shouldBe "error"
  }

  test("should refuse elements of these types, which it doesn't round yet") {
    Seq(
      "SELECT ['2024-05-10 11:06:33.5']::TIMESTAMP_S[]",
      "SELECT ['2024-05-10 11:06:33.5']::TIMESTAMP(0)[]",
      "SELECT {'a': '2024-05-10 11:06:33.5'}::STRUCT(a TIMESTAMP_MS)"
    ).foreach { q =>
      val (_, e) = values(q)
      e shouldBe "error"
    }
    val (d, e) = values("SELECT ['2024-05-10 11:06:33.5'::TIMESTAMP]::TIMESTAMP(6)[]")
    e shouldBe d
  }

end EngineTimestampUnitTest
