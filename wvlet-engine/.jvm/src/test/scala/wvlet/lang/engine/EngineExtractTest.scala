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

/** EXTRACT(field FROM x), compared with DuckDB */
class EngineExtractTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def results(engine: String, duckdb: String) = runner.results(
    KnownDifferences.Entry(
      engine,
      "",
      KnownDifferences.Language.Sql,
      engine,
      "",
      "",
      oracle = Some(duckdb)
    )
  )

  private val dates =
    "(values (date '1993-08-14'), (date '2024-02-29'), (date '2024-03-03'), (date '2024-12-30'), (null)) t(d)"

  test("should read the day of the year and the year of the week, also by Trino's names") {
    for
      (field, name) <- Seq(
        "doy"          -> "doy",
        "day_of_year"  -> "doy",
        "yow"          -> "isoyear",
        "year_of_week" -> "isoyear"
      )
      x <- Seq("d", "cast(d as timestamp)", "date '2024-12-30'")
    do
      val (d, e) = results(
        s"select extract(${field} from ${x}) as x from ${dates}",
        s"select extract(${name} from ${x}) as x from ${dates}"
      )
      (field, x, e) shouldBe (field, x, d)
  }

  test("should start the week at 0 for Sunday with dow, and at 1 for Monday by Trino's name") {
    val week = "(select date '2024-03-10' + i::int as d from range(7) t(i))"
    for
      (field, name) <- Seq("dow" -> "dow", "isodow" -> "isodow", "day_of_week" -> "isodow")
      x             <- Seq("d", "cast(d as timestamp)")
    do
      val (d, e) = results(
        s"select extract(${field} from ${x}) as x from ${week} order by d",
        s"select extract(${name} from ${x}) as x from ${week} order by d"
      )
      (field, x, e) shouldBe (field, x, d)
  }

  test("should name a field that isn't supported") {
    val q = s"select extract(timezone_hour from cast(d as timestamp)) as x from ${dates}"
    results(q, q)._2 shouldContain "Unsupported extract field"
  }

  private def checkAll(queries: String*): Unit = queries.foreach { q =>
    val (d, e) = runner.results(
      KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
    )
    e shouldBe d
  }

  test("should turn a date or timestamp into milliseconds with epoch_ms, and back") {
    checkAll(
      "SELECT epoch_ms(TIMESTAMP '2024-01-01 00:00:00.123456')",
      "SELECT epoch_ms(DATE '2024-01-01')",
      "SELECT epoch_ms(TIMESTAMPTZ '2024-01-01 00:00:00.123+00')",
      "SELECT epoch_ms(x) FROM (VALUES (TIMESTAMP '1969-12-31 23:59:59.9995'), (NULL)) t(x)",
      "SELECT epoch_ms(1704067200123)"
    )
  }

  test("should read EXTRACT(EPOCH FROM x) as seconds since 1970, as DuckDB does") {
    checkAll(
      "SELECT extract(epoch FROM TIMESTAMP '1969-12-31 23:59:59.125')",
      "SELECT extract(EPOCH FROM DATE '2020-01-02')",
      "SELECT extract(epoch FROM INTERVAL 26 HOUR)",
      "SELECT extract(epoch FROM x) FROM (VALUES (TIMESTAMP '2001-02-03 04:05:06'), (NULL)) t(x)",
      "SELECT extract(year FROM DATE '2020-01-02')"
    )
  }

end EngineExtractTest
