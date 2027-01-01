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

/** strptime formats compared with DuckDB */
class EngineStrptimeTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def results(q: String): (String, String) = runner.results(
    KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
  )

  private def zoned(offset: String): String =
    s"SELECT try_strptime('2020-12-31 21:25:58${offset}', '%Y-%m-%d %H:%M:%S%z')"

  test("should read %z offsets of two-digit hours and minutes only") {
    Seq("+05", "+0530", "+05:30", "-0800").foreach { z =>
      val (d, e) = results(zoned(z))
      e.split(": ", 2)(1) shouldBe d.split(": ", 2)(1)
    }
    Seq("+5", "+053", "+05:3", "+0", "+000", "+05:").foreach { z =>
      val (d, e) = results(zoned(z))
      e shouldContain "(NULL)"
      e.split(": ", 2)(1) shouldBe d.split(": ", 2)(1)
    }
  }

  test("should format dates and timestamps with the codes of DuckDB, and fail for others") {
    val codes =
      "aAwuUWVGdbBmyYHIpMSfgnjzZxXcT%".map(c => s"%${c}") ++ "dmyHIMSj".map(c => s"%-${c}")
    val times = Seq(
      "TIMESTAMP '2024-01-01 03:04:05.006007'",
      "TIMESTAMP '2021-01-03 13:00:00'",
      "TIMESTAMP '0099-12-31 00:00:00'",
      "TIMESTAMP '1969-12-28 23:59:59.999999'",
      "DATE '2024-12-30'",
      "DATE '2023-01-01'",
      "DATE '2020-12-31'"
    )
    for t <- times do
      val (d, e) = results(s"SELECT strftime(${t}, '${codes.mkString("|")}')")
      d shouldContain "string: ("
      e shouldBe d
    Seq("%F", "%-Y", "%-", "x%").foreach { f =>
      val (d, e) = results(s"SELECT strftime(DATE '2024-01-05', '${f}')")
      d shouldContain "error"
      e shouldContain "unknown format code"
    }
    // Also when no row reaches the function
    results(
      "SELECT strftime(d, '%F') FROM (VALUES (DATE '2024-01-01')) t(d) WHERE d > DATE '2025-01-01'"
    )._2 shouldContain "unknown format code"
    // The engine's time zone is UTC
    results("SELECT strftime(TIMESTAMPTZ '2024-01-01 03:04:05+00', '%Z %z')")._2 shouldContain
      "(UTC +00)"
  }

  test("should fail an empty format, also for NULL input") {
    Seq("SELECT strptime('', '')", "SELECT strptime(NULL, '')", "SELECT try_strptime(NULL, '')")
      .foreach { q =>
        val (d, e) = results(q)
        d shouldContain "error"
        e shouldContain "empty format string"
      }
  }

  test("should try a list of formats in order") {
    Seq(
      "SELECT try_strptime('10/28/1910', ['%d-%m-%Y', '%m-%d-%Y', '%d/%m/%Y', '%m/%d/%Y'])",
      "SELECT strptime('10/28/1910', ['%d/%m/%Y', '%m/%d/%Y'])",
      "SELECT try_strptime('10/28/1910', ['%d/%m/%Y'])"
    ).foreach { q =>
      val (d, e) = results(q)
      e shouldBe d
    }
    val (d, e) = results("SELECT strptime('2020-01-01', [])")
    d shouldContain "error"
    e shouldContain "must not be empty"
    // DuckDB reads the NULL as the format 'NULL', so it returns a date here
    results("SELECT strptime('2020-01-01', ['%Y-%m-%d', NULL])")._2 shouldContain "non-NULL strings"
  }

  test("should take spaces, hours, and years as DuckDB does") {
    val texts = Seq(
      "2020-01-05",
      "2020-01-05 ",
      " 2020-01-05",
      "2020-01-05\t",
      "2020-01-05\n",
      "2020-01- 5",
      "2020- 1-05",
      "2020-1-5",
      "+2024-01-05",
      "-0044-03-15",
      "２０２０-01-05",
      "2020-01-05  10",
      "2020-01-05 10",
      "2020-01-05\t10",
      "2020-01-0510",
      " Mon 2024-01-01",
      "Mon  2024-01-01",
      "Mon2024-01-01",
      "13:30",
      "12:30",
      "00:30",
      "1:30",
      " 1:30 ",
      "1: 30",
      "10:00:00. 5",
      "10:00:00.5",
      "10:30 PM",
      "10:30  PM",
      "10:30PM",
      "13:30 PM",
      ""
    )
    val formats = Seq(
      "%Y-%m-%d",
      " %Y-%m-%d",
      "%Y-%m-%d ",
      "%Y-%m-%d %H",
      "%Y-%m-%d  %H",
      "%a %Y-%m-%d",
      "%I:%M",
      "%H:%M",
      "%H:%M:%S.%f",
      "%I:%M %p",
      "%I:%M%p"
    )
    val values   = texts.map(t => s"('${t}')").mkString(", ")
    val failures = formats.flatMap { f =>
      val (d, e) = results(s"SELECT s, try_strptime(s, '${f}') FROM (VALUES ${values}) t(s)")
      Option.when(d.startsWith("error") || d != e)(s"${f}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))
  }

  test("should parse in a flow query as its SQL for DuckDB does") {
    val flow =
      """from [['2020-01-05 '], ['2020-01- 5']] as t(s)
        |select s.try_to_timestamp('%Y-%m-%d') as t""".stripMargin
    val rows = FlowRows.engine(flow)
    rows.mkString shouldContain "2020-01-05"
    rows shouldBe FlowRows.generated(flow)
  }

end EngineStrptimeTest
