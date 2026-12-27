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

/** Queries that DuckDB rejects fail on the engine too, and their valid neighbors still run */
class EngineInvalidSqlConformanceTest extends UniTest:
  private val runner = DifferentialRunner()

  private def resultOf(q: String): (String, String) = runner.results(
    KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
  )

  private def rowsOf(text: String): String =
    if text.startsWith("error:") then
      "error"
    else
      text.substring(text.indexOf(':') + 1)

  private def check(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = resultOf(q)
      Option.when(rowsOf(d) != rowsOf(e))(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  test("more column names than columns fail for a table alias, not for a CTE") {
    check(
      "select * from (select 42, 41 as x) v1(a, b, c)",
      "select * from (values (1, 2)) v1(a, b, c)",
      "select * from (select 42, 41 as x) v1(a)",
      "select a, b from (values (1, 2)) v1(a, b)",
      "with t(a, b, c) as (select 1, 2) select * from t",
      "with t(a, b, c) as (select 1, 2) select * from t, t as t2"
    )
  }

  test("count(DISTINCT *) fails, and count(*) counts") {
    check(
      "select count(distinct *) as n from (values (1), (2)) t(x)",
      "select count(*) as n from (values (1), (2)) t(x)"
    )
  }

  test(
    "MAP without its types, VARCHAR(a, b), DECIMAL scale past its precision, and INTEGER(n) fail"
  ) {
    check(
      "select NULL::MAP as x",
      "select MAP 'a' as x",
      "select NULL::VARCHAR(10, 20) as x",
      "select NULL::VARCHAR(10) as x",
      "select NULL::DECIMAL(3, 4) as x",
      "select '0.1'::DECIMAL(3, 4) as x",
      "select NULL::DECIMAL(38, 38) as x",
      "select '1'::INTEGER(1000) as x",
      "select '1'::BIGINT(3) as x",
      "select '1'::integer as x"
    )
  }

end EngineInvalidSqlConformanceTest
