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

/** List values typed by their elements, compared with DuckDB */
class EngineListTypeTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def run(q: String): (String, String) = runner.results(
    KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
  )

  private def check(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = run(q)
      Option.when(d != e)(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  test("should keep the types of list elements") {
    check(
      "select [1, 2, 3] as x",
      "select [1, null] as x",
      "select ['a', 'b'] as x",
      "select [1.5, 2.25] as x",
      "select [1, 2.5] as x",
      "select [[1, 2], [3]] as x",
      "select [date '1970-01-02', null] as x",
      "select [timestamp '2024-01-01 12:34:56'] as x",
      "select [date '1970-01-02']::varchar as x",
      "select [[date '2020-02-29']]::varchar as x",
      "select [timestamp '2024-01-01 12:34:56']::varchar as x",
      "select [1, 2]::bigint[] as x",
      "select [date '2020-01-01']::varchar[] as x",
      "select l[1] as x from (select [date '2020-01-01', date '2020-01-02'] as l)",
      "select x from unnest([date '2020-01-01', date '2020-01-02']) t(x)"
    )
  }

  test("should combine typed lists") {
    check(
      "select [1, 2] as x union all select [3]",
      "select [1, 2] as x union all select []",
      "select [date '2020-01-01'] as x union all select []",
      "select [date '2020-01-01'] as x union all select [date '2021-01-01'] order by x",
      "select coalesce(null, [date '2020-01-01']) as x",
      "select case when 1 = 1 then [1] else [2, 3] end as x",
      "select ([[date '2020-01-01']])[1] as x",
      "select ([[date '2020-01-01']])[1][1] as x",
      "select [1, 2::bigint] as x",
      "select [1::bigint, 2] as x",
      "select [[1], [2::bigint]] as x",
      "select l[1] + 1 as x from (select [1, 2] as l)",
      "select l[1] from (select [1, 2] as l union all select [3::bigint]) t(l)",
      "select len(l) as x from (select [date '2020-01-01'] as l)",
      "select l = [1, 2] as x from (select [1, 2] as l)",
      "select l from (select [2, 1] as l union all select [1, 3]) t(l) order by l",
      "select count(distinct l) as x from (select [1] as l union all select [1])"
    )
  }

end EngineListTypeTest
