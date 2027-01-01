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

/**
  * Queries of many equal steps, which are planned in a moment unless a step doubles the work of the
  * steps below it: then these tests don't end
  */
class EnginePlanningTimeTest extends UniTest:
  private val runner = DifferentialRunner()

  private def check(q: String, oracle: Option[String] = None): Unit =
    val (d, e) = runner.results(
      KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "", oracle)
    )
    debug(s"${d}")
    if d != e then
      fail(s"${q}\n  duckdb: ${d}\n  engine: ${e}")

  private def steps(n: Int, first: String)(step: (String, Int) => String): String = (1 to n)
    .foldLeft(first)(step)

  test("should plan a filter over each of many left joins") {
    val t = "select * from (values (1, 50), (2, 5), (3, 70)) t(k, x)"
    check(
      steps(25, t)((q, i) =>
        s"select k, x from (${q}) a left join (values (1, 10), (3, 30)) b(k, y) using (k) where x > ${i}"
      ) + " order by k"
    )
    // Two joins under each filter
    check(
      steps(25, t)((q, i) =>
        s"select k, x from (${q}) a left join (values (1, 10), (3, 30)) b(k, y) using (k) left join (values (1), (2)) c(k) using (k) where x > ${i}"
      ) + " order by k"
    )
    // The condition on the right input stays above the join
    check(
      steps(25, t)((q, i) =>
        s"select k, x from (${q}) a left join (values (1, 10), (3, 30)) b(k, y) using (k) where y > ${i %
            10}"
      ) + " order by k"
    )
  }

  // x after the steps of `clamped`
  private def clampedRows(rows: Seq[(Int, Int)]): Seq[(Int, Int)] = rows.map((k, x) =>
    k -> (1 to 30).foldLeft(x)((x, i) => x.min(200 - i).max(i))
  )

  private def clamped(i: Int): String =
    s"case when x > ${200 - i} then ${200 - i} when x < ${i} then ${i} else x end as x"

  // The plans of DuckDB 2.0 double with each of these steps, so it gets the rows instead
  private val input = Seq(1 -> 50, 2 -> -5, 3 -> 700)
  private val table = s"select * from (values ${input.mkString(", ")}) t(k, x)"

  private val expected = Some(
    s"select k, x from (values ${clampedRows(input).mkString(
        ", "
      )}) t(k, x) where x > 35 order by k"
  )

  test("should move a filter through many projections that read a column twice") {
    val q = steps(30, table)((q, i) => s"select k, ${clamped(i)} from (${q}) a")
    check(s"select k, x from (${q}) a where x > 35 order by k", expected)
    check(
      s"select k, x from (select k, x, row_number() over (partition by x order by k) as r from (${q}) a) b where x > 35 and r = 1 order by k",
      expected
    )
  }

  test("should move a filter through many aggregations whose keys read a column twice") {
    val q =
      steps(30, table)((q, i) =>
        s"select k, ${clamped(i)}, count(*) as n from (${q}) a group by 1, 2"
      )
    check(s"select k, x from (${q}) a where x > 35 order by k", expected)
  }

end EnginePlanningTimeTest
