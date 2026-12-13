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

/** A FILTER on a function inlined from the standard library is not dropped */
class EngineWindowFilterConformanceTest extends UniTest:
  private val runner = DifferentialRunner()

  private def rowsOf(text: String): String =
    if text.startsWith("error:") then
      "error"
    else
      text.substring(text.indexOf(':') + 1)

  test("rank and row_number with FILTER fail, and aggregates keep their FILTER") {
    val failures = Seq(
      "select i, row_number() filter (where i > 1) over (order by i) as x from (values (1), (2), (3)) t(i) order by i",
      "select i, rank() filter (where i > 1) over (order by i) as x from (values (1), (2), (3)) t(i) order by i",
      "select i, rank() over (order by i) as x from (values (1), (2), (3)) t(i) order by i",
      "select g, count(*) filter (where i > 1) as c, median(i) filter (where i > 1) as m from (values (1, 1), (1, 2), (2, 3)) t(g, i) group by g order by g",
      "select g, string_agg(cast(i as varchar), ',') filter (where i > 1) as c from (values (1, 1), (1, 2), (2, 3)) t(g, i) group by g order by g"
    ).flatMap { q =>
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      Option.when(rowsOf(d) != rowsOf(e))(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))
  }

end EngineWindowFilterConformanceTest
