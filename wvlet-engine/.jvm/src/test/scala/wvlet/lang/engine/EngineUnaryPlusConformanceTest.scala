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

/** Unary + takes numbers only, as in DuckDB */
class EngineUnaryPlusConformanceTest extends UniTest:
  private val runner = DifferentialRunner()

  private def rowsOf(text: String): String =
    if text.startsWith("error:") then
      "error"
    else
      text.substring(text.indexOf(':') + 1)

  test("unary + of text, booleans, dates and timestamps fails, and of numbers keeps them") {
    val failures = Seq(
      "select +'hello' as x",
      "select +true as x",
      "select +d as x from (values (date '2020-01-01')) t(d)",
      "select +ts as x from (values (timestamp '2020-01-01 00:00:00')) t(ts)",
      "select +i as x from (values (1)) t(i)",
      "select +1.5 as x, -(+2) as y"
    ).flatMap { q =>
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      Option.when(rowsOf(d) != rowsOf(e))(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))
  }

end EngineUnaryPlusConformanceTest
