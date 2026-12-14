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
  * Casts to JSON give DuckDB's rows or fail where DuckDB fails. Column types aren't compared: the
  * engine keeps JSON as text
  */
class EngineJsonCastTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  // DuckDB prints a JSON value bare, and the engine prints its text quoted
  private def rowsOf(text: String): String =
    if text.startsWith("error:") then
      "error"
    else
      text.substring(text.indexOf(':') + 1).replace(":JsonNode", "").replace("'", "")

  private def check(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      Option.when(rowsOf(d) != rowsOf(e))(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  test("should parse each text element of a list cast to JSON[]") {
    check(
      "select cast(['boom'] as json[]) as x",
      "select cast(['1', 'x'] as json[]) as x",
      """select cast(['[1, 2]', '{"a": 1}', null] as json[]) as x""",
      "select try_cast(['boom', '1'] as json[]) as x",
      "select cast([['1'], ['x']] as json[][]) as x",
      "select try_cast([['1'], ['x']] as json[][]) as x"
    )
  }

end EngineJsonCastTest
