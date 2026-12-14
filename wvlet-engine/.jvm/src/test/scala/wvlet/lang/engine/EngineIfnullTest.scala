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

/** ifnull compared with DuckDB */
class EngineIfnullTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def check(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      def same =
        if d.startsWith("error:") then
          e.startsWith("error:")
        else
          d == e
      Option.when(!same)(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  test("should take exactly two arguments, in a call and in a method chain") {
    check(
      "SELECT (1).ifnull(2, 3)",
      "SELECT ifnull(1, 2, 3)",
      "SELECT ifnull(1)",
      "SELECT ifnull(NULL, 2)",
      "SELECT (NULL).ifnull(2)",
      "SELECT coalesce(NULL, NULL, 3)"
    )
  }

end EngineIfnullTest
