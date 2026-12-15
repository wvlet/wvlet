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

/** Calls with fewer arguments than any stdlib definition takes, compared with DuckDB */
class EngineStdlibArityTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def check(entries: KnownDifferences.Entry*): Unit =
    val failures = entries.flatMap { e =>
      val (d, g) = runner.results(e)
      def same   =
        if d.startsWith("error:") then
          g.startsWith("error:")
        else
          d == g
      Option.when(!same)(s"${e.query}\n  duckdb: ${d}\n  engine: ${g}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  private def sql(q: String) = KnownDifferences.Entry(
    q,
    "",
    KnownDifferences.Language.Sql,
    q,
    "",
    ""
  )

  test("should not read a missing parameter of a stdlib function as a column") {
    check(
      sql("SELECT range(3)"),
      sql("SELECT range(1, 4)"),
      sql("SELECT range(0, 10, 3)"),
      // A column named after the missing parameter must not feed it
      sql("SELECT range(3) FROM (SELECT 10 AS stop) t"),
      sql("SELECT generate_series(3)"),
      // DuckDB's lpad needs a padding too
      sql("SELECT lpad('a', 3)"),
      sql("SELECT lpad('a', 3, '-')")
    )
  }

end EngineStdlibArityTest
