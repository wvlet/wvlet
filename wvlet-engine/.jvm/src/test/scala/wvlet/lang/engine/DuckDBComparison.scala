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
  * Runs SQL on DuckDB and on the engine, and compares the results as text: the types and the rows,
  * such as `bigint: (1)`, or `error: ` and the message
  */
trait DuckDBComparison extends UniTest:
  protected val runner: DifferentialRunner = DifferentialRunner()

  override protected def afterAll: Unit = runner.close()

  /** The results of `sql` on DuckDB and on the engine */
  protected def results(sql: String): (String, String) = runner.results(
    KnownDifferences.Entry(sql, "", KnownDifferences.Language.Sql, sql, "", "")
  )

  /** Whether two results are the same for [[check]] */
  protected def agrees(duckdb: String, engine: String): Boolean = duckdb == engine

  /** Fails with the queries whose results don't agree */
  protected def check(queries: String*): Unit = checkResults(queries)(agrees)

  /** Fails with the queries whose results on DuckDB and on the engine aren't `accepted` */
  protected def checkResults(queries: Seq[String])(accepted: (String, String) => Boolean): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = results(q)
      Option.unless(accepted(d, e))(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  /** The rows of a result without their types, or `error` without its message */
  protected def rowsOf(result: String): String =
    if result.startsWith("error:") then
      "error"
    else
      result.substring(result.indexOf(':') + 1)

end DuckDBComparison
