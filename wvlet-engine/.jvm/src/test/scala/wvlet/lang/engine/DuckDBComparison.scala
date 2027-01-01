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

  /** The results of `sql` on DuckDB and of `flow`, which asks for the same, on the engine */
  protected def resultsOfFlow(flow: String, sql: String): (String, String) = runner.results(
    KnownDifferences.Entry(flow, "", KnownDifferences.Language.Flow, flow, "", "", Some(sql))
  )

  /** Whether two results are the same for [[check]] */
  protected def agrees(duckdb: String, engine: String): Boolean = duckdb == engine

  /** The same result, or errors of both, whose messages differ. A rule for [[agrees]] */
  protected def sameOrBothFail(duckdb: String, engine: String): Boolean =
    duckdb == engine || (duckdb.startsWith("error:") && engine.startsWith("error:"))

  /** Fails with the queries whose results don't agree */
  protected def check(queries: String*): Unit = checkResults(queries)(agrees)

  /** Fails with the flow queries whose results don't agree with those of their SQL on DuckDB */
  protected def checkFlows(queries: (String, String)*): Unit =
    failUnless(queries.map((flow, sql) => flow -> resultsOfFlow(flow, sql)))(agrees)

  /** Fails with the queries whose results on DuckDB and on the engine aren't `accepted` */
  protected def checkResults(queries: Seq[String])(accepted: (String, String) => Boolean): Unit =
    failUnless(queries.map(q => q -> results(q)))(accepted)

  private def failUnless(results: Seq[(String, (String, String))])(
      accepted: (String, String) => Boolean
  ): Unit =
    val failures = results.collect {
      case (q, (d, e)) if !accepted(d, e) =>
        s"${q}\n  duckdb: ${d}\n  engine: ${e}"
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  /** Fails unless DuckDB and the engine return these rows, such as `(1, 2) (3, 4)`, of any types */
  protected def checkRows(query: String, expected: String): Unit =
    val (duckdb, engine)     = results(query)
    def rows(result: String) = result.drop(result.indexOf(':') + 1).trim
    rows(duckdb) shouldBe expected
    rows(engine) shouldBe expected

  /** The rows of a result without their types, or `error` without its message */
  protected def rowsOf(result: String): String =
    if result.startsWith("error:") then
      "error"
    else
      result.substring(result.indexOf(':') + 1)

end DuckDBComparison
