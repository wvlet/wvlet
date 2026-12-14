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

/** Casts to MAP(K, V) cast each key and value, as in DuckDB */
class EngineMapCastTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def run(q: String): (String, String) = runner.results(
    KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
  )

  /** Values only: map values are untyped in the engine (column types of nested elements) */
  private def checkValues(queries: String*): Unit =
    def values(s: String): String = s.replaceFirst("^[^(]*: \\(", "(")
    val failures                  = queries.flatMap { q =>
      val (d, e) = run(q)
      Option.when(values(d) != values(e))(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  test("should cast the keys and values of a map") {
    checkValues(
      "SELECT CAST(MAP{'1':'2'} AS MAP(INT, BIGINT))",
      "SELECT CAST(MAP{'1':'2'} AS MAP(TINYINT, BIGINT))",
      "SELECT CAST(NULL::MAP(INT, INT) AS MAP(VARCHAR, VARCHAR))"
    )
  }

  test("should make a TRY_CAST map NULL for a key that fails, and only the value for a value") {
    checkValues(
      "SELECT TRY_CAST(MAP{'a':1} AS MAP(INT, INT))",
      "SELECT TRY_CAST(MAP{'1':'x'} AS MAP(INT, INT))",
      "SELECT TRY_CAST(MAP{1:300} AS MAP(INT, TINYINT))"
    )
  }

  test("should fail a CAST whose key or value doesn't convert, and casts not supported yet") {
    Seq(
      "SELECT CAST(MAP{'a':1} AS MAP(INT, INT))",
      "SELECT CAST(MAP{1:300} AS MAP(INT, TINYINT))",
      "SELECT CAST(MAP{'k':'2024-01-02'} AS MAP(VARCHAR, DATE))",
      "SELECT TRY_CAST([MAP{'a':1}, MAP{'3':3}] AS MAP(INT, INT)[])",
      "SELECT CAST('{a=1}' AS MAP(VARCHAR, INT))"
    ).foreach { q =>
      run(q)._2 shouldContain "error"
    }
  }

end EngineMapCastTest
