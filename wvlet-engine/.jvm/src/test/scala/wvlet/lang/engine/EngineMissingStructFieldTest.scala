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

/** Fields a struct doesn't have, compared with DuckDB */
class EngineMissingStructFieldTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def check(entries: KnownDifferences.Entry*): Unit =
    val failures = entries.flatMap { e =>
      val (d, g) = runner.results(e)
      def same   =
        if d.startsWith("error:") then
          g.startsWith("error:") && !g.contains("SYNTAX_ERROR") && !g.contains("FUNCTION_NOT_FOUND")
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

  private def flow(q: String, oracle: String) = KnownDifferences.Entry(
    q,
    "",
    KnownDifferences.Language.Flow,
    q,
    "",
    "",
    Some(oracle)
  )

  test("should fail on a field the struct doesn't have, and read a missing map key as NULL") {
    check(
      sql("SELECT (NULL::STRUCT(a INTEGER)).b"),
      sql("SELECT (NULL::STRUCT(a INTEGER))['b']"),
      sql("SELECT (NULL::STRUCT(a INTEGER)).A"),
      sql("SELECT (MAP {'a': 1})['b']"),
      flow("from [[{a: 1}]] as t(s) select s.b", "SELECT ({'a': 1}).b"),
      flow("from [[{a: 1}]] as t(s) select s.a", "SELECT ({'a': 1}).a"),
      flow("from [[{a: 1}]] as t(s) select s.A", "SELECT ({'a': 1}).A"),
      flow("from [[{a: 1, c: 'x'}]] as t(s) select s.b", "SELECT ({'a': 1, 'c': 'x'}).b"),
      sql("SELECT s.b FROM (SELECT NULL::STRUCT(a INTEGER, c VARCHAR) AS s) t")
    )
    val (_, g) = runner.results(sql("SELECT (NULL::STRUCT(a INTEGER, c VARCHAR)).b"))
    g shouldContain "Could not find key \"b\" in struct. Candidate entries: \"a\""
  }

end EngineMissingStructFieldTest
