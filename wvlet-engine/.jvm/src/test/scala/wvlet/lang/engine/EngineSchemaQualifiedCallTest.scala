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
  * Calls qualified by a schema of built-in functions, beside columns of that name, compared with
  * DuckDB
  */
class EngineSchemaQualifiedCallTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def check(entries: KnownDifferences.Entry*): Unit =
    val failures = entries.flatMap { e =>
      val (d, g) = runner.results(e)
      def same   =
        if d.startsWith("error:") then
          g.startsWith("error:") && !g.contains("SYNTAX_ERROR")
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

  test("should read main before a dot as the schema of built-in functions, as DuckDB does") {
    check(
      sql("SELECT main.lower() FROM (VALUES ('Hello')) AS t(main)"),
      sql("SELECT \"main\".lower() FROM (VALUES ('Hello')) AS t(main)"),
      sql("SELECT MAIN.lower() FROM (VALUES ('Hello')) AS t(main)"),
      sql("SELECT pg_catalog.lower() FROM (VALUES ('Hello')) AS t(pg_catalog)"),
      sql("SELECT main.lower('ABC')"),
      sql("SELECT main.lower(main) FROM (VALUES ('Hello')) AS t(main)"),
      sql("SELECT v.lower() FROM (VALUES ('Hello')) AS t(v)"),
      sql("SELECT (main).lower() FROM (VALUES ('Hello')) AS t(main)")
    )
  }

end EngineSchemaQualifiedCallTest
