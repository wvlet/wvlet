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

/**
  * Calls qualified by a schema of built-in functions, beside columns of that name, compared with
  * DuckDB
  */
class EngineSchemaQualifiedCallTest extends DuckDBComparison:
  override protected def agrees(duckdb: String, engine: String): Boolean =
    sameOrBothFail(duckdb, engine) && !engine.contains("SYNTAX_ERROR")

  test("should read main before a dot as the schema of built-in functions, as DuckDB does") {
    check(
      "SELECT main.lower() FROM (VALUES ('Hello')) AS t(main)",
      "SELECT \"main\".lower() FROM (VALUES ('Hello')) AS t(main)",
      "SELECT MAIN.lower() FROM (VALUES ('Hello')) AS t(main)",
      "SELECT pg_catalog.lower() FROM (VALUES ('Hello')) AS t(pg_catalog)",
      "SELECT main.lower('ABC')",
      "SELECT main.lower(main) FROM (VALUES ('Hello')) AS t(main)",
      "SELECT v.lower() FROM (VALUES ('Hello')) AS t(v)",
      "SELECT (main).lower() FROM (VALUES ('Hello')) AS t(main)"
    )
  }

end EngineSchemaQualifiedCallTest
