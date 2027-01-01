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

/** Fields a struct doesn't have, compared with DuckDB */
class EngineMissingStructFieldTest extends DuckDBComparison:
  override protected def agrees(duckdb: String, engine: String): Boolean =
    sameOrBothFail(duckdb, engine) && !engine.contains("SYNTAX_ERROR") &&
      !engine.contains("FUNCTION_NOT_FOUND")

  test("should fail on a field the struct doesn't have, and read a missing map key as NULL") {
    check(
      "SELECT (NULL::STRUCT(a INTEGER)).b",
      "SELECT (NULL::STRUCT(a INTEGER))['b']",
      "SELECT (NULL::STRUCT(a INTEGER)).A",
      "SELECT (MAP {'a': 1})['b']",
      "SELECT s.b FROM (SELECT NULL::STRUCT(a INTEGER, c VARCHAR) AS s) t"
    )
    checkFlows(
      "from [[{a: 1}]] as t(s) select s.b"         -> "SELECT ({'a': 1}).b",
      "from [[{a: 1}]] as t(s) select s.a"         -> "SELECT ({'a': 1}).a",
      "from [[{a: 1}]] as t(s) select s.A"         -> "SELECT ({'a': 1}).A",
      "from [[{a: 1, c: 'x'}]] as t(s) select s.b" -> "SELECT ({'a': 1, 'c': 'x'}).b"
    )
    val (_, g) = results("SELECT (NULL::STRUCT(a INTEGER, c VARCHAR)).b")
    g shouldContain "Could not find key \"b\" in struct. Candidate entries: \"a\""
  }

end EngineMissingStructFieldTest
