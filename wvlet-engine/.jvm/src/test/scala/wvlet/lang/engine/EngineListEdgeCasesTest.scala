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

/** NULL and argument edge cases of list functions, compared with DuckDB */
class EngineListEdgeCasesTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def results(q: String): (String, String) = runner.results(
    KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
  )

  test("should give DuckDB's rows") {
    Seq(
      "SELECT array_to_string([1, 2, 3], NULL)",
      "SELECT array_to_string(NULL, ',')",
      "SELECT array_to_string(['a', NULL, 'b'], '-')",
      "SELECT list_concat(NULL)",
      "SELECT list_concat(NULL, NULL)",
      "SELECT list_concat([1], NULL)",
      "SELECT list_concat(NULL, [2], [3])",
      "SELECT list_concat(NULL::INT[], NULL::INT[])",
      "SELECT list_concat(NULL, NULL::INT[])",
      "SELECT list_transform([[1], NULL], lambda x: list_concat(x, x))",
      "SELECT cardinality([1, 2])",
      "SELECT len('abc')",
      "SELECT len('😀a')",
      "SELECT len(s) FROM (VALUES ('😀a'), (''), (NULL)) t(s)",
      "SELECT length([1, 2])",
      "SELECT list_value()"
    ).foreach { q =>
      val (d, e) = results(q)
      // Values only: a NULL of no type has another class name on each side
      e.split(": ", 2)(1) shouldBe d.split(": ", 2)(1)
    }
  }

  test("should fail as DuckDB does") {
    Seq(
      "SELECT cardinality('abc')"          -> "cardinality takes a list or a map",
      "SELECT array_length('abc')"         -> "array_length takes a list or a map",
      "SELECT array_value()"               -> "array_value",
      "SELECT len(MAP {'a': 1})"           -> "len takes a string or a list",
      "SELECT len(struct_pack(a := 1))"    -> "len takes a string or a list",
      "SELECT length(MAP {'a': 1})"        -> "length takes a string or a list",
      "SELECT length(struct_pack(a := 1))" -> "length takes a string or a list"
    ).foreach { (q, message) =>
      val (_, e) = results(q)
      e shouldContain message
    }
  }

end EngineListEdgeCasesTest
