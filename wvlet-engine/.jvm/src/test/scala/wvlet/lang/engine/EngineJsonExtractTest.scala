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

/** json_extract returns DuckDB's text of the value, and reads DuckDB's paths */
class EngineJsonExtractTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def check(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      // A JSON value's type is text in the engine ("JSON is kept as text")
      val duckdb = d.replaceAll("^json(?=[,:])|(?<=, )json(?=[,:])", "string")
      Option.when(duckdb != e)(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  test("should write numbers as DuckDB does") {
    val doc =
      """'{"a": 12345678.9, "b": 0.0001, "c": 1e16, "d": 0.00001, "e": 1e-7, "f": -1e300, "g": [10000000.0, {"h": 0.0005}], "i": 9007199254740993, "j": -0.0}'"""
    check(
      "abcdefgij".flatMap { k =>
        Seq("json_extract", "json_extract_string").map(f => s"select ${f}(${doc}, '$$.${k}') as x")
      }*
    )
    check(
      s"select json_value(${doc}, '$$.a') as x",
      """select to_json(concat(chr(31), chr(11))) as x"""
    )
  }

  test("should take a document with an integer past 64 bits as valid JSON") {
    check(
      """select try_cast('{"id": 18446744073709551615}' as json)::varchar as x""",
      """select try_cast('{"id": 18446744073709551615, "n": "\u00001234567890123456789"}' as json)::varchar as x""",
      """select try_cast('{"id": 18446744073709551615, ' as json)::varchar as x""",
      """select try_cast('{"id": 000000000000000000001}' as json)::varchar as x"""
    )
  }

  test("should return the value as compact JSON text") {
    check(
      """select json_extract('{"a": [1, 2, {"b": 3}]}', '$') as x""",
      """select json_extract('{"a":2,"c":[4,5,{"f":7}]}', '$.c') as x""",
      """select json_extract('{"a": "x y"}', '$.a') as x""",
      """select json_extract('{"a": {"x":1, "x":2}}', '$.a') as x""",
      """select json_extract('{"a": 1.50}', '$.a') as x""",
      """select json_extract('{"a": 1e2}', '$.a') as x""",
      """select json_extract('{"a": "é\\n"}', '$.a') as x""",
      """select json_extract_string('{"a": {"b": [1, 2]}}', '$.a') as x""",
      """select json_extract('null', '$') as x"""
    )
  }

  test("json_value should return a scalar, and NULL for others") {
    // DuckDB departs from standard SQL here, keeping the quotes of a string (Trino and PostgreSQL: x)
    val (d, e) = runner.results(
      KnownDifferences.Entry(
        "",
        "",
        KnownDifferences.Language.Sql,
        """select json_value('{"a": "x"}', '$.a') as x""",
        "",
        ""
      )
    )
    d shouldBe "string: (\"x\")"
    e shouldBe "string: (x)"
    check(
      """select json_value('{"a": 1.50}', '$.a') as x""",
      """select json_value('{"a": null}', '$.a') as x""",
      """select json_value('{"a": 2, "c": [4, 5]}', '$.c') as x""",
      """select json_value('{"a": 2, "c": [4, 5]}', '$') as x""",
      """select json_value('[1, [2]]', 1) as x"""
    )
  }

  test("should read a path without $ as one key") {
    check(
      """select json_extract_string('{"utm.source": "x"}', 'utm.source') as x""",
      """select json_extract('{"a.b": 1, "a": {"b": 2}}', 'a.b') as x""",
      """select json_extract('{"a": {"b": 2}}', 'a.b') as x""",
      """select json_extract('{"a": {"b": 2}}', '$.a.b') as x""",
      """select json_extract('{"a[0]": 1, "a": [2]}', 'a[0]') as x""",
      """select json_extract('{"a b": 1}', 'a b') as x""",
      """select json_extract('{"*": 3}', '*') as x"""
    )
  }

  test("should read DuckDB's paths") {
    check(
      """select json_extract('{"hello":1}', '') as x""",
      """select json_extract('[1, 2, 42]', 2) as x""",
      """select json_extract('{"a.b": {"c.d": 5}}', '$."a.b"."c.d"') as x""",
      """select json_extract('[1,2,3]', '$[#-1]') as x""",
      """select json_extract('{"a": 1}', 'a') as x""",
      """select json_extract('[1, 2, 42]', -1) as x""",
      """select json_extract('[1, 2, 42]', '2') as x""",
      """select json_extract('{"2": 5}', '2') as x""",
      """select json_extract('{"a\"b": 1}', '$."a\"b"') as x""",
      """select json_extract_string('{"a.b": "x"}', '$."a.b"') as x""",
      """select json_extract_string('[1, 2, 42]', 0) as x""",
      """select json_extract('[1, 2]', 3000000000) as x""",
      """select json_extract('{"": 5}', -3000000000) as x"""
    )
    val (_, e) = runner.results(
      KnownDifferences.Entry(
        "",
        "",
        KnownDifferences.Language.Sql,
        """select json_extract('{"a": 1}', '$."a')""",
        "",
        ""
      )
    )
    e shouldContain "error"
  }

  test("should check text cast to JSON") {
    check(
      """select '{"a":  1 }'::JSON as x""",
      """select try_cast('{"duck":42' as json) as x""",
      """select try_cast('' as json) as x""",
      """select '1e2'::json as x, 'nan'::json as y""",
      """select try_cast(s as json) as x from (values ('[1]'), ('{'), (null)) t(s)"""
    )
    for q <- Seq("select ''::json as x", "select ' '::json as x", "select '{'::json as x") do
      val (_, e) = runner.results(
        KnownDifferences.Entry("", "", KnownDifferences.Language.Sql, q, "", "")
      )
      e shouldContain "error"
  }

  test("should reject wildcards instead of returning one value or NULL") {
    for path <- Seq("$.*", "$..b", "$.a..", "$.a[*]", "$.**") do
      val q      = s"""select json_extract('{"a": {"b": 1}, "*": 2}', '${path}') as x"""
      val (_, e) = runner.results(
        KnownDifferences.Entry("", "", KnownDifferences.Language.Sql, q, "", "")
      )
      e shouldContain "error"
  }

  test("should reject a list of paths instead of returning NULL") {
    for f <- Seq("json_extract", "json_extract_string", "json_value") do
      val q      = s"""select ${f}('{"a": 2}', ['$$.x', '$$.a']) as x"""
      val (_, e) = runner.results(
        KnownDifferences.Entry("", "", KnownDifferences.Language.Sql, q, "", "")
      )
      e shouldContain "A list of JSON paths is not supported"
  }

end EngineJsonExtractTest
