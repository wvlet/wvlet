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

import wvlet.uni.test.UniTest

/** Stdlib JSON functions on the engine match DuckDB, NULLs and edges included */
class EngineStdlibJsonTest extends UniTest:
  private val conformance     = EngineConformance(".", Nil, _ => ())
  override def afterAll: Unit = conformance.close()

  private def check(query: String): Unit =
    val r = conformance.compareQuery(query)
    if r.message.startsWith("skipped") || !r.matched then
      fail(s"${r.message}\n${query}")

  test("to_json of scalars matches DuckDB") {
    check(
      "from [[1, 2.5, 'a\"b', true], [-3, 0.0, '日本\\n', false], [null, null, null, null]] " +
        "as t(i, d, s, b)\nselect i.to_json as ji, d.to_json as jd, s.to_json as js, b.to_json as jb"
    )
  }

  test("to_json of dates and timestamps matches DuckDB") {
    check(
      "select '2024-01-02'.to_date.to_json as d, " +
        "'2024-01-02 03:04:05.123'.to_timestamp.to_json as ts"
    )
  }

  test("to_json of arrays matches DuckDB") {
    check(
      "select [1, 2, 3].to_json as a, ['x', null].to_json as b, [[1], [2, 3]].to_json as c, " +
        "[1.5, 2.0].to_json as d"
    )
  }

  test("to_json of maps matches DuckDB") {
    check("from [['a', 1], ['b', 2]] as t(k, v)\nagg k.map_agg(v).to_json as m")
  }

  test("to_json escapes quotes, backslashes, and control characters as DuckDB") {
    check(
      "select 'a\\\\b'.to_json as bs, ('x' + chr(9) + 'y' + chr(1)).to_json as ctl, " +
        "'/'.to_json as slash"
    )
  }

  test("to_json writes doubles in DuckDB's fixed and exponent notations") {
    check(
      "select 1e20.to_double.to_json as a, 1e21.to_double.to_json as b, " +
        "1e-6.to_double.to_json as c, 1.5e-7.to_double.to_json as d, " +
        "1.25e22.to_double.to_json as e, (-2.5e-9).to_double.to_json as f, " +
        "123.456.to_double.to_json as g, 0.1.to_double.to_json as h, [1e21.to_double].to_json as i"
    )
  }

  test("json_extract reads a to_json value as DuckDB") {
    check(
      "select [10, 20].to_json.json_extract('$[1]') as a, " +
        "['p', 'q'].to_json.json_extract_string('$[0]') as b"
    )
  }

  test("json_extract reads top-level JSON scalars as DuckDB") {
    check(
      "from [['42'], ['\"x\"'], ['true'], ['null'], ['1.5']] as t(s)\n" +
        "select s, s.json_extract('$') as e, s.json_extract_string('$') as es"
    )
  }

end EngineStdlibJsonTest
