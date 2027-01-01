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
  * Subscripts of text and casts to list types give DuckDB's rows. Column types aren't compared:
  * lists are untyped on the engine
  */
class EngineSubscriptConformanceTest extends UniTest:
  private val runner = DifferentialRunner()

  private def rowsOf(text: String): String =
    if text.startsWith("error:") then
      "error"
    else
      text.substring(text.indexOf(':') + 1)

  private def check(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      Option.when(rowsOf(d) != rowsOf(e))(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  test("a subscript of text is a code point, from the end when negative") {
    check(
      "select 'abc'[1] as a, 'abc'[3] as b, 'abc'[-1] as c, 'abc'[0] as d, 'abc'[4] as e, 'abc'[-4] as f",
      "select s[2] as x from (values ('héllo'), ('a'), (null)) as t(s)",
      "select '😀a'[1] as x, '😀a'[2] as y",
      "select [1, 2, 3][2] as x"
    )
  }

  test("a cast to a list type casts each element") {
    check(
      "select ['1', '2']::int[] as x",
      "select [1, 2]::varchar[] as x",
      "select [[1, 2], [3]]::varchar[][] as x",
      "select try_cast(['1', 'x'] as int[]) as x",
      "select cast([1.5, 2.5] as int[]) as x",
      "select cast(null as int[]) as x",
      "select [date '2024-01-01']::varchar[] as x",
      "select [d]::varchar[] as x from (values (date '2024-01-01')) as t(d)",
      "select [300]::tinyint[] as x",
      "select try_cast([300, 1] as tinyint[]) as x",
      "select [1.0, 2.5]::varchar[] as x"
    )
  }

  test("a cast to a fixed-size ARRAY type fails, and isn't read as a subscript") {
    val q      = "select ['a', 'b', 'c']::VARCHAR[3] as x"
    val (_, e) = runner.results(
      KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
    )
    e shouldContain "fixed-size ARRAY"
  }

  test("a cast of nested date lists to text reads the dates") {
    check(
      "select [[date '2024-01-01'], [date '2024-02-29']]::varchar[][] as x",
      "select [[1, 2], [3]]::varchar[][] as x"
    )
  }

  test("a cast of a list column of dates to text reads the dates") {
    check("select l::varchar[] as x from (values ([date '2024-01-01'])) as t(l)")
  }

  test("list_position of NULL finds the first NULL") {
    check(
      "select list_position([2, 2, 3, null, null], null) as a, list_position([]::integer[], null) as b, list_position(null::integer[], null) as c, list_position([1, 2], 2) as d"
    )
  }

  test("an empty list contains no NULL") {
    check(
      "select contains([], null) as a, list_contains([]::varchar[], null) as b, list_contains([1], null) as c, list_contains(null::int[], null) as d",
      "select list_contains(l, x) as c from (values ([]::int[], null::int), ([1], null), (null, 1), ([], 1)) as t(l, x)",
      "select map_contains(map([]::int[], []::int[]), null::int) as c",
      "select map_contains(map([1], [2]), null::int) as a, map_contains(map([1], [2]), 1) as b, map_contains(null, 1) as c"
    )
  }

  test("should count a negative list position from the end") {
    check(
      "select [1,2,3][-1] as a, [1,2,3][-3] as b, [1,2,3][-4] as c, [1,2,3][0] as d, [1,2,3][4] as e",
      "select l[i] as x from (values ([1,2,3], -1), ([1,2,3], 2), ([1], -2), ([1], null)) t(l, i)",
      "select list_extract([1,2], -1) as a, list_element(['a','b'], -2) as b, list_extract([1,2], -3) as c",
      "select list_extract('héllo', -1) as a, list_extract('héllo', 2) as b, list_extract('abc', -4) as c",
      "select [[1,2],[3]][-1][-1] as x"
    )
  }

  test("should read the element of a JSON value, from 0, or its key") {
    check(
      "select ('[1,2,3]'::json)[1] as a, ('[1,2,3]'::json)[0] as b, ('[1,2,3]'::json)[-1] as c, ('[1,2,3]'::json)[9] as d",
      "select ('{\"a\":[1,2]}'::json)['a'] as a, ('{\"a\":\"x\"}'::json)['a'] as b, ('{\"a\":1}'::json)['b'] as c",
      "select ('[{\"a\":1}]'::json)[0]['a'] as a, ('[[1,2],3]'::json)[0][1] as b",
      "select ('{\"$.a\":1,\"a\":2}'::json)['$.a'] as a, ('{\"/a\":1,\"a\":2}'::json)['/a'] as b, ('{\"a.b\":3}'::json)['a.b'] as c",
      "select j[i] as x from (values ('[1,2,3]'::json, 1), ('[1,2,3]'::json, -1), ('{\"1\":4}'::json, 1)) t(j, i)",
      "select j[k] as x from (values ('{\"a\":1}'::json, 'a'), ('{\"a\":1}'::json, 'b')) t(j, k)",
      "select js[1][0] as a, js[1][1] as b from (select ['[10,20]'::json] as js)",
      "select m['a'][0] as a from (select map {'a': '[10,20]'::json} as m)",
      "select ('[1,2,3]'::json)[null] as x, '[1,2,3]'[1] as text"
    )
  }

  test("should find a map's date, time, or number by its text") {
    check(
      "select map([date '2024-01-01'], ['d'])['2024-01-01'] as a, map([timestamp '2024-01-01'], ['t'])['2024-01-01'] as b",
      "select map([1], ['a'])['1'] as a, map([1.25::decimal(5,2)], ['b'])['1.250'] as b, map([true], ['t'])['true'] as c",
      "select map([timestamp '2024-01-01'], ['t'])[date '2024-01-01'] as a, map([date '2024-01-01'], ['d'])[timestamp '2024-01-01'] as b",
      "select map_contains(map([date '2024-01-01'], ['d']), '2024-01-01') as a, map_contains(map([date '2024-01-01'], ['d']), '2024-01-02') as b",
      "select map_extract_value(map([date '2024-01-01'], ['d']), '2024-01-01') as x",
      "select m['2024-01-02'] as x from (values (map([date '2024-01-01', date '2024-01-02'], [1, 2]))) t(m)",
      "select map([1], ['a'])['x'] as x",
      "select map(['a'], [1])['a'] as a, map(['a'], [1])['b'] as b"
    )
  }

  test("should read subscripts in a flow query as its SQL for DuckDB does") {
    Seq(
      "from [[[1,2,3], -1], [[4], 1]] as t(l, i) select l[i] as x"                        -> "3",
      "from [['[1,2,3]']] as t(s) select (s::json)[1] as x"                               -> "2",
      "from [['2024-01-01']] as t(s) select `map`([s.to_date], ['d'])['2024-01-01'] as x" -> "d"
    ).foreach { (flow, value) =>
      val rows = FlowRows.engine(flow)
      rows.mkString shouldContain value
      rows shouldBe FlowRows.generated(flow)
    }
  }

end EngineSubscriptConformanceTest
