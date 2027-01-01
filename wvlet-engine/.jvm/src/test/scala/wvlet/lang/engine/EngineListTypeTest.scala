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

/** List values typed by their elements, compared with DuckDB */
class EngineListTypeTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def run(q: String): (String, String) = runner.results(
    KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
  )

  private def check(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = run(q)
      Option.when(d != e)(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  private def rejects(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = run(q)
      Option.when(!d.startsWith("error:") || !e.startsWith("error:"))(
        s"${q}\n  duckdb: ${d}\n  engine: ${e}"
      )
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  test("should keep the types of list elements") {
    check(
      "select [1, 2, 3] as x",
      "select [1, null] as x",
      "select ['a', 'b'] as x",
      "select [1.5, 2.25] as x",
      "select [1, 2.5] as x",
      "select [[1, 2], [3]] as x",
      "select [date '1970-01-02', null] as x",
      "select [timestamp '2024-01-01 12:34:56'] as x",
      "select [date '1970-01-02']::varchar as x",
      "select [[date '2020-02-29']]::varchar as x",
      "select [timestamp '2024-01-01 12:34:56']::varchar as x",
      "select [1, 2]::bigint[] as x",
      "select [date '2020-01-01']::varchar[] as x",
      "select l[1] as x from (select [date '2020-01-01', date '2020-01-02'] as l)",
      "select x from unnest([date '2020-01-01', date '2020-01-02']) t(x)"
    )
  }

  test("should combine typed lists") {
    check(
      "select [1, 2] as x union all select [3]",
      "select [1, 2] as x union all select []",
      "select [date '2020-01-01'] as x union all select []",
      "select [date '2020-01-01'] as x union all select [date '2021-01-01'] order by x",
      "select coalesce(null, [date '2020-01-01']) as x",
      "select case when 1 = 1 then [1] else [2, 3] end as x",
      "select ([[date '2020-01-01']])[1] as x",
      "select ([[date '2020-01-01']])[1][1] as x",
      "select [1, 2::bigint] as x",
      "select [1::bigint, 2] as x",
      "select [[1], [2::bigint]] as x",
      "select l[1] + 1 as x from (select [1, 2] as l)",
      "select l[1] from (select [1, 2] as l union all select [3::bigint]) t(l)",
      "select len(l) as x from (select [date '2020-01-01'] as l)",
      "select l = [1, 2] as x from (select [1, 2] as l)",
      "select l from (select [2, 1] as l union all select [1, 3]) t(l) order by l limit 1",
      "select count(distinct l) as x from (select [1] as l union all select [1])"
    )
  }

  test("should keep element types through list functions") {
    check(
      "select list_distinct([date '1970-01-02', date '1970-01-02']) as x",
      "select list_sort([date '1970-01-03', date '1970-01-02']) as x",
      "select list_reverse_sort([1.5, 2.5]) as x",
      "select list_reverse([timestamp '2024-01-01 12:34:56']) as x",
      "select list_slice([date '1970-01-03', date '1970-01-02'], 1, 1) as x",
      "select list_concat([date '1970-01-03'], [date '1970-01-02']) as x",
      "select list_concat([1], null, [2::bigint]) as x",
      "select list_concat([1], [2.5]) as x",
      "select list_concat([date '1970-01-02'], [timestamp '1970-01-02 01:00:00']) as x",
      "select list_concat([[1]], [[2.5]]) as x",
      "select list_concat([[date '1970-01-02']], [[timestamp '1970-01-02 01:00:00']]) as x",
      // Lists of maps stay untyped, and are concatenated as they are
      "select len(list_concat([MAP{'a':1}], [MAP{'b':2}])) as x",
      "select len(list_concat(l, l)) as x from (select cast([MAP{'a':1}] as MAP(VARCHAR, INT)[]) as l)",
      "select list_concat(l, [2::bigint]) as x from (values ([1]), (null)) t(l)",
      "select list_filter([date '1970-01-03', date '1970-01-02'], lambda x: x > date '1970-01-02') as x",
      "select list_transform([1, 2], lambda x: date '1970-01-01' + x) as x",
      "select list_transform([1, 2], lambda x: x * 1.5) as x",
      "select list_transform(l, lambda x: x + 1) as x from (values ([1, 2]), ([3])) t(l)",
      "select repeat([date '1970-01-02'], 2) as x",
      "select repeat(null::int[], 10) as x",
      "select string_split('a,b', ',') as x",
      "select regexp_split_to_array('a,b', ',') as x",
      "select regexp_extract_all('a1b2', '[0-9]') as x",
      "select generate_series(1, 3) as x",
      "select generate_series(timestamp '2020-01-01', null, -interval '3' month) as x",
      "select generate_series(date '2020-01-01', null, interval 1 day) as x",
      "select list_extract([date '1970-01-02'], 1) as x",
      "select typeof(list_sort([2, 1])) as x"
    )
  }

  test("should type list aggregates by their input") {
    check(
      "select array_agg(d) as x from (values (date '1970-01-02'), (date '1970-01-03')) t(d)",
      "select list(d order by d desc) as x from (values (date '1970-01-02'), (date '1970-01-03')) t(d)",
      "select g, list(d) as x from (values (1, date '1970-01-02'), (1, date '1970-01-03'), (2, null)) t(g, d) group by g order by g",
      "select list(d) over (order by d) as x from (values (date '1970-01-02'), (date '1970-01-03')) t(d)",
      "select array_agg(x) as x from (values ([1]), ([2])) t(x)"
    )
  }

  test("should reject list functions over values that can't be lists") {
    rejects(
      "select list_concat([1], ['a']) as x",
      "select list_concat([[1]], [['a']]) as x",
      "select list_concat([1], [[1]]) as x",
      "select list_extract(1, 1) as x"
    )
  }

  test("should step a range of timestamps by an interval") {
    check(
      "select generate_series(timestamp '2020-01-31', timestamp '2020-05-01', interval 1 month) as x",
      "select range(date '2020-01-01', date '2020-01-04', interval 1 day) as x",
      "select range(timestamp '2020-01-02', timestamp '2020-01-01', -interval 6 hour) as x"
    )
    rejects(
      "select range(date '2020-01-01', date '2020-01-04') as x",
      "select range(1.5) as x",
      "select generate_series(timestamp '2020-01-31', timestamp '2020-05-01', interval '1 month -1 day') as x"
    )
  }

  test("should refuse lists, structs and maps without a common type, as DuckDB does") {
    rejects(
      "SELECT * FROM (VALUES ([1, 2]), ([]), (['a'])) lv(a)",
      "SELECT * FROM (VALUES ([1]), (NULL), ([[1]])) v(a)",
      "SELECT * FROM (VALUES ([1]), ([DATE '2024-01-01'])) v(a)",
      "SELECT * FROM (VALUES ([1::BIGINT]), (['a'::VARCHAR])) v(a)",
      "SELECT * FROM (VALUES (MAP {1: 'a'}), (MAP {'x': 'a'})) v(a)",
      "SELECT CASE WHEN true THEN [1] ELSE ['a'] END",
      "SELECT coalesce([1], ['a'])",
      "SELECT [[1], ['a']]",
      "SELECT * FROM (VALUES ([true]), ([1.5])) v(a)",
      "SELECT if(true, [1], ['a'])"
    )
    check(
      "SELECT * FROM (VALUES ([1]), ([1.5])) v(a)",
      "SELECT * FROM (VALUES ([1]), ([NULL]), ([])) v(a)",
      "SELECT * FROM (VALUES ([true]), ([1])) v(a)",
      "SELECT * FROM (VALUES ([DATE '2024-01-01']), ([TIMESTAMP '2024-01-01 10:00'])) v(a)",
      "SELECT * FROM (VALUES (['1']), (['a'])) v(a)",
      "SELECT [[1], [true]]",
      "SELECT [true] UNION ALL SELECT [1]",
      "SELECT [DATE '2024-01-01'] UNION ALL SELECT [TIMESTAMP '2024-01-01 10:00']"
    )
  }

end EngineListTypeTest
