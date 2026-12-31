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

/** Lists as text, and concat, concat_ws, and repeat of lists, as in DuckDB */
class EngineListTextTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def run(q: String): (String, String) = runner.results(
    KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
  )

  private def check(queries: String*): Unit = compare(queries, identity)

  /** Values only: list values are untyped in the engine (column types of nested elements) */
  private def checkValues(queries: String*): Unit = compare(
    queries,
    _.replaceFirst("^[^(]*: \\(", "(")
  )

  private def compare(queries: Seq[String], f: String => String): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = run(q)
      Option.when(f(d) != f(e))(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  test("should print a list cast to text as DuckDB does") {
    check(
      "select [1, 2, 3]::varchar as x",
      "select [[1, 2], [], null]::varchar as x",
      "select [1.0::double, 2.5, -0.0::double]::varchar as x",
      "select [1.50, null]::varchar as x",
      "select [true, false]::varchar as x",
      """select ['a', '', ' b', 'c ', 'a b', 'a,b', 'a[b', 'a]', 'a{', 'it''s', 'q"q', 'k:v',
        |'k=v', 'null', 'NULL', 'x\y', null]::varchar as x""".stripMargin,
      "select list_value('hello', 'world')::varchar as x",
      "select array[[1, 2], [3, 4]]::varchar as x"
    )
  }

  test("should join the elements of a list as text of their type") {
    check(
      "select array_to_string([date '2024-01-01', null, date '1969-12-31'], ',') as x",
      "select array_to_string([timestamp '2024-01-01 00:00:01.5'], ',') as x",
      "select array_to_string([time '01:02:03'], ',') as x",
      "select array_to_string([1.50, 2.25], ',') as x",
      "select array_to_string([true, false], ',') as x",
      "select array_to_string([1, 2], ',') as x",
      "select array_to_string([1.0::double, 2.5], ',') as x",
      "select array_to_string([[date '2024-01-01'], [null]], ',') as x",
      "select array_to_string(['a b', ''], ',') as x",
      "select array_to_string(array_agg(d order by d), ' ') as x from (values (date '2024-01-02'), (date '2024-01-01')) t(d)",
      "select concat_ws(',', [date '2024-01-01', null], 'x') as x",
      "select concat_ws(',', [timestamp '2024-01-01 00:00:01.5'], date '2024-01-02') as x"
    )
  }

  test("should concatenate and repeat lists") {
    checkValues(
      "select concat([42], [43], [], [44]) as x",
      "select concat([42]) as x",
      "select concat([1], null, [2]) as x",
      "select repeat([1, 2], 3) as x",
      "select repeat([[1]], 2) as x",
      "select repeat([], 10) as x",
      "select repeat([1], 0) as x",
      "select repeat([1], -1) as x",
      "select concat(l[1], date '2024-01-01', 1) as x from (select ['x'] as l)"
    )
    check(
      "select concat_ws(',', ['a', 'b', 'c']) as x",
      "select concat_ws(',', ['a', 'b'], 'c', ['d']) as x",
      "select concat_ws(',', ['a', null, 'b'], null) as x",
      "select concat_ws(',', [], 'a') as x",
      "select concat_ws(',', [1, 2, 3]) as x",
      "select concat_ws(',', ['a', 'b'], 5) as x",
      "select concat_ws(null, ['a']) as x",
      "select ['duck']::json::varchar as x",
      "select [1, null, 3]::json::varchar as x"
    )
    // A BLOB is not a list: concat gives text, as on main (DuckDB names the type VARCHAR)
    run("select typeof(concat(blob 'aaa', blob 'b')) as x")._2 shouldBe "string: (VARCHAR)"
    for q <- Seq(
        "select concat([42], 'x')",
        "select concat('a', [1])",
        "select concat_ws(',', [['a', 'b'], ['c']])"
      )
    do
      run(q)._2 shouldContain "error"
  }

  test("should fail a repeat past what a list or string holds, as DuckDB does") {
    for q <- Seq(
        "select repeat([1], 99999999999999999)",
        "select repeat([1, 2, 3], 6148914691236517206)",
        "select repeat('a', 99999999999999999)"
      )
    do
      val (d, e) = run(q)
      d shouldContain "error"
      e shouldContain "Cannot create a"
  }

end EngineListTextTest
