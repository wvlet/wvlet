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
  * A boolean beside a number in one column takes the number's type, as in DuckDB: in set operations
  * beside any number, in CASE, COALESCE, and VALUES beside an integer
  */
class EngineBooleanNumberTypesTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def check(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      Option.when(d != e)(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  test("set operations of a boolean and a number") {
    check(
      "select true as x union all select 1 order by x",
      "select true as x union select 1",
      "select x from (select true as x union all select 10::bigint) order by x",
      "select x from (select true as x union all select 1.5) order by x",
      "select x from (select true as x union all select 0.5) order by x",
      "select x from (select 2.5::double as x union all select false) order by x",
      "select x from (select 1 as x intersect select true)",
      "select x from (select true as x except select 1)",
      "select k and 10 as x from (values (1), (0)) t(k) intersect all select 1",
      "select x from (select 1 as x union all select case when 1 = 1 then true end) order by x"
    )
  }

  test("CASE, COALESCE, and VALUES of a boolean and an integer") {
    check(
      "select case when k = 1 then true else k end as x from (values (1), (2)) t(k) order by x",
      "select coalesce(null, true, 2) as x",
      "select coalesce(k = 1, 5::bigint) as x from (values (1), (2)) t(k) order by x",
      "select x from (values (true), (1)) t(x) order by x"
    )
  }

  test("casts of a boolean to a decimal") {
    check(
      "select cast(true as decimal(2, 1)) as x, cast(false as decimal(4, 2)) as y",
      "select try_cast(true as decimal(1, 1)) as x"
    )
    val (_, e) = runner.results(
      KnownDifferences.Entry(
        "",
        "",
        KnownDifferences.Language.Sql,
        "select true::decimal(1, 1)",
        "",
        ""
      )
    )
    e shouldContain "error"
  }

end EngineBooleanNumberTypesTest
