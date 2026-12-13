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
  * A column of two decimals past 38 digits keeps the integer digits and rounds the scale, as in
  * DuckDB, while comparisons stay exact
  */
class EngineDecimalCommonTypeTest extends UniTest:
  private val runner = DifferentialRunner()

  private def check(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      Option.when(d != e)(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  private val bc =
    "(values (cast('0.0000000001' as decimal(38,10)), cast('0.00' as decimal(38,2)))) as t(b, c)"

  test("CASE, COALESCE, IF, GREATEST, LEAST, UNION, and VALUES round the scale") {
    check(
      "select case when a = 1 then b else c end as x from (values (1, cast('0.0000000001' as decimal(38,10)), cast('1.00' as decimal(38,2)))) as t(a, b, c)",
      s"select coalesce(b, c) as x from ${bc}",
      s"select if(true, b, c) as x from ${bc}",
      s"select greatest(b, c) as x, least(b, c) as y from ${bc}",
      "select x from (select cast('0.0000000001' as decimal(38,10)) as x union all select cast('1.00' as decimal(38,2)))",
      "select x from (values (cast('0.0000000001' as decimal(38,10))), (cast('1.00' as decimal(38,2)))) t(x)",
      "select case when true then b else c end as x from (values (cast('0.005' as decimal(38,3)), cast('1.00' as decimal(37,1)))) as t(b, c)",
      "select case when true then b else c end as x from (values (cast('-0.005' as decimal(38,3)), cast('1.00' as decimal(37,1)))) as t(b, c)",
      "select case when true then b else c end as x from (values (cast('0.005' as decimal(38,38)), cast('1' as decimal(38,0)))) as t(b, c)"
    )
  }

  test("types within 38 digits keep their scale") {
    check(
      "select case when a = 1 then b else c end as x from (values (1, cast('0.0000000001' as decimal(38,10)), 5)) as t(a, b, c)",
      s"select b + c as x from ${bc}"
    )
  }

  test("comparisons stay exact") {
    check(
      s"select b = c as x, b < c as y, b in (c) as z from ${bc}",
      s"select b from ${bc} where b = c",
      "select b from (values (cast('0.0000000001' as decimal(38,10)))) t(b) join (values (cast('0.00' as decimal(38,2)))) u(c) on b = c"
    )
  }

end EngineDecimalCommonTypeTest
