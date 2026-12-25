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

/** Aggregates and group keys nested in CASE, IN lists, and arrays of an aggregating select */
class EngineAggregateInExpressionTest extends UniTest:
  private val runner = DifferentialRunner()

  override def afterAll: Unit = runner.close()

  // The rows, without the type names (DuckDB's sum is a hugeint)
  private def rowsOf(result: String): String = result.drop(result.indexOf(':') + 1).trim

  /** The engine returns DuckDB's rows */
  private def sameRows(query: String, expected: String): Unit =
    val (duckdb, engine) = runner.results(
      KnownDifferences.Entry("", "", KnownDifferences.Language.Sql, query, "", "")
    )
    rowsOf(duckdb) shouldBe expected
    rowsOf(engine) shouldBe expected

  private val t = "(values (1), (2), (2)) as t(a)"

  test("should read an aggregate in the ELSE of a CASE") {
    sameRows(
      "select 58 + coalesce((case 68 when -77 then null else count(*) end), 81) from (values (1), (2)) as t(a)",
      "(60)"
    )
    sameRows(s"select case when true then 42 else count(*) end from ${t}", "(42)")
    sameRows(s"select case when sum(a) > 2 then 1 else min(a) end from ${t}", "(1)")
    sameRows(
      s"select case a when 1 then 0 else max(a) + a end from ${t} group by a order by 1",
      "(0) (4)"
    )
  }

  test("should read a group key in the ELSE of a CASE in HAVING") {
    sameRows(
      "select t.a as g, count(*) as n from (values (1), (2)) as t(a) group by t.a having case when count(*) > 5 then 0 else t.a end > 1",
      "(2, 1)"
    )
  }

  test("should read an aggregate in an IN list") {
    sameRows(
      s"select a, 2 in (count(*), 5) from ${t} group by a order by a",
      "(1, boolean false) (2, boolean true)"
    )
  }

  test("should read an aggregate of a correlated scalar subquery in the ELSE of a CASE") {
    val l = "(values (1), (2)) as l(a)"
    val r = "(values (1, 10)) as r(b, c)"
    sameRows(
      s"select l.a, (select case when true then 42 else count(*) end from ${r} where r.b = l.a) j from ${l} order by 1",
      "(1, 42) (2, 42)"
    )
    sameRows(
      s"select l.a from ${l} where (select case when true then 42 else count(*) end from ${r} where r.b = l.a) = 42 order by 1",
      "(1) (2)"
    )
  }

end EngineAggregateInExpressionTest
