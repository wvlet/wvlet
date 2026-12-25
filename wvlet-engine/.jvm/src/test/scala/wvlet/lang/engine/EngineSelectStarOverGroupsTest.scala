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

/** SQL's `select *` and `t.*` over a GROUP BY, whose columns must all be group keys */
class EngineSelectStarOverGroupsTest extends UniTest:
  private val runner = DifferentialRunner()

  override def afterAll: Unit = runner.close()

  private def results(query: String): (String, String) = runner.results(
    KnownDifferences.Entry("", "", KnownDifferences.Language.Sql, query, "", "")
  )

  private def rowsOf(result: String): String = result.drop(result.indexOf(':') + 1).trim

  private def sameRows(query: String, expected: String): Unit =
    val (duckdb, engine) = results(query)
    rowsOf(duckdb) shouldBe expected
    rowsOf(engine) shouldBe expected

  private def bothReject(query: String): Unit =
    val (duckdb, engine) = results(query)
    duckdb shouldContain "must appear in the GROUP BY clause"
    engine shouldContain "must appear in the GROUP BY clause"

  private val t  = "(values (1, 2, 3), (1, 2, 3), (1, 2, 4)) as t(a, b, c)"
  private val tu = "(values (1, 2), (1, 2)) as t(a, b) join (values (1)) as u(c) on t.a = u.c"

  test("should read * over a grouping by every column as the group keys") {
    sameRows(s"select * from ${t} group by a, b, c order by c", "(1, 2, 3) (1, 2, 4)")
    sameRows(s"select distinct * from ${t} group by a, b, c order by c", "(1, 2, 3) (1, 2, 4)")
    sameRows(s"select t.* from ${t} group by a, b, c order by c", "(1, 2, 3) (1, 2, 4)")
    sameRows(
      s"select *, count(*) as n from ${t} group by a, b, c order by c",
      "(1, 2, 3, 2) (1, 2, 4, 1)"
    )
    sameRows(s"select t.*, count(*) from ${tu} group by t.a, t.b", "(1, 2, 2)")
    sameRows(
      "select * from (values (1, 2), (1, 3)) as t(a, b) group by rollup (a, b) order by a nulls last, b nulls last",
      "(1, 2) (1, 3) (1, NULL) (NULL, NULL)"
    )
  }

  test("should reject t.* over a grouping when no input is named t") {
    val (duckdb, engine) = results(s"select x.*, count(*) from ${t} group by a, b, c")
    duckdb shouldContain "error:"
    engine shouldContain "error:"
  }

  test("should reject * over a grouping that leaves a column out") {
    bothReject(s"select * from ${t} group by a, b")
    bothReject(s"select * from ${tu} group by t.a, t.b")
    bothReject("select * from (values (1, 2)) as t(a, b) group by a + 0, b")
  }

end EngineSelectStarOverGroupsTest
