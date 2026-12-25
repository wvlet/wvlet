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
import wvlet.lang.engine.generated.KnownDifferences.Language
import wvlet.uni.test.UniTest

/** SQL rejects an unqualified column name that more than one input has */
class EngineAmbiguousColumnTest extends UniTest:
  private val runner = DifferentialRunner()

  override def afterAll: Unit = runner.close()

  private def results(query: String, language: Language = Language.Sql): (String, String) = runner
    .results(KnownDifferences.Entry("", "", language, query, "", ""))

  private val tu = "(values (1, 2)) as t(a, b), (values (3)) as u(a)"

  private def bothReject(query: String): Unit =
    val (duckdb, engine) = results(query)
    duckdb shouldContain "Ambiguous reference"
    engine shouldContain "Ambiguous column reference"

  private def same(query: String): Unit =
    val (duckdb, engine) = results(query)
    engine shouldBe duckdb

  test("should reject a column name that two inputs have") {
    bothReject(s"select a from ${tu}")
    bothReject(s"select b from ${tu} where a = 1")
    bothReject(s"select b from ${tu} order by a")
    bothReject(s"select count(*) from ${tu} group by a")
    bothReject(s"select t.a, u.a from ${tu} order by a")
    bothReject(s"select A from (values (1)) as t(a), (values (2)) as u(\"A\")")
  }

  test("should read a qualified name, a USING key, and one input's duplicate names") {
    same(s"select t.a, u.a, b from ${tu}")
    same("select a from (values (1)) as t(a) join (values (1)) as u(a) using (a)")
    same("select x from (select a as x, a as x from (values (1)) as t(a))")
    same(
      "select x from (select t.a as x, u.a as x from (values (1)) as t(a), (values (2)) as u(a))"
    )
    same(s"select t.a as x, u.a as x from ${tu} order by x")
    same(s"select t.a as a, u.a from ${tu} order by a")
    same("select a from (select t.a, u.a from (values (1)) as t(a), (values (2)) as u(a))")
    same(
      "select a from (values (1), (2)) as t(a) where exists " +
        "(select 1 from (values (1)) as u(a) where u.a = a)"
    )
    same(
      "select a, (select max(u.c) from (values (1, 5)) as u(a, c) where u.a = t.a) " +
        "from (values (1)) as t(a)"
    )
  }

  private def flow(query: String): String = results(query, Language.Flow)._2

  test("should reject a column name that two inputs have in flow, suggesting qualified names") {
    flow("from [[1, 2]] as t(a, b) join [[3]] as u(a) on true select a") shouldContain
      "Ambiguous column reference: a. Qualify it: t.a or u.a"
    flow("from [[1, 2]] as t(a, b) join [[3]] as u(a) on t.b = u.a select a") shouldContain
      "Ambiguous column reference"
    flow("from [[1, 2]] as t(a, b) right join [[1]] as u(a) on t.a = u.a select a") shouldContain
      "Ambiguous column reference"
    flow("from [[1, 2]] as t(a, b) join [[3]] as u(a) on true select t.a, u.a") shouldContain
      "(1, 3)"
    flow(
      "from [[1, 2]] as t(a, b) join [[3]] as u(a) on true select t.a, u.a where u.a = 3"
    ) shouldContain "(1, 3)"
  }

  test("should reject shift and rename of a name that two columns have") {
    val join = "from [[1, 2]] as t(a, b) join [[3]] as u(a) on t.a < u.a"
    for op <- List("rename a as x", "add 1 as c shift A") do
      flow(s"${join} ${op}").toLowerCase shouldContain "ambiguous column reference: a"
    flow(s"${join} shift a") shouldContain "Ambiguous column reference: a. Qualify it"
    flow(s"${join} shift u.a") shouldContain "(3, 1, 2)"
    flow(s"${join} add 1 as c shift u.a") shouldContain "(3, 1, 2, 1)"
    flow(s"${join} rename c.b as x") shouldContain "Column not found: c.b"
    val using =
      "from [[1, 2]] as t(a, b) left join [[1, 3]] as u(A, c) on a " +
        "join [[5, 2]] as v(a, d) on t.b = v.d"
    flow(s"${using} shift u.a") shouldContain "(1, 2, 3, 5, 2)"
    flow(s"${using} shift v.a shift to right t.a shift u.a") shouldContain "(1, 5, 2, 3, 2)"
    for (first, second) <- List("right" -> "right", "full" -> "left") do
      flow(
        s"from [[1, 2]] as t(a, b) ${first} join [[1, 3]] as u(a, c) on a " +
          s"${second} join [[1, 4]] as v(a, d) on a shift to right u.a shift t.a"
      ) shouldContain "(1, 2, 3, 4)"
    flow(s"${join} shift t.zz") shouldContain "Column not found: t.zz"
  }

  test("should read a key of an inner or left join's equality in flow as one column") {
    flow("from [[1, 2]] as t(a, b) join [[1]] as u(a) on t.a = u.a select a, b") shouldContain
      "(1, 2)"
    flow(
      "from [[1, 2], [5, 6]] as t(a, b) left join [[1]] as u(a) on t.a = u.a and b > 0 " +
        "select a order by a"
    ) shouldContain "(1) (5)"
    flow(
      "from [[1, 2]] as t(a, b) join [[1]] as u(a) on t.a = u.a where a = 1 select b"
    ) shouldContain "(2)"
  }

end EngineAmbiguousColumnTest
