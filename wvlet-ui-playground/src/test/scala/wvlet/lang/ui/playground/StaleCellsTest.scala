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
package wvlet.lang.ui.playground

import wvlet.uni.test.UniTest

/** Which cells run again after a cell above them changed */
class StaleCellsTest extends UniTest:
  import StaleCells.*

  private val ok              = Seq(Status(2, true), Status(3, true))
  private val engine          = PlaygroundEngine(0.001)
  private def defs(t: String) = engine.definitions(t)

  test("should run the cells below a changed definition again") {
    below(ok, Seq("val x = 1"), Seq("val x = 2"), wasCompiled = true) shouldBe Set(2, 3)
    below(ok, Seq("val x = 1"), Nil, wasCompiled = true) shouldBe Set(2, 3)
    below(ok, Nil, Nil, wasCompiled = true) shouldBe Set.empty
  }

  test("should run the failed cells below a fixed cell again") {
    val cells = Seq(Status(2, false), Status(3, true))
    below(cells, Nil, Nil, wasCompiled = false) shouldBe Set(2)
  }

  test("should run stale cells from the top, and none below a broken one") {
    next(ok, Set(3, 2)) shouldBe Some(2)
    next(ok, Set(3)) shouldBe Some(3)
    next(ok, Set.empty) shouldBe None
    next(Seq(Status(1, false), Status(2, true)), Set(2)) shouldBe None
    // A stale cell that failed before runs: the fix above may have fixed it
    next(Seq(Status(1, false), Status(2, true)), Set(1, 2)) shouldBe Some(1)
  }

  test("should list the definitions of a cell, not its queries") {
    defs("from nation\nwhere n_nationkey < 3\nselect n_name") shouldBe Some(Nil)
    defs("val x = 1\nfrom nation\nlimit x") shouldBe Some(Seq("val x = 1"))
    defs("model m = {\n  from nation\n}\nfrom m").get.head shouldContain "from nation"
    defs("def f(x: int): int = x + 1").get.size shouldBe 1
    defs("val t(id, name) = [[1, 'a']]").get.size shouldBe 1
    defs("val x =") shouldBe None
  }

  test("should see a definition change but not a query change") {
    val a = defs("model m = {\n  from nation\n  limit 1\n}\nfrom m")
    a shouldBe defs("model m = {\n  from nation\n  limit 1\n}\nfrom m\nlimit 5")
    (a == defs("model m = {\n  from nation\n  limit 2\n}\nfrom m")) shouldBe false
  }

  test("should tell a cell that compiles from one that doesn't") {
    engine.run("val x = 1").compiled shouldBe true
    engine.run("from nation").compiled shouldBe true
    // It fails to run, but cells below it compile
    engine.run("from no_such_table").compiled shouldBe true
    engine.run("from nation where").compiled shouldBe false
  }

end StaleCellsTest
