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

import wvlet.lang.api.LinePosition
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.uni.test.UniTest

/** Every cell of the bundled examples compiles, translates to SQL, and runs on the engine */
class PlaygroundEngineTest extends UniTest:
  private val engine = PlaygroundEngine(0.001)

  ExampleCell
    .all
    .foreach { c =>
      test(s"should run ${c.example.path} cell ${c.number}") {
        val out = c.run(engine)
        out.error shouldBe None
        out.sql.nonEmpty shouldBe true
        out.logicalPlan.nonEmpty shouldBe true
        out.result.isDefined shouldBe true
        if c.example.mode == InputMode.SQL then
          out.wvlet shouldContain "from"
      }
    }

  private def asofJoin = ExampleCell.find("01_tutorial/06_joins.wv", "asof join")

  test("should run an example with vals again on the same engine") {
    // Runs share long-lived compilers; a previous run's vals must not hide the next run's
    val c = asofJoin
    (1 to 3).foreach { _ =>
      c.run(engine).error shouldBe None
    }
    // The holding val's first row
    engine.run(c.text, position = LinePosition(c.offset + 2, 1)).error shouldBe None
  }

  test("should keep one value for a val") {
    val text =
      """val x = random()
        |val r(y) = [[random()]]
        |from r
        |concat { from r }
        |select distinct y, x as a, x as b
        |where a = b""".stripMargin
    val out = engine.run(text, position = LinePosition(3, 1))
    out.error shouldBe None
    out.result.get.rows.size shouldBe 1
  }

  test("should run a statement that doesn't read a failing val") {
    val text = "val n = (from no_such_table | agg _.count as c)\nselect 1 as a"
    engine.run(text, position = LinePosition(2, 1)).error shouldBe None
  }

  test("should start a new query in each cell") {
    // The cell above ends with `order by c_acctbal desc`; this one must not continue it
    val out = ExampleCell.find("01_tutorial/02_inline_data.wv", "'42'::int as i").run(engine)
    out.error shouldBe None
    out.result.get.rows.size shouldBe 1
  }

  test("should run a query its SQL dialect can't express") {
    val c   = asofJoin
    val out = engine.run(c.text, position = c.position, dialect = SqlDialect.Trino)
    out.error shouldBe None
    out.sql shouldContain "Cannot generate Trino SQL"
    out.result.get.rows.size shouldBe 4
  }

  test("should round doubles for display") {
    PlaygroundEngine.formatDouble(35893.86530718333) shouldBe "35893.865307"
    PlaygroundEngine.formatDouble(2.0) shouldBe "2.0"
    PlaygroundEngine.formatDouble(0.1 + 0.2) shouldBe "0.3"
  }

  test("should show the engine's plan stages and fired rules") {
    val out = engine.run(
      "from lineitem join orders on l_orderkey = o_orderkey where o_totalprice > 1000 count"
    )
    out.error shouldBe None
    out.boundPlan.nonEmpty shouldBe true
    out.runtimePlan.nonEmpty shouldBe true
    out.firedRules.nonEmpty shouldBe true
  }

  test("should run with optimizations turned off") {
    val q   = "from lineitem join orders on l_orderkey = o_orderkey where o_totalprice > 1000 count"
    val on  = engine.run(q)
    val off = engine.run(q, disabled = wvlet.lang.engine.plan.Optimization.values.toSet)
    off.error shouldBe None
    off.result.get.rows shouldBe on.result.get.rows
    off.firedRules shouldBe Nil
  }

  test("should parse plan lines") {
    val l = PlanLine.parse("  ↙ 3) InnerJoin: - (line:3.1)\n    - JoinOn(Eq(a, b))\n    - false")
    l.size shouldBe 2
    l.head.name shouldBe "InnerJoin"
    l.head.sourceLine shouldBe Some(3)
    l(1).isAttribute shouldBe true
    val r = PlanLine.parse("↓ Filter((#1 > 3)) -> [a#1, b#2]").head
    r.name shouldBe "Filter"
    r.detail shouldBe "((#1 > 3))"
    r.outputs shouldBe "[a#1, b#2]"
  }

  test("should show SQL in other dialects") {
    val out = engine.run("from nation limit 3", dialect = SqlDialect.Trino)
    out.sql shouldContain "limit 3"
    out.result.get.rows.size shouldBe 3
  }

  test("should run only the statement at the cursor") {
    val text =
      """from nation limit 1
        |
        |from region
        |""".stripMargin
    val first = engine.run(text, position = LinePosition(1, 1))
    first.result.get.columns.head.name shouldBe "n_nationkey"
    val last = engine.run(text)
    last.result.get.columns.head.name shouldBe "r_regionkey"
  }

  test("should describe a query") {
    val out = engine.run(
      "from nation",
      position = LinePosition(1, 1),
      selection = QuerySelection.Describe
    )
    out.error shouldBe None
    out.result.get.rows.map(_.head.get) shouldContain "n_name"
  }

  test("should report a compile error") {
    val out = engine.run("from nation where")
    out.hasError shouldBe true
  }

  test("should complete the functions of the value before a dot") {
    def labels(text: String): Set[String] = engine.complete(text, text.length).map(_.label).toSet
    val number                            = labels("select 1.")
    number shouldContain "round"
    number shouldNotContain "upper"
    number shouldNotContain "select"
    val text = labels("from nation\nselect n_name.upper.")
    text shouldContain "trim"
    text shouldNotContain "round"
    labels("from lineitem\nagg l_quantity.") shouldContain "sum"
    labels("from lineitem\nagg l_comment.") shouldNotContain "sum"
    labels("from nation\nselect round(n_nationkey.") shouldContain "abs"
    labels("from nation\nwh") shouldContain "where"
  }

  test("should complete the tables after from before other names") {
    val tables = engine.tables.map(_.name).sorted.toList
    Seq("from ", "from na", "from nation\njoin ").foreach { text =>
      val items = engine.complete(text, text.length)
      items.map(_.label).take(tables.size) shouldBe tables
    }
    // An unclosed string above the query hides the position, but not the tables
    val broken = "val s = \"abc\nfrom na"
    engine.complete(broken, broken.length).map(_.label) shouldContain "nation"
  }

  test("should complete with the definitions of the cells above") {
    val above                = Seq("model mm = {\n  from nation\n  select n_name\n}", "val v = 123")
    def labels(text: String) = engine.complete(text, text.length, above).map(_.label).toSet
    labels("from mm\nselect n_name.") shouldContain "upper"
    labels("from m") shouldContain "mm"
    labels("val a = v.to_") shouldContain "to_string"
    // Not the columns of the model above
    labels("") shouldContain "mm"
    labels("") shouldNotContain "n_name"
  }

  test("should convert SQL to Wvlet") {
    engine.toWvlet("select n_name from nation where n_regionkey = 1") shouldContain "from nation"
  }

end PlaygroundEngineTest
