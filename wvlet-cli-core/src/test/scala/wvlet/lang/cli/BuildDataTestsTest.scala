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
package wvlet.lang.cli

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.FlowExecutionResult
import wvlet.lang.runner.ModelBuildPlan
import wvlet.lang.runner.ModelBuilder
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.io.IO
import wvlet.uni.test.UniTest

/** The data tests that `wvlet build` runs on the built rows */
class BuildDataTestsTest extends UniTest:

  private def project(files: (String, String)*): String =
    val dir = IO.createTempDirectory(prefix = "build-data-tests").path
    files.foreach((name, text) => IO.writeString(IO.path(s"${dir}/${name}"), text))
    dir

  private def build(
      dir: String,
      select: List[String] = Nil,
      runsTests: Boolean = true
  ): FlowExecutionResult =
    val profile = WvletBuildOption(workFolder = dir).resolveProfile
    val workEnv = WorkEnv(dir)
    val builder = ModelBuilder(profile, workEnv)
    try builder.build(ModelBuildPlan.planOn(profile, dir, workEnv, select, runsTests))
    finally builder.close()

  /** The state of each model and test, with the message of a failure or a warning */
  private def statesOf(r: FlowExecutionResult): Map[String, String] =
    r.stageResults
      .map { s =>
        val message = s.error.map(_.getMessage).orElse(s.action.filter(_ => s.isTest))
        s.name -> (s.state.stateName :: message.toList).mkString(": ")
      }
      .toMap

  private def isBuilt(dir: String, table: String): Boolean =
    val profile = WvletBuildOption(workFolder = dir).resolveProfile
    WvletEngineSession(profile.defaultEngine, dir).hasTable(table)

  private def orders(rows: String, config: String = ""): String =
    s"""type order_row = {
       |  order_id: int primary key
       |  code: string unique
       |  status: string not null
       |}
       |
       |model dt_orders extends order_row with { materialized: 'table'${config} } = {
       |  from [${rows}] as t(order_id, code, status)
       |}
       |
       |model dt_report with { materialized: 'table' } = {
       |  from dt_orders
       |  group by status
       |  agg _.count as n
       |}
       |""".stripMargin

  private val goodRows = "[1, 'a', 'new'], [2, 'b', 'paid'], [3, null, 'paid'], [4, null, 'paid']"

  private val statusTest =
    """from dt_orders
      |where status not in ('new', 'paid')
      |test _.size should be 0
      |""".stripMargin

  test("run constraints and test queries on the built rows") {
    val dir = project("models.wv" -> orders(goodRows), "tests.wv" -> statusTest)
    val r   = build(dir)
    statesOf(r) shouldBe
      Map(
        "dt_orders"                       -> "success",
        "dt_orders: order_id primary key" -> "success",
        "dt_orders: order_id not null"    -> "success",
        "dt_orders: code unique"          -> "success",
        "dt_orders: status not null"      -> "success",
        "tests.wv:1"                      -> "success",
        "dt_report"                       -> "success"
      )
    // The models built on the tested rows come after the tests
    r.stageResults.map(_.name).last shouldBe "dt_report"
    r.toPrettyBox() shouldContain "test tests.wv:1: success"
  }

  test("a failed test skips the models built on the rows and publishes nothing") {
    val bad = "[1, 'a', 'new'], [1, 'a', null], [null, 'c', 'lost']"
    val dir = project("models.wv" -> orders(bad), "tests.wv" -> statusTest)
    val r   = build(dir)
    r.hasError shouldBe true
    val states = statesOf(r)
    states("dt_orders") shouldBe "success"
    states("dt_report") shouldBe "skipped"
    states("dt_orders: order_id primary key") shouldContain
      "(first row: order_id = 1, rows_with_this_value = 2)"
    states("dt_orders: order_id not null") shouldContain "failed"
    states("dt_orders: code unique") shouldContain "first row: code = a"
    states("dt_orders: status not null") shouldContain "failed"
    states("tests.wv:1") shouldContain "status = lost"
    isBuilt(dir, "dt_orders") shouldBe false

    val e = intercept[WvletLangException] {
      WvletCli(WvletCliGlobalOption()).build(WvletBuildOption(workFolder = dir))
    }
    e.getMessage shouldContain "Failed data tests: dt_orders: order_id primary key"
    e.getMessage.contains("Failed to build models") shouldBe false

    WvletCli(WvletCliGlobalOption()).build(WvletBuildOption(workFolder = dir, skipTests = true))
    isBuilt(dir, "dt_report") shouldBe true
  }

  test("only warn about the failed tests of a model with test_severity: 'warn'") {
    val dir = project(
      "models.wv" -> orders("[1, 'a', 'lost'], [1, 'b', 'new']", ", test_severity: 'warn'"),
      "tests.wv"  -> statusTest
    )
    val r = build(dir)
    r.hasError shouldBe false
    val states = statesOf(r)
    states("dt_orders: order_id primary key") shouldContain "success: warning: "
    states("tests.wv:1") shouldContain "success: warning: "
    states("dt_report") shouldBe "success"
    isBuilt(dir, "dt_report") shouldBe true
  }

  private val parentAndChild =
    """model dt_parent with { materialized: 'table' } = {
      |  from [[1]] as t(id)
      |}
      |
      |model dt_child with { materialized: 'table' } = {
      |  from [[10, 1], [11, 2]] as t(id, parent_id)
      |}
      |
      |model dt_top with { materialized: 'table' } = {
      |  from dt_child
      |}
      |
      |model dt_both with { materialized: 'table' } = {
      |  from dt_child
      |  join dt_parent on dt_child.parent_id = dt_parent.id
      |  select dt_child.id
      |}
      |""".stripMargin

  private val relationship =
    """from dt_child as c
      |left join dt_parent as p on c.parent_id = p.id
      |where p.id is null
      |test _.size should be 0
      |""".stripMargin

  test("a test of two models stops only the models that read both") {
    val dir    = project("models.wv" -> parentAndChild, "tests.wv" -> relationship)
    val states = statesOf(build(dir))
    states("tests.wv:1") shouldContain "failed"
    states("dt_both") shouldBe "skipped"
    states("dt_top") shouldBe "success"
  }

  test("run the tests that name a selected model, and skip those with a model not built yet") {
    val dir = project("models.wv" -> parentAndChild, "tests.wv" -> relationship)
    statesOf(build(dir, List("dt_child"))) shouldBe Map("dt_child" -> "success")
    statesOf(build(dir, List("dt_parent"))).keySet shouldBe Set("dt_parent", "tests.wv:1")
    statesOf(build(dir, List("dt_top"))) shouldBe Map("dt_top" -> "success")
  }

  test("run the tests of a view that the wvlet engine inlines, and those in a model's body") {
    val dir = project("models.wv" -> """type view_row = {
          |  id: int not null
          |}
          |
          |model dt_view extends view_row with { materialized: 'view' } = {
          |  from [[1], [null]] as t(id)
          |}
          |
          |model dt_mart with { materialized: 'table' } = {
          |  from dt_view
          |}
          |
          |-- No model reads it
          |model dt_unread extends view_row with { materialized: 'view' } = {
          |  from [[1]] as t(id)
          |}
          |
          |val expected = 2
          |
          |model dt_other with { materialized: 'table' } = {
          |  from [[1], [2]] as t(id)
          |  test _.size should be 2
          |  test _.columns should contain 'name'
          |}
          |""".stripMargin)
    val states = statesOf(build(dir))
    states("dt_view: id not null") shouldContain "failed"
    states("dt_mart") shouldBe "skipped"
    states("dt_unread: id not null") shouldBe "success"
    statesOf(build(dir, List("dt_other"))).keys.exists(_.startsWith("dt_unread")) shouldBe false
    states("dt_other") shouldBe "success"
    states.filter(_._1.startsWith("dt_other: models.wv:")).values.toList match
      case List(message) =>
        message shouldContain "failed"
        message shouldContain "name"
      case other =>
        fail(s"unexpected tests: ${other}")
  }

  test("a query with no test, and a test that names no model, are not data tests") {
    val dir = project(
      "models.wv" -> parentAndChild,
      "adhoc.wv"  -> "from dt_child\n\nfrom [[1]] as t(id)\ntest _.size should be 5\n"
    )
    build(dir).stageResults.filter(_.isTest) shouldBe Nil
  }

  test("fail before building when a test misspells a column") {
    val dir = project(
      "models.wv" -> parentAndChild,
      "tests.wv"  -> "from dt_child\nwhere parentid is null\ntest _.size should be 0\n"
    )
    val e = intercept[WvletLangException](build(dir))
    e.getMessage shouldContain "test tests.wv:1: Column not found"
    isBuilt(dir, "dt_child") shouldBe false
  }

  test("a test file that doesn't compile matters only to the models it names") {
    val dir = project(
      "models.wv" -> parentAndChild,
      "adhoc.wv"  -> "from [['a']] as t(s)\nselect no_such_fn(s) as x\ntest _.size should be 1\n",
      "tests.wv"  -> "from dt_parent\nselect no_such_fn(id) as x\ntest _.size should be 1\n"
    )
    statesOf(build(dir, List("dt_child"))) shouldBe Map("dt_child" -> "success")
    val e = intercept[WvletLangException](build(dir, List("dt_parent")))
    e.getMessage shouldContain "no_such_fn"
  }

  test("don't test a model with parameters") {
    val dir = project("models.wv" -> """type p_row = {
          |  id: int not null
          |}
          |
          |model dt_from(x: int) extends p_row = {
          |  from [[1], [2]] as t(id)
          |  where id >= x
          |}
          |
          |model dt_two with { materialized: 'table' } = {
          |  from dt_from(2)
          |}
          |""".stripMargin)
    statesOf(build(dir)) shouldBe Map("dt_two" -> "success")
  }

  test("test the current versions of a snapshot for repeated keys") {
    def models(rows: String) =
      s"""type h_row = {
         |  id: int primary key
         |  code: string unique
         |}
         |
         |model dt_history extends h_row with { materialized: 'snapshot' } = {
         |  from [${rows}] as t(id, code, v)
         |  test _.columns should contain 'valid_to'
         |}
         |""".stripMargin
    val dir     = project("models.wv" -> models("[1, 'a', 10], [2, 'b', 20]"))
    val passing = List(
      "dt_history: code unique",
      "dt_history: id not null",
      "dt_history: id primary key",
      "dt_history: models.wv:8"
    )
    def testsOf(r: FlowExecutionResult) =
      r.stageResults.filter(t => t.isTest && t.error.isEmpty).map(_.name).sorted
    testsOf(build(dir)) shouldBe passing
    // The second version of id 1 keeps its code
    IO.writeString(IO.path(s"${dir}/models.wv"), models("[1, 'a', 11], [2, 'b', 20]"))
    testsOf(build(dir)) shouldBe passing
    IO.writeString(IO.path(s"${dir}/models.wv"), models("[1, 'a', 11], [2, 'a', 21]"))
    val bad = statesOf(build(dir))
    bad("dt_history: code unique") shouldContain "code = a, rows_with_this_value = 2"
    bad("dt_history: id primary key") shouldBe "success"
  }

  test("test the current versions of a snapshot for nulls") {
    def models(code: String, row: String) =
      s"""type h_row = {
         |  id: int primary key
         |  code: ${code}
         |}
         |
         |model dt_history extends h_row with { materialized: 'snapshot' } = {
         |  from [${row}] as t(id, code)
         |}
         |""".stripMargin
    val dir = project("models.wv" -> models("string", "[1, null::string]"))
    build(dir).hasError shouldBe false
    // The repaired row ends the version with the null, which stays in the history
    IO.writeString(IO.path(s"${dir}/models.wv"), models("string not null", "[1, 'a']"))
    statesOf(build(dir))("dt_history: code not null") shouldBe "success"
    IO.writeString(IO.path(s"${dir}/models.wv"), models("string not null", "[1, null::string]"))
    statesOf(build(dir))("dt_history: code not null") shouldContain "failed"
  }

end BuildDataTestsTest
