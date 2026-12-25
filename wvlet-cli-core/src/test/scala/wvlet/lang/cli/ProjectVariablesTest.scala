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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.ProjectVariables
import wvlet.lang.compiler.VariableValue
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.WvletProject
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.runner.ModelBuildPlan
import wvlet.lang.runner.ModelBuilder
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.runner.PlanScriptRunner
import wvlet.lang.runner.QueryResultList
import wvlet.lang.runner.TableRows
import wvlet.uni.io.IO
import wvlet.uni.test.UniTest

/** The variables of `wvlet.json`, read as `var.<name>` and set with `--var` */
class ProjectVariablesTest extends UniTest:

  private val manifest =
    """{
      |  "name": "shop",
      |  "vars": {
      |    "min_amount": 10,
      |    "rate": 0.5,
      |    "country": "it's",
      |    "active": true,
      |    "since": "2026-02-01",
      |    "suffix": "eu"
      |  }
      |}""".stripMargin

  private def project(files: (String, String)*): String =
    val dir = IO.createTempDirectory(prefix = "project-variables").path
    files.foreach((name, text) => IO.writeString(IO.path(s"${dir}/${name}"), text))
    dir

  private def option(dir: String, query: String, variables: String*) = WvletCliCompileOption(
    workFolder = dir,
    query = Some(query),
    targetDBType = Some("wvlet"),
    variables = variables.toList
  )

  private def rows(dir: String, query: String, variables: String*): List[List[Any]] =
    val opt    = option(dir, query, variables*)
    val result = WvletCli(WvletCliGlobalOption()).runAllRows(opt, opt.resolveProfile(???))
    WvletCliCommands.throwFirstError(result)
    WvletCliCommands.lastTableRows(result).get.rows.map(_.values.toList).toList

  test("read the defaults of a manifest with their types") {
    val m = WvletProject.parseManifest(manifest, "wvlet.json")
    m.variables.values.take(4) shouldBe
      List(
        "min_amount" -> VariableValue.Integer(10),
        "rate"       -> VariableValue.Number(0.5),
        "country"    -> VariableValue.Text("it's"),
        "active"     -> VariableValue.Bool(true)
      )
    def errorOf(vars: String) =
      intercept[WvletLangException](
        WvletProject.parseManifest(s"""{"vars": ${vars}}""", "wvlet.json")
      ).getMessage
    errorOf("""{"a": [1]}""") shouldContain "vars.a must be a string, a number, or a boolean"
    errorOf("""{"a": null}""") shouldContain "vars.a must be"
    errorOf("""{"a-b": 1}""") shouldContain "variable 'a-b'"
    errorOf("3") shouldContain "vars must be an object"
  }

  test("read variables in queries, models, and functions") {
    val dir = project(
      "wvlet.json" -> manifest,
      "m.wv"       -> """model big = {
          |  from [[5, 'a'], [20, 'b']] as t(amount, name)
          |  where amount > var.min_amount
          |}
          |
          |def discounted(x: double): double = x * var.rate
          |""".stripMargin
    )
    rows(dir, "from big select name") shouldBe List(List("b"))
    rows(dir, "from big select name", "min_amount=1") shouldBe List(List("a"), List("b"))
    rows(dir, "from [[4.0:double]] as t(x) select discounted(x) as y") shouldBe List(List(2.0))
    rows(
      dir,
      "from [[1]] as t(id) select var.country.upper as c, var.active as a, var.since.to_date.year as y"
    ) shouldBe List(List("IT'S", true, 2026L))
    rows(
      dir,
      "from [['2026-01-31':date], ['2026-02-02':date]] as t(d) where d >= var.since.to_date agg _.count as n"
    ) shouldBe List(List(1L))
    rows(dir, "from [[1]] as t(id) select s\"n_${var.min_amount}\" as s") shouldBe
      List(List("n_10"))
    rows(dir, "from [[1], [2], [3]] as t(id) limit var.min_amount", "min_amount=2").size shouldBe 2
  }

  test("name a table with a variable") {
    val dir = project("wvlet.json" -> manifest)
    val sql = WvletCliCompiler(option(dir, "from s`orders_${var.suffix}`", "suffix=us")).generateSQL
    sql shouldContain "orders_us"
    // A schema can still be called var
    WvletCliCompiler(option(dir, "from var.orders")).generateSQL shouldContain "var.orders"
    intercept[WvletLangException](rows(dir, "show columns in var.orders"))
      .getMessage
      .contains("Unknown variable") shouldBe false
  }

  test("reject unknown variables and values of another type") {
    val dir                               = project("wvlet.json" -> manifest)
    def errorOf(q: String, vars: String*) =
      val e = intercept[WvletLangException](rows(dir, q, vars*))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage
    val q       = "from [[1]] as t(id)\nwhere id < var.min_amout"
    val unknown = errorOf(q)
    unknown shouldContain "Unknown variable: var.min_amout"
    unknown shouldContain "min_amount, rate"
    unknown shouldContain ":2:"
    val one = "from [[1]] as t(id)"
    errorOf(one, "nope=1") shouldContain "Unknown variable 'nope'"
    errorOf(one, "min_amount=ten") shouldContain "'min_amount' must be of type integer"
    errorOf(one, "min_amount=1.5") shouldContain "must be of type integer"
    errorOf(one, "active=yes") shouldContain "must be of type boolean"
    errorOf(one, "active") shouldContain "--var needs name=value"
    // Values may contain =, and the last one wins
    ProjectVariables.parseOverrides(List("a=1", "a=b=c")) shouldBe Map("a" -> "b=c")
  }

  test("sort and group by the value of a variable, not by a position") {
    val dir = project("wvlet.json" -> """{"vars": {"n": 2, "rate": 0.5}}""")
    val t   = "from [[1, 9], [2, 8]] as t(a, b)"
    WvletCliCompiler(option(dir, s"${t} order by var.n")).generateSQL shouldContain
      "order by cast((2) as"
    rows(dir, s"${t} group by var.n agg _.count as c").map(_.last) shouldBe List(2L)
    rows(dir, s"${t} select -var.rate as r limit 1", "rate=-0.5") shouldBe List(List(0.5))
  }

  test("read the edited defaults in statements and models of a running compiler") {
    val dir = project(
      "wvlet.json" -> """{"vars": {"n": 1}}""",
      "m.wv"       -> "model small = {\n  from [[1], [2], [3]] as t(id)\n  where id <= var.n\n}\n"
    )
    given QueryProgressMonitor = QueryProgressMonitor.noOp
    val runner                 = PlanScriptRunner(
      WorkEnv(dir),
      option(dir, "").resolveProfile(???),
      interactive = false
    )
    def count: Int =
      runner.runStatement(QueryRequest("from small")) match
        case t: TableRows =>
          t.rows.size
        case l: QueryResultList =>
          l.list
            .collect { case t: TableRows =>
              t.rows.size
            }
            .last
        case other =>
          fail(s"unexpected result: ${other}")
    try
      count shouldBe 1
      IO.writeString(IO.path(s"${dir}/wvlet.json"), """{"vars": {"n": 3}}""")
      count shouldBe 3
    finally
      runner.close()
  }

  test("var is a plain name in a project without variables") {
    val dir = project("wvlet.json" -> "{}")
    rows(dir, "from [[1]] as var(id) select var.id") shouldBe List(List(1))
    intercept[WvletLangException](rows(dir, "from [[1]] as t(id)", "a=1")).getMessage shouldContain
      "No variable is declared"
  }

  test("build with a variable, and rebuild an incremental model when it changes") {
    val dir = project(
      "wvlet.json" -> manifest,
      "m.wv"       -> """model pv_src with { materialized: 'table' } = {
          |  from [[5], [20]] as t(amount)
          |}
          |
          |model pv_big with { materialized: 'incremental' } = {
          |  from pv_src
          |  where amount > var.min_amount
          |}
          |
          |from pv_big
          |where amount <= var.min_amount
          |test _.size should be 0
          |""".stripMargin
    )
    def build(select: String, variables: String*): Map[String, String] =
      val opt     = WvletBuildOption(workFolder = dir, variables = variables.toList)
      val workEnv = WorkEnv(dir)
      val builder = ModelBuilder(opt.resolveProfile, workEnv)
      try
        val plan = ModelBuildPlan.planOn(
          opt.resolveProfile,
          dir,
          workEnv,
          List(select),
          variables = opt.variableValues
        )
        val r = builder.build(plan)
        r.hasError shouldBe false
        r.stageResults.map(s => s.name -> s.action.getOrElse(s.state.stateName)).toMap
      finally
        builder.close()
    build("+pv_big").keySet shouldBe Set("pv_src", "pv_big", "m.wv:10")
    build("pv_big")("pv_big") shouldBe "no data"
    build("pv_big", "min_amount=1")("pv_big") shouldBe "full (definition changed)"
  }

end ProjectVariablesTest
