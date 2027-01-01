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
package wvlet.lang.runner

import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path

/** The data tests of `wvlet build` on the flow executor */
class ModelBuildDataTestsTest extends UniTest:

  private def models(rows: String): String =
    s"""type jt_row = {
       |  id: int primary key
       |}
       |
       |model jt_src extends jt_row with { materialized: 'table' } = {
       |  from [${rows}] as t(id, name)
       |}
       |
       |model jt_down with { materialized: 'table' } = {
       |  from jt_src
       |  select name
       |}
       |
       |from jt_src
       |select name
       |order by name
       |test _.rows should be [['a'], ['b']]
       |""".stripMargin

  private def profileOf(kind: String, dir: Path): Profile =
    val properties =
      kind match
        case "wvlet" =>
          Map("lstore" -> dir.resolve("db").toString)
        case _ =>
          Map("path" -> dir.resolve("test.duckdb").toString)
    Profile(
      "local",
      connectors = Seq(ConnectorConfig(kind, `type` = kind, properties = properties))
    )

  private def build(kind: String, rows: String): (FlowExecutionResult, FlowRunRecord) = buildText(
    kind,
    models(rows)
  )

  private def buildText(kind: String, text: String): (FlowExecutionResult, FlowRunRecord) =
    val dir     = Files.createTempDirectory("wv-data-tests")
    val workEnv = WorkEnv(dir.toString)
    val profile = profileOf(kind, dir)
    val store   = FlowRunRegistry(Files.createTempDirectory("wv-data-tests-runs"))
    Files.writeString(dir.resolve("models.wv"), text)
    val plan   = ModelBuildPlan.planOn(profile, dir.toString, workEnv, Nil)
    val result = ModelBuildLauncher.execute(plan, profile, workEnv, store)
    (result, store.get(result.runId).get)

  for kind <- List("wvlet", "duckdb") do
    test(s"pass a val to a model with a parameter in a data test on ${kind}") {
      val (result, _) = buildText(
        kind,
        s"""model jt_src with { materialized: 'table' } = {
          |  from [[1, 'a'], [2, 'b']] as t(id, name)
          |  add random() as r
          |}
          |
          |model jt_top(n: int) = { from jt_src order by id limit n }
          |
          |model jt_pinned(n: int) in ${kind} = { from jt_src order by id desc limit n }
          |
          |val k = 1
          |
          |-- Both read the table that was built, as another run of its query gives other numbers
          |from jt_top(k) as p
          |join jt_src as s on p.r = s.r
          |select p.id as id
          |test _.rows should be [[1]]
          |
          |from jt_pinned(k) as p
          |join jt_src as s on p.r = s.r
          |select p.id as id
          |test _.rows should be [[2]]
          |""".stripMargin
      )
      result.getAllErrors shouldBe Nil
      result.stageResults.count(_.isTest) shouldBe 2
    }

    test(s"run a data test that reads only a model with a parameter on ${kind}") {
      def states(expected: Int) = buildText(
        kind,
        s"""model jt_src with { materialized: 'table' } = { from [[1], [2]] as t(id) }
           |model jt_over(n: int) = { from jt_src where id > n }
           |
           |from jt_over(1)
           |test _.size should be ${expected}
           |""".stripMargin
      )._1.stageResults.filter(_.isTest).map(_.state)
      states(1) shouldBe List(StageState.Success)
      states(7) shouldBe List(StageState.Failed)
    }

    test(s"run the data tests as stages of the build on ${kind}") {
      val (result, record) = build(kind, "[1, 'a'], [2, 'b']")
      result.getAllErrors shouldBe Nil
      val tests = result.stageResults.filter(_.isTest)
      tests.map(_.name) shouldBe
        List("jt_src: id primary key", "jt_src: id not null", "models.wv:14")
      tests.map(_.state).distinct shouldBe List(StageState.Success)
      result.stageResults.last.name shouldBe "jt_down"
      record.stages.map(_.name) shouldBe result.stageResults.map(_.name)
    }

    test(s"skip the models built on the rows of a failed test on ${kind}") {
      val (result, record)    = build(kind, "[1, 'a'], [1, 'c']")
      def state(name: String) = result.stageResult(name).map(_.state)
      state("jt_src") shouldBe Some(StageState.Success)
      state("jt_src: id primary key") shouldBe Some(StageState.Failed)
      state("jt_src: id not null") shouldBe Some(StageState.Success)
      state("models.wv:14") shouldBe Some(StageState.Failed)
      state("jt_down") shouldBe Some(StageState.Skipped)
      record.state shouldBe "failed"
    }

  end for

  test("run a test on the engine that holds the tested models") {
    val dir                                    = Files.createTempDirectory("wv-data-tests")
    val workEnv                                = WorkEnv(dir.toString)
    def duckdb(name: String, default: Boolean) = ConnectorConfig(
      name,
      `type` = "duckdb",
      default = default,
      properties = Map("path" -> dir.resolve(s"${name}.duckdb").toString)
    )
    val profile = Profile("local", connectors = Seq(duckdb("main", true), duckdb("other", false)))
    Files.writeString(
      dir.resolve("models.wv"),
      """type et_row = {
        |  id: int not null
        |}
        |
        |-- Built as a part of et_other, on its engine
        |model et_stg extends et_row = {
        |  from [[1], [2]] as t(id)
        |}
        |
        |model et_other with { materialized: 'table', engine: 'other' } = {
        |  from et_stg
        |}
        |
        |model et_named with { materialized: 'table', engine: 'main' } = {
        |  from [[1]] as t(id)
        |}
        |
        |model et_default with { materialized: 'table' } = {
        |  from [[1]] as t(id)
        |}
        |
        |-- 18: one engine, named or not
        |from et_named
        |join et_default on et_named.id = et_default.id
        |test _.size should be 1
        |
        |-- Two engines
        |from et_other
        |join et_default on et_other.id = et_default.id
        |test _.size should be 1
        |""".stripMargin
    )
    val plan = ModelBuildPlan.planOn(profile, dir.toString, workEnv, Nil)
    plan.tests.map(_.engines) shouldBe List(List(Some("other")), List(None), Nil)
    val store  = FlowRunRegistry(Files.createTempDirectory("wv-data-tests-runs"))
    val result = ModelBuildLauncher.execute(plan, profile, workEnv, store)
    result.getAllErrors shouldBe Nil
    result.stageResults.count(_.isTest) shouldBe 2
  }

end ModelBuildDataTestsTest
