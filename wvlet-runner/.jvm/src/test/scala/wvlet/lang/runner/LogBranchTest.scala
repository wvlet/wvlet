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

import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.planner.ExecutionPlanner
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.runner.connector.SqlConnectorProvider
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.nio.file.Files

/**
  * Branches of an L-Store database (`create branch`, `use branch`, `from t at branch b`, `drop
  * branch`, `show branches`), and `wvlet build` committing all of its models at one version
  */
class LogBranchTest extends UniTest:
  private val workEnv = WorkEnv(".", logLevel = LogLevel.WARN)

  private def newWarehouse(): String =
    s"target/engine-warehouse/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

  private def profileOf(w: String): Profile = Profile(
    "test",
    List(
      ConnectorConfig(
        name = "wvlet",
        `type` = "wvlet",
        default = true,
        properties = Map("lstore" -> w)
      )
    )
  )

  // Runs a whole script in a new session of a connector whose tables live in L-Store database `w`
  private def run(w: String, query: String): Unit =
    val profile  = profileOf(w)
    val compiler = Compiler(
      CompilerOptions(sourceFolders = List("."), workEnv = workEnv, dbType = DBType.Wvlet)
    )
    val unit   = CompilationUnit.fromWvletString(query)
    val result = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    val ctx = result
      .context
      .withCompilationUnit(unit)
      .withDebugRun(true)
      .newContext(Symbol.NoSymbol)
    val provider = SqlConnectorProvider(profile)
    try PlanExecutor(provider, profile, workEnv)
        .execute(ExecutionPlanner.plan(unit, ctx), ctx)
        .getError
        .foreach(e => throw e)
    finally provider.close()

  test("keep the writes of a branch off main") {
    val w = newWarehouse()
    run(
      w,
      """from [[1]] as t(id)
        |save to s
        |
        |create branch exp
        |use branch exp
        |
        |from [[2]] as t(id)
        |append to s
        |
        |from [[9]] as t(x)
        |save to only_exp
        |
        |from s
        |order by id
        |test _.rows should be [[1], [2]]
        |
        |show versions in s
        |select version, change, row_count
        |test _.rows should be [[2, 'append', 2], [1, 'create', 1]]
        |
        |from s at branch main
        |test _.rows should be [[1]]
        |
        |use branch main
        |
        |from s
        |test _.rows should be [[1]]
        |
        |show versions in s
        |select version, change
        |test _.rows should be [[1, 'create']]
        |
        |from s at branch exp
        |order by id
        |test _.rows should be [[1], [2]]
        |
        |from only_exp at branch exp
        |test _.rows should be [[9]]
        |
        |from system.tables
        |select name
        |test _.rows should be [['s']]
        |
        |from system.tables at branch exp
        |order by name
        |select name
        |test _.rows should be [['only_exp'], ['s']]
        |
        |show branches
        |select name, parent, fork_version, version, current
        |test _.rows should be [['main', null, null, 1, true], ['exp', 'main', 1, 3, false]]
        |
        |-- exp alone holds the files of its two writes; main shares its only file with exp
        |from system.branches
        |where last_commit_millis > 0
        |select name, own_files, own_bytes > 0
        |test _.rows should be [['main', 0, false], ['exp', 2, true]]
        |""".stripMargin
    )
    // Main is unchanged in a new session, and the branch keeps its writes
    run(
      w,
      """from s
        |test _.rows should be [[1]]
        |
        |use branch exp
        |from s
        |order by id
        |test _.rows should be [[1], [2]]
        |""".stripMargin
    )
    // The branch catalog has its own log after the fork version
    val main = LogWarehouse.open(w)
    main.head shouldBe 1L
    main.onBranch("exp").head shouldBe 3L
    main.onBranch("exp").at(1).tables.map(_._2.name).toSeq shouldBe Seq("s")
  }

  test("branch from a branch at a version, and drop branches") {
    val w = newWarehouse()
    run(
      w,
      """from [[1]] as t(id)
        |save to s
        |
        |from [[2]] as t(id)
        |append to s
        |
        |create branch old at version 1
        |use branch old
        |
        |from s
        |test _.rows should be [[1]]
        |
        |from [[3]] as t(id)
        |append to s
        |
        |create branch sub
        |use branch sub
        |
        |from s
        |order by id
        |test _.rows should be [[1], [3]]
        |
        |use branch main
        |from s
        |order by id
        |test _.rows should be [[1], [2]]
        |""".stripMargin
    )
    val inUse = intercept[WvletLangException] {
      run(w, "use branch sub\ndrop branch sub")
    }
    inUse.getMessage shouldContain "in use"
    val parent = intercept[WvletLangException] {
      run(w, "drop branch old")
    }
    parent.getMessage shouldContain "sub"
    intercept[WvletLangException] {
      run(w, "drop branch main")
    }.getMessage shouldContain "main"
    intercept[WvletLangException] {
      run(w, "create branch sub")
    }.getMessage shouldContain "exists"
    intercept[WvletLangException] {
      run(w, "create branch late at version 5")
    }.getMessage shouldContain "Version 5"
    intercept[WvletLangException] {
      run(w, "from s at branch nothing")
    }.getMessage shouldContain "Branch not found"

    run(
      w,
      """drop branch sub
        |drop branch old
        |
        |show branches
        |select name
        |test _.rows should be [['main']]
        |
        |create branch sub
        |use branch sub
        |from s
        |order by id
        |test _.rows should be [[1], [2]]
        |""".stripMargin
    )
  }

  test("keep branch usable as a name") {
    val w = newWarehouse()
    run(
      w,
      """from [[1]] as t(branch)
        |save to branch
        |
        |create branch b
        |
        |from branch at branch b
        |select branch
        |test _.rows should be [[1]]
        |""".stripMargin
    )
  }

  // --- wvlet build: one version for all models ---

  private def project(files: (String, String)*): String =
    val dir = Files.createTempDirectory("wvlet-lstore-build-test")
    files.foreach { (name, content) =>
      Files.writeString(dir.resolve(name), content)
    }
    dir.toAbsolutePath.toString

  private def build(w: String, dir: String, selectors: List[String] = Nil) =
    val plan  = ModelBuildLauncher.plan(dir, workEnv, selectors, DBType.Wvlet)
    val store = FlowRunRegistry(Files.createTempDirectory("wv-lstore-build-runs"))
    ModelBuildLauncher.execute(plan, profileOf(w), workEnv, store)

  private val models = Seq(
    "models.wv" -> """model stg with { materialized: 'table', alias: 'stg' } = {
        |  from [[1, 'a', 100], [2, 'b', 50], [3, 'a', 30]] as t(id, customer, amount)
        |}
        |
        |model totals with { materialized: 'table', alias: 'totals' } = {
        |  from stg
        |  group by customer
        |  agg amount.sum as total
        |}
        |
        |model broken with { materialized: 'table', alias: 'broken' } = {
        |  from totals
        |  add customer::int as bad
        |}
        |""".stripMargin
  )

  test("publish none of the models of a failed build") {
    val w   = newWarehouse()
    val dir = project(models*)
    run(w, "from [[0]] as t(id)\nsave to before")
    // The broken model fails at run time after the two tables are built
    build(w, dir).hasError shouldBe true
    val catalog = LogWarehouse.open(w)
    catalog.head shouldBe 1L
    catalog.latest.tables.map(_._2.name).toSeq shouldBe Seq("before")
  }

  test("commit all models of a build at one version") {
    val w   = newWarehouse()
    val dir = project(models*)
    run(w, "from [[0]] as t(id)\nsave to before")
    build(w, dir, List("stg", "totals")).hasError shouldBe false
    val catalog = LogWarehouse.open(w)
    catalog.head shouldBe 2L
    catalog.latest.tables.map(_._2.name).toSet shouldBe Set("before", "stg", "totals")
    catalog.at(1).tables.map(_._2.name).toSeq shouldBe Seq("before")
    run(
      w,
      """from totals
        |order by customer
        |select customer, total
        |test _.rows should be [['a', 130], ['b', 50]]
        |""".stripMargin
    )
  }

end LogBranchTest
