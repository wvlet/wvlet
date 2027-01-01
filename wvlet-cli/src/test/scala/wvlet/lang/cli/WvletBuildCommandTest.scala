package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

import java.nio.file.Files

/**
  * Tests for `wvlet build`
  */
class WvletBuildCommandTest extends UniTest:

  private lazy val projectDir: String =
    val dir = Files.createTempDirectory("wvlet-build-cli-test")
    Files.writeString(
      dir.resolve("models.wv"),
      """model cli_src with { materialized: 'table' } = {
        |  from [[1, 'a'], [2, 'b']] as t(id, name)
        |}
        |
        |model cli_names with { materialized: 'view' } = {
        |  from cli_src
        |  select name
        |}
        |""".stripMargin
    )
    dir.toAbsolutePath.toString

  test("print the build plan with --dry-run") {
    val plan = captureStdout(WvletMain.main(s"build --dry-run -w ${projectDir}"))
    plan shouldContain "cli_src"
    plan shouldContain "cli_names"
  }

  test("build on the wvlet engine, inlining the view model") {
    captureStdout {
      WvletMain.main(s"build -w ${projectDir}")
    } shouldContain
      "inlined into the models that read them (the wvlet engine has no views): cli_names"
  }

  test("build all materialized models on DuckDB with -t duckdb") {
    val out = captureStdout(WvletMain.main(s"build -t duckdb -w ${projectDir}"))
    out shouldContain "main.cli_src    2 rows"
    out shouldContain "main.cli_names"
  }

  test("build a selection with its upstream models") {
    val out = captureStdout(WvletMain.main(s"build -t duckdb -s +cli_names -w ${projectDir}"))
    out shouldContain "main.cli_src    2 rows"
    out shouldContain "main.cli_names"
  }

  test("read a CTE, not the stage, when a CTE has a materialized model's name") {
    val dir = Files.createTempDirectory("wvlet-build-cte")
    Files.writeString(
      dir.resolve("models.wv"),
      """model cte_orders with { materialized: 'table' } = {
        |  with cte_orders as {
        |    from [[1], [2]] as t(id)
        |  }
        |  from cte_orders
        |  where id > 1
        |}
        |""".stripMargin
    )
    captureStdout(WvletMain.main(s"build -t duckdb -w ${dir}")) shouldContain
      "main.cte_orders  1 row"
  }

  test("build table models on the wvlet engine by default into target/lstore") {
    import wvlet.lang.compiler.WorkEnv
    import wvlet.lang.runner.FlowRunRegistry
    val dir = Files.createTempDirectory("wvlet-build-engine")
    Files.writeString(
      dir.resolve("models.wv"),
      """model engine_src with { materialized: 'table' } = {
        |  from [[1, 'a'], [2, 'b']] as t(id, name)
        |}
        |
        |model engine_names with { materialized: 'table' } = {
        |  from engine_src
        |  select name
        |}
        |""".stripMargin
    )
    WvletMain.main(s"build -w ${dir}")
    val runs = FlowRunRegistry.forWorkEnv(WorkEnv(dir.toString)).list()
    runs.map(_.state) shouldBe List("success")
    runs.head.stages.map(_.state).toSet shouldBe Set("success")
    val engine = WvletBuildOption(workFolder = dir.toString).resolveProfile.defaultEngine
    wvlet
      .lang
      .runner
      .engine
      .WvletEngineSession(engine, dir.toString)
      .hasTable("engine_src") shouldBe true
    Files.exists(dir.resolve("target/warehouse")) shouldBe false

    // The selected model's upstream persists in the L-Store database, so a selected build passes the
    // upstream check
    WvletMain.main(s"build -s engine_names -w ${dir}")
    FlowRunRegistry.forWorkEnv(WorkEnv(dir.toString)).list().map(_.state) shouldBe
      List("success", "success")
  }

  test("build a model of another schema in one transaction with the rest of the build") {
    val dir = Files.createTempDirectory("wvlet-build-schema")
    Files.writeString(
      dir.resolve("models.wv"),
      """model schema_src with { materialized: 'table', schema: 'marts' } = {
        |  from [[1, 'a'], [2, 'b']] as t(id, name)
        |}
        |
        |model schema_broken with { materialized: 'table' } = {
        |  from schema_no_such_table
        |}
        |""".stripMargin
    )
    def engine = WvletBuildOption(workFolder = dir.toString).resolveProfile.defaultEngine
    intercept[WvletLangException] {
      WvletMain.main(s"build -w ${dir}")
    }
    // The failed build commits nothing, also to the database of schema marts
    wvlet
      .lang
      .runner
      .engine
      .WvletEngineSession(engine, dir.toString)
      .hasTable("marts.schema_src") shouldBe false

    WvletMain.main(s"build -s schema_src -w ${dir}")
    Files.isDirectory(dir.resolve("target/lstore/marts")) shouldBe true
    wvlet
      .lang
      .runner
      .engine
      .WvletEngineSession(engine, dir.toString)
      .rowCount("marts.schema_src") shouldBe Some(2L)
  }

  test("skip incremental models whose sources are unchanged on the flow executor") {
    import wvlet.lang.compiler.DBType
    import wvlet.lang.compiler.WorkEnv
    import wvlet.lang.runner.FlowRunStore
    import wvlet.lang.runner.ModelBuildLauncher
    import wvlet.lang.runner.ModelBuildPlan
    val dir = Files.createTempDirectory("wvlet-build-incremental")
    Files.writeString(
      dir.resolve("models.wv"),
      """model inc_src with { materialized: 'table' } = {
        |  from [[1, 'a'], [2, 'b'], [3, 'a']] as t(id, name)
        |}
        |
        |model inc_counts with { materialized: 'incremental' } = {
        |  from inc_src
        |  group by name
        |  agg _.count as n
        |}
        |
        |model inc_ids with { materialized: 'incremental' } = {
        |  from inc_src
        |  where name = 'a'
        |  select id
        |}
        |
        |model inc_marts_ids with { materialized: 'incremental', schema: 'marts' } = {
        |  from main.inc_ids
        |  where id > 1
        |}
        |""".stripMargin
    )
    val workEnv = WorkEnv(dir.toString)
    def build(
        select: List[String],
        fullRefresh: Boolean = false,
        target: Option[String] = None,
        model: String = "inc_counts"
    ) =
      val opt     = WvletBuildOption(workFolder = dir.toString, targetDBType = target)
      val profile = opt.resolveProfile
      val plan    = ModelBuildPlan.plan(
        dir.toString,
        workEnv,
        select,
        profile.defaultEngine.dbType,
        inProcess = target.isEmpty
      )
      val store  = FlowRunStore.forWorkEnv(workEnv)
      val result =
        try ModelBuildLauncher.execute(plan, profile, workEnv, store, fullRefresh)
        finally store.close()
      result.hasError shouldBe false
      result.stageResult(model).flatMap(_.action)

    build(Nil) shouldBe Some("full (first build)")
    build(List("inc_counts")) shouldBe Some("no data")
    // A source in another schema's database, written and confirmed by the last build
    build(List("inc_marts_ids"), model = "inc_marts_ids") shouldBe Some("no data")
    build(Nil) shouldBe Some("full (inc_src was rebuilt)")
    // A linear model applies the rows appended to its source
    WvletMain.main(
      Array(
        "run",
        s"import '${dir}/target/lstore/main' as d\nfrom [[4, 'a']] as t(id, name)\nappend to d.main.inc_src"
      )
    )
    build(List("inc_ids"), model = "inc_ids") shouldBe Some("incremental (1 change)")
    build(List("inc_marts_ids"), model = "inc_marts_ids") shouldBe Some("incremental (1 change)")
    build(List("inc_counts"), fullRefresh = true) shouldBe Some("full (--full-refresh)")
    WvletMain.main(s"build --full-refresh -s inc_counts -w ${dir}")
    WvletMain.main(s"build --dry-run -s inc_counts -w ${dir}")
    // SQL engines have no change feed
    build(List("inc_src", "inc_counts"), target = Some("duckdb")) shouldBe
      Some("full (no change feed on duckdb)")
  }

  test("order a model reading another schema's model by its qualified name after that model") {
    import wvlet.lang.compiler.WorkEnv
    import wvlet.lang.runner.FlowRunRegistry
    val dir = Files.createTempDirectory("wvlet-build-qualified")
    Files.writeString(
      dir.resolve("models.wv"),
      """model q_marts with { materialized: 'table', schema: 'marts' } = {
        |  from main.q_src
        |  where id > 1
        |}
        |
        |model q_src with { materialized: 'table' } = {
        |  from [[1, 'a'], [2, 'b']] as t(id, name)
        |}
        |""".stripMargin
    )
    WvletMain.main(s"build -w ${dir}")
    val engine = WvletBuildOption(workFolder = dir.toString).resolveProfile.defaultEngine
    wvlet
      .lang
      .runner
      .engine
      .WvletEngineSession(engine, dir.toString)
      .rowCount("marts.q_marts") shouldBe Some(1L)
    // The selector follows the qualified reference to the upstream model
    WvletMain.main(s"build -s +q_marts -w ${dir}")
    FlowRunRegistry.forWorkEnv(WorkEnv(dir.toString)).list().head.stages.map(_.name).toSet shouldBe
      Set("q_src", "q_marts")
  }

  test("fail a cancelled build, and say that it was cancelled") {
    import wvlet.lang.compiler.WorkEnv
    import wvlet.lang.runner.FlowRunRegistry
    val dir = Files.createTempDirectory("wvlet-build-cancelled")
    Files.writeString(
      dir.resolve("models.wv"),
      """model slow with { materialized: 'table', timeout: 60s } = {
        |  from range(0, 200000) as a(x)
        |  join range(0, 200000) as b(y) on (x * y) % 7 = 3 and x + y > 5
        |  agg _.count as n
        |}
        |""".stripMargin
    )
    val runs      = FlowRunRegistry.forWorkEnv(WorkEnv(dir.toString))
    val canceller = Thread { () =>
      val deadline = System.currentTimeMillis() + 60000
      while runs.list().isEmpty && System.currentTimeMillis() < deadline do
        Thread.sleep(10)
      runs.list().foreach(r => WvletMain.main(s"flow session cancel ${r.runId} -w ${dir}"))
    }
    canceller.setDaemon(true)
    canceller.start()
    val e = intercept[WvletLangException] {
      WvletMain.main(s"build -w ${dir}")
    }
    e.statusCode shouldBe StatusCode.QUERY_CANCELLED
    e.getMessage shouldContain "The build was cancelled"
    runs.list().map(_.state) shouldBe List("cancelled")
  }

  test("report an unknown model in a selection") {
    val e = intercept[WvletLangException] {
      WvletMain.main(s"build -s no_such_model -w ${projectDir}")
    }
    e.statusCode shouldBe StatusCode.MODEL_NOT_FOUND
  }

end WvletBuildCommandTest
