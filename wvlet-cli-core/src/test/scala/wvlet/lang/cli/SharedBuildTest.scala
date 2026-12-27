package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.ModelBuildPlan
import wvlet.lang.runner.ModelBuilder
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.io.IO
import wvlet.uni.test.UniTest

/**
  * `wvlet build` of the npm and Native `wvlet` (the sequential [[ModelBuilder]]), on the JVM,
  * Node.js, and Native
  */
class SharedBuildTest extends UniTest:

  private def cli = WvletCli(WvletCliGlobalOption())

  private def project(models: String): String =
    val dir = IO.createTempDirectory(prefix = "shared-build-test")
    IO.writeString(dir.resolve("models.wv"), models)
    dir.path

  private val twoTables =
    """model shared_src with { materialized: 'table' } = {
      |  from [[1, 'a'], [2, 'b']] as t(id, name)
      |}
      |
      |model shared_names with { materialized: 'table' } = {
      |  from shared_src
      |  select name
      |}
      |""".stripMargin

  /** A new engine session on the connector, which sees only the tables committed to its storage */
  private def sessionOf(connector: ConnectorConfig, dir: String): WvletEngineSession =
    WvletEngineSession(connector, dir)

  private def build(profile: Profile, dir: String): Unit =
    val workEnv = WorkEnv(dir)
    val builder = ModelBuilder(profile, workEnv)
    val result  =
      try builder.build(ModelBuildPlan.plan(dir, workEnv, Nil, DBType.Wvlet))
      finally builder.close()
    result.hasError shouldBe false

  private def wvletConnector(property: (String, String)): Profile = Profile(
    name = "local",
    connectors = Seq(ConnectorConfig(name = "wvlet", `type` = "wvlet", properties = Map(property)))
  )

  test("build table models on the wvlet engine into the L-Store database in target/lstore") {
    val dir     = project(twoTables)
    val profile = WvletBuildOption(workFolder = dir).resolveProfile
    profile.defaultEngine.properties.get("lstoreSchemas") shouldBe Some(WorkEnv(dir).lstoreFolder)
    profile.defaultEngine.properties.get("warehouse") shouldBe None

    cli.build(WvletBuildOption(workFolder = dir))
    val session = sessionOf(profile.defaultEngine, dir)
    session.hasTable("shared_src") shouldBe true
    session.rowCount("shared_names") shouldBe Some(2L)
    IO.exists(IO.path(WorkEnv(dir).targetFolder, "warehouse")) shouldBe false

    // A later build reads the persisted upstream, so building only the downstream model passes
    // the upstream check
    cli.build(WvletBuildOption(workFolder = dir).withSelect("shared_names"))
  }

  test("build the models of nested folders into the project's target folder") {
    def nested(files: (String, String)*): String =
      val dir = IO.createTempDirectory(prefix = "shared-build-test").path
      files.foreach { (name, text) =>
        val path = IO.path(s"${dir}/${name}")
        path.parent.foreach(IO.createDirectoryIfNotExists)
        IO.writeString(path, text)
      }
      dir
    val staging = "model n_src with { materialized: 'table' } = {\n  from [[1]] as t(id)\n}\n"
    val marts   = "model n_mart with { materialized: 'table' } = {\n  from n_src\n}\n"
    val layout  = Seq("models/staging/s.wv" -> staging, "models/marts/m.wv" -> marts)
    val dir     = nested((layout :+ ("wvlet.json" -> "{}"))*)
    cli.build(WvletBuildOption(workFolder = dir))
    val profile = WvletBuildOption(workFolder = dir).resolveProfile
    profile.defaultEngine.properties("lstoreSchemas") shouldBe s"${dir}/target/lstore"
    sessionOf(profile.defaultEngine, dir).rowCount("n_mart") shouldBe Some(1L)

    // Without wvlet.json, models/ alone is searched, and the error tells how to find the others
    val flat = nested("models/n.wv" -> staging)
    cli.build(WvletBuildOption(workFolder = flat))
    IO.exists(IO.path(s"${flat}/target/lstore")) shouldBe true
    intercept[WvletLangException] {
      cli.build(WvletBuildOption(workFolder = nested(layout*)))
    }.getMessage shouldContain "wvlet.json"
  }

  test("fail a selection whose upstream model is not built yet") {
    val dir = project(twoTables)
    val e   = intercept[WvletLangException] {
      cli.build(WvletBuildOption(workFolder = dir).withSelect("shared_names"))
    }
    e.statusCode shouldBe StatusCode.MODEL_NOT_FOUND
    e.getMessage shouldContain "shared_src"
  }

  test("print the build SQL with --dry-run without building") {
    val dir = project(twoTables)
    cli.build(WvletBuildOption(workFolder = dir).withDryRun(true))
    sessionOf(WvletBuildOption(workFolder = dir).resolveProfile.defaultEngine, dir).hasTable(
      "shared_src"
    ) shouldBe false
  }

  test("not read the Iceberg tables an earlier build left in target/warehouse") {
    val dir     = project(twoTables)
    val iceberg = s"${WorkEnv(dir).targetFolder}/warehouse"
    build(wvletConnector("warehouse" -> iceberg), dir)
    sessionOf(wvletConnector("warehouse" -> iceberg).defaultEngine, dir).hasTable(
      "shared_src"
    ) shouldBe true

    // The default build uses target/lstore, where the upstream model isn't built yet
    val e = intercept[WvletLangException] {
      cli.build(WvletBuildOption(workFolder = dir).withSelect("shared_names"))
    }
    e.statusCode shouldBe StatusCode.MODEL_NOT_FOUND
    e.getMessage shouldContain "shared_src"
  }

  test("build models of other schemas into one L-Store database per schema") {
    val dir = project("""model marts_src with { materialized: 'table', schema: 'marts' } = {
        |  from [[1, 'a'], [2, 'b']] as t(id, name)
        |}
        |
        |model marts_names with { materialized: 'table' } = {
        |  from marts.marts_src
        |  select name
        |}
        |""".stripMargin)
    cli.build(WvletBuildOption(workFolder = dir))
    val root = WorkEnv(dir).lstoreFolder
    IO.isDirectory(IO.path(root, "main")) shouldBe true
    IO.isDirectory(IO.path(root, "marts")) shouldBe true
    // A new session opens the schema's database, so a later selection finds the upstream model
    val session = sessionOf(WvletBuildOption(workFolder = dir).resolveProfile.defaultEngine, dir)
    session.rowCount("marts.marts_src") shouldBe Some(2L)
    session.rowCount("marts_names") shouldBe Some(2L)
    cli.build(WvletBuildOption(workFolder = dir).withSelect("marts_names"))
  }

  test("keep the tables of each --schema in its own L-Store database") {
    val dir = project(twoTables)
    cli.build(WvletBuildOption(workFolder = dir).withSchema("dev-1"))
    val prod = WvletBuildOption(workFolder = dir).withSchema("prod")
    sessionOf(prod.resolveProfile.defaultEngine, dir).hasTable("shared_src") shouldBe false
    IO.isDirectory(IO.path(WorkEnv(dir).lstoreFolder, "dev-1")) shouldBe true
  }

  test("build into the schema of wvlet.json's target, unless --schema overrides it") {
    val dir = project(twoTables)
    IO.writeString(IO.path(dir, "wvlet.json"), """{"name": "p", "target": {"schema": "finance"}}""")
    WvletBuildOption(workFolder = dir).resolveProfile.defaultEngine.schema shouldBe Some("finance")
    WvletBuildOption(workFolder = dir)
      .withSchema("dev")
      .resolveProfile
      .defaultEngine
      .schema shouldBe Some("dev")
    cli.build(WvletBuildOption(workFolder = dir))
    IO.isDirectory(IO.path(WorkEnv(dir).lstoreFolder, "finance")) shouldBe true
  }

  test("build on a wvlet connector that sets its own lstore") {
    val dir     = project(twoTables)
    val lstore  = s"${dir}/my-lstore"
    val profile = ModelBuildPlan.withBuildStorage(wvletConnector("lstore" -> lstore), dir)
    profile.defaultEngine.properties shouldBe Map("lstore" -> lstore)
    build(profile, dir)
    sessionOf(profile.defaultEngine, dir).rowCount("shared_names") shouldBe Some(2L)
    IO.exists(WorkEnv(dir).lstoreFolder) shouldBe false
  }

  test("keep Iceberg on a wvlet connector that sets a warehouse") {
    val dir       = project(twoTables)
    val warehouse = s"${dir}/my-warehouse"
    val profile   = ModelBuildPlan.withBuildStorage(wvletConnector("warehouse" -> warehouse), dir)
    profile.defaultEngine.properties shouldBe Map("warehouse" -> warehouse)
    build(profile, dir)
    IO.isDirectory(IO.path(warehouse, "main", "shared_src")) shouldBe true
    IO.exists(WorkEnv(dir).lstoreFolder) shouldBe false
  }

  test("report an unknown model in a selection") {
    val e = intercept[WvletLangException] {
      cli.build(WvletBuildOption(workFolder = project(twoTables)).withSelect("no_such_model"))
    }
    e.statusCode shouldBe StatusCode.MODEL_NOT_FOUND
  }

  test("reject --run-store, which needs the JVM CLI") {
    val e = intercept[WvletLangException] {
      cli.build(WvletBuildOption(workFolder = project(twoTables)).withRunStore("sqlite"))
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    // Also with --dry-run, which never reaches the builder
    val dryRun = intercept[WvletLangException] {
      cli.build(
        WvletBuildOption(workFolder = project(twoTables)).withRunStore("sqlite").withDryRun(true)
      )
    }
    dryRun.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "JVM"
  }

  test("report a stage key of the wrong type in build, build --dry-run, and run") {
    List(
      "timeout: '1s'"    -> "timeout must be a duration, such as 5m",
      "retries: '3'"     -> "retries must be an integer of at least 0",
      "backoff: 'often'" -> "backoff must be one of 'constant', 'linear', 'exponential'"
    ).foreach { (setting, message) =>
      val dir = project(
        s"model slow with { materialized: 'table', ${setting} } = {\n  from [[1]] as t(id)\n}\n"
      )
      val opt                           = WvletBuildOption(workFolder = dir)
      def check(command: => Unit): Unit =
        val e = intercept[WvletLangException](command)
        e.statusCode shouldBe StatusCode.SYNTAX_ERROR
        e.getMessage shouldContain message
      check(cli.build(opt.withDryRun(true)))
      check(cli.build(opt))
      check(
        cli.run(
          WvletCliCompileOption(workFolder = dir, query = Some("from slow")),
          WvletCliRunOption()
        )
      )
    }
  }

  test("retry a failed model, then skip its downstream models") {
    val dir = project(
      """model broken with { materialized: 'table', retries: 1, retry_delay: 1ms } = {
        |  from shared_no_such_table
        |}
        |
        |model after_broken with { materialized: 'table' } = {
        |  from broken
        |}
        |""".stripMargin
    )
    val workEnv = WorkEnv(dir)
    val opt     = WvletBuildOption(workFolder = dir)
    val plan    = ModelBuildPlan.plan(dir, workEnv, Nil, DBType.Wvlet)
    val builder = ModelBuilder(opt.resolveProfile, workEnv)
    val result  =
      try builder.build(plan)
      finally builder.close()
    val broken = result.stageResult("broken").get
    broken.state shouldBe StageState.Failed
    broken.attempts shouldBe 2
    result.stageResult("after_broken").map(_.state) shouldBe Some(StageState.Skipped)

    // The command reports the failure with a non-zero exit
    val e = intercept[WvletLangException] {
      cli.build(opt)
    }
    e.statusCode shouldBe StatusCode.QUERY_EXECUTION_FAILURE
    e.getMessage shouldContain "broken"
  }

end SharedBuildTest
