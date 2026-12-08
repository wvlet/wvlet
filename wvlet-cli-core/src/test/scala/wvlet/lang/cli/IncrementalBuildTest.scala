package wvlet.lang.cli

import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.pipeline.IncrementalState
import wvlet.lang.runner.FlowExecutionResult
import wvlet.lang.runner.ModelBuildPlan
import wvlet.lang.runner.ModelBuilder
import wvlet.uni.io.IO
import wvlet.uni.test.UniTest

/**
  * `materialized: 'incremental'` models built by the sequential [[ModelBuilder]]: the `no data` and
  * `full` actions, the refresh state in table properties, and `--full-refresh`
  */
class IncrementalBuildTest extends UniTest:

  private def project(models: String): String =
    val dir = IO.createTempDirectory(prefix = "incremental-build-test")
    IO.writeString(dir.resolve("models.wv"), models)
    dir.path

  private val models =
    """model inc_src with { materialized: 'table' } = {
      |  from [[1, 'a'], [2, 'b'], [3, 'a']] as t(id, name)
      |}
      |
      |model inc_counts with { materialized: 'incremental' } = {
      |  from inc_src
      |  group by name
      |  agg _.count as n
      |}
      |""".stripMargin

  private def build(
      dir: String,
      select: List[String] = Nil,
      fullRefresh: Boolean = false,
      profile: Option[Profile] = None
  ): FlowExecutionResult =
    val workEnv = WorkEnv(dir)
    val p       = profile.getOrElse(WvletBuildOption(workFolder = dir).resolveProfile)
    val builder = ModelBuilder(p, workEnv)
    val result  =
      try builder.build(ModelBuildPlan.plan(dir, workEnv, select, DBType.Wvlet), fullRefresh)
      finally builder.close()
    result.hasError shouldBe false
    result

  private def actionOf(result: FlowExecutionResult, model: String): Option[String] = result
    .stageResult(model)
    .flatMap(_.action)

  private def session(dir: String) = wvlet
    .lang
    .runner
    .engine
    .WvletEngineSession(WvletBuildOption(workFolder = dir).resolveProfile.defaultEngine, dir)

  test("build an incremental model fully first, then skip it while its sources are unchanged") {
    val dir   = project(models)
    val first = build(dir)
    actionOf(first, "inc_counts") shouldBe Some("full (first build)")
    // Table models are rebuilt every time and have no action
    actionOf(first, "inc_src") shouldBe None
    session(dir).rowCount("inc_counts") shouldBe Some(2L)

    // Building only the incremental model: its source is unchanged
    actionOf(build(dir, List("inc_counts")), "inc_counts") shouldBe Some("no data")

    // Rebuilding the upstream table model changes the source
    val all = build(dir)
    actionOf(all, "inc_counts") shouldBe Some("full (inc_src changed)")
    actionOf(build(dir, List("inc_counts")), "inc_counts") shouldBe Some("no data")
  }

  test("record the refresh state in the table properties of the model") {
    val dir = project(models)
    build(dir)
    val props = session(dir).tableProperties("inc_counts")
    val state = IncrementalState.fromProperties(props)
    state.isDefined shouldBe true
    state.get.rules shouldBe IncrementalState.RulesVersion
    state.get.sources.map(_.name) shouldBe List("inc_src")
    state.get.refreshedAtMillis > 0 shouldBe true
  }

  test("rebuild every incremental model with --full-refresh") {
    val dir = project(models)
    build(dir)
    actionOf(build(dir, List("inc_counts"), fullRefresh = true), "inc_counts") shouldBe
      Some("full (--full-refresh)")
    actionOf(build(dir, List("inc_counts")), "inc_counts") shouldBe Some("no data")
  }

  test("rebuild a model whose definition changed") {
    val dir = project(models)
    build(dir)
    IO.writeString(
      IO.path(dir, "models.wv"),
      models.replace("agg _.count as n", "agg _.count as cnt")
    )
    actionOf(build(dir, List("inc_counts")), "inc_counts") shouldBe
      Some("full (definition changed)")
    // Formatting alone doesn't change the definition
    IO.writeString(
      IO.path(dir, "models.wv"),
      models
        .replace("agg _.count as n", "agg   _.count   as   cnt")
        .replace("  from inc_src", "from inc_src")
    )
    actionOf(build(dir, List("inc_counts")), "inc_counts") shouldBe Some("no data")
  }

  test("rebuild a model whose table another build wrote since its own build") {
    val dir = project(models)
    build(dir)
    // A table model of the same name keeps the table's incremental properties
    IO.writeString(
      IO.path(dir, "models.wv"),
      models
        .replace("materialized: 'incremental'", "materialized: 'table'")
        .replace("group by name", "where id > 1\n  group by name")
    )
    build(dir, List("inc_counts"))
    session(dir).rowCount("inc_counts") shouldBe Some(2L)
    IO.writeString(IO.path(dir, "models.wv"), models)
    actionOf(build(dir, List("inc_counts")), "inc_counts") shouldBe
      Some("full (table changed since its build)")
    actionOf(build(dir, List("inc_counts")), "inc_counts") shouldBe Some("no data")
  }

  test("keep the data and the state of the previous build when a build fails") {
    val dir = project(models)
    build(dir)
    val before = session(dir).tableProperties("inc_counts")
    IO.writeString(
      IO.path(dir, "models.wv"),
      models + """
          |model inc_broken with { materialized: 'table' } = {
          |  from inc_no_such_table
          |}
          |""".stripMargin
    )
    val workEnv = WorkEnv(dir)
    val builder = ModelBuilder(WvletBuildOption(workFolder = dir).resolveProfile, workEnv)
    val failed  =
      try builder.build(ModelBuildPlan.plan(dir, workEnv, Nil, DBType.Wvlet), fullRefresh = true)
      finally builder.close()
    failed.hasError shouldBe true
    session(dir).tableProperties("inc_counts") shouldBe before
    actionOf(build(dir, List("inc_counts")), "inc_counts") shouldBe Some("no data")
  }

  test("skip a chain of incremental models built together while nothing changed") {
    val dir = project("""model inc_base with { materialized: 'incremental' } = {
        |  from [[1, 'a'], [2, 'b']] as t(id, name)
        |}
        |
        |model inc_names with { materialized: 'incremental' } = {
        |  from inc_base
        |  select name
        |}
        |""".stripMargin)
    val first = build(dir)
    actionOf(first, "inc_base") shouldBe Some("full (first build)")
    actionOf(first, "inc_names") shouldBe Some("full (first build)")
    // inc_names read inc_base as written by the same build
    val second = build(dir)
    actionOf(second, "inc_base") shouldBe Some("no data")
    actionOf(second, "inc_names") shouldBe Some("no data")
    // A full refresh of the upstream alone changes the source of the downstream
    build(dir, List("inc_base"), fullRefresh = true)
    actionOf(build(dir), "inc_names") shouldBe Some("full (inc_base changed)")
  }

  test("rebuild a model reading a source in another database every time") {
    val dir = project("""model inc_marts_src with { materialized: 'table', schema: 'marts' } = {
        |  from [[1, 'a']] as t(id, name)
        |}
        |
        |model inc_marts_names with { materialized: 'incremental' } = {
        |  from marts.inc_marts_src
        |  select name
        |}
        |""".stripMargin)
    build(dir)
    actionOf(build(dir, List("inc_marts_names")), "inc_marts_names") shouldBe
      Some("full (marts.inc_marts_src is in another database)")
  }

  test("rebuild a model calling a function whose result changes between builds") {
    val dir = project("""model inc_now with { materialized: 'incremental' } = {
        |  from [[1]] as t(id)
        |  add current_date as d
        |}
        |""".stripMargin)
    build(dir)
    actionOf(build(dir), "inc_now") shouldBe Some("full (calls now())")
  }

  test("rebuild an incremental model fully on in-memory tables, which have no change feed") {
    val dir     = project(models)
    val profile = Profile(
      name = "memory",
      connectors = Seq(ConnectorConfig(name = "wvlet", `type` = "wvlet"))
    )
    val result = build(dir, profile = Some(profile))
    actionOf(result, "inc_counts") shouldBe Some("full (no change feed on in-memory tables)")
    result.stageResult("inc_counts").map(_.state) shouldBe Some(StageState.Success)
  }

  test("print the action of each incremental model with --dry-run") {
    val dir = project(models)
    val cli = WvletCli(WvletCliGlobalOption())
    build(dir, List("inc_src", "inc_counts"))
    val workEnv = WorkEnv(dir)
    val profile = WvletBuildOption(workFolder = dir).resolveProfile
    val only    = ModelBuildPlan.plan(dir, workEnv, List("inc_counts"), DBType.Wvlet)
    only
      .dryRunActions(profile, workEnv, fullRefresh = false)
      .map((k, v) => k -> v.describe) shouldBe Map("inc_counts" -> "no data")
    // The whole build rebuilds the upstream table model first
    val all = ModelBuildPlan.plan(dir, workEnv, Nil, DBType.Wvlet)
    all.dryRunActions(profile, workEnv, fullRefresh = false).map((k, v) => k -> v.describe) shouldBe
      Map("inc_counts" -> "full (inc_src changed)")
    cli.build(WvletBuildOption(workFolder = dir).withDryRun(true))
  }

end IncrementalBuildTest
