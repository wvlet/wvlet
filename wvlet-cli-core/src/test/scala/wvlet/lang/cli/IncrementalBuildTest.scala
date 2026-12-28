package wvlet.lang.cli

import wvlet.lang.api.WvletLangException

import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.pipeline.IncrementalState
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.runner.FlowExecutionResult
import wvlet.lang.runner.ModelBuildPlan
import wvlet.lang.runner.ModelBuilder
import wvlet.uni.io.IO
import wvlet.uni.test.UniTest

/**
  * `materialized: 'incremental'` models built by the sequential [[ModelBuilder]]: the `no data` and
  * `full` actions, the refresh state in table properties, and `--full-refresh`
  */
class IncrementalBuildTest extends UniTest with IncrementalBuildSupport:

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
    actionOf(all, "inc_counts") shouldBe Some("full (inc_src was rebuilt)")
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
    // Nor does moving the model in its file
    IO.writeString(
      IO.path(dir, "models.wv"),
      "-- a comment\n\n" + models.replace("agg _.count as n", "agg _.count as cnt")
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
    // A full refresh of the upstream alone rewrites its files with the same rows: the file diff
    // of the downstream's source cancels out
    build(dir, List("inc_base"), fullRefresh = true)
    actionOf(build(dir), "inc_names") shouldBe Some("incremental (0 changes)")
  }

  test("rebuild a model calling a function whose result changes between builds") {
    val dir = project("""model inc_now with { materialized: 'incremental' } = {
        |  from [[1]] as t(id)
        |  where random() < 2.0
        |}
        |""".stripMargin)
    build(dir)
    actionOf(build(dir), "inc_now") shouldBe Some("full (calls random())")
  }

  test("rebuild a model calling ulid_string, which draws per row") {
    val dir = project("""model inc_ulid with { materialized: 'incremental' } = {
        |  from [[1]] as t(id)
        |  select id, ulid_string as u
        |}
        |""".stripMargin)
    build(dir)
    actionOf(build(dir), "inc_ulid").getOrElse("") shouldContain "ulid_string"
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
      Map("inc_counts" -> "full (inc_src was rebuilt)")
    cli.build(WvletBuildOption(workFolder = dir).withDryRun(true))
  }

  private def idsOf(dir: String, table: String, schema: String = "main"): String = runOn(
    dir,
    s"from d.main.${table}\nselect array_sort(array_agg(id)) as ids",
    schema
  )

  private val linearModels =
    """model inc_events with { materialized: 'table' } = {
      |  from [[1, 'a'], [2, 'b'], [3, 'a']] as t(id, kind)
      |}
      |
      |model inc_a with { materialized: 'incremental' } = {
      |  from inc_events
      |  where kind = 'a'
      |  select id, kind, id * 10 as score
      |}
      |
      |model inc_a_ids with { materialized: 'incremental' } = {
      |  from inc_a
      |  select id
      |}
      |""".stripMargin

  test("apply the inserts, deletes, and compactions of a source to a linear model") {
    val dir = project(linearModels)
    build(dir)
    val models = List("inc_a", "inc_a_ids")
    runOn(dir, "from [[4, 'b'], [5, 'a']] as t(id, kind)\nappend to d.main.inc_events")
    val appended = build(dir, models)
    actionOf(appended, "inc_a") shouldBe Some("incremental (1 change)")
    // The upstream's change passes to the model reading it in the same build
    actionOf(appended, "inc_a_ids") shouldBe Some("incremental (1 change)")
    idsOf(dir, "inc_a") shouldContain "[1, 3, 5]"

    runOn(dir, "from d.main.inc_events\nwhere id = 1\ndelete")
    val deleted = build(dir, models)
    actionOf(deleted, "inc_a") shouldBe Some("incremental (1 change)")
    actionOf(deleted, "inc_a_ids") shouldBe Some("incremental (1 change)")
    idsOf(dir, "inc_a_ids") shouldContain "[3, 5]"

    // A compaction retires files and adds one of the same rows: they cancel
    runOn(dir, "call d.rewrite_files('inc_events')")
    actionOf(build(dir, models), "inc_a") shouldBe Some("incremental (0 changes)")
    actionOf(build(dir, models), "inc_a") shouldBe Some("no data")

    // The same rows as a full rebuild
    build(dir, models, fullRefresh = true)
    idsOf(dir, "inc_a") shouldContain "[3, 5]"
    idsOf(dir, "inc_a_ids") shouldContain "[3, 5]"
  }

  test("apply the changes of a source with delete files, as an OLTP mirror writes them") {
    import wvlet.lang.engine.vector.*
    val dir = project(linearModels)
    build(dir)
    val models = List("inc_a", "inc_a_ids")
    // A merge-on-read cut, as the OLTP mirror commits one: a delete file of keys 1 and 2, then the
    // new row of key 2, without rewriting the files that hold the old rows
    val w      = LogWarehouse(s"${dir}/target/lstore/main")
    val schema = Schema(IndexedSeq(Field("id", PType.Int64), Field("kind", PType.Str)))
    w.upsertByKey(
      "main.inc_events",
      schema,
      Seq("id"),
      Seq(Batch(Array(Vec.fromValues(PType.Int64, Seq(1L, 2L))), 2)),
      Seq(
        Batch(Array(Vec.fromValues(PType.Int64, Seq(2L)), Vec.fromValues(PType.Str, Seq("a"))), 1)
      )
    )
    val cut = build(dir, models)
    actionOf(cut, "inc_a") shouldBe Some("incremental (2 changes)")
    actionOf(cut, "inc_a_ids") shouldBe Some("incremental (2 changes)")
    idsOf(dir, "inc_a") shouldContain "[2, 3]"

    // A compaction that applies and retires the delete file keeps the rows
    runOn(dir, "call d.rewrite_files('inc_events')")
    actionOf(build(dir, models), "inc_a") shouldBe Some("incremental (0 changes)")

    build(dir, models, fullRefresh = true)
    idsOf(dir, "inc_a") shouldContain "[2, 3]"
    idsOf(dir, "inc_a_ids") shouldContain "[2, 3]"
  }

  test("delete one copy of a duplicated row by whole-row match") {
    val dir = project(linearModels)
    build(dir)
    runOn(dir, "from [[3, 'a'], [3, 'a']] as t(id, kind)\nappend to d.main.inc_events")
    actionOf(build(dir, List("inc_a")), "inc_a") shouldBe Some("incremental (2 changes)")
    idsOf(dir, "inc_a") shouldContain "[1, 3, 3, 3]"
    // Deleting every id-3 row of the source and appending one back leaves one copy
    runOn(
      dir,
      "from d.main.inc_events\nwhere id = 3\ndelete\n\nfrom [[3, 'a']] as t(id, kind)\nappend to d.main.inc_events"
    )
    actionOf(build(dir, List("inc_a")), "inc_a") shouldBe Some("incremental (2 changes)")
    idsOf(dir, "inc_a") shouldContain "[1, 3]"
  }

  test("rebuild a linear model whose upstream the same build rebuilt") {
    val dir = project(linearModels)
    build(dir)
    actionOf(build(dir), "inc_a") shouldBe Some("full (inc_events was rebuilt)")
  }

  test("print the incremental action of a linear model with --dry-run") {
    val dir = project(linearModels)
    build(dir)
    runOn(dir, "from [[5, 'a']] as t(id, kind)\nappend to d.main.inc_events")
    val workEnv = WorkEnv(dir)
    val profile = WvletBuildOption(workFolder = dir).resolveProfile
    val plan    = ModelBuildPlan.plan(dir, workEnv, List("inc_a", "inc_a_ids"), DBType.Wvlet)
    plan
      .dryRunActions(profile, workEnv, fullRefresh = false)
      .map((k, v) => k -> v.describe) shouldBe
      Map("inc_a" -> "incremental", "inc_a_ids" -> "incremental")
  }

  test("follow a source in another schema's database like one in the model's own") {
    val dir = project("""model x_events with { materialized: 'table', schema: 'marts' } = {
        |  from [[1, 'a'], [2, 'b'], [3, 'a']] as t(id, kind)
        |}
        |
        |model x_a with { materialized: 'incremental' } = {
        |  from marts.x_events
        |  where kind = 'a'
        |  select id, kind
        |}
        |""".stripMargin)
    build(dir)
    val models = List("x_a")
    // A table model's write records no refresh state that would confirm its commit in marts
    actionOf(build(dir, models), "x_a") shouldBe
      Some("full (the last build's write to marts.x_events is unconfirmed)")
    actionOf(build(dir, models), "x_a") shouldBe Some("no data")
    runOn(dir, "from [[4, 'b'], [5, 'a']] as t(id, kind)\nappend to d.main.x_events", "marts")
    actionOf(build(dir, models), "x_a") shouldBe Some("incremental (1 change)")
    idsOf(dir, "x_a") shouldContain "[1, 3, 5]"
    runOn(dir, "from d.main.x_events\nwhere id = 1\ndelete", "marts")
    actionOf(build(dir, models), "x_a") shouldBe Some("incremental (1 change)")
    actionOf(build(dir, models), "x_a") shouldBe Some("no data")
    build(dir, models, fullRefresh = true)
    idsOf(dir, "x_a") shouldContain "[3, 5]"
    // The whole build rebuilds the table model in marts first
    actionOf(build(dir), "x_a") shouldBe Some("full (marts.x_events was rebuilt)")
  }

  test("keep a source in another schema readable from the version the model's build read") {
    val events =
      """model x_events with { materialized: 'table', schema: 'marts' } = {
        |  from [[1, 'a'], [2, 'b'], [3, 'a']] as t(id, kind)
        |}
        |""".stripMargin
    val dir = project(events + """
        |model x_a with { materialized: 'incremental' } = {
        |  from marts.x_events
        |  where kind = 'a'
        |  select id, kind
        |}
        |""".stripMargin)
    build(dir)
    val models = List("x_a")
    build(dir, models)
    def subscriptions = runOn(dir, "from d.system.subscriptions\nselect name, state", "marts")
    subscriptions shouldContain "model-"
    // marts keeps only its latest version, but not past what x_a read
    runOn(dir, "from [[4, 'b'], [5, 'a']] as t(id, kind)\nappend to d.main.x_events", "marts")
    runOn(dir, "call d.set_retention(days: 0)\ncall d.expire()", "marts")
    actionOf(build(dir, models), "x_a") shouldBe Some("incremental (1 change)")
    idsOf(dir, "x_a") shouldContain "[1, 3, 5]"
    // A model that stops reading the source drops its subscription
    IO.writeString(
      IO.path(dir, "models.wv"),
      events + """
        |model x_a with { materialized: 'incremental' } = {
        |  from [[1, 'a']] as t(id, kind)
        |}
        |""".stripMargin
    )
    build(dir, models)
    subscriptions.contains("model-") shouldBe false
  }

  test("drop the subscriptions of a dropped model") {
    val dir = project("""model x_events with { materialized: 'table', schema: 'marts' } = {
        |  from [[1, 'a'], [2, 'b'], [3, 'a']] as t(id, kind)
        |}
        |
        |model x_a with { materialized: 'incremental' } = {
        |  from marts.x_events
        |  where kind = 'a'
        |  select id, kind
        |}
        |""".stripMargin)
    build(dir)
    build(dir, List("x_a"))
    runOn(dir, "from d.system.subscriptions\nselect name", "marts") shouldContain "model-"
    session(dir).dropTable("x_a")
    runOn(dir, "from d.system.subscriptions\nselect name", "marts").contains("model-") shouldBe
      false
  }

  private val crossSchemaChain =
    """model y_events with { materialized: 'table' } = {
      |  from [[1, 'a'], [2, 'b'], [3, 'a']] as t(id, kind)
      |}
      |
      |model y_a with { materialized: 'incremental', schema: 'marts' } = {
      |  from main.y_events
      |  where kind = 'a'
      |  select id, kind
      |}
      |
      |model y_ids with { materialized: 'incremental' } = {
      |  from marts.y_a
      |  select id
      |}
      |""".stripMargin

  test("pass the change of an upstream in another schema, then skip both while unchanged") {
    val dir = project(crossSchemaChain)
    build(dir)
    val models = List("y_a", "y_ids")
    // y_ids read marts.y_a as the same build wrote it, confirmed by y_a's state at that commit
    val skipped = build(dir, models)
    actionOf(skipped, "y_a") shouldBe
      Some("full (the last build's write to main.y_events is unconfirmed)")
    // The rebuild of marts.y_a found no row that differs
    actionOf(skipped, "y_ids") shouldBe Some("incremental (0 changes)")
    val unchanged = build(dir, models)
    actionOf(unchanged, "y_a") shouldBe Some("no data")
    actionOf(unchanged, "y_ids") shouldBe Some("no data")
    runOn(dir, "from [[5, 'a']] as t(id, kind)\nappend to d.main.y_events")
    val appended = build(dir, models)
    actionOf(appended, "y_a") shouldBe Some("incremental (1 change)")
    actionOf(appended, "y_ids") shouldBe Some("incremental (1 change)")
    idsOf(dir, "y_ids") shouldContain "[1, 3, 5]"
    val again = build(dir, models)
    actionOf(again, "y_a") shouldBe Some("no data")
    actionOf(again, "y_ids") shouldBe Some("no data")
  }

  test("rebuild a model whose source in another database didn't commit as its build recorded") {
    val dir = project(crossSchemaChain)
    build(dir)
    // Another commit to marts.y_a, as if it landed at the version the last build recorded for its
    // own write: the recorded state matches the table, but y_ids never read the appended row
    runOn(dir, "from [[7, 'a']] as t(id, kind)\nappend to d.main.y_a", "marts")
    val marts    = LogWarehouse(s"${dir}/target/lstore/marts")
    val key      = "main.y_a"
    val upstream = marts.tableState(key).get
    val main     = LogWarehouse(s"${dir}/target/lstore/main")
    val state    = IncrementalState.fromProperties(main.tableState("main.y_ids").get.properties).get
    val forged   = state.copy(sources =
      state
        .sources
        .map(s =>
          s.copy(lastFileChange = upstream.lastFileChange, base = Some(upstream.lastFileChange - 1))
        )
    )
    main.setProperties("main.y_ids", forged.properties)
    actionOf(build(dir, List("y_ids")), "y_ids") shouldBe
      Some("full (the last build's write to marts.y_a is unconfirmed)")
    idsOf(dir, "y_ids") shouldContain "[1, 3, 7]"
  }

  private val joinModels =
    """model inc_orders with { materialized: 'table' } = {
      |  from [[1, 10, 5], [2, 20, 7], [3, 10, 2]] as t(id, customer_id, amount)
      |}
      |
      |model inc_customers with { materialized: 'table' } = {
      |  from [[10, 'a'], [20, 'b']] as t(customer_id, name)
      |}
      |
      |model inc_names with { materialized: 'incremental' } = {
      |  from inc_orders join inc_customers on inc_orders.customer_id = inc_customers.customer_id
      |  select inc_orders.id, inc_customers.name, inc_orders.amount
      |}
      |
      |model inc_big with { materialized: 'incremental' } = {
      |  from inc_names
      |  where amount > 3
      |  select id, name
      |}
      |
      |model inc_named with { materialized: 'incremental' } = {
      |  from inc_names join inc_customers on inc_names.name = inc_customers.name
      |  select inc_names.id
      |}
      |
      |model inc_pairs with { materialized: 'incremental' } = {
      |  from inc_orders as a join inc_orders as b on a.customer_id = b.customer_id
      |  where a.id < b.id
      |  select a.id * 100 + b.id as id
      |}
      |
      |model inc_left with { materialized: 'incremental' } = {
      |  from inc_orders left join inc_customers on inc_orders.customer_id = inc_customers.customer_id
      |  select inc_orders.id, inc_customers.name
      |}
      |""".stripMargin

  test(
    "apply the changes of both sides of inner and left joins, self-joins, and their downstream models"
  ) {
    val dir = project(joinModels)
    build(dir)
    val models = List("inc_names", "inc_big", "inc_named", "inc_pairs", "inc_left")
    def ids    = models.map(idsOf(dir, _))

    // New orders and a new customer: each side's change joins the other side's new rows
    runOn(
      dir,
      "from [[4, 20, 9], [5, 30, 1]] as t(id, customer_id, amount)\nappend to d.main.inc_orders\n\n" +
        "from [[30, 'c']] as t(customer_id, name)\nappend to d.main.inc_customers"
    )
    val appended = build(dir, models)
    actionOf(appended, "inc_names") shouldBe Some("incremental (2 changes)")
    actionOf(appended, "inc_big") shouldBe Some("incremental (1 change)")
    // An upstream model's change passes to the join reading it in the same build
    actionOf(appended, "inc_named") shouldBe Some("incremental (2 changes)")
    actionOf(appended, "inc_pairs") shouldBe Some("incremental (1 change)")
    actionOf(appended, "inc_left") shouldBe Some("incremental (2 changes)")
    idsOf(dir, "inc_names") shouldContain "[1, 2, 3, 4, 5]"
    idsOf(dir, "inc_pairs") shouldContain "[103, 204]"

    // A deleted customer removes its orders' rows: read from the orders' old version
    runOn(
      dir,
      "from d.main.inc_customers\nwhere customer_id = 10\ndelete\n\n" +
        "from [[6, 10, 4]] as t(id, customer_id, amount)\nappend to d.main.inc_orders"
    )
    val deleted = build(dir, models)
    actionOf(deleted, "inc_names") shouldBe Some("incremental (2 changes)")
    actionOf(deleted, "inc_big") shouldBe Some("incremental (1 change)")
    // The orders of the deleted customer stay, without its name
    actionOf(deleted, "inc_left") shouldBe Some("incremental (5 changes)")
    // Read from the upstream model's version before this build's write
    actionOf(deleted, "inc_named") shouldBe Some("incremental (2 changes)")
    idsOf(dir, "inc_named") shouldContain "[2, 4, 5]"
    actionOf(deleted, "inc_pairs") shouldBe Some("incremental (2 changes)")
    idsOf(dir, "inc_names") shouldContain "[2, 4, 5]"
    idsOf(dir, "inc_big") shouldContain "[2, 4]"
    idsOf(dir, "inc_pairs") shouldContain "[103, 106, 204, 306]"

    // The same rows as a full rebuild
    val incremental = ids
    build(dir, models, fullRefresh = true)
    ids shouldBe incremental
  }

  test("count a row once when the right side of a left join gains its match") {
    val dir = project("""model lj_orders with { materialized: 'table' } = {
        |  from [[1, 10], [2, 20], [3, 30]] as t(id, customer_id)
        |}
        |
        |model lj_customers with { materialized: 'table' } = {
        |  from [[10, 'a']] as t(customer_id, name)
        |}
        |
        |model lj_counts with { materialized: 'incremental' } = {
        |  from lj_orders as o left join lj_customers as c on o.customer_id = c.customer_id
        |  select count(*) as id, count(name) as named
        |}
        |""".stripMargin)
    build(dir)
    // Only an insert, but order 2 loses its row without a customer: the stored count can't merge
    runOn(dir, "from [[20, 'b']] as t(customer_id, name)\nappend to d.main.lj_customers")
    actionOf(build(dir, List("lj_counts")), "lj_counts") shouldBe Some("incremental (2 changes)")
    idsOf(dir, "lj_counts") shouldContain "[3]"
    // An insert on the left side merges
    runOn(dir, "from [[4, 20]] as t(id, customer_id)\nappend to d.main.lj_orders")
    actionOf(build(dir, List("lj_counts")), "lj_counts") shouldBe Some("incremental (2 changes)")
    idsOf(dir, "lj_counts") shouldContain "[4]"
  }

  test("refresh a model written with CTEs, and name the CTE that it is rebuilt for") {
    val dir = project("""model ct_orders with { materialized: 'table' } = {
        |  from [[1, 10, 5], [2, 20, 7], [3, 10, 9]] as t(id, customer_id, amount)
        |}
        |
        |model ct_customers with { materialized: 'table' } = {
        |  from [[10, 'a'], [20, 'b']] as t(customer_id, name)
        |}
        |
        |model ct_totals with { materialized: 'incremental' } = {
        |  with orders as { from ct_orders where amount > 5 }
        |  with customers as { from ct_customers }
        |  with final as {
        |    from orders as o left join customers as c on o.customer_id = c.customer_id
        |    group by c.name
        |    agg _.count as n
        |  }
        |  from final
        |}
        |
        |model ct_joined with { materialized: 'incremental' } = {
        |  with totals as { from ct_orders group by customer_id agg amount.sum as total }
        |  from ct_customers as c left join totals as t on c.customer_id = t.customer_id
        |  select c.customer_id, t.total
        |}
        |
        |model ct_random with { materialized: 'incremental' } = {
        |  with drawn as { from ct_orders select id, random() as r }
        |  from drawn select id
        |}
        |
        |model ct_window with { materialized: 'incremental' } = {
        |  with recent as { from ct_orders where '2026-01-01'::date < current_date }
        |  from recent as a join recent as b on a.id = b.id select a.id
        |}
        |""".stripMargin)
    val models = List("ct_totals", "ct_joined", "ct_random", "ct_window")
    build(dir)
    val same = build(dir, models)
    actionOf(same, "ct_totals") shouldBe Some("no data")
    actionOf(same, "ct_joined") shouldBe Some("no data")
    actionOf(same, "ct_random") shouldBe Some("full (calls random() in the CTE drawn)")
    actionOf(same, "ct_window") shouldBe
      Some("full (calls current_date in more than one filter, as the CTE recent is read 2 times)")

    runOn(
      dir,
      "from [[4, 20, 8], [5, 20, 1]] as t(id, customer_id, amount)\nappend to d.main.ct_orders"
    )
    val changed = build(dir, models)
    actionOf(changed, "ct_totals") shouldBe Some("incremental (2 changes)")
    actionOf(changed, "ct_joined") shouldBe
      Some("full (ct_orders changed, aggregation in the CTE totals has no delta rule)")
    def rows: List[String] = models.map(m => runOn(dir, s"from d.main.${m}\norder by 1"))
    val refreshed          = rows
    build(dir, models, fullRefresh = true)
    rows shouldBe refreshed
  }

  test("pass the difference of a rebuilt model to the models reading it") {
    // `order by ... limit` has no delta rule
    val dir = project("""model rd_src with { materialized: 'table' } = {
        |  from [[1, 'a'], [2, 'b'], [3, 'c']] as t(id, name)
        |}
        |
        |model rd_top with { materialized: 'incremental' } = {
        |  from rd_src
        |  order by id desc
        |  limit 3
        |}
        |
        |model rd_named with { materialized: 'incremental' } = {
        |  from rd_top
        |  select id, name
        |}
        |
        |model rd_last with { materialized: 'incremental' } = {
        |  from rd_src
        |  order by id desc
        |  limit 1
        |}
        |""".stripMargin)
    build(dir)
    val models = List("rd_top", "rd_named", "rd_last")
    runOn(dir, "from [[4, 'd']] as t(id, name)\nappend to d.main.rd_src")
    val reason  = "full (rd_src changed, limit has no delta rule)"
    val workEnv = WorkEnv(dir)
    ModelBuildPlan
      .plan(dir, workEnv, models, DBType.Wvlet)
      .dryRunActions(
        WvletBuildOption(workFolder = dir).resolveProfile,
        workEnv,
        fullRefresh = false
      )
      .get("rd_named")
      .map(_.describe) shouldBe Some("incremental")
    val result = build(dir, models)
    actionOf(result, "rd_top") shouldBe Some(reason)
    // Row 4 entered the top 3 and row 1 left it
    actionOf(result, "rd_named") shouldBe Some("incremental (2 changes)")
    actionOf(result, "rd_last") shouldBe Some(reason)
    idsOf(dir, "rd_top") shouldContain "[2, 3, 4]"
    idsOf(dir, "rd_named") shouldContain "[2, 3, 4]"
    idsOf(dir, "rd_last") shouldContain "[4]"
    // The next builds start from the state of the rebuild
    actionOf(build(dir, models), "rd_named") shouldBe Some("no data")
    actionOf(build(dir, models, fullRefresh = true), "rd_named") shouldBe
      Some("full (--full-refresh)")
    idsOf(dir, "rd_named") shouldContain "[2, 3, 4]"
  }

  test("print the incremental action of a join model with --dry-run") {
    val dir = project(joinModels)
    build(dir)
    runOn(dir, "from [[4, 20, 9]] as t(id, customer_id, amount)\nappend to d.main.inc_orders")
    val workEnv = WorkEnv(dir)
    val profile = WvletBuildOption(workFolder = dir).resolveProfile
    val plan    = ModelBuildPlan.plan(dir, workEnv, List("inc_names", "inc_pairs"), DBType.Wvlet)
    plan
      .dryRunActions(profile, workEnv, fullRefresh = false)
      .map((k, v) => k -> v.describe) shouldBe
      Map("inc_names" -> "incremental", "inc_pairs" -> "incremental")
  }

  private val aggregateModels =
    """model agg_sales with { materialized: 'table' } = {
      |  from [[1, 'a', 10], [2, 'b', 20], [3, 'a', 5]] as t(id, kind, amount)
      |}
      |
      |model agg_names with { materialized: 'table' } = {
      |  from [['a', 'apple'], ['b', 'banana'], ['c', 'apple']] as t(kind, name)
      |}
      |
      |model agg_by_kind with { materialized: 'incremental' } = {
      |  from agg_sales
      |  group by kind
      |  agg _.count as n, amount.sum as total, amount.max as top
      |}
      |
      |model agg_mean with { materialized: 'incremental' } = {
      |  from agg_sales
      |  group by kind
      |  agg amount.avg as mean
      |}
      |
      |model agg_many with { materialized: 'incremental' } = {
      |  from agg_sales
      |  group by kind
      |  agg _.count as n
      |  where n > 1
      |}
      |
      |model agg_all with { materialized: 'incremental' } = {
      |  from agg_sales
      |  select count(*) as n, sum(amount) as total
      |}
      |
      |model agg_kinds with { materialized: 'incremental' } = {
      |  from agg_sales
      |  select distinct kind
      |}
      |
      |model agg_named with { materialized: 'incremental' } = {
      |  from agg_sales join agg_names on agg_sales.kind = agg_names.kind
      |  group by agg_names.name
      |  agg amount.sum as total
      |}
      |
      |model agg_big_kinds with { materialized: 'incremental' } = {
      |  from agg_by_kind
      |  where total >= 10
      |  select kind, total
      |}
      |""".stripMargin

  test("merge inserts into aggregates, recompute changed groups, and apply distinct") {
    val dir = project(aggregateModels)
    build(dir)
    val models = List(
      "agg_by_kind",
      "agg_mean",
      "agg_many",
      "agg_all",
      "agg_kinds",
      "agg_named",
      "agg_big_kinds"
    )
    def rows(model: String): String = runOn(dir, s"from d.main.${model}\norder by 1")
    def all: List[String]           = models.map(rows)

    // Inserts update group b and add group c
    runOn(dir, "from [[4, 'b', 7], [5, 'c', 1]] as t(id, kind, amount)\nappend to d.main.agg_sales")
    val appended = build(dir, models)
    actionOf(appended, "agg_by_kind") shouldBe Some("incremental (3 changes)")
    actionOf(appended, "agg_mean") shouldBe Some("incremental (3 changes)")
    actionOf(appended, "agg_many") shouldBe Some("incremental (1 change)")
    actionOf(appended, "agg_all") shouldBe Some("incremental (2 changes)")
    actionOf(appended, "agg_kinds") shouldBe Some("incremental (1 change)")
    actionOf(appended, "agg_named") shouldBe Some("incremental (4 changes)")
    // The aggregate's change passes to the model reading it
    actionOf(appended, "agg_big_kinds") shouldBe Some("incremental (2 changes)")
    rows("agg_by_kind") shouldContain "27"

    // A delete recomputes group a from the current sources
    runOn(dir, "from d.main.agg_sales\nwhere id = 1\ndelete")
    val deleted = build(dir, models)
    actionOf(deleted, "agg_by_kind") shouldBe Some("incremental (2 changes)")
    actionOf(deleted, "agg_many") shouldBe Some("incremental (1 change)")
    // Group a still has a row
    actionOf(deleted, "agg_kinds") shouldBe Some("incremental (0 changes)")

    // A compaction changes no group
    runOn(dir, "call d.rewrite_files('agg_sales')")
    val compacted = build(dir, models)
    models.foreach(m => actionOf(compacted, m) shouldBe Some("incremental (0 changes)"))

    // The same rows as a full rebuild
    val incremental = all
    build(dir, models, fullRefresh = true)
    all shouldBe incremental
  }

  test("print the incremental action of an aggregation with --dry-run") {
    val dir = project(aggregateModels)
    build(dir)
    runOn(dir, "from [[4, 'b', 7]] as t(id, kind, amount)\nappend to d.main.agg_sales")
    val workEnv = WorkEnv(dir)
    val profile = WvletBuildOption(workFolder = dir).resolveProfile
    val plan    = ModelBuildPlan.plan(dir, workEnv, List("agg_by_kind", "agg_kinds"), DBType.Wvlet)
    plan
      .dryRunActions(profile, workEnv, fullRefresh = false)
      .map((k, v) => k -> v.describe) shouldBe
      Map("agg_by_kind" -> "incremental", "agg_kinds" -> "incremental")
  }

  private val keyedModels =
    """type user_key = {
      |  id: int primary key
      |}
      |
      |model key_users with { materialized: 'table' } = {
      |  from [[1, 'a', 10], [2, 'b', 20], [3, 'c', 1]] as t(id, name, score)
      |}
      |
      |model key_scores extends user_key with { materialized: 'incremental' } = {
      |  from key_users
      |  where score > 5
      |  select id, name, score
      |}
      |""".stripMargin

  private def tryBuild(
      dir: String,
      select: List[String],
      runsTests: Boolean = true
  ): FlowExecutionResult =
    val workEnv = WorkEnv(dir)
    val builder = ModelBuilder(WvletBuildOption(workFolder = dir).resolveProfile, workEnv)
    val plan    = ModelBuildPlan.plan(dir, workEnv, select, DBType.Wvlet, runsTests = runsTests)
    try builder.build(plan, fullRefresh = false)
    finally builder.close()

  test("apply the change of a model with an extends key by key") {
    val dir = project(keyedModels)
    build(dir)
    def rows: String = runOn(dir, "from d.main.key_scores\norder by id")

    // A changed row is a delete of its key and an insert
    runOn(dir, "from d.main.key_users\nwhere id = 2\ndelete")
    runOn(
      dir,
      "from [[2, 'b', 25], [4, 'd', 40]] as t(id, name, score)\nappend to d.main.key_users"
    )
    val updated = build(dir, List("key_scores"))
    actionOf(updated, "key_scores") shouldBe Some("incremental (3 changes)")
    rows shouldContain "25"
    rows shouldContain "40"

    val incremental = rows
    build(dir, List("key_scores"), fullRefresh = true)
    rows shouldBe incremental

    // A second row of a key fails the build and keeps the table
    runOn(dir, "from [[1, 'x', 30]] as t(id, name, score)\nappend to d.main.key_users")
    val failed = tryBuild(dir, List("key_scores"))
    failed.hasError shouldBe true
    failed.stageResults.flatMap(_.error).map(_.getMessage).mkString shouldContain
      "inserts key (1) that the table already holds"
    rows shouldBe incremental
  }

  test("apply by key a model whose key is declared as any") {
    val dir = project(keyedModels.replace("id: int primary key", "id: any primary key"))
    build(dir)
    runOn(dir, "from [[1, 'x', 30]] as t(id, name, score)\nappend to d.main.key_users")
    tryBuild(dir, List("key_scores"))
      .stageResults
      .flatMap(_.error)
      .map(_.getMessage)
      .mkString shouldContain "inserts key (1) that the table already holds"
  }

  test("reject a model missing a column its extends declaration has") {
    val dir = project(keyedModels + """
          |model key_broken extends user_key with { materialized: 'incremental' } = {
          |  from key_users
          |  select name
          |}
          |""".stripMargin)
    val e = intercept[WvletLangException](tryBuild(dir, List("key_broken")))
    e.getMessage shouldContain "model key_broken has no column id, which user_key declares"
  }

  test("build a model whose declaration has a struct column") {
    val dir = project(keyedModels + """
          |type located = {
          |  id: int primary key
          |  loc: struct
          |}
          |
          |model key_located extends located with { materialized: 'view' } = {
          |  from key_users
          |  select id, {city: name} as loc
          |}
          |""".stripMargin)
    build(dir)
  }

  private val windowModels =
    """model win_events with { materialized: 'table' } = {
      |  from [[1, '2026-01-01'], [2, '2026-01-05'], [3, '2026-01-09']] as t(id, s)
      |  select id, s::date as d
      |}
      |
      |model win_recent with { materialized: 'incremental' } = {
      |  from win_events
      |  where d > current_date - '3 days':duration
      |  select id, d
      |}
      |
      |model win_counts with { materialized: 'incremental' } = {
      |  from win_events
      |  where d > current_date - '3 days':duration
      |  group by id % 2 as g
      |  agg _.count as n
      |}
      |
      |model win_joined with { materialized: 'incremental' } = {
      |  from win_events
      |  join win_names on win_events.id = win_names.id
      |  where win_events.d > current_date - '3 days':duration
      |  select win_events.id, win_names.name
      |}
      |
      |model win_names with { materialized: 'table' } = {
      |  from [[1, 'a'], [2, 'b'], [3, 'c'], [4, 'd']] as t(id, name)
      |}
      |
      |model win_stamped with { materialized: 'incremental' } = {
      |  from win_events
      |  select id, current_date as built_on
      |}
      |""".stripMargin

  // Epoch microseconds of a day of January 2026 (2026-01-01 is epoch day 20454)
  private def day(d: String): Long = (20453L + d.stripPrefix("2026-01-").toLong) * 86400L * 1000000L

  test("move the time window of a filter on current_date by the rows entering and leaving it") {
    val dir = project(windowModels)
    build(dir, at = Some(day("2026-01-06")))
    def ids: String = idsOf(dir, "win_recent")
    ids shouldContain "[2, 3]"

    // Row 2 leaves the window
    val moved = build(dir, List("win_recent"), at = Some(day("2026-01-08")))
    actionOf(moved, "win_recent") shouldBe Some("incremental (1 change)")
    ids shouldContain "[3]"

    // The same day reads the same window
    val same = build(dir, List("win_recent"), at = Some(day("2026-01-08")))
    actionOf(same, "win_recent") shouldBe Some("no data")

    // A new row before the window and a moved window together
    runOn(
      dir,
      "from [[4, '2026-01-07']] as t(id, s)\nselect id, s::date as d\nappend to d.main.win_events"
    )
    val both = build(dir, List("win_recent"), at = Some(day("2026-01-10")))
    actionOf(both, "win_recent") shouldBe Some("incremental (0 changes)")
    val earlier = build(dir, List("win_recent"), at = Some(day("2026-01-04")))
    // Rows 2 and 4 enter the window again
    actionOf(earlier, "win_recent") shouldBe Some("incremental (2 changes)")
    val incremental = ids
    build(dir, List("win_recent"), fullRefresh = true, at = Some(day("2026-01-04")))
    ids shouldBe incremental
    ids shouldContain "[2, 3, 4]"
  }

  test("move the time window under an aggregation and a join") {
    val dir = project(windowModels)
    build(dir, at = Some(day("2026-01-06")))
    def rows(m: String): String = runOn(dir, s"from d.main.${m}\norder by 1, 2").toString
    val moved = build(dir, List("win_counts", "win_joined"), at = Some(day("2026-01-08")))
    actionOf(moved, "win_counts") shouldBe Some("incremental (1 change)")
    actionOf(moved, "win_joined") shouldBe Some("incremental (1 change)")
    val incremental = (rows("win_counts"), rows("win_joined"))
    build(dir, List("win_counts", "win_joined"), fullRefresh = true, at = Some(day("2026-01-08")))
    (rows("win_counts"), rows("win_joined")) shouldBe incremental
  }

  test("rebuild a model reading current_date outside a filter") {
    val dir = project(windowModels)
    build(dir, at = Some(day("2026-01-06")))
    runOn(
      dir,
      "from [[5, '2026-01-07']] as t(id, s)\nselect id, s::date as d\nappend to d.main.win_events"
    )
    actionOf(build(dir, List("win_stamped"), at = Some(day("2026-01-06"))), "win_stamped") shouldBe
      Some("full (calls current_date outside a filter)")
  }

  private val quotedKeyModels =
    """type quoted_key = {
      |  `user id`: int primary key
      |}
      |
      |model q_sales with { materialized: 'table' } = {
      |  from [[1, 'a', 10], [2, 'b', 20], [3, 'a', 5]] as t(`user id`, `select`, amount)
      |}
      |
      |model q_by_kind with { materialized: 'incremental' } = {
      |  from q_sales
      |  group by `select`
      |  agg amount.sum as total
      |}
      |
      |model q_by_user extends quoted_key with { materialized: 'incremental' } = {
      |  from q_sales
      |  where amount > 1
      |  select `user id`, `select`, amount
      |}
      |""".stripMargin

  test("filter by key columns whose names need quoting") {
    val dir    = project(quotedKeyModels)
    val models = List("q_by_kind", "q_by_user")
    build(dir)
    def rows(m: String): String = runOn(dir, s"from d.main.${m}\norder by 1")

    // A delete recomputes group a and deletes key 1 through the key filters
    runOn(dir, "from d.main.q_sales\nwhere `user id` = 1\ndelete")
    runOn(dir, "from [[4, 'a', 7]] as t(`user id`, `select`, amount)\nappend to d.main.q_sales")
    val changed = build(dir, models)
    actionOf(changed, "q_by_kind") shouldBe Some("incremental (2 changes)")
    actionOf(changed, "q_by_user") shouldBe Some("incremental (2 changes)")
    rows("q_by_kind") shouldContain "12"

    val incremental = models.map(rows)
    build(dir, models, fullRefresh = true)
    models.map(rows) shouldBe incremental
  }

  test("fail a full build whose rows repeat a primary key") {
    val dir = project(keyedModels + """
          |type model_key = {
          |  `model`: string primary key
          |}
          |
          |model key_repeated extends user_key with { materialized: 'incremental' } = {
          |  from [[1, 'a'], [1, 'b']] as t(id, name)
          |}
          |
          |model key_keyword extends model_key with { materialized: 'incremental' } = {
          |  from [['m', 1], ['m', 2]] as t(`model`, n)
          |}
          |
          |model key_grouped extends user_key with { materialized: 'incremental' } = {
          |  from [[1, 'a'], [1, 'b']] as t(id, name)
          |  group by id, name
          |  agg _.count as n
          |}
          |""".stripMargin)
    def errorOf(model: String): String =
      val failed = tryBuild(dir, List(model))
      failed.hasError shouldBe true
      failed.stageResults.flatMap(_.error).map(_.getMessage).mkString
    errorOf("key_repeated") shouldContain "key_repeated has more than one row of key (1) in id"
    errorOf("key_keyword") shouldContain "key_keyword has more than one row of key (m) in model"
    // An aggregation is applied by its group keys, not by the declared key, which a data test checks
    tryBuild(dir, List("key_grouped"), runsTests = false).hasError shouldBe false
    errorOf("key_grouped") shouldContain "first row: id = 1, rows_with_this_value = 2"
  }

end IncrementalBuildTest
