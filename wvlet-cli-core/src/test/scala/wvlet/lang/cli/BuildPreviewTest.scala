package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.analyzer.duckdb.DuckDB
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.runner.BuiltModelState
import wvlet.lang.runner.ModelBuildPlan
import wvlet.lang.runner.ModelBuildPreview
import wvlet.lang.runner.connector.SqlConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.io.IO
import wvlet.uni.test.UniTest

/**
  * `wvlet build --dry-run` against what the build then does, on the wvlet engine and DuckDB
  */
class BuildPreviewTest extends UniTest with IncrementalBuildSupport:

  private val staging =
    """model stg_orders with { materialized: 'table' } = {
      |  from [[1, 10, 'open', 2.5], [2, 10, 'done', 4.0], [3, 11, 'done', 1.0]]
      |    as raw(order_id, customer_id, status, amount)
      |}
      |""".stripMargin

  private val marts =
    """model done_orders with { materialized: 'table' } = {
      |  from stg_orders
      |  where status = 'done'
      |  select order_id, customer_id, amount
      |}
      |
      |model customer_totals with { materialized: 'incremental' } = {
      |  from done_orders
      |  group by customer_id
      |  agg amount.sum as total
      |}
      |""".stripMargin

  private val unrelated =
    "model unrelated with { materialized: 'incremental' } = {\n  from [[1]] as t(id)\n}\n"

  private class Shop(engine: String):
    val isDuckDB: Boolean = engine == "duckdb"
    val dir: String       = IO.createTempDirectory(prefix = "build-preview-test").path
    // Resolved after the models are written: without a .wv file, the storage is a shared cache
    lazy val profile: Profile =
      if engine == "duckdb" then
        Profile(
          name = "local",
          connectors = Seq(
            ConnectorConfig(
              name = "duckdb",
              `type` = "duckdb",
              schema = Some("main"),
              properties = Map("path" -> s"${dir}/shop.duckdb")
            )
          )
        )
      else
        WvletBuildOption(workFolder = dir).resolveProfile

    def write(staging: String, marts: String = marts): Unit =
      IO.writeString(IO.path(dir, "staging.wv"), staging)
      IO.writeString(IO.path(dir, "marts.wv"), marts)
      IO.writeString(IO.path(dir, "unrelated.wv"), unrelated)

    def build(select: String*): Unit = BuildPreviewTest.this.build(
      dir,
      select.toList,
      profile = Some(profile)
    )

    def preview(select: String*): ModelBuildPreview =
      val workEnv = WorkEnv(dir)
      val plan    = ModelBuildPlan.planOn(
        profile,
        dir,
        workEnv,
        select.toList,
        keepsColumnErrors = true
      )
      ModelBuildPreview.of(
        plan,
        profile,
        workEnv,
        plan.dryRunActions(profile, workEnv, fullRefresh = false)
      )

    /** The columns of a built table, as `name type` */
    def columnsOf(table: String): List[String] =
      val columns =
        if engine == "duckdb" then
          val provider = SqlConnectorProvider(profile)
          try
            provider
              .defaultConnector
              .execute(s"select * from ${table} limit 0")(using QueryProgressMonitor.noOp)
              .columns
              .toList
          finally provider.close()
        else
          val session = WvletEngineSession(profile.defaultEngine, dir)
          try session.tableSchema(table).get.columnTypes
          finally session.close()
      columns.map(c => s"${c.name.name} ${c.dataType.typeDescription}")

  end Shop

  /** What the preview says of a model's columns */
  private def changesOf(p: ModelBuildPreview, model: String): List[String] =
    val c = p.get(model).flatMap(_.columns).getOrElse(fail(s"no columns of ${model}: ${p.toText}"))
    c.added.map(a => s"+${a.name.name} ${a.dataType.typeDescription}") ++
      c.removed.map(r => s"-${r.name.name} ${r.dataType.typeDescription}") ++
      c.retyped.map((_, a) => s"~${a.name.name} ${a.dataType.typeDescription}") ++
      Option.when(c.reordered)("order")

  /**
    * The difference between the columns of two builds of a table. The wvlet engine moves a retyped
    * column last, so there the order isn't part of what the preview tells
    */
  private def differenceOf(
      before: List[String],
      after: List[String],
      ordered: Boolean
  ): List[String] =
    def nameOf(c: String) = c.takeWhile(_ != ' ')
    val old               = before.map(nameOf).toSet
    val now               = after.map(nameOf).toSet
    after.filterNot(c => old(nameOf(c))).map("+" + _) ++
      before.filterNot(c => now(nameOf(c))).map("-" + _) ++
      after.filter(c => old(nameOf(c)) && !before.contains(c)).map("~" + _) ++
      Option.when(ordered && before.map(nameOf).filter(now) != after.map(nameOf).filter(old))(
        "order"
      )

  private val models = List("stg_orders", "done_orders", "customer_totals", "unrelated")

  // Previews an edit, builds it, and checks that the columns changed as the preview said
  private def checkEdit(shop: Shop)(edit: => Unit): ModelBuildPreview =
    val before = models.map(m => m -> shop.columnsOf(m)).toMap
    edit
    val p = shop.preview()
    models.foreach(m => (m, shop.columnsOf(m)) shouldBe (m, before(m)))
    shop.build()
    models.foreach(m =>
      (m, changesOf(p, m)) shouldBe (m, differenceOf(before(m), shop.columnsOf(m), shop.isDuckDB))
    )
    // Nothing is left to change
    models.foreach(m => (m, changesOf(shop.preview(), m)) shouldBe (m, Nil))
    p

  private def onEngines(body: Shop => Unit): Unit =
    body(Shop("wvlet"))
    if DuckDB.canExecute then
      body(Shop("duckdb"))

  test("say that models are not built yet, without creating their storage") {
    onEngines { shop =>
      shop.write(staging)
      val p = shop.preview()
      p.models.map(_.state).distinct shouldBe List(BuiltModelState.NotBuilt)
      IO.exists(IO.path(shop.dir, "shop.duckdb")) shouldBe false
      IO.exists(IO.path(WorkEnv(shop.dir).lstoreFolder)) shouldBe false
    }
  }

  test("show an added column") {
    onEngines { shop =>
      shop.write(staging)
      shop.build()
      val p =
        checkEdit(shop) {
          shop.write(staging.replace("\n}", "\n  add amount * 2 as doubled\n}"))
        }
      p.get("stg_orders").map(_.state) shouldBe Some(BuiltModelState.ColumnsChanged)
      changesOf(p, "stg_orders").map(_.takeWhile(_ != ' ')) shouldBe List("+doubled")
      p.get("done_orders").map(_.changedUpstreams) shouldBe Some(List("stg_orders"))
      p.get("customer_totals").map(_.changedUpstreams) shouldBe Some(List("stg_orders"))
      p.get("unrelated").map(_.changedUpstreams) shouldBe Some(Nil)
      // A table model doesn't record its definition: never said to be unchanged
      p.get("done_orders").map(_.state) shouldBe Some(BuiltModelState.Unknown)
      p.toText shouldContain "same columns, downstream of stg_orders"
      p.toText shouldContain "+ doubled"
    }
  }

  test("show a retyped column in the models that read it through others") {
    onEngines { shop =>
      shop.write(staging)
      shop.build()
      val p =
        checkEdit(shop) {
          shop.write(
            staging.replace(
              "\n}",
              "\n  select order_id, customer_id.to_string as customer_id, status, amount\n}"
            )
          )
        }
      changesOf(p, "stg_orders") shouldBe List("~customer_id string")
      changesOf(p, "customer_totals") shouldBe List("~customer_id string")
    }
  }

  test("show another order of columns only where a build gives the table that order") {
    onEngines { shop =>
      shop.write(staging)
      shop.build()
      val p =
        checkEdit(shop) {
          shop.write(
            staging.replace("\n}", "\n  select status, order_id, 1 as one, customer_id, amount\n}")
          )
        }
      val changes = changesOf(p, "stg_orders")
      changes.head shouldContain "+one"
      changes.contains("order") shouldBe shop.isDuckDB
    }
  }

  test("tell a changed definition from an unchanged one when the table records it") {
    val shop = Shop("wvlet")
    shop.write(staging)
    shop.build()
    val p =
      checkEdit(shop) {
        shop.write(
          staging,
          marts.replace("group by customer_id", "where amount > 1\n  group by customer_id")
        )
      }
    p.get("customer_totals").map(_.state) shouldBe Some(BuiltModelState.DefinitionChanged)
    p.get("unrelated").map(_.state) shouldBe Some(BuiltModelState.Unchanged)
    p.toText shouldContain "customer_totals (incremental): definition changed or moved in its file"
    p.toText shouldContain "build: full (definition changed)"
    p.toText shouldContain "unrelated (incremental): definition unchanged"
  }

  test("list every model and test that a renamed column breaks") {
    onEngines { shop =>
      val tests = "\nfrom stg_orders\nwhere status is null\ntest _.size should be 0\n"
      val more  =
        """
          |model open_orders with { materialized: 'table' } = {
          |  from stg_orders
          |  where status = 'open'
          |}
          |""".stripMargin
      shop.write(staging, marts + more + tests)
      shop.build()
      shop.write(staging.replace("\n}", "\n  rename status as state\n}"), marts + more + tests)
      val p = shop.preview()
      changesOf(p, "stg_orders").map(_.takeWhile(_ != ' ')) shouldBe List("+state", "-status")
      p.models.filter(_.errors.nonEmpty).map(_.name).toSet shouldBe
        Set("done_orders", "open_orders")
      p.testErrors.size shouldBe 1
      p.toText shouldContain "Column not found: status"
      p.toText shouldContain "customer_totals (incremental): can't be built, as done_orders fails"

      // The build of the renamed model alone passes, and the preview names what it breaks
      val one = shop.preview("stg_orders")
      one.models.filter(_.selected).map(_.name) shouldBe List("stg_orders")
      one.models.filter(_.errors.nonEmpty).map(_.name).toSet shouldBe
        Set("done_orders", "open_orders")
      one.toText shouldContain "not selected"

      val e = intercept[WvletLangException] {
        ModelBuildPlan.planOn(shop.profile, shop.dir, WorkEnv(shop.dir), Nil)
      }
      e.statusCode shouldBe StatusCode.COLUMN_NOT_FOUND
    }
  }

  test("refuse the column changes that a snapshot's history can't take") {
    onEngines { shop =>
      val history =
        """type order_key = {
          |  order_id: int primary key
          |}
          |
          |model order_history extends order_key with { materialized: 'snapshot' } = {
          |  from stg_orders
          |  select order_id, status
          |}
          |
          |model latest_orders with { materialized: 'table' } = {
          |  from order_history
          |  where valid_to is null
          |}
          |""".stripMargin
      shop.write(staging, marts + history)
      shop.build()
      val same = shop.preview()
      changesOf(same, "order_history") shouldBe Nil
      same.get("order_history").map(_.errors) shouldBe Some(Nil)
      Seq("order_id, status, amount", "order_id", "order_id, 1 as status").foreach { columns =>
        shop.write(staging, marts + history.replace("order_id, status", columns))
        val p = shop.preview()
        p.get("order_history").map(_.errors.size) shouldBe Some(1)
        p.get("latest_orders").map(_.failedUpstreams) shouldBe Some(List("order_history"))
        intercept[Throwable](shop.build())
      }
    }
  }

  test("know no definition of an incremental model that was built as a table since") {
    val shop = Shop("wvlet")
    shop.write(staging)
    shop.build()
    val edited = marts
      .replace("'incremental'", "'table'")
      .replace("group by customer_id", "where amount > 1\n  group by customer_id")
    shop.write(staging, edited)
    shop.build()
    shop.write(staging)
    val p = shop.preview()
    p.get("customer_totals").map(_.state) shouldBe Some(BuiltModelState.Unknown)
    p.get("unrelated").map(_.state) shouldBe Some(BuiltModelState.Unchanged)
  }

  test("name an unselected model that breaks by itself") {
    val shop = Shop("wvlet")
    shop.write(staging)
    shop.build()
    shop.write(staging, marts.replace("where status", "where statuss"))
    val text = shop.preview("stg_orders").toText
    text shouldContain "  done_orders\n    breaks on Column not found: statuss"
  }

  test("compare the columns of every type with the stored ones") {
    onEngines { shop =>
      val typed =
        """model stg_orders with { materialized: 'table' } = {
          |  from [[1, 10, 'done', 4.0]] as raw(order_id, customer_id, status, amount)
          |  add
          |    '2026-01-02'.to_date as d,
          |    '2026-01-02 03:04:05'.to_timestamp as ts,
          |    amount.to_double as dbl,
          |    order_id.to_long as l,
          |    (order_id = 1) as b,
          |    [1, 2] as xs,
          |    null as n
          |}
          |""".stripMargin
      shop.write(typed)
      shop.build()
      changesOf(shop.preview(), "stg_orders") shouldBe Nil
    }
  }

  test("read a model by its relation name, and one inlined between models") {
    onEngines { shop =>
      val passing =
        """model passing = {
          |  from main.stg_orders
          |}
          |
          |model last_one with { materialized: 'table' } = {
          |  from passing as b
          |  join stg_orders as s on b.order_id = s.order_id
          |  select b.*
          |}
          |""".stripMargin
      shop.write(staging, marts + passing)
      shop.build()
      shop.write(staging.replace("\n}", "\n  add 1 as one\n}"), marts + passing)
      changesOf(shop.preview(), "last_one").map(_.takeWhile(_ != ' ')) shouldBe List("+one")
      // Without its upstream in the selection, the model reads the table of the last build
      changesOf(shop.preview("last_one"), "last_one") shouldBe Nil
    }
  }

  test("print the SQL with --sql, and refuse it without --dry-run") {
    val shop = Shop("wvlet")
    shop.write(staging)
    runCli("build", "--dry-run", "-w", shop.dir) shouldNotContain "create"
    runCli("build", "--dry-run", "--sql", "-w", shop.dir) shouldContain "-- stg_orders (table"
    intercept[WvletLangException](runCli("build", "--sql", "-w", shop.dir)).statusCode shouldBe
      StatusCode.INVALID_ARGUMENT
  }

end BuildPreviewTest
