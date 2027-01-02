package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.api.Span
import wvlet.lang.compiler.Name
import wvlet.lang.engine.catalog.lstore.CatalogOp
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.expr.SingleQuoteString
import wvlet.lang.model.plan.RawSQL
import wvlet.lang.compiler.analyzer.duckdb.DuckDB
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.runner.BuiltModelState
import wvlet.lang.runner.ColumnChanges.typeTextOf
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

    def preview(select: String*): ModelBuildPreview = previewOf(select.toList, withRows = false)
    def previewRows(): ModelBuildPreview            = previewOf(Nil, withRows = true)

    private def previewOf(select: List[String], withRows: Boolean): ModelBuildPreview =
      val workEnv = WorkEnv(dir)
      val plan    = ModelBuildPlan.planOn(profile, dir, workEnv, select, keepsColumnErrors = true)
      ModelBuildPreview.of(
        plan,
        profile,
        workEnv,
        plan.dryRunActions(profile, workEnv, fullRefresh = false),
        withRows
      )

    /** The rows of a built table, as text by column */
    def rowsOf(table: String): List[Map[String, String]] =
      val names = columnsOf(table).map(_.takeWhile(_ != ' '))
      val sql   = s"select ${names.map(n => s"cast(${n} as varchar)").mkString(", ")} from ${table}"
      val rows  =
        if isDuckDB then
          val provider = SqlConnectorProvider(profile)
          try provider
              .defaultConnector
              .execute(sql)(using QueryProgressMonitor.noOp)
              .rows
              .map(_.values.map(_.orNull))
          finally provider.close()
        else
          val context = ModelBuildPlan.planOn(profile, dir, WorkEnv(dir), Nil).context
          val session = WvletEngineSession(profile.defaultEngine, dir)
          val query   = RawSQL(SingleQuoteString(sql, Span.NoSpan), Span.NoSpan)
          try session
              .execute(query, Int.MaxValue)(using context)
              .valueRows
              .map(_.map(v => Option(v).map(_.toString).orNull))
          finally session.close()
      rows.map(r => names.zip(r).toMap).toList

    /** The columns of a built table, as `name type` */
    def columnsOf(table: String): List[String] =
      val columns =
        if engine == "duckdb" then
          val provider = SqlConnectorProvider(profile)
          try
            provider
              .defaultConnector
              .execute(s"describe ${table}")(using QueryProgressMonitor.noOp)
              .rows
              .map(_.values.map(_.getOrElse("")))
              .map(r => NamedType(Name.termName(r(0)), DataType.parse(r(1).toLowerCase)))
              .toList
          finally provider.close()
        else
          val session = WvletEngineSession(profile.defaultEngine, dir)
          try session.tableSchema(table).get.columnTypes
          finally session.close()
      columns.map(c => s"${c.name.name} ${typeTextOf(c.dataType)}")

  end Shop

  /** What the preview says of a model's columns */
  private def changesOf(p: ModelBuildPreview, model: String): List[String] =
    val c = p.get(model).flatMap(_.columns).getOrElse(fail(s"no columns of ${model}: ${p.toText}"))
    c.added.map(a => s"+${a.name.name} ${typeTextOf(a.dataType)}") ++
      c.removed.map(r => s"-${r.name.name} ${typeTextOf(r.dataType)}") ++
      c.retyped.map((_, a) => s"~${a.name.name} ${typeTextOf(a.dataType)}") ++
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

  // Previews the rows of an edit, builds it, and checks the counts against the tables' rows
  private def checkRows(shop: Shop, models: List[String])(edit: => Unit): ModelBuildPreview =
    val before = models.map(m => m -> shop.rowsOf(m)).toMap
    edit
    val p = shop.previewRows()
    models.foreach(m => shop.rowsOf(m).toSet shouldBe before(m).toSet)
    shop.build()
    models.foreach { m =>
      val found = p.get(m).flatMap(_.rows).getOrElse(fail(s"no rows of ${m}: ${p.toText}"))
      val after = shop.rowsOf(m)
      val names =
        before(m).headOption.map(_.keySet).getOrElse(Set.empty) intersect
          after.headOption.map(_.keySet).getOrElse(Set.empty)
      val was                           = before(m).map(_.filter((k, _) => names(k)))
      val now                           = after.map(_.filter((k, _) => names(k)))
      val removed                       = was.diff(now)
      val added                         = now.diff(was)
      def keyOf(r: Map[String, String]) = found.key.map(r)
      val changed                       =
        if found.key.isEmpty then
          0
        else
          added.map(keyOf).intersect(removed.map(keyOf)).size
      (m, found.before, found.after, found.added, found.removed, found.changed) shouldBe
        (m, was.size, now.size, added.size - changed, removed.size - changed, changed)
    }
    p

  end checkRows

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
      p.get("stg_orders").map(_.state) shouldBe
        Some(
          if shop.isDuckDB then
            BuiltModelState.ColumnsChanged
          else
            BuiltModelState.DefinitionChanged
        )
      changesOf(p, "stg_orders").map(_.takeWhile(_ != ' ')) shouldBe List("+doubled")
      p.get("done_orders").map(_.changedUpstreams) shouldBe Some(List("stg_orders"))
      p.get("customer_totals").map(_.changedUpstreams) shouldBe Some(List("stg_orders"))
      p.get("unrelated").map(_.changedUpstreams) shouldBe Some(Nil)
      // DuckDB records no definition, so it is never said to be unchanged there
      p.get("done_orders").map(_.state) shouldBe
        Some(
          if shop.isDuckDB then
            BuiltModelState.Unknown
          else
            BuiltModelState.Unchanged
        )
      p.toText shouldContain (
        if shop.isDuckDB then
          "same columns, downstream of stg_orders"
        else
          "definition unchanged, downstream of stg_orders"
      )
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
      shop.write(
        staging.replace("\n}", "\n  select order_id, customer_id, status, 'x' as amount\n}")
      )
      val rows = shop.previewRows().toText
      rows shouldContain "no difference in the compared columns"
      rows shouldContain "not compared, as the type changed: customer_id, amount"
      val dated =
        checkEdit(shop) {
          shop.write(
            staging.replace(
              "\n}",
              "\n  select order_id, customer_id.to_string as customer_id, status, '2026-01-02'.to_date as amount\n}"
            ),
            marts.replace("agg amount.sum as total", "agg amount.max as total")
          )
        }
      changesOf(dated, "done_orders") shouldBe List("~amount date")
      changesOf(dated, "customer_totals") shouldBe List("~total date")
    }
  }

  test("show a change of the time zone, also in a struct and in a snapshot") {
    onEngines { shop =>
      // Another time too, as a build on DuckDB compares the types of changed rows only
      val zoned    = "cast('2026-01-03 03:04:05' as timestamptz)"
      val unzoned  = "cast('2026-01-02 03:04:05' as timestamp)"
      val timed    = staging.replace("\n}", s"\n  add ${unzoned} as at, {t: ${unzoned}} as s\n}")
      val snapshot =
        """type order_key = {
          |  order_id: int primary key
          |}
          |
          |model order_times extends order_key with { materialized: 'snapshot' } = {
          |  from stg_orders
          |  select order_id, at
          |}
          |""".stripMargin
      shop.write(timed, marts + snapshot)
      shop.build()
      changesOf(shop.preview(), "stg_orders") shouldBe Nil
      shop.write(timed.replace(unzoned, zoned), marts + snapshot)
      shop.previewRows().toText shouldContain "not compared, as the type changed: at, s"
      val p      = shop.preview()
      val struct =
        if shop.isDuckDB then
          "struct"
        else
          "record"
      changesOf(p, "stg_orders") shouldBe
        List("~at timestamp with time zone", s"~s ${struct}(t:timestamp with time zone)")
      p.toText shouldContain "~ at: timestamp -> timestamp with time zone"
      p.get("order_times").map(_.errors) shouldBe
        Some(
          List(
            "column at is now timestamp with time zone, but the history has timestamp. Cast it in the model"
          )
        )
      // The engines write the types in their own words
      intercept[Throwable](shop.build()).getMessage.toLowerCase shouldContain "is now timestamp"
    }
  }

  test("tell types apart beside a field of a type that the parser doesn't know") {
    def textOf(time: String) = typeTextOf(DataType.parse(s"struct(e enum('a', 'b'), t ${time})"))
    textOf("timestamp with time zone") shouldContain "t:timestamp with time zone"
    textOf("timestamp") shouldNotContain "time zone"
    typeTextOf(DataType.parse("integer[3]")) shouldNotBe typeTextOf(DataType.parse("integer[]"))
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
    p.toText shouldContain "customer_totals (incremental): definition changed"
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
      shop.previewRows().toText shouldContain "rows: not compared, as its table is a history"
      val before = shop.rowsOf("order_history")
      Seq(
        "order_id, status, amount" -> "has no column amount",
        "order_id"                 -> "status",
        "order_id, 1 as status"    -> "column status is now int"
      ).foreach { (columns, reason) =>
        shop.write(staging, marts + history.replace("order_id, status", columns))
        val p     = shop.preview()
        val error =
          p.get("order_history").get.errors match
            case List(e) =>
              e
            case other =>
              fail(s"expected one error: ${other}")
        error shouldContain reason
        p.get("latest_orders").map(_.failedUpstreams) shouldBe Some(List("order_history"))
        // The build stops too, before it changes the history. DuckDB finds another type by itself
        val failure = intercept[Throwable](shop.build()).getMessage
        if !(shop.isDuckDB && failure.contains("Cannot mix values of type")) then
          failure shouldContain error
        shop.rowsOf("order_history") shouldBe before
      }
    }
  }

  test("tell which table and snapshot models changed, but not those that only moved") {
    val history =
      """
      |type order_key = {
      |  order_id: int primary key
      |}
      |
      |model order_history extends order_key with { materialized: 'snapshot' } = {
      |  from stg_orders
      |  select order_id, status
      |}
      |""".stripMargin
    val shop = Shop("wvlet")
    shop.write(staging, marts + history)
    shop.build()
    val states                        = models :+ "order_history"
    def changed(p: ModelBuildPreview) = states.filter(m =>
      val state = p.get(m).map(_.state)
      List(Some(BuiltModelState.Unchanged), Some(BuiltModelState.DefinitionChanged)) shouldContain
        state
      state.contains(BuiltModelState.DefinitionChanged)
    )
    changed(shop.preview()) shouldBe Nil
    // Other lines and spaces
    shop.write("-- a comment\n\n" + staging, "\n\n" + (marts + history).replace("where", "  where"))
    changed(shop.preview()) shouldBe Nil
    // A filter, which the columns don't show
    shop.write(
      staging,
      marts.replace("status = 'done'", "status = 'open'") +
        history.replace("from stg_orders", "from stg_orders\n  where order_id < 3")
    )
    changed(shop.preview()) shouldBe List("done_orders", "order_history")
    shop.preview().toText shouldContain "done_orders (table): definition changed"
    shop.build()
    changed(shop.preview()) shouldBe Nil
  }

  test("know no definition of a table that something else wrote") {
    val shop = Shop("wvlet")
    shop.write(staging)
    shop.build()
    def stateOf(m: String) = shop.preview().get(m).map(_.state)
    stateOf("done_orders") shouldBe Some(BuiltModelState.Unchanged)
    runOn(
      shop.dir,
      "from [[9, 9, 1.0]] as t(order_id, customer_id, amount)\nappend to d.main.done_orders"
    )
    stateOf("done_orders") shouldBe Some(BuiltModelState.Unknown)
    shop.preview().toText shouldContain "The same columns don't mean the same query"
    stateOf("stg_orders") shouldBe Some(BuiltModelState.Unchanged)
    val withForeignRow = LogWarehouse.openOrCreate(s"${shop.dir}/target/lstore/main").head
    shop.build()
    stateOf("done_orders") shouldBe Some(BuiltModelState.Unchanged)
    // The properties come back with the foreign row
    runOn(shop.dir, s"restore table d.main.done_orders at version ${withForeignRow}")
    stateOf("done_orders") shouldBe Some(BuiltModelState.Unknown)
    runOn(
      shop.dir,
      "drop table d.main.done_orders\n" + "create table d.main.done_orders clone d.main.stg_orders"
    )
    stateOf("done_orders").exists(_ == BuiltModelState.Unchanged) shouldBe false
    shop.build()
    // The table's own version tells it, also when nothing of the log is left
    val catalog = LogWarehouse.openOrCreate(s"${shop.dir}/target/lstore/main")
    catalog.commit(Seq(CatalogOp.SetHorizon(catalog.head)))
    stateOf("done_orders") shouldBe Some(BuiltModelState.Unchanged)
    runOn(
      shop.dir,
      "from [[9, 9, 1.0]] as t(order_id, customer_id, amount)\nappend to d.main.done_orders"
    )
    catalog.commit(Seq(CatalogOp.SetHorizon(catalog.head)))
    stateOf("done_orders") shouldBe Some(BuiltModelState.Unknown)
  }

  test("know the definition of an incremental model that was built as a table since") {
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
    p.get("customer_totals").map(_.state) shouldBe Some(BuiltModelState.DefinitionChanged)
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

  private val keyed =
    """type order_key = {
      |  order_id: int primary key
      |}
      |
      |model stg_orders extends order_key with { materialized: 'table' } = {
      |  from [[1, 10, 'open', 2.5], [2, 10, 'done', 4.0], [3, 11, 'done', 1.0], [4, null, 'done', 1.0]]
      |    as raw(order_id, customer_id, status, amount)
      |}
      |""".stripMargin

  private val rowModels = List("stg_orders", "done_orders", "customer_totals")

  test("count the rows that a changed filter adds, removes, and changes") {
    onEngines { shop =>
      shop.write(keyed)
      shop.build()
      val p =
        checkRows(shop, rowModels) {
          shop.write(keyed, marts.replace("status = 'done'", "order_id < 3"))
        }
      p.get("stg_orders").flatMap(_.rows).map(_.isEmpty) shouldBe Some(true)
      p.get("done_orders").flatMap(_.rows).map(r => (r.added, r.removed)) shouldBe Some((1L, 2L))
      p.toText shouldContain "rows: 3 -> 2: 1 added, 2 removed"
      p.toText shouldContain "- order_id = 4, customer_id = null, amount = 1.0"
      p.toText shouldContain "read stg_orders"
      p.toText shouldNotContain "the same columns don't mean the same query"
    }
  }

  test("count the rows of a model that reads a changed one in a subquery") {
    val listed =
      """model done_orders with { materialized: 'table' } = {
        |  from [[1, 10, 2.5], [2, 10, 4.0], [3, 11, 1.0]] as t(order_id, customer_id, amount)
        |  where order_id in (from stg_orders where status = 'done' select order_id)
        |}
        |""".stripMargin + marts.substring(marts.indexOf("model customer_totals"))
    onEngines { shop =>
      shop.write(staging, listed)
      shop.build()
      val p =
        checkRows(shop, rowModels) {
          shop.write(staging.replace("[2, 10, 'done', 4.0]", "[2, 10, 'open', 4.0]"), listed)
        }
      p.get("done_orders").flatMap(_.rows).map(r => (r.added, r.removed)) shouldBe Some((0L, 1L))
    }
  }

  test("match rows by the model's key, with the old and new values of changed ones") {
    onEngines { shop =>
      shop.write(keyed)
      shop.build()
      val p =
        checkRows(shop, rowModels) {
          shop.write(
            keyed
              .replace("[2, 10, 'done', 4.0]", "[2, 10, 'open', 4.0]")
              .replace("[3, 11, 'done', 1.0]", "[5, 11, 'done', 1.0]")
          )
        }
      p.get("stg_orders").flatMap(_.rows).map(r => (r.added, r.removed, r.changed)) shouldBe
        Some((1L, 1L, 1L))
      p.toText shouldContain "~ order_id = 2: status done -> open"
      p.toText shouldContain "+ order_id = 5, customer_id = 11"
      p.toText shouldContain "- order_id = 3, customer_id = 11"
      p.toText shouldContain "compared by order_id"
    }
  }

  test("compare rows in the columns that both have") {
    onEngines { shop =>
      shop.write(keyed)
      shop.build()
      val p =
        checkRows(shop, rowModels) {
          shop.write(
            keyed.replace("status, amount)\n", "status, amount)\n  add amount * 2 as doubled\n")
          )
        }
      p.models.flatMap(_.rows).forall(_.isEmpty) shouldBe true
      p.toText shouldContain "rows: 4 -> 4: no difference"
    }
  }

  test("count repeated rows, and rows of an empty table") {
    onEngines { shop =>
      val repeated =
        "model stg_orders with { materialized: 'table' } = {\n  from [[1, 'a'], [1, 'a'], [2, null]] as t(id, name)\n}\n"
      shop.write(repeated, "")
      shop.build()
      val p =
        checkRows(shop, List("stg_orders")) {
          shop.write(repeated.replace("[1, 'a'], [1, 'a']", "[1, 'a'], [2, null], [2, null]"), "")
        }
      p.toText shouldContain "+ id = 2, name = null (2 times)"
      shop.write(repeated.replace("\n}", "\n  where id > 5\n}"), "")
      shop.previewRows().get("stg_orders").flatMap(_.rows).map(r => (r.after, r.removed)) shouldBe
        Some((0L, 4L))
      shop.build()
      shop.write(repeated, "")
      shop.previewRows().get("stg_orders").flatMap(_.rows).map(r => (r.before, r.added)) shouldBe
        Some((0L, 3L))
    }
  }

  test("say why rows can't be compared, and that a query's rows vary") {
    onEngines { shop =>
      shop.write(keyed, "")
      shop.build()
      shop.write(
        keyed.replace(
          "status, amount)\n",
          "status, amount)\n  select order_id.to_string as order_id, status\n"
        ),
        ""
      )
      shop.previewRows().toText shouldContain "rows: can't be compared: the key order_id"
      shop.write(
        keyed.replace("status, amount)\n", "status, amount)\n  where order_id > random() - 1\n"),
        ""
      )
      shop.previewRows().toText shouldContain "so its rows can differ at every run"
    }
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
      val rows = shop.previewRows()
      rows.get("stg_orders").flatMap(_.rows).map(_.isEmpty) shouldBe Some(true)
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
    Seq("--sql", "--rows").foreach(o =>
      intercept[WvletLangException](runCli("build", o, "-w", shop.dir)).statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
    )
  }

end BuildPreviewTest
