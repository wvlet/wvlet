package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.analyzer.duckdb.DuckDB
import wvlet.lang.compiler.connector.QueryResult
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.runner.FlowExecutionResult
import wvlet.lang.runner.ModelBuildPlan
import wvlet.lang.runner.ModelBuilder
import wvlet.lang.runner.connector.SqlConnectorProvider
import wvlet.uni.io.IO
import wvlet.uni.test.UniTest

/**
  * A build types the source tables and files that its models read, on the wvlet engine and DuckDB
  */
class BuildSourceTypesTest extends UniTest with IncrementalBuildSupport:

  private val rawTables =
    """from [[1, 'A@X.COM', 'JP'], [2, 'B@X.COM', 'US']] as t(id, email, country)
      |save to raw_customers
      |
      |from [[10, 1], [11, 2]] as t(id, customer_id)
      |save to raw_orders
      |""".stripMargin

  private val stagingModels =
    """model stg_customers with { materialized: 'view' } = {
      |  from raw_customers
      |  select id as customer_id, email.lower as email, country
      |}
      |
      |model stg_orders with { materialized: 'view' } = {
      |  from raw_orders
      |  select id as order_id, customer_id
      |}
      |""".stripMargin

  private val joinModel =
    """model orders_by_customer with { materialized: 'table' } = {
      |  from stg_orders
      |  left join stg_customers on stg_orders.customer_id = stg_customers.customer_id
      |  select stg_orders.order_id, stg_customers.email
      |}
      |""".stripMargin

  private def folder(files: (String, String)*): String =
    val dir = IO.createTempDirectory(prefix = "build-source-types-test")
    files.foreach((name, text) => IO.writeString(dir.resolve(name), text))
    dir.path

  /** A project whose L-Store database holds the raw tables */
  private def withRawTables(files: (String, String)*): String =
    val dir     = folder(files*)
    val profile = WvletBuildOption(workFolder = dir).resolveProfile
    val lstore  = profile.defaultEngine.properties("lstoreSchemas")
    IO.createDirectoryIfNotExists(IO.path(lstore.toString))
    runCli(
      "run",
      s"create database '${lstore}/main' as d\n${rawTables.replace("to raw", "to d.main.raw")}"
    )
    dir

  private def missingColumn(body: => Any): String =
    val e = intercept[WvletLangException](body)
    e.statusCode shouldBe StatusCode.COLUMN_NOT_FOUND
    e.getMessage

  private def duckDBProfile(dir: String): Profile = Profile(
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

  private def onDuckDB(profile: Profile, sql: String): QueryResult =
    val provider = SqlConnectorProvider(profile)
    try provider.defaultConnector.execute(sql)(using QueryProgressMonitor.noOp)
    finally provider.close()

  private def buildOnDuckDB(dir: String, profile: Profile): FlowExecutionResult =
    val workEnv = WorkEnv(dir)
    val builder = ModelBuilder(profile, workEnv)
    try builder.build(ModelBuildPlan.planOn(profile, dir, workEnv, Nil))
    finally builder.close()

  test("call methods on the columns of an L-Store table in every kind of model") {
    val dir = withRawTables("models.wv" -> """model eph = {
          |  from raw_customers
          |  select id, email.lower as email
          |}
          |
          |model as_table with { materialized: 'table' } = {
          |  from eph
          |  select id, email.upper as email
          |}
          |
          |model as_incremental with { materialized: 'incremental' } = {
          |  from raw_customers
          |  select id, email.lower as email
          |}
          |""".stripMargin)
    build(dir)
    runOn(dir, "from d.as_incremental where id = 1 select email") shouldContain "a@x.com"
    build(dir, select = List("as_incremental")).stageResults.flatMap(_.action) shouldBe
      List("no data")
  }

  test("join view and persisted models qualified by their names") {
    val dir = withRawTables(
      "staging.wv" -> stagingModels,
      "marts.wv"   -> s"""${joinModel}
           |model customers with { materialized: 'incremental', alias: 'dim_customers' } = {
           |  from stg_customers
           |}
           |
           |model order_countries with { materialized: 'incremental' } = {
           |  from stg_orders
           |  join customers on stg_orders.customer_id = customers.customer_id
           |  select stg_orders.order_id, customers.country
           |}
           |""".stripMargin
    )
    build(dir)
    runOn(dir, "from d.orders_by_customer where order_id = 11 select email") shouldContain "b@x.com"
    runOn(dir, "from d.order_countries where order_id = 11 select country") shouldContain "US"
  }

  test("join a model with itself by its name and an alias") {
    val dir = withRawTables("models.wv" -> s"""${stagingModels}
           |model pairs with { materialized: 'table' } = {
           |  from stg_orders
           |  join stg_orders as o on stg_orders.customer_id = o.customer_id
           |  select stg_orders.order_id, o.customer_id
           |}
           |""".stripMargin)
    build(dir)
    runOn(dir, "from d.pairs where order_id = 11 select customer_id") shouldContain "2"
  }

  test("fail before building when a model reads a column its source doesn't have") {
    val dir = withRawTables(
      "models.wv" -> """model fine with { materialized: 'table' } = {
          |  from raw_customers
          |}
          |
          |model stg with { materialized: 'view' } = {
          |  from raw_customers
          |  select id, emial
          |}
          |""".stripMargin,
      // Another file, so that the view is typed from the file that reads it, before its own
      "a.wv" -> """model misspelled with { materialized: 'table' } = {
          |  from stg
          |  select id
          |}
          |""".stripMargin
    )
    val message = missingColumn(build(dir))
    message shouldContain "model stg"
    message shouldContain "emial"
    message shouldContain "available: id, email, country"
    missingColumn(runCli("build", "--dry-run", "-w", dir)) shouldContain "emial"
    runOn(dir, "show tables in d") shouldNotContain "fine"
    // A selection that doesn't read the column builds
    build(dir, select = List("fine"))
    runOn(dir, "show tables in d") shouldContain "fine"
  }

  test("fail before building when a model misspells the column of a file") {
    val dir = folder(
      "c.csv"     -> "id,email\n1,A@X.COM\n",
      "models.wv" ->
        "model m with { materialized: 'table' } = {\n  from 'c.csv' select id, emial\n}\n"
    )
    missingColumn(build(dir)) shouldContain "emial"
  }

  test("read the new columns of a relation that the same build writes") {
    def models(columns: String) =
      s"""model src with { materialized: 'table', schema: 'marts' } = {
         |  from [[1, 'zz']] as t(id, name)
         |  select ${columns}
         |}
         |
         |model reader with { materialized: 'table' } = {
         |  from marts.src
         |  select ${columns}
         |}
         |""".stripMargin
    val dir = folder("models.wv" -> models("id"))
    build(dir)
    // The last build's table has no column `name`
    IO.writeString(IO.path(dir, "models.wv"), models("id, name"))
    build(dir)
    runOn(dir, "from d.reader select name") shouldContain "zz"
  }

  test("not create storage for a dry run") {
    val dir = folder(
      "models.wv" -> "model m with { materialized: 'table' } = {\n  from [[1]] as t(id)\n}\n"
    )
    runCli("build", "--dry-run", "-w", dir)
    IO.exists(IO.path(WorkEnv(dir).lstoreFolder)) shouldBe false
    for storage <- List("lstore", "warehouse", "lstoreSchemas") do
      val profile = Profile(
        name = "local",
        connectors = Seq(
          ConnectorConfig(name = "wvlet", `type` = "wvlet", properties = Map(storage -> storage))
        )
      )
      ModelBuildPlan.planOn(profile, dir, WorkEnv(dir), Nil).selected.map(_.name) shouldBe List("m")
      IO.exists(IO.path(dir, storage)) shouldBe false
  }

  test("type the tables of a DuckDB file and the files that models read") {
    if !DuckDB.canExecute then
      ignore("DuckDB is not available")
    val dir     = folder("staging.wv" -> stagingModels, "marts.wv" -> joinModel)
    val profile = duckDBProfile(dir)
    onDuckDB(
      profile,
      "create table raw_customers as select 1 as id, 'A@X.COM' as email, 'JP' as country"
    )
    onDuckDB(profile, "create table raw_orders as select 10 as id, 1 as customer_id")
    IO.writeString(IO.path(dir, "c.csv"), "id,email\n1,C@X.COM\n")
    IO.writeString(
      IO.path(dir, "files.wv"),
      "model from_file with { materialized: 'table' } = {\n  from 'c.csv' select email.lower as email\n}\n"
    )
    buildOnDuckDB(dir, profile).hasError shouldBe false
    onDuckDB(profile, "select email from orders_by_customer").rows.head.values shouldBe
      Seq(Some("a@x.com"))
    onDuckDB(profile, "select email from from_file").rows.head.values shouldBe Seq(Some("c@x.com"))

    IO.writeString(
      IO.path(dir, "files.wv"),
      "model bad with { materialized: 'table' } = {\n  from raw_customers select emial\n}\n"
    )
    missingColumn(buildOnDuckDB(dir, profile)) shouldContain "emial"
  }

  private val misspelledReceivers = List(
    "select id, emial.lower as e",
    "select id, emial.lower() as e",
    "select id, emial.trim.lower as e",
    "select id, lower(emial.trim) as e",
    "select id, emial.substring(1, 2) as e",
    "where emial.lower = 'x'",
    "add emial.lower as e",
    "group by emial.lower as e",
    "agg emial.lower.max as e",
    "order by emial.lower"
  )

  /** A model of the operator, which is inlined into the one that is built */
  private def misspelledModels(op: String): String =
    s"""model inlined = {
       |  from raw_customers
       |  ${op}
       |}
       |
       |model built with { materialized: 'table' } = {
       |  from inlined
       |}
       |""".stripMargin

  private def checkMisspelled(op: String, body: => Any): Unit =
    val expected = "model inlined: Column not found: emial (available: id, email, country)"
    val message  =
      try
        body
        "no error"
      catch
        case e: WvletLangException =>
          e.getMessage
    (op, message.contains(expected), message) shouldBe (op, true, message)

  test("fail before building when a model calls a method on a misspelled column") {
    // The database is in the folder only when it has a source file
    val dir = withRawTables("models.wv" -> "")
    misspelledReceivers.foreach { op =>
      IO.writeString(IO.path(dir, "models.wv"), misspelledModels(op))
      checkMisspelled(op, runCli("build", "--dry-run", "-w", dir))
    }
    missingColumn(build(dir)) shouldContain "emial"
    runOn(dir, "show tables in d") shouldNotContain "built"
  }

  test("fail before building on DuckDB when a model calls a method on a misspelled column") {
    if !DuckDB.canExecute then
      ignore("DuckDB is not available")
    val dir     = folder()
    val profile = duckDBProfile(dir)
    onDuckDB(
      profile,
      "create table raw_customers as select 1 as id, 'A@X.COM' as email, 'JP' as country"
    )
    misspelledReceivers.foreach { op =>
      IO.writeString(IO.path(dir, "models.wv"), misspelledModels(op))
      checkMisspelled(op, ModelBuildPlan.planOn(profile, dir, WorkEnv(dir), Nil))
    }
  }

end BuildSourceTypesTest
