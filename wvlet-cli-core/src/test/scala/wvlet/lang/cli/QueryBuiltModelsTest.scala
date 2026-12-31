package wvlet.lang.cli

import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.analyzer.duckdb.DuckDB
import wvlet.lang.engine.catalog.lstore.CatalogOp
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.lstore.CommitResult
import wvlet.lang.runner.ModelBuildPlan
import wvlet.lang.runner.ModelBuilder
import wvlet.lang.runner.PlanScriptRunner
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.uni.io.IO
import wvlet.uni.test.UniTest

/**
  * `wvlet run` and the REPL after `wvlet build`, on the JVM, Node.js, and Native. A model reads a
  * file that changes after the build, so the rows tell whether its table or its query was read
  */
class QueryBuiltModelsTest extends UniTest:

  private case class Output(out: String, err: String):
    def rows: List[String] = out.linesIterator.drop(1).toList

  private class Project(val dir: String, files: (String, String)*):
    def this(files: (String, String)*) = this(
      IO.createTempDirectory(prefix = "query-built-models").path,
      files*
    )

    files.foreach(write)

    def write(name: String, text: String): Unit =
      val path = IO.path(s"${dir}/${name}")
      path.parent.foreach(IO.createDirectoryIfNotExists)
      IO.writeString(path, text)

    /** Saves a file so that its time is later than that of the build before it */
    def edit(name: String, text: String): Unit =
      val builtAt = System.currentTimeMillis()
      val path    = s"${dir}/${name}"
      while
        write(name, text)
        IO.info(IO.path(path)).lastModified.forall(_.toEpochMilli <= builtAt)
      do
        (
      )

    def build(args: String*): Output = cli("build" +: args*)

    def run(args: String*): Output = cli(("run" +: args) :+ "--format" :+ "csv"*)

    /** The result box of a query in the REPL, and what it tells on stderr */
    def repl(query: String): (String, String) =
      val runner = PlanScriptRunner(
        WorkEnv(dir),
        WvletREPLOption(workFolder = dir).resolveProjectProfile,
        interactive = false,
        readsBuiltModels = true
      )
      given QueryProgressMonitor = QueryProgressMonitor.noOp
      val err                    = java.io.ByteArrayOutputStream()
      try
        val r =
          Console.withErr(err)(runner.runStatement(QueryRequest(query = query, isDebugRun = true)))
        (r.toPrettyBox(), err.toString)
      finally
        runner.close()

    private def cli(args: String*): Output =
      val out = java.io.ByteArrayOutputStream()
      val err = java.io.ByteArrayOutputStream()
      Console.withOut(out)(
        Console.withErr(err)(WvletCli.launcher.execute((args ++ Seq("-w", dir)).toArray))
      )
      Output(out.toString, err.toString)

  end Project

  private def orders(select: String = ""): String =
    s"""model orders with { materialized: 'table' } = {
       |  from 'orders.csv'
       |  ${select}
       |}
       |""".stripMargin

  private val totals =
    """model totals with { materialized: 'table' } = {
      |  from orders
      |  group by customer
      |  agg amount.sum as total
      |  order by customer
      |}
      |""".stripMargin

  private def shop(): Project = Project(
    "orders.csv" -> "customer,amount\na,1\na,2\nb,3\n",
    "orders.wv"  -> orders(),
    "totals.wv"  -> totals
  )

  // The rows of a printed table with two columns, without its header
  private def rowsIn(box: String): List[String] =
    box
      .linesIterator
      .map(_.split("[^\\w]+").filter(_.nonEmpty).mkString(","))
      .filter(_.matches("[a-z],\\d+"))
      .toList

  test("read the built table, and tell so on stderr only") {
    val p = shop()
    p.build()
    p.write("orders.csv", "customer,amount\nc,9\n")
    val r = p.run("from totals")
    r.rows shouldBe List("a,3", "b,3")
    r.err shouldContain "Read built table totals (built "
    r.err.linesIterator.size shouldBe 1

    val inline = p.run("from totals", "--inline")
    inline.rows shouldBe List("c,9")
    inline.err shouldBe ""
  }

  test("run a model that isn't built from its definition, over built models") {
    val p = shop()
    p.build("-s", "orders")
    p.write("orders.csv", "customer,amount\nc,9\n")
    val r = p.run("from totals")
    r.rows shouldBe List("a,3", "b,3")
    r.err shouldContain "Read built table orders"
    r.err.contains("totals") shouldBe false
  }

  test("run every model from its definition before the first build") {
    val p = shop()
    val r = p.run("from totals")
    r.rows shouldBe List("a,3", "b,3")
    r.err shouldBe ""
    IO.exists(IO.path(s"${p.dir}/target/lstore")) shouldBe false
  }

  test("run an edited model from its definition, over the built tables of its upstreams") {
    val p = shop()
    p.build()
    p.write("orders.csv", "customer,amount\nc,9\n")
    p.edit("totals.wv", totals.replace("amount.sum as total", "(amount * 10).sum as total"))
    val r = p.run("from totals")
    r.rows shouldBe List("a,30", "b,30")
    r.err shouldContain "Read built table orders"
    r.err shouldContain "Ran totals from the definition changed since the build"

    p.build()
    p.run("from totals").rows shouldBe List("c,90")
  }

  test("tell which upstream model changed since the build of a table") {
    val p = shop()
    p.build()
    p.edit("orders.wv", orders("where amount > 2"))
    val r = p.run("from totals")
    r.rows shouldBe List("a,3", "b,3")
    r.err shouldContain "before orders changed"
  }

  test("run a model from its definition when a function or an inlined model it may use changed") {
    val p = Project(
      "orders.csv" -> "customer,amount\na,1\n",
      "orders.wv"  -> "model orders = {\n  from 'orders.csv'\n}\n",
      "totals.wv"  -> totals
    )
    p.build()
    p.run("from totals").err shouldContain "Read built table totals"
    p.edit("orders.wv", "model orders = {\n  from 'orders.csv'\n  add 1 as one\n}\n")
    p.run("from totals").err shouldContain "Ran totals"
    p.build()
    p.run("from totals").err shouldContain "Read built table totals"
    // No model uses this function
    p.edit("defs.wv", "def twice(x: int): int = x * 2\n")
    p.run("from totals").err shouldContain "Read built table totals"
    p.edit("totals.wv", totals.replace("amount.sum as total", "twice(amount).sum as total"))
    p.build()
    p.run("from totals").err shouldContain "Read built table totals"
    p.edit("defs.wv", "def twice(x: int): int = x + x\n")
    p.run("from totals").err shouldContain "Ran totals"
  }

  test("keep reading an upstream table when only the file of its reader changed") {
    val p = shop()
    // A key is a type, which other files may use too
    val keyed =
      "type customer_key = { customer: string primary key }\n" +
        totals.replace("model totals", "model totals extends customer_key")
    p.write("totals.wv", keyed)
    p.build()
    p.edit("totals.wv", keyed.replace("amount.sum as total", "(amount * 10).sum as total"))
    val r = p.run("from totals")
    r.rows shouldBe List("a,30", "b,30")
    r.err shouldContain "Read built table orders"
    r.err shouldContain "Ran totals from the definition"
  }

  test("find source tables as the build does, also when a query imports their database itself") {
    val p = shop()
    p.write(
      "raw_orders.wv",
      "model raw_orders with { materialized: 'table', schema: 'raw' } = {\n  from 'orders.csv'\n}\n"
    )
    p.build()
    IO.deleteIfExists(IO.path(s"${p.dir}/raw_orders.wv"))
    p.write("big.wv", "model big = {\n  from raw.raw_orders\n  where amount > 2\n}\n")
    p.run("from big").rows shouldBe List("b,3")
    p.run("import 'target/lstore/raw' as raw; from big").rows shouldBe List("b,3")
    p.run("import 'target/lstore/raw' as raw; from raw.raw_orders where amount = 1").rows shouldBe
      List("a,1")
  }

  test("read a built table whose query needs the types of its source table") {
    val p = shop()
    p.write(
      "raw_orders.wv",
      "model raw_orders with { materialized: 'table', schema: 'raw' } = {\n  from 'orders.csv'\n}\n"
    )
    p.build()
    IO.deleteIfExists(IO.path(s"${p.dir}/raw_orders.wv"))
    p.write(
      "names.wv",
      """model names with { materialized: 'view' } = {
        |  from raw.raw_orders
        |  select customer.upper as name, amount
        |}
        |""".stripMargin
    )
    for kind <- List("table", "incremental") do
      p.write(
        s"${kind}_names.wv",
        s"model ${kind}_names with { materialized: '${kind}' } = {\n  from names\n  select name.lower as name\n}\n"
      )
    p.build()
    for kind <- List("table", "incremental") do
      val r = p.run(s"from ${kind}_names")
      r.rows shouldBe List("a", "a", "b")
      r.err shouldContain s"Read built table ${kind}_names (built "
      r.err.contains("Ran ") shouldBe false
  }

  test("read the built table of a model that reads another model's table by its schema") {
    val p = shop()
    p.write("orders.wv", orders().replace("'table'", "'table', schema: 'marts'"))
    val labels =
      """model labels with { materialized: 'table' } = {
        |  from marts.orders
        |  add amount::string + customer as label
        |  select label
        |}
        |""".stripMargin
    p.write("labels.wv", labels)
    p.build()
    val r = p.run("from labels")
    r.rows shouldBe List("1a", "2a", "3b")
    r.err shouldContain "Read built table labels (built "
    p.run("from marts.orders where amount > 2").rows shouldBe List("b,3")
    p.run("from marts.orders select amount::string + customer as label").rows shouldBe
      List("1a", "2a", "3b")
    val (box, err) = p.repl("from labels")
    box shouldContain "3b"
    err shouldContain "Read built table labels (built "
    err.contains("Ran ") shouldBe false
    p.repl("from marts.orders select amount::string + customer as label")._1 shouldContain "3b"

    p.edit("labels.wv", labels.replace("select label", "select label.upper as label"))
    p.repl("from labels")._2 shouldContain "Ran labels from the definition changed"
  }

  test("read built tables in joins, subqueries, and views") {
    val p = shop()
    p.write(
      "big.wv",
      "model big with { materialized: 'view' } = {\n  from totals\n  where total > 2\n}\n"
    )
    p.build()
    p.write("orders.csv", "customer,amount\nc,9\n")
    p.run("from big").rows shouldBe List("a,3", "b,3")
    p.run("from totals as x join totals as y on x.customer = y.customer select x.customer, y.total")
      .rows
      .sorted shouldBe List("a,3", "b,3")
    p.run("from [['a'], ['c']] as t(c) where c in (from totals select customer)").rows shouldBe
      List("a")
  }

  test("read a model's table in the schema and by the alias it was built with") {
    val p = Project(
      "wvlet.json"       -> """{"target": {"schema": "dev"}}""",
      "orders.csv"       -> "customer,amount\na,1\n",
      "models/orders.wv" -> orders().replace("'table'", "'table', schema: 'marts', alias: 'fct'"),
      "models/totals.wv" -> totals
    )
    p.build()
    p.write("orders.csv", "customer,amount\nc,9\n")
    p.run("from orders").rows shouldBe List("a,1")
    p.run("from marts.fct").rows shouldBe List("a,1")
    p.run("from totals").rows shouldBe List("a,1")
    p.run("from dev.totals").rows shouldBe List("a,1")
  }

  test("read an incremental model that a build left as it was, though its file is newer") {
    val p = shop()
    // An incremental model follows tables, so that the second build has nothing to do
    val model = totals.replace("'table'", "'incremental'")
    p.write("totals.wv", model)
    p.build()
    p.edit("totals.wv", model)
    p.run("from totals").err shouldContain "Read built table totals"
    p.edit("totals.wv", model.replace("amount.sum as total", "(amount * 10).sum as total"))
    p.run("from totals").rows shouldBe List("a,30", "b,30")

    // The table of a reader is there, whatever became of the model it reads
    p.write("top.wv", "model top with { materialized: 'table' } = {\n  from totals\n  limit 1\n}\n")
    p.build()
    p.edit("totals.wv", model.replace("amount.sum", "no_such_column.sum"))
    val r = p.run("from top")
    r.rows shouldBe List("a,30")
    r.err shouldContain "before totals changed"
  }

  test("tell that the definition of a table is unknown when something else wrote it") {
    val p = shop()
    p.build()
    p.run("from totals").err.contains("unknown") shouldBe false
    p.run(
      "import 'target/lstore/main' as b; from [['z', 1]] as t(customer, total) append to b.totals"
    )
    val r = p.run("from totals")
    r.rows shouldContain "z,1"
    r.err shouldContain ", definition unknown)"
    p.build()
    p.run("from totals").err.contains("unknown") shouldBe false
  }

  test("read the history of a snapshot") {
    val p = Project(
      "orders.csv" -> "id,amount\n1,5\n",
      "history.wv" -> """type order_key = { id: long primary key }
          |model history extends order_key with { materialized: 'snapshot' } = {
          |  from 'orders.csv'
          |}
          |""".stripMargin
    )
    p.build()
    p.write("orders.csv", "id,amount\n1,6\n")
    p.build()
    val r = p.run("from history where valid_to is null select amount")
    r.rows shouldBe List("6")
    r.err shouldContain "Read built table history (history since "
    p.run("from history order by amount select amount").rows shouldBe List("5", "6")
  }

  test("keep the build's tables when a query saves a table") {
    val p = shop()
    p.build()
    p.run("from [['z', 1]] as t(customer, total) save to totals")
    p.run("from totals").rows shouldBe List("a,3", "b,3")
    intercept[Exception](p.run("from totals delete")).getMessage shouldContain "only reads"
    intercept[Exception](p.run("drop table totals")).getMessage shouldContain "only reads"
    p.run("from totals").rows shouldBe List("a,3", "b,3")
  }

  test("read a table that a query saved in memory, also inside a transaction block") {
    val p     = shop()
    val saved = "from [['z', 1]] as t(customer, total) save to totals;"
    p.build()
    p.run(s"${saved} from main.totals").rows shouldBe List("z,1")
    p.run(s"${saved} transaction { from main.totals }; from main.totals").rows shouldBe List("z,1")
    p.run("from main.totals").rows shouldBe List("a,3", "b,3")
    // The name of the model means its query, whether or not its table was read before
    p.write("orders.csv", "customer,amount\nc,9\n")
    p.run(s"${saved} from totals").rows shouldBe p.run(s"from totals; ${saved} from totals").rows
  }

  test("save a view in another schema than the project's in memory") {
    val p = shop()
    p.write(
      "m.wv",
      "model m with { materialized: 'table', schema: 'marts' } = {\n  from orders\n}\n"
    )
    p.build()
    p.run("from m save as view marts.v; from marts.v agg _.count").rows shouldBe List("3")
  }

  test("read a table whose first commits expired") {
    val p = shop()
    p.build()
    p.write("orders.csv", "customer,amount\nc,9\n")
    p.run(
      "import 'target/lstore/main' as b; " +
        "from [[1]] as t(x) save to b.other; from [[2]] as t(x) save to b.other"
    )
    // Expiry moves the horizon only once it can delete log files, which are kept for days
    val catalog = LogWarehouse.openOrCreate(s"${p.dir}/target/lstore/main")
    catalog.commit(Seq(CatalogOp.SetHorizon(catalog.head))) shouldBe
      CommitResult.Committed(catalog.head)
    p.run("import 'target/lstore/main' as b; call b.compact_catalog()")
    val r = p.run("from totals")
    r.rows shouldBe List("a,3", "b,3")
    r.err shouldContain "Read built table totals (built "
    r.err.contains("unknown") shouldBe false
    p.edit("totals.wv", totals.replace("amount.sum as total", "(amount * 10).sum as total"))
    p.run("from totals").err shouldContain "Ran totals from the definition changed"
  }

  test("know the definition of models that read files, whichever way the folder is given") {
    val folder = s"target/query-built-models-${System.nanoTime()}"
    val files  = List(
      "data/orders.csv" -> "customer,amount\na,1\n",
      "raw.wv"          -> "model raw = {\n  from './data/orders.csv'\n}\n",
      "direct.wv"       ->
        "model direct with { materialized: 'table' } = {\n  from 'data/orders.csv'\n}\n",
      "nested.wv" -> """model nested with { materialized: 'incremental' } = {
          |  from raw
          |  where customer in (from 'data/orders.csv' select customer)
          |}
          |""".stripMargin
    )
    val byName = Project(folder, files*)
    // A folder in the project with the project's own path
    byName.write(s"${folder}/orders.csv", "customer,amount\nb,2\n")
    byName.write(
      "inner.wv",
      s"model inner_orders with { materialized: 'table' } = {\n  from '${folder}/orders.csv'\n}\n"
    )
    val byPath = Project(s"${IO.currentDirectory.posixPath}/${folder}")
    for (built, read) <- List((byName, byPath), (byPath, byName)) do
      built.build()
      for model <- List("direct", "nested", "inner_orders") do
        val err = read.run(s"from ${model}").err
        err shouldContain s"Read built table ${model} (built "
        err.contains("unknown") shouldBe false
      val preview = read.build("--dry-run").out
      preview shouldContain "direct (table): definition unchanged"
      preview shouldContain "nested (incremental): definition unchanged"
  }

  test("take a definition of an earlier format as unknown, and rebuild once") {
    val p = shop()
    p.write("sums.wv", totals.replace("totals", "sums").replace("'table'", "'incremental'"))
    p.build()
    p.run("from totals").err.contains("unknown") shouldBe false
    val main = LogWarehouse(s"${p.dir}/target/lstore/main")
    main.setProperties("main.totals", Map("wvlet.build.definition" -> "1:0123456789abcdef"))
    main.setProperties("main.sums", Map("wvlet.incremental.rules" -> "2"))
    for model <- List("totals", "sums") do
      val r = p.run(s"from ${model}")
      r.rows shouldBe List("a,3", "b,3")
      r.err shouldContain s"Read built table ${model} (built "
      r.err shouldContain "definition unknown"
    p.build("--dry-run", "-s", "sums").out shouldContain "full (new refresh rules)"
    p.build("-s", "sums").out shouldContain "full (new refresh rules)"
    p.build("-s", "sums").out shouldContain "no data"
  }

  test("run the models from their definitions with other variables") {
    val p = Project(
      "wvlet.json" -> """{"vars": {"n": 1}}""",
      "m.wv"       ->
        "model m with { materialized: 'table' } = {\n  from [[1], [2]] as t(id)\n  where id = var.n\n}\n"
    )
    p.build()
    p.run("from m").err shouldContain "Read built table m"
    val r = p.run("from m", "--var", "n=2")
    r.rows shouldBe List("2")
    r.err shouldBe ""
  }

  test("read built tables in the REPL, but not the model that a statement defines again") {
    val p = shop()
    p.build()
    p.write("orders.csv", "customer,amount\nc,9\n")
    val opt    = WvletREPLOption(workFolder = p.dir)
    val runner = PlanScriptRunner(
      WorkEnv(p.dir),
      opt.resolveProjectProfile,
      interactive = false,
      readsBuiltModels = true
    )
    given QueryProgressMonitor = QueryProgressMonitor.noOp
    val err                    = java.io.ByteArrayOutputStream()
    def run(q: String): String = runner
      .runStatement(QueryRequest(query = q, isDebugRun = true))
      .toPrettyBox()
    try
      Console.withErr(err) {
        rowsIn(run("from totals")) shouldBe List("a,3", "b,3")
        err.toString shouldContain "Read built table totals"
        run("model totals = {\n  from [['mine']] as t(owner)\n}")
        run("from totals") shouldContain "mine"
      }
    finally runner.close()
  }

  test("read the tables of a DuckDB file") {
    if !DuckDB.canExecute then
      skip("libduckdb is not installed")
    val p       = shop()
    val profile = wvlet
      .lang
      .catalog
      .Profile(
        "duck",
        Seq(
          wvlet
            .lang
            .catalog
            .ConnectorConfig(
              name = "duckdb",
              `type` = "duckdb",
              schema = Some("main"),
              properties = Map("path" -> s"${p.dir}/shop.duckdb")
            )
        )
      )
    val csv = s"${p.dir}/orders.csv"
    // The Node.js reader of DuckDB can't decode the type of a sum
    val largest = totals.replace("amount.sum", "amount.max")
    p.write("totals.wv", largest)
    p.write("orders.wv", orders().replace("'orders.csv'", s"'${csv}'"))
    val env                                      = WorkEnv(p.dir)
    def query(inline: Boolean): (String, String) =
      val err = java.io.ByteArrayOutputStream()
      val r   =
        Console.withErr(err)(
          WvletCli(WvletCliGlobalOption()).runOn(
            WvletCliCompileOption(workFolder = p.dir).withQuery("from totals"),
            profile,
            inline
          )
        )
      (r.toPrettyBox(), err.toString)
    val builder = ModelBuilder(profile, env)
    try builder.build(ModelBuildPlan.planOn(profile, p.dir, env, Nil)).hasError shouldBe false
    finally builder.close()
    p.write("orders.csv", "customer,amount\nc,9\n")
    val (built, notice) = query(inline = false)
    rowsIn(built) shouldBe List("a,2", "b,3")
    notice shouldContain "Read built table totals (build time unknown, definition unknown)"
    rowsIn(query(inline = true)._1) shouldBe List("c,9")

    p.edit("totals.wv", largest.replace("amount.max", "(amount * 10).max"))
    val (edited, ran) = query(inline = false)
    edited shouldContain "30"
    ran shouldContain "Ran totals"
  }

end QueryBuiltModelsTest
