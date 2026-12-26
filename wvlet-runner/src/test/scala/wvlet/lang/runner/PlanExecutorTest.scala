package wvlet.lang.runner

import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.analyzer.duckdb.DuckDB
import wvlet.lang.compiler.planner.ExecutionPlanner
import wvlet.lang.runner.connector.SqlConnectorProvider
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

/**
  * Cross-platform tests for [[PlanExecutor]] — the shared ExecutionPlan interpreter. Compiles wvlet
  * sources and executes them over the session-backed DuckDB connector, exercising the plan walk,
  * multi-statement sequencing, and `test` evaluation identically on JVM, Node.js, and Native.
  * Auto-skips where libduckdb isn't loadable.
  */
class PlanExecutorTest extends UniTest:

  private def skipIfNoDuckDB(): Unit =
    if !DuckDB.canExecute then
      ignore("DuckDB execution is not available on this platform")

  private val profile = Profile(
    "test",
    List(ConnectorConfig(name = "duckdb", `type` = "duckdb", default = true))
  )

  private def run(query: String): QueryResult = runWithContext(query, profile)._1

  private def runWithContext(query: String, profile: Profile): (QueryResult, Context) =
    val workEnv       = WorkEnv(".", logLevel = LogLevel.WARN)
    val compiler      = Compiler(CompilerOptions(sourceFolders = List("."), workEnv = workEnv))
    val unit          = CompilationUnit.fromWvletString(query)
    val compileResult = compiler.compileSingleUnit(unit)
    compileResult.reportAllErrors
    val ctx = compileResult
      .context
      .withCompilationUnit(unit)
      .withDebugRun(true)
      .newContext(Symbol.NoSymbol)
    val provider = SqlConnectorProvider(profile)
    try
      val executor = PlanExecutor(provider, profile, workEnv)
      (executor.execute(ExecutionPlanner.plan(unit, ctx), ctx), ctx)
    finally
      provider.close()

  private def collect[A](r: QueryResult)(f: PartialFunction[QueryResult, A]): List[A] =
    r match
      case l: QueryResultList =>
        l.list.toList.flatMap(x => collect(x)(f))
      case x =>
        f.lift(x).toList

  test("execute a query and materialize rows") {
    skipIfNoDuckDB()
    val result = run("from [[1, 'a'], [2, 'b']] as t(id, name) select id, name")
    val tables =
      collect(result) { case t: TableRows =>
        t
      }
    tables.nonEmpty shouldBe true
    tables.head.totalRows shouldBe 2
    tables.head.schema.fields.map(_.name.name) shouldBe List("id", "name")
  }

  test("preserve newlines of triple-quoted string literals") {
    skipIfNoDuckDB()
    val result = run("select \"\"\"hello\nworld\"\"\" as greeting")
    val tables =
      collect(result) { case t: TableRows =>
        t
      }
    tables.head.rows.head.values.head shouldBe "hello\nworld"
  }

  test("evaluate passing and failing test statements") {
    skipIfNoDuckDB()
    val passing = run("""from [[1], [2]] as t(a) select a
                        |test _.size should be 2""".stripMargin)
    collect(passing) { case t: TestSuccess =>
      t
    }.size shouldBe 1
    passing.hasError shouldBe false
    // The tested query runs exactly once; the trailing test reads its result directly
    collect(passing) { case t: TableRows =>
      t
    }.size shouldBe 1

    val failing = run("""from [[1]] as t(a) select a
                        |test _.size should be 5""".stripMargin)
    val failures =
      collect(failing) { case t: TestFailure =>
        t
      }
    failures.size shouldBe 1
    failing.hasError shouldBe true
  }

  test("keep one ulid_string for a val, and draw one per element of a lambda") {
    skipIfNoDuckDB()
    val result = run("""val id = ulid_string()
                       |
                       |select s"${id}" as l1, s"${id}" as l2
                       |where l1 = l2
                       |test _.size should be 1
                       |
                       |val ids = list_transform([1, 2, 3], y -> ulid_string)
                       |
                       |select ids[1] as first_id, ids[2] as second_id
                       |where first_id != second_id
                       |test _.size should be 1
                       |
                       |select ids[1] as a, ids[1] as b
                       |where a = b
                       |test _.size should be 1""".stripMargin)
    collect(result) { case t: TestSuccess =>
      t
    }.size shouldBe 3
    result.hasError shouldBe false
  }

  // The DuckDB readers of Scala.js and Native can't decode these types
  test("keep one value of a val that is a timestamp, a date, or an array") {
    skipIfNoDuckDB()
    val result = run("""val started = now()
                       |val today = current_date
                       |val pair = (from [[[1, 2]]] as t(xs) | select xs)
                       |val same = now() = now()
                       |from [[1]] as r(id)
                       |where same and started <= now() and today <= current_date and pair[2] = 2
                       |test _.size should be 1""".stripMargin)
    result.hasError shouldBe false
    collect(result) { case t: TestSuccess =>
      t
    }.size shouldBe 1
  }

  test("keep one value of a val across statements, on each engine") {
    skipIfNoDuckDB()
    val engine = Profile(
      "engine",
      List(ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true))
    )
    for p <- Seq(profile, engine) do
      val result =
        runWithContext(
          """val x = random()
            |val n = (from [[1], [2]] as t(id) | agg _.count as c)
            |val r(v) = [[random()], [2.0]]
            |select x as a;
            |select x as b;
            |from r where v < 1.5 select v as c;
            |from r where v < 1.5 select v as d;
            |select n + 1 as e""".stripMargin,
          p
        )._1
      result.hasError shouldBe false
      val values =
        collect(result) { case t: TableRows =>
          t.valueRows.head.head.toString
        }
      values.size shouldBe 5
      values(0) shouldBe values(1)
      values(2) shouldBe values(3)
      values(4) shouldBe "3"
  }

  test("call a def without arguments in a val") {
    skipIfNoDuckDB()
    val result = run("""def six = 5 + 1
                       |val a = six()
                       |val b = six
                       |select a + b as c""".stripMargin)
    result.hasError shouldBe false
    collect(result) { case t: TableRows =>
      t.valueRows.head.head.toString
    } shouldBe List("12")
  }

  test("not evaluate a val that nothing reads") {
    skipIfNoDuckDB()
    val result = run("""val n = (from no_such_table_for_val | agg _.count as c)
                       |select 1 as a""".stripMargin)
    result.hasError shouldBe false
  }

  test("evaluate a val again in each iteration of a for-loop") {
    skipIfNoDuckDB()
    val result = run("""for i in [1, 2] {
                       |  val x = random()
                       |  select x as a, x as b
                       |}""".stripMargin)
    val rows =
      collect(result) { case t: TableRows =>
        t.valueRows.head
      }
    rows.size shouldBe 2
    rows.foreach(r => r(0) shouldBe r(1))
    rows(0)(0) == rows(1)(0) shouldBe false
  }

  test("run multi-statement scripts in order") {
    skipIfNoDuckDB()
    val result = run("""select 10 as x;
                       |select 20 as y""".stripMargin)
    val tables =
      collect(result) { case t: TableRows =>
        t
      }
    tables.size shouldBe 2
    // SqlConnector-backed results are string-coerced
    tables(0).rows.head.values.head shouldBe "10"
    tables(1).rows.head.values.head shouldBe "20"
  }

  private val multiEngineProfile = Profile(
    "multi",
    List(
      ConnectorConfig(name = "duckdb", `type` = "duckdb", default = true),
      // Construction is lazy — no coordinator needed to switch the dialect
      ConnectorConfig(
        name = "trino",
        `type` = "trino",
        host = Some("localhost"),
        port = Some(1),
        catalog = Some("hive"),
        schema = Some("sales")
      )
    )
  )

  test("switch the SQL dialect and default catalog/schema on use connector") {
    skipIfNoDuckDB()
    val (result, ctx) = runWithContext(
      """select 10 as x;
        |use trino""".stripMargin,
      multiEngineProfile
    )
    result.hasError shouldBe false
    // Statements after `use trino` generate Trino SQL and qualify against its catalog/schema
    ctx.dbType shouldBe DBType.Trino
    ctx.catalog.catalogName shouldBe "hive"
    ctx.global.defaultSchema shouldBe "sales"
  }

  test("switch dialect back and keep executing on the restored engine") {
    skipIfNoDuckDB()
    val (result, ctx) = runWithContext(
      """use trino;
        |use duckdb;
        |select 42 as answer""".stripMargin,
      multiEngineProfile
    )
    result.hasError shouldBe false
    ctx.dbType shouldBe DBType.DuckDB
    val tables =
      collect(result) { case t: TableRows =>
        t
      }
    tables.last.rows.head.values.head shouldBe "42"
  }

  test("honor catalog and schema parts in use connector references") {
    skipIfNoDuckDB()
    val (result, ctx) = runWithContext("use trino.iceberg.web", multiEngineProfile)
    result.hasError shouldBe false
    ctx.catalog.catalogName shouldBe "iceberg"
    ctx.global.defaultSchema shouldBe "web"
    ctx.dbType shouldBe DBType.Trino
  }

  test("raise a clear error when switching to an unsupported connector type") {
    skipIfNoDuckDB()
    val unsupportedProfile = multiEngineProfile.copy(connectors =
      multiEngineProfile.connectors :+
        ConnectorConfig(name = "sf", `type` = "snowflake", host = Some("example"))
    )
    val e = intercept[Exception] {
      runWithContext("use sf", unsupportedProfile)
    }
    e.getMessage shouldContain "not supported"
  }

  test("share session state across statements") {
    skipIfNoDuckDB()
    val result = run("""execute sql"create table nums(n integer)";
                       |execute sql"insert into nums values (1), (2), (3)";
                       |from nums select count(*) as cnt""".stripMargin)
    val tables =
      collect(result) { case t: TableRows =>
        t
      }
    tables.last.rows.head.values.head shouldBe "3"
  }

end PlanExecutorTest
