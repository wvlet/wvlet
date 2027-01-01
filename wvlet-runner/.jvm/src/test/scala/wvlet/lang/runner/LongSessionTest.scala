package wvlet.lang.runner

import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

/** A session that never ends keeps what later statements need, and nothing else */
class LongSessionTest extends UniTest:
  private val workEnv = WorkEnv(path = "target/long-session-test", logLevel = LogLevel.WARN)
  private val app     = ConnectorConfig(
    name = "app",
    `type` = "oltp",
    properties = Map(
      "ddl" -> "create table accounts (id bigint primary key, name text, balance bigint);"
    )
  )

  private val profile  = Profile("dev", Seq(ConnectorConfig(name = "wvlet", `type` = "wvlet"), app))
  private val provider = ConnectorProvider(workEnv)
  private val threads  = ThreadManager()

  override def afterAll: Unit =
    threads.close()
    provider.close()

  private def withSession(planCache: Boolean)(body: WvletScriptRunner => Unit): Unit =
    val runner = WvletScriptRunner(
      workEnv,
      WvletScriptRunnerConfig(
        interactive = false,
        profile = profile,
        catalog = None,
        schema = None,
        precompileSourcePaths = false,
        planCache = planCache
      ),
      QueryExecutor(provider, profile, workEnv),
      threads
    )
    try body(runner)
    finally runner.close()

  extension (r: WvletScriptRunner)
    private def result(q: String): QueryResult =
      r.runStatement(QueryRequest(query = q))(using QueryProgressMonitor.noOp)

    private def run(q: String): Seq[String] =
      val x = result(q)
      x.getError.foreach(e => throw e)
      x.toTSV.linesIterator.filter(_.nonEmpty).toSeq.drop(1)

  for planCache <- Seq(true, false) do
    val cache =
      if planCache then
        "with"
      else
        "without"

    test(s"should not grow with the statements that ran, ${cache} the plan cache") {
      withSession(planCache) { r =>
        def statements(i: Int): Unit =
          r.run(
            s"""transaction {
               |append to app.accounts on id { from [[${i %
                50}, 'u${i}', ${i}]] as t(id, name, balance) }
               |from app.accounts where id = ${i % 50} and balance < 0 update balance = 0
               |}""".stripMargin
          )
          r.run(s"from app.accounts where id = ${i % 50} select name") shouldBe Seq(s"u${i}")
          r.run(s"select ${i} as x") shouldBe Seq(s"${i}")
          r.result(s"from no_such_table_${i}").getError.isDefined shouldBe true
          r.result(s"from where ${i} (").getError.isDefined shouldBe true
          r.run(
            s"for x in [1, 2] { append to app.accounts on id { select 100 + x as id, 'l' as name, ${i} as balance } }"
          )
        (0 until 20).foreach(statements)
        val held = r.heldUnitCount
        (20 until 600).foreach(statements)
        r.heldUnitCount shouldBe held
      }
    }

    test(s"should keep what later statements refer to, ${cache} the plan cache") {
      withSession(planCache) { r =>
        r.run("model m1 = { from [[1, 'a'], [2, 'b']] as t(id, name) }")
        r.run("model m2(n: int) = { from m1 where id = n }")
        r.run("def twice(x: int): int = x * 2")
        r.run("type short_name = { id: int }")
        r.run("def only_b = where name = 'b'")
        r.run("package p1\nmodel pm = { select 3 as x }")
        r.run("from m1 where id = 1 select as first_row")
        r.run(
          "append to app.accounts on id { from [[900, 'x', 9], [901, 'y', 8]] as t(id, name, balance) }"
        )
        r.run("from app.accounts where id = 900 select name select as account_900")
        // Same shape as the one before, so it could run on that one's cached plan
        r.run("from app.accounts where id = 901 select name select as account_901")
        (0 until 50).foreach(i => r.run(s"select ${i} as x"))

        val expected = Seq(
          "from m1 select name order by name"  -> Seq("a", "b"),
          "from m2(2) select name"             -> Seq("b"),
          "select twice(21) as x"              -> Seq("42"),
          "from m1 apply only_b | select name" -> Seq("b"),
          "from first_row select name"         -> Seq("a"),
          "from account_900 select name"       -> Seq("x"),
          "from account_901 select name"       -> Seq("y"),
          "import p1\nfrom pm"                 -> Seq("3")
        )
        def outcome(q: String): Seq[String] =
          try
            r.run(q)
          catch
            case e: Exception =>
              Seq(e.getMessage)
        expected.map((q, _) => q -> outcome(q)) shouldBe expected
      }
    }

  end for

  test("should use the same name again after its definition changed") {
    withSession(planCache = true) { r =>
      r.run("model m = { select 1 as x }")
      r.run("from m") shouldBe Seq("1")
      r.run("save to t1 { from m }")
      r.run("from t1") shouldBe Seq("1")
      r.run("save to t1 { select 5 as x, 6 as y }")
      r.run("from t1 select y") shouldBe Seq("6")
    }
  }

end LongSessionTest
