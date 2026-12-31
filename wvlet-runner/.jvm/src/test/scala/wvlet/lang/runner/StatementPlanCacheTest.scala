/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.runner

import wvlet.lang.api.LinePosition
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.parser.WvletToken
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

/** Statements on OLTP tables that differ only in literal values run one cached plan */
class StatementPlanCacheTest extends UniTest:
  private val workEnv = WorkEnv(path = "target/plan-cache-test", logLevel = LogLevel.WARN)
  private val app     = ConnectorConfig(
    name = "app",
    `type` = "oltp",
    properties = Map(
      "ddl" -> """create table accounts (id bigint primary key, name text, balance bigint);
          |create index on accounts (name);
          |""".stripMargin
    )
  )

  private val profile  = Profile("dev", Seq(ConnectorConfig(name = "wvlet", `type` = "wvlet"), app))
  private val provider = ConnectorProvider(workEnv)
  private val threads  = ThreadManager()
  private val runner   = WvletScriptRunner(
    workEnv,
    WvletScriptRunnerConfig(
      interactive = false,
      profile = profile,
      catalog = None,
      schema = None,
      precompileSourcePaths = false
    ),
    QueryExecutor(provider, profile, workEnv),
    threads
  )

  locally {
    val t = provider.getConnector(app).keyedTables.get.begin()
    (1L to 20L).foreach(i => t.put("accounts", Array[Any](i, s"u${i}", i * 100)))
    t.commit()
  }

  override def afterAll: Unit =
    runner.close()
    threads.close()
    provider.close()

  private def run(q: String): Seq[String] =
    val r = runner.runStatement(QueryRequest(query = q))(using QueryProgressMonitor.noOp)
    r.getError.foreach(e => throw e)
    r.toTSV.linesIterator.filter(_.nonEmpty).toSeq

  test("should mask the literals of a statement's shape") {
    val s = StatementShape.of("from t where id = 42 and name = 'bob' and x = '' select 1.5").get
    s.slots.map(_.token) shouldBe
      Seq(WvletToken.INTEGER_LITERAL, WvletToken.SINGLE_QUOTE_STRING, WvletToken.DECIMAL_LITERAL)
    StatementShape
      .of("from t where id = 43 and name = 'joe' and x = '' select 2.5")
      .get
      .key shouldBe s.key
    // A literal of another length, or an empty string that has nothing to vary, is another shape
    StatementShape
      .of("from t where id = 430 and name = 'joe' and x = '' select 2.5")
      .get
      .key shouldNotBe s.key
    StatementShape
      .of("from t where id = 43 and name = 'joe' and x = 'a' select 2.5")
      .get
      .key shouldNotBe s.key
    s.perturbed.text shouldBe "from t where id = 53 and name = 'cpc' and x = '' select 2.6"
  }

  test("should run point reads of one shape on one cached plan") {
    run("from app.accounts where id = 3 select name, balance") shouldBe
      Seq("name\tbalance", "u3\t300")
    val n    = runner.cachedPlanCount
    val hits = runner.cachedPlanHits
    run("from app.accounts where id = 7 select name, balance") shouldBe
      Seq("name\tbalance", "u7\t700")
    run("from app.accounts where id = 9 select name, balance") shouldBe
      Seq("name\tbalance", "u9\t900")
    runner.cachedPlanCount shouldBe n
    runner.cachedPlanHits shouldBe hits + 2
    // A key of another length compiles once more, then is cached too
    run("from app.accounts where id = 12 select name, balance") shouldBe
      Seq("name\tbalance", "u12\t1200")
    runner.cachedPlanCount shouldBe n + 1
    run("from app.accounts where name = 'u5' select id") shouldBe Seq("id", "5")
    run("from app.accounts where name = 'u6' select id") shouldBe Seq("id", "6")
    runner.cachedPlanHits shouldBe hits + 3
  }

  test("should bind the literals of cached updates") {
    val hits = runner.cachedPlanHits
    run("from app.accounts where id = 1 update balance = balance + 5")
    run("from app.accounts where id = 2 update balance = balance + 7")
    runner.cachedPlanHits shouldBe hits + 1
    run("from app.accounts where id in (1, 2) select balance order by id") shouldBe
      Seq("balance", "105", "207")
    run("append to app.accounts on id { from [[1, 'x', 1]] as t(id, name, balance) }")
    run("append to app.accounts on id { from [[2, 'y', 2]] as t(id, name, balance) }")
    run("from app.accounts where id in (1, 2) select name, balance order by id") shouldBe
      Seq("name\tbalance", "x\t1", "y\t2")
    // The second update and the second append
    runner.cachedPlanHits shouldBe hits + 2
  }

  test("should bind the literals of a cached transaction block") {
    def transfer(from: Int, to: Int, amount: Int) = run(s"""transaction {
         |  from app.accounts where id = ${from} update balance = balance - ${amount}
         |  from app.accounts where id = ${to} update balance = balance + ${amount}
         |}""".stripMargin)
    run("from app.accounts where id in (13, 14, 15) select balance order by id") shouldBe
      Seq("balance", "1300", "1400", "1500")
    val hits = runner.cachedPlanHits
    transfer(13, 14, 10)
    transfer(15, 13, 20)
    runner.cachedPlanHits shouldBe hits + 1
    run("from app.accounts where id in (13, 14, 15) select balance order by id") shouldBe
      Seq("balance", "1310", "1410", "1480")
  }

  test("should not cache a shape whose plan depends on a literal in other ways") {
    // A double-quoted string names the column here, so it isn't a value to bind
    val hits = runner.cachedPlanHits
    run("from app.accounts where id = 4 select balance as \"b1\"") shouldBe Seq("b1", "400")
    run("from app.accounts where id = 4 select balance as \"b2\"") shouldBe Seq("b2", "400")
    runner.cachedPlanHits shouldBe hits
  }

  test("should empty the cache when a statement may change what names mean") {
    run("from app.accounts where id = 5 select name")
    runner.cachedPlanCount > 0 shouldBe true
    run("val limit_id = 3")
    runner.cachedPlanCount shouldBe 0
    // Also when the statement is a selection of the text, which never runs a cached plan
    run("from app.accounts where id = 5 select name")
    runner.cachedPlanCount > 0 shouldBe true
    runner
      .runStatement(
        QueryRequest(
          query = "val limit_id = 4",
          querySelection = QuerySelection.Single,
          linePosition = LinePosition(1, 1)
        )
      )(using QueryProgressMonitor.noOp)
      .getError
      .foreach(e => throw e)
    runner.cachedPlanCount shouldBe 0
  }

end StatementPlanCacheTest
