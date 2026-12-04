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
package wvlet.lang.runner.federation

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.runner.QueryExecutor
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.WvletScriptRunner
import wvlet.lang.runner.WvletScriptRunnerConfig
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.io.ByteArrayOutputStream

/**
  * Statements over tables of several connectors: the in-process wvlet engine (active, with an
  * imported L-Store database) and three DuckDB connectors, each its own in-memory database
  */
class FederatedQueryTest extends UniTest:

  private val dir = s"target/federation-test/${System.nanoTime()}"
  java.io.File(dir).mkdirs()

  private val workEnv = WorkEnv(dir, logLevel = LogLevel.WARN)

  private def duckdb(name: String, properties: Map[String, Any] = Map.empty) = ConnectorConfig(
    name = name,
    `type` = "duckdb",
    catalog = Some("memory"),
    schema = Some("main"),
    properties = properties
  )

  private val east   = duckdb("east")
  private val west   = duckdb("west")
  private val capped = duckdb("capped", Map("maxRemoteRows" -> 2))

  private val profile = Profile(
    "federation",
    Seq(ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true), east, west, capped)
  )

  private val provider = ConnectorProvider(workEnv)
  private val executor = QueryExecutor(provider, profile, workEnv)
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
    executor,
    threads
  )

  provider
    .getDBConnector(east)
    .execute(
      "create table orders as select * from (values (1, 10, 100.25::decimal(10, 2)), " +
        "(2, 20, 7.50::decimal(10, 2)), (3, 10, 1.00::decimal(10, 2))) t(o_id, c_id, price)"
    )

  provider
    .getDBConnector(west)
    .execute(
      "create table customers as select * from (values (10, 'alice'), (20, 'bob')) t(c_id, name)"
    )

  provider.getDBConnector(capped).execute("create table big as select range as id from range(3)")

  override def afterAll: Unit =
    runner.close()
    threads.close()
    provider.close()

  private def run(q: String): QueryResult =
    val result =
      runner.runStatement(
        QueryRequest(query = q, querySelection = QuerySelection.All, isDebugRun = true)
      )(using QueryProgressMonitor.noOp)
    result.getError.foreach(e => throw e)
    result

  private def output(q: String): String =
    val out = ByteArrayOutputStream()
    Console.withOut(out)(run(q))
    out.toString

  test("should run a statement whose tables are on another connector there whole") {
    run("from east.orders order by o_id").toTSV shouldContain "100.25"
    output("explain from east.orders") shouldContain "runs whole on east"
  }

  test("should join tables of two connectors on the wvlet engine") {
    val tsv =
      run("""from east.orders as o
          |join west.customers as c on o.c_id = c.c_id
          |select c.name as name, o.price as price
          |group by name
          |agg _.count as n, price.sum as total
          |order by name""".stripMargin).toTSV
    tsv shouldContain "alice\t2\t101.25"
    tsv shouldContain "bob\t1\t7.50"
  }

  test("should join a connector's table with an imported database") {
    run(s"create database '${dir}/labels' as labels")
    run("from [[10, 'gold'], [20, 'silver']] as t(c_id, tier)\nsave to labels.main.tiers")
    val tsv =
      run("""from west.customers as c
          |join labels.main.tiers as t on c.c_id = t.c_id
          |select c.name, t.tier
          |order by name""".stripMargin).toTSV
    tsv shouldContain "alice\tgold"
    tsv shouldContain "bob\tsilver"
  }

  test("should show the SQL of each remote part in explain") {
    val text = output(
      "explain from east.orders as o join west.customers as c on o.c_id = c.c_id select o.o_id, c.name"
    )
    text shouldContain "federated"
    text shouldContain "part 1 on east"
    text shouldContain "part 2 on west"
    text shouldContain "orders"
    text shouldContain "customers"
  }

  test("should fail a statement reading more rows than maxRemoteRows from a connector") {
    val e = intercept[WvletLangException] {
      run("from capped.big as b join east.orders as o on b.id = o.o_id select b.id")
    }
    e.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
    e.getMessage shouldContain "capped"
    e.getMessage shouldContain "maxRemoteRows"
    e.getMessage shouldContain "big"
  }

  test("should coordinate on the engine while a DuckDB connector is active") {
    run("use east")
    try
      val tsv =
        run("""from orders as o
            |join west.customers as c on o.c_id = c.c_id
            |where o.o_id = 2
            |select c.name, o.price""".stripMargin).toTSV
      tsv shouldContain "bob\t7.50"
      // A part inside a subquery must not be cut again as a table of the active connector
      run("""from orders as o
          |where exists { from west.customers as c where c.c_id = o.c_id and c.name = 'bob' }
          |select o.o_id""".stripMargin).toTSV shouldContain "2"
    finally
      run("use wvlet")
  }

  test("should join raw SQL sent to a connector with another connector's table") {
    val tsv =
      run("""from sql"select c_id, sum(price) as total from orders group by c_id" in east as o
          |join west.customers as c on o.c_id = c.c_id
          |select c.name, o.total
          |order by name""".stripMargin).toTSV
    tsv shouldContain "alice\t101.25"
    tsv shouldContain "bob\t7.50"
  }

  test("should join raw SQL sent to a connector as a join input") {
    run(s"create database '${dir}/regions' as regions")
    run("from [[10, 'north'], [20, 'south']] as t(c_id, region)\nsave to regions.main.areas")
    val tsv =
      run("""from regions.main.areas as a
          |join sql"select c_id, name from customers" in west as c on a.c_id = c.c_id
          |select c.name, a.region
          |order by name""".stripMargin).toTSV
    tsv shouldContain "alice\tnorth"
    tsv shouldContain "bob\tsouth"
    output("""explain from regions.main.areas as a
        |join sql"select c_id, name from customers" in west as c on a.c_id = c.c_id
        |select c.name""".stripMargin) shouldContain "part 1 on west"
  }

  test("should run raw SQL pinned to a connector there whole") {
    run("""from sql"select count(*) as n from orders" in east""").toTSV shouldContain "3"
  }

  test("should apply the row guard to raw SQL pinned to a connector") {
    val e = intercept[WvletLangException] {
      run("""from sql"select id from big" in capped as b
          |join east.orders as o on b.id = o.o_id
          |select b.id""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
    e.getMessage shouldContain "capped"
  }

  test("should run a model pinned to a connector as one part") {
    val tsv =
      run("""model east_totals in east = {
          |  from orders
          |  group by c_id
          |  agg price.sum as total
          |}
          |from east_totals as t
          |join west.customers as c on t.c_id = c.c_id
          |select c.name, t.total
          |order by name""".stripMargin).toTSV
    tsv shouldContain "alice\t101.25"
    tsv shouldContain "bob\t7.50"
  }

  test("should fail a pinned model reading another connector's table, naming the input") {
    val e = intercept[WvletLangException] {
      run("""model joined in east = {
          |  from orders as o
          |  join west.customers as c on o.c_id = c.c_id
          |  select o.o_id, c.name
          |}
          |from joined""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    e.getMessage shouldContain "west.customers"
    e.getMessage shouldContain "2 rows"
    e.getMessage shouldContain "stagingSchema"
  }

  test("should reject raw SQL pinned to an unknown connector") {
    val e = intercept[WvletLangException] {
      run("""from sql"select 1 as x" in nowhere""")
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "nowhere"
  }

  test("should give a model the sites of the tables it reads") {
    run(s"create database '${dir}/grades' as grades")
    run("from [[10, 'gold'], [20, 'silver']] as t(c_id, tier)\nsave to grades.main.tiers")
    val models =
      """model on_engine = { from grades.main.tiers }
        |model on_west = { from west.customers }
        |model on_east = { from orders }
        |""".stripMargin
    run("use east")
    try
      // A model over an imported table is the engine's, not the active connector's
      run(s"""${models}from on_engine as m
          |join grades.main.tiers as t on m.c_id = t.c_id
          |select t.tier
          |order by tier""".stripMargin).toTSV shouldContain "gold\nsilver"
      // A model over another connector's table reads it from that connector
      val west =
        s"""${models}from on_west as c
           |join grades.main.tiers as t on c.c_id = t.c_id
           |select c.name, t.tier
           |order by name""".stripMargin
      val tsv = run(west).toTSV
      tsv shouldContain "alice\tgold"
      tsv shouldContain "bob\tsilver"
      output(west.replace("from on_west", "explain from on_west")) shouldContain "part 1 on west"
      run(s"""${models}from on_east as o
          |join grades.main.tiers as t on o.c_id = t.c_id
          |select o.o_id, t.tier
          |order by o_id""".stripMargin).toTSV shouldContain "1\tgold\n2\tsilver\n3\tgold"
      // Table functions run on the active connector
      run("""from unnest([10, 20]) as u(c_id)
          |join grades.main.tiers as t on u.c_id = t.c_id
          |select t.tier
          |order by tier""".stripMargin).toTSV shouldContain "gold\nsilver"
    finally
      run("use wvlet")
  }

end FederatedQueryTest
