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
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.runner.QueryExecutor
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.QueryResultList
import wvlet.lang.runner.TableRows
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.WvletScriptRunner
import wvlet.lang.runner.WvletScriptRunnerConfig
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineConnector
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

  private val cappedShip = duckdb("capped_ship", Map("maxRemoteRows" -> 2, "shipRows" -> true))

  private val profile = Profile(
    "federation",
    Seq(
      ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true),
      east,
      west,
      capped,
      cappedShip
    )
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

  for c <- Seq(capped, cappedShip) do
    provider.getDBConnector(c).execute("create table big as select range as id from range(3)")

  provider
    .getDBConnector(east)
    .execute("create table items as select * from (values (1, 5), (2, 6), (3, 7)) t(o_id, qty)")

  provider
    .getDBConnector(east)
    .execute(
      "create table rates as select * from (values (1, 0.5::double), (2, 'nan'::double)) t(o_id, rate)"
    )

  override def afterAll: Unit =
    runner.close()
    threads.close()
    provider.close()

  private def run(q: String, language: Option[String] = None): QueryResult =
    val result =
      runner.runStatement(
        QueryRequest(
          query = q,
          querySelection = QuerySelection.All,
          isDebugRun = true,
          language = language
        )
      )(using QueryProgressMonitor.noOp)
    result.getError.foreach(e => throw e)
    result

  private def engineTables: Seq[String] =
    provider.getConnector(profile.connectors.head) match
      case w: WvletEngineConnector =>
        w.session.tableNames
      case other =>
        fail(s"Unexpected connector: ${other}")

  private def output(q: String): String =
    val out = ByteArrayOutputStream()
    Console.withOut(out)(run(q))
    out.toString

  test("should list the tables and schemas of another connector") {
    for in <- Seq("east", "east.main") do
      run(s"show tables in ${in}\ntest _.rows should be [['items'], ['orders'], ['rates']]")
    // Not from the catalog's cache
    provider.getDBConnector(east).execute("create table made_later as select 1 as x")
    try run(
        "show tables in east\nwhere name = 'made_later'\ntest _.rows should be [['made_later']]"
      )
    finally provider.getDBConnector(east).execute("drop table made_later")
    run("show tables in east\nwhere name like 'ord%'\ntest _.rows should be [['orders']]")
    run("show schemas in west\nwhere name = 'main'\ntest _.rows should be [['west', 'main']]")
  }

  test("should run a statement whose tables are on another connector there whole") {
    run("from east.orders order by o_id").toTSV shouldContain "100.25"
    output("explain from east.orders") shouldContain "runs whole on east"
  }

  // On its own connector, whole on another one, and over two connectors
  test("should give vals and loop variables to statements that are compiled for another dialect") {
    def rows(result: QueryResult): List[String] =
      result match
        case l: QueryResultList =>
          l.list.toList.flatMap(rows)
        case t: TableRows =>
          t.toTSV.linesIterator.drop(1).filter(_.nonEmpty).toList
        case _ =>
          Nil
    val joined = "from east.orders as o join west.customers as c on o.c_id = c.c_id"
    for active <- Seq("wvlet", "east", "west") do
      run(s"use connector ${active}")
      try
        rows(run("""val k = 10
              |val both = [k, k * 2]
              |from east.orders where c_id = k select o_id order by o_id
              |from east.orders where c_id in (both[2], 0) select o_id""".stripMargin)) shouldBe
          List("1", "3", "2")
        rows(run("""for i in [10, 20] {
              |  val j = i + 0
              |  from east.orders where c_id = i and c_id = j select o_id order by o_id
              |}""".stripMargin)) shouldBe List("1", "3", "2")
        rows(run(s"""for i in [10, 20] {
              |  ${joined} where o.c_id = i select o.o_id as o_id, c.name as name order by o_id
              |}""".stripMargin)) shouldBe List("1\talice", "3\talice", "2\tbob")
        val drawn = rows(run(s"""val r = random()
              |from east.orders where o_id = 1 select r as v
              |from west.customers where c_id = 10 select r as v
              |${joined} where o.o_id = 1 select r as v""".stripMargin))
        drawn.size shouldBe 3
        drawn.distinct.size shouldBe 1
        val ids = rows(run(s"""val id = ulid_string
              |from east.orders where o_id = 1 select id as v
              |from west.customers where c_id = 10 select id as v
              |${joined} where o.o_id = 1 select id as v""".stripMargin))
        ids.size shouldBe 3
        ids.distinct.size shouldBe 1
        // zip_with has another name on DuckDB than on the wvlet engine
        rows(run("""val z = random() * 0 + [1, 2].zip_with([10, 20], (x, y) -> x + y)[1]
              |from east.orders where o_id = 1 select z as v
              |from west.customers where c_id = 10 select z as v""".stripMargin)).map(
          _.toDouble
        ) shouldBe List(11.0, 11.0)
      finally
        run("use connector wvlet")
      end try
    end for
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

  test("should run a save's filters and joins where its tables are") {
    run("""from east.orders as o
        |join east.items as i on o.o_id = i.o_id
        |where o.o_id >= 2
        |select o.o_id as id, o.price as price, i.qty as qty
        |save to saved_orders""".stripMargin)
    // One query of east, with the filter in it
    val remote = executor.lastRemoteQueries
    remote.map(_._1) shouldBe List("east")
    remote.head._2 shouldContain "o_id >= 2"
    remote.head._2.toLowerCase shouldContain "join"
    run("from saved_orders order by id").toTSV.linesIterator.toList shouldBe
      List("id\tprice\tqty", "2\t7.50\t6", "3\t1.00\t7")

    // Two connectors and a table of the engine, appended
    run("""from east.orders as o
        |join west.customers as c on o.c_id = c.c_id
        |join saved_orders as s on o.o_id = s.id
        |where c.name = 'bob'
        |select o.o_id + 10 as id, o.price as price, s.qty as qty
        |append to saved_orders""".stripMargin)
    executor.lastRemoteQueries.map(_._1).toSet shouldBe Set("east", "west")
    run("from saved_orders where id > 10").toTSV shouldContain "12\t7.50\t6"

    // Through a model, raw SQL, and into a file
    run("""model east_large(p: int) = {
        |  from east.orders where o_id > p select o_id
        |}
        |from east_large(2)
        |save to saved_model""".stripMargin)
    executor.lastRemoteQueries.head._2 shouldContain "o_id > 2"
    run("from saved_model").toTSV.linesIterator.drop(1).toList shouldBe List("3")
    run("from sql\"select 7 as x\" in west\nsave to saved_raw")
    run("from saved_raw").toTSV.linesIterator.drop(1).toList shouldBe List("7")
    run(s"from west.customers where c_id = 10 save to '${dir}/customers.parquet'")
    run(s"from '${dir}/customers.parquet'").toTSV shouldContain "10\talice"

    engineTables.filter(_.startsWith("__wv_")) shouldBe Nil
  }

  test("should save every row of a connector with a row limit") {
    run("from capped.big save to saved_big")
    run("from saved_big select _.count as n").toTSV shouldContain "3"
    // Also when the table is small enough to ship into another connector's query
    run("""from capped_ship.big as b
        |join east.orders as o on b.id = o.o_id
        |select b.id as id, o.price as price
        |save to saved_shipped""".stripMargin)
    executor
      .lastRemoteQueries
      .exists((site, sql) => site == "east" && sql.contains("values")) shouldBe true
    run("from saved_shipped order by id").toTSV.linesIterator.toList shouldBe
      List("id\tprice", "1\t100.25", "2\t7.50")
  }

  test("should save a connector's join under the column names of a join of the engine's tables") {
    run("from east.orders save to own_orders")
    run("from east.items save to own_items")
    def saved(schema: String, target: String): List[String] =
      val file = java.io.File(s"${dir}/${target}.csv").getAbsoluteFile
      run(s"""from ${schema}orders as o
          |join ${schema}items as i on o.o_id = i.o_id
          |save to '${file}'""".stripMargin)
      java.nio.file.Files.readString(file.toPath).linesIterator.toList
    val own    = saved("own_", "own")
    val remote = saved("east.", "remote")
    executor.lastRemoteQueries.size shouldBe 1
    remote.head shouldBe own.head
    remote.sorted shouldBe own.sorted
  }

  test("should not query a connector for a table that exists already") {
    run("from [[1]] as t(id) save to seeded")
    run("from east.orders where o_id = 2 select o_id as id save to seeded if not exists")
    executor.lastRemoteQueries shouldBe Nil
    run("from seeded").toTSV.linesIterator.drop(1).toList shouldBe List("1")
    run("from east.orders where o_id = 2 select o_id as id save to seeded2 if not exists")
    executor.lastRemoteQueries.map(_._1) shouldBe List("east")
    run("from seeded2").toTSV.linesIterator.drop(1).toList shouldBe List("2")
  }

  test("should keep updates, deletes, and saves of the engine's own tables on the engine") {
    run("from [[1, 'a'], [2, 'b'], [3, 'c']] as t(id, v) save to own")
    run("from own where id in (from east.orders where price > 50.0 select o_id) delete")
    executor.lastRemoteQueries shouldBe Nil
    run("from own order by id select id").toTSV.linesIterator.drop(1).toList shouldBe List("2", "3")
    run("from own save to own_copy")
    executor.lastRemoteQueries shouldBe Nil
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

  test("should join a file with raw SQL sent to a connector") {
    val csv = java.io.File(s"${dir}/plans.csv").getAbsolutePath
    java.nio.file.Files.writeString(java.nio.file.Path.of(csv), "c_id,plan\n10,gold\n20,free\n")
    val raw                    = "sql\"select c_id, count(*) as n from orders group by 1\" in east"
    val expected               = Seq("gold\t2", "free\t1")
    def check(q: String): Unit =
      val tsv = run(q).toTSV
      expected.foreach(tsv shouldContain _)
    check(s"from '${csv}' as p join ${raw} as s on s.c_id = p.c_id select p.plan, s.n")
    check(s"from ${raw} as s join '${csv}' as p on s.c_id = p.c_id select p.plan, s.n")
    run("use east")
    try check(
        s"from sql\"select c_id, count(*) as n from orders group by 1\" as s join '${csv}' as p on s.c_id = p.c_id select p.plan, s.n"
      )
    finally run("use wvlet")
  }

  test("should name output columns as on one engine") {
    run(s"create database '${dir}/names' as names")
    run("from [[10, 'gold'], [20, 'silver']] as t(c_id, tier)\nsave to names.main.tiers")
    val q =
      """from names.main.tiers as t
        |join east.orders as o on o.c_id = t.c_id
        |group by t.tier
        |agg _.count as n
        |order by tier""".stripMargin
    val tsv = run(q).toTSV
    tsv.split("\n").head shouldBe "tier\tn"
    tsv shouldContain "gold\t2"
    val joined =
      """from east.orders as o
        |join east.items as i on i.o_id = o.o_id
        |join west.customers as c on o.c_id = c.c_id
        |group by o.c_id
        |agg _.count as n
        |order by c_id""".stripMargin
    run(joined).toTSV.split("\n").head shouldBe "c_id\tn"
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

  test(
    "should fail a pinned model reading rows of a connector without shipRows, naming the input"
  ) {
    val e = intercept[WvletLangException] {
      run("""model joined in east = {
          |  from orders as o
          |  join west.customers as c on o.c_id = c.c_id
          |  select o.o_id, c.name
          |}
          |from joined""".stripMargin)
    }
    // west's rows don't leave it without shipRows
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "west.customers"
    e.getMessage shouldContain "shipRows: true"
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

  /** The parts of a statement's `explain`, by their connector */
  private def parts(q: String): List[(String, String)] = output(s"explain ${q}")
    .split("\n-- engine plan:")
    .head
    .split("-- part ")
    .toList
    .drop(1)
    .map { p =>
      val site = p.takeWhile(_ != '(').split(" on ").last.trim.stripSuffix(":")
      site -> p.dropWhile(_ != '\n').trim
    }

  /** The parts of a statement that has some */
  private def allParts(q: String): List[(String, String)] =
    val ps = parts(q)
    ps.isEmpty shouldBe false
    ps

  private def partOn(q: String, site: String): String = parts(q)
    .find(_._1 == site)
    .map(_._2)
    .getOrElse(fail(s"No part on ${site} in:\n${parts(q)}"))

  private def withOptions[A](options: FederationOptions)(body: => A): A =
    executor.setFederationOptions(options)
    try body
    finally executor.setFederationOptions(FederationOptions())

  private val filterQuery =
    """from east.orders as o
      |join west.customers as c on o.c_id = c.c_id
      |where o.price > 5 and c.name = 'bob'
      |select o.o_id, c.name""".stripMargin

  test("should move filter conjuncts over a join into the part of the table they read") {
    partOn(filterQuery, "east") shouldContain "where o.price > 5"
    partOn(filterQuery, "west") shouldContain "where c.name = 'bob'"
    run(filterQuery).toTSV shouldContain "2\tbob"
  }

  test("should keep a conjunct over the null-supplying side of a LEFT join above it") {
    val q =
      """from west.customers as c
        |left join east.orders as o on o.c_id = c.c_id
        |where o.price > 5 and c.name = 'alice'
        |select c.name, o.o_id
        |order by o.o_id""".stripMargin
    partOn(q, "west") shouldContain "where c.name = 'alice'"
    partOn(q, "east") shouldNotContain "where"
    val tsv = run(q).toTSV
    tsv shouldContain "alice\t1"
    tsv shouldNotContain "alice\t3"
  }

  test("should keep a conjunct reading both inputs of a join above it") {
    val q =
      """from east.orders as o
        |join west.customers as c on o.c_id = c.c_id
        |where o.o_id + 9 = c.c_id
        |select o.o_id, c.name""".stripMargin
    allParts(q).foreach((_, sql) => sql shouldNotContain "where")
    val tsv = run(q).toTSV
    tsv shouldContain "1\talice"
    tsv shouldNotContain "bob"
  }

  test("should keep a comparison of doubles on the engine") {
    val q =
      """from east.orders as o
        |join west.customers as c on o.c_id = c.c_id
        |join east.rates as r on r.o_id = o.o_id
        |where r.rate > 0.1
        |select o.o_id, r.rate""".stripMargin
    allParts(q).foreach((_, sql) => sql shouldNotContain "rate >")
    run(q).toTSV shouldContain "1\t0.5"
  }

  test("should select only the columns the statement reads from each part") {
    val east = partOn(filterQuery, "east")
    east shouldContain "select o_id, c_id"
    east shouldNotContain "*"
  }

  test("should read every column of the parts under select *") {
    val q =
      """from east.orders as o
        |join west.customers as c on o.c_id = c.c_id
        |where o.o_id = 2
        |select *""".stripMargin
    partOn(q, "east") shouldContain "select *"
    run(q).toTSV shouldContain "2\t20\t7.50\t20\tbob"
  }

  test("should run a limit inside its part") {
    val q =
      """from { from east.orders where price > 1 limit 1 } as o
        |join west.customers as c on o.c_id = c.c_id
        |select c.name""".stripMargin
    partOn(q, "east") shouldContain "limit 1"
    run(q).toTSV.split("\n").length shouldBe 2
  }

  test("should run a join and an aggregation of one connector's tables inside one part") {
    val q =
      """from {
        |  from east.orders as o
        |  join east.items as i on i.o_id = o.o_id
        |  where i.qty > 5
        |  group by c_id
        |  agg price.sum as total, _.count as n
        |} as x
        |join west.customers as c on x.c_id = c.c_id
        |select c.name, x.total, x.n
        |order by name""".stripMargin
    val east = partOn(q, "east")
    east shouldContain "join"
    east shouldContain "where i.qty > 5"
    east shouldContain "sum(price) as total"
    east shouldContain "group by c_id"
    val tsv = run(q).toTSV
    tsv shouldContain "alice\t1.00\t1"
    tsv shouldContain "bob\t7.50\t1"
  }

  test("should read a join part's columns from the statement above it") {
    val q =
      """from west.customers as c
        |join east.orders as o on o.c_id = c.c_id
        |select c.name, o.o_id
        |order by o.o_id""".stripMargin
    val nested =
      """from east.orders as o
        |join east.items as i on i.o_id = o.o_id
        |join west.customers as c on o.c_id = c.c_id
        |where i.qty > 5
        |select c.name, i.o_id, o.price
        |order by i.o_id""".stripMargin
    run(q).toTSV shouldContain "bob\t2"
    val east = partOn(nested, "east")
    east shouldContain "i.o_id as i_o_id"
    east shouldContain "where i.qty > 5"
    val tsv = run(nested).toTSV
    tsv shouldContain "bob\t2\t7.50"
    tsv shouldContain "alice\t3\t1.00"
  }

  test("should push nothing a disabled federation option names") {
    val q =
      """from { from east.orders where price > 1 limit 2 } as o
        |join west.customers as c on o.c_id = c.c_id
        |where c.name = 'bob'
        |select o.o_id, c.name""".stripMargin
    val expected = run(q).toTSV
    withOptions(FederationOptions().withDisabled(FederationOption.FilterPushdown)) {
      allParts(q).foreach((_, sql) => sql shouldNotContain "where")
      run(q).toTSV shouldBe expected
    }
    withOptions(FederationOptions().withDisabled(FederationOption.ColumnPruning)) {
      partOn(filterQuery, "east") shouldContain "select *"
      run(q).toTSV shouldBe expected
    }
    withOptions(FederationOptions().withDisabled(FederationOption.LimitPushdown)) {
      partOn(q, "east") shouldNotContain "limit"
      run(q).toTSV shouldBe expected
    }
  }

  private val aggregation =
    """from east.orders as o
      |join west.customers as c on o.c_id = c.c_id
      |group by c.name
      |select c.name, total = o.price.sum, n = _.count
      |order by name""".stripMargin

  test("should aggregate one input of a join in its part when estimates say it shrinks") {
    val expected = run(aggregation).toTSV
    expected shouldContain "alice\t101.25\t2"
    // DuckDB has no estimates: without one, rows are pulled as they are
    partOn(aggregation, "east") shouldNotContain "group by"
    try
      executor.setPartEstimator((_, _, _) => Some(PartEstimate(rows = 3, groups = 1)))
      val east = partOn(aggregation, "east")
      east shouldContain "group by o.c_id"
      east shouldContain "sum(o.price)"
      run(aggregation).toTSV shouldBe expected
      // With no key of orders, a partial would be one row even when no order joins
      val crossJoin =
        """from east.orders as o
          |join west.customers as c on c.c_id = 10
          |where o.price > 1000
          |group by c.name
          |select c.name, total = o.price.sum""".stripMargin
      partOn(crossJoin, "east") shouldNotContain "group by"
      run(crossJoin).toTSV.trim shouldBe "name\ttotal"
      // One group per row isn't worth grouping
      executor.setPartEstimator((_, _, _) => Some(PartEstimate(rows = 3, groups = 3)))
      partOn(aggregation, "east") shouldNotContain "group by"
      executor.setPartEstimator((_, _, _) => Some(PartEstimate(rows = 3, groups = 1)))
      withOptions(FederationOptions().withDisabled(FederationOption.PartialAgg)) {
        partOn(aggregation, "east") shouldNotContain "group by"
        run(aggregation).toTSV shouldBe expected
      }
    finally
      executor.setPartEstimator(PartEstimator.none)
  }

  test("should push partial aggregations without estimates only to Trino and Snowflake") {
    FederationAggregation.worthPushing(DBType.DuckDB, None) shouldBe false
    FederationAggregation.worthPushing(DBType.Trino, None) shouldBe true
    FederationAggregation.worthPushing(DBType.Snowflake, None) shouldBe true
    FederationAggregation.worthPushing(DBType.DuckDB, Some(PartEstimate(100, 50))) shouldBe true
    FederationAggregation.worthPushing(DBType.Trino, Some(PartEstimate(100, 90))) shouldBe false
  }

  /** The rows of a query, which are the same whether parts drop columns or not */
  private def rowsOf(q: String, language: Option[String] = None): List[String] =
    def rows() = run(q, language).toTSV.linesIterator.drop(1).toList.sorted
    val pruned = rows()
    withOptions(FederationOptions().withDisabled(FederationOption.ColumnPruning)) {
      rows() shouldBe pruned
    }
    pruned

  test("should read columns by names in another case") {
    val expected = List("alice\t1.00", "alice\t100.25", "bob\t7.50")
    rowsOf("""from east.orders as o
        |join west.customers as c on o.c_id = c.c_id
        |select C.NAME, o.PRICE""".stripMargin) shouldBe expected
    // From a part of several tables, whose columns have other names above it
    rowsOf("""from east.orders as o
        |join east.items as i on i.o_id = o.o_id
        |join west.customers as c on o.c_id = c.c_id
        |select c.name, O.PRICE""".stripMargin) shouldBe expected
  }

  test("should name columns by position under an alias with column names") {
    // Division isn't sent to a connector, so the filter stays above the part
    rowsOf("""model big = {
        |  from east.orders where price / 2 > 3
        |}
        |from big as u(id, cust)
        |join west.customers as c on u.cust = c.c_id
        |select u.id, c.name""".stripMargin) shouldBe List("1\talice", "2\tbob")
  }

  test("should join on the shared columns of a natural join that nothing names") {
    rowsOf(
      "select c.name, o.price from east.orders o natural join west.customers c",
      language = Some("sql")
    ) shouldBe List("alice\t1.00", "alice\t100.25", "bob\t7.50")
  }

  test("should send no grouping without its aggregation, also under a filter or a limit") {
    for having <- Seq("where c_id > 5", "limit 10") do
      rowsOf(s"""from {
          |  from east.orders
          |  group by c_id
          |  ${having}
          |  select _.count as n
          |} as x
          |join west.customers as c on x.n * 10 = c.c_id
          |select c.name, x.n""".stripMargin) shouldBe List("alice\t1", "bob\t2")
      rowsOf(s"""from {
          |  from east.orders
          |  group by c_id
          |  ${having}
          |  select c_id, price.sum as s
          |} as x
          |join west.customers as c on x.c_id = c.c_id
          |select c.name, x.s""".stripMargin) shouldBe List("alice\t101.25", "bob\t7.50")
  }

  test("should read disabled federation options by name") {
    FederationOptions
      .parse("federation_filter_pushdown, federation_limit_pushdown")
      .disabled shouldBe Set(FederationOption.FilterPushdown, FederationOption.LimitPushdown)
    FederationOptions.parse("").disabled shouldBe Set.empty
    val e = intercept[WvletLangException] {
      FederationOptions.parse("federation_everything")
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "federation_column_pruning"
  }

end FederatedQueryTest
