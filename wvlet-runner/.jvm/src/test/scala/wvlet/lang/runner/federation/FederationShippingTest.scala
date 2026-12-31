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
import wvlet.lang.model.DataType
import wvlet.lang.runner.QueryExecutor
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.WvletScriptRunner
import wvlet.lang.runner.WvletScriptRunnerConfig
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.io.ByteArrayOutputStream
import scala.util.Try

/**
  * Small-side shipping: small inputs of joins with a remote part are inlined into the remote query
  * as typed `VALUES`. The engine is active with an imported L-Store database; `duck` holds the fact
  * table, `west` doesn't let its rows ship, `shared` does, and `tight` inlines at most 10 rows.
  * They accept local rows, and `closed`, `capped`, and `west` keep the default
  */
class FederationShippingTest extends UniTest:

  private val dir = s"target/federation-shipping-test/${System.nanoTime()}"
  java.io.File(dir).mkdirs()

  private val workEnv = WorkEnv(dir, logLevel = LogLevel.WARN)

  private def duckdb(name: String, properties: Map[String, Any] = Map.empty) = ConnectorConfig(
    name = name,
    `type` = "duckdb",
    catalog = Some("memory"),
    schema = Some("main"),
    properties = properties
  )

  private val local    = Map[String, Any]("acceptLocalRows" -> true)
  private val duck     = duckdb("duck", local)
  private val west     = duckdb("west")
  private val shared   = duckdb("shared", Map("shipRows" -> true))
  private val tight    = duckdb("tight", local + ("shipMaxRows" -> 10))
  private val noCopies = duckdb("no_copies", local ++ Map("shipMaxRows" -> 10, "copyMaxRows" -> 50))
  private val relay    = duckdb("relay", local + ("shipRows" -> true))
  private val closed   = duckdb("closed")
  private val capped   = duckdb("capped", Map("maxRemoteRows" -> 100))

  private val app = ConnectorConfig(
    name = "app",
    `type` = "oltp",
    properties = Map("ddl" -> "create table kept (id bigint primary key, v text);")
  )

  private val profile = Profile(
    "shipping",
    Seq(
      ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true),
      duck,
      west,
      shared,
      tight,
      noCopies,
      relay,
      closed,
      capped,
      app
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
      precompileSourcePaths = false,
      resultLimit = Int.MaxValue
    ),
    executor,
    threads
  )

  private val facts =
    "create table facts as select range as id, range % 100 as k, " +
      "(range % 7)::decimal(10, 2) as amount from range(2000)"

  List(duck, tight, noCopies, closed, capped).foreach(c =>
    provider.getDBConnector(c).execute(facts)
  )

  provider
    .getDBConnector(west)
    .execute("create table regions as select * from (values (1, 'north'), (2, 'south')) t(k, r)")

  provider
    .getDBConnector(shared)
    .execute("create table codes as select * from (values (1, 'one'), (2, 'two')) t(k, code)")

  run(s"create database '${dir}/dims' as dims")
  run(
    (0 until 100)
      .map(i => s"[${i}, 'label ${i % 10}']")
      .mkString("from [", ", ", "] as t(k, label)") + "\nsave to dims.main.labels"
  )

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

  private def withOptions[A](options: FederationOptions)(body: => A): A =
    executor.setFederationOptions(options)
    try body
    finally executor.setFederationOptions(FederationOptions())

  private val noShipping = FederationOptions().withDisabled(FederationOption.ShipSmallSide)

  /** Rows of a statement, and the remote queries it sent */
  private def runShipped(q: String): (String, List[(String, String)]) =
    val tsv = run(q).toTSV
    (tsv, executor.lastRemoteQueries)

  private val labelTotals =
    """from duck.facts as f
      |join dims.main.labels as l on f.k = l.k
      |select l.label as label, f.amount as amount
      |group by label
      |agg amount.sum as total, _.count as n
      |order by label""".stripMargin

  test("should send one remote query with the join and aggregation of a 100-row L-Store table") {
    val (tsv, queries) = runShipped(labelTotals)
    queries.size shouldBe 1
    val (site, sql) = queries.head
    site shouldBe "duck"
    sql shouldContain "values"
    sql shouldContain "join"
    sql shouldContain "group by"
    sql shouldContain "sum("
    // Only the aggregated rows come back: one per label
    tsv.split("\n").length shouldBe 11
    tsv shouldContain "label 0\t"
    withOptions(noShipping) {
      val (expected, unshipped) = runShipped(labelTotals)
      expected shouldBe tsv
      unshipped.size shouldBe 1
      unshipped.head._2 shouldNotContain "join"
      unshipped.head._2 shouldNotContain "values"
    }
  }

  test("should show each shipment in explain") {
    val text = output(s"explain ${labelTotals}")
    text shouldContain "-- ships dims.main.labels into duck as inline VALUES"
    text shouldContain "1,000 rows"
    text shouldContain "rows of dims.main.labels, read at run time"
  }

  test("should ship the left input of an inner join into the right input's part") {
    val (tsv, queries) = runShipped("""from dims.main.labels as l
        |join duck.facts as f on l.k = f.k
        |where l.label = 'label 3'
        |agg _.count as n""".stripMargin)
    queries.map(_._1) shouldBe List("duck")
    queries.head._2 shouldContain "values"
    tsv shouldContain "200"
  }

  test("should ship only the null-supplying input of a LEFT join") {
    val (shipped, queries) = runShipped("""from duck.facts as f
        |left join dims.main.labels as l on f.k = l.k + 5
        |where f.id < 10
        |select f.id, l.label
        |order by id""".stripMargin)
    queries.head._2 shouldContain "values"
    shipped shouldContain "5\tlabel 0"
    shipped shouldContain "4\t\n"
    // The preserved engine input of a LEFT join stays on the engine
    val (kept, read) = runShipped("""from dims.main.labels as l
        |left join duck.facts as f on l.k = f.k
        |agg _.count as n""".stripMargin)
    read.foreach((_, sql) => sql shouldNotContain "values")
    kept shouldContain "2000"
  }

  test("should ship another connector's rows only with its shipRows") {
    val (unshipped, read) = runShipped(
      "from duck.facts as f join west.regions as r on f.k = r.k agg _.count as n"
    )
    read.map(_._1).sorted shouldBe List("duck", "west")
    read.foreach((_, sql) => sql shouldNotContain "values")
    unshipped shouldContain "40"
    val (shipped, queries) = runShipped(
      "from duck.facts as f join shared.codes as c on f.k = c.k agg _.count as n"
    )
    // The shipped connector's rows are read first, then inlined into duck's query
    queries.map(_._1) shouldBe List("shared", "duck")
    queries.last._2 shouldContain "values"
    shipped shouldContain "40"
  }

  test("should ship the inputs of a pinned model that another model reads") {
    for c <- List(duck, relay) do
      provider.getDBConnector(c).execute(s"create table origin as select '${c.name}' as v")
    run("use connector duck")
    try
      // Both catalogs are named memory, so an input that isn't shipped reads duck's own table
      val models = "model far in duck = { from relay.origin }\nmodel near = { from far }\n"
      for (m, i) <- List("far", "near").zipWithIndex do
        run(s"${models}from ${m}").toTSV shouldContain "relay"
        run(s"${models}from ${m} save to shipped${i}")
        run(s"from shipped${i}").toTSV shouldContain "relay"
    finally
      run("use connector wvlet")
  }

  test("should ship the inputs of a pinned model to an append to an OLTP table") {
    for c <- List(duck, relay) do
      provider
        .getDBConnector(c)
        .execute(s"create table keyed_origin as select 1 as id, '${c.name}' as v")
    run("model far_keyed in duck = { from relay.keyed_origin }\nfrom far_keyed append to app.kept")
    run("from app.kept").toTSV shouldContain "relay"
  }

  test("should append more rows to an OLTP table than maxRemoteRows, which is for queries") {
    run("from capped.facts where id < 500 select id + 100 as id, 'x' as v append to app.kept")
    run("from app.kept where v = 'x' agg _.count as n").toTSV shouldContain "500"
    // A query of the same rows that needs them here is still limited
    intercept[WvletLangException](
      run("from capped.facts as f join duck.facts as d on f.id = d.id where f.id < 500 select f.id")
    ).statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
  }

  test("should not ship for a save that has nothing to save") {
    run("from [[1]] as t(x) save to kept_rows")
    // `closed` accepts no local rows, so a save that ran would fail
    val model = "model shut in closed = { from wvlet.kept_rows }\nfrom shut save to "
    intercept[WvletLangException](run(s"${model}new_rows"))
    run(s"${model}kept_rows if not exists")
  }

  test("should save more shipped rows than maxRemoteRows, which is for queries") {
    val profileOfTwo = Profile(
      "two-engines",
      Seq(
        ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true),
        ConnectorConfig(name = "w2", `type` = "wvlet", catalog = Some("w2cat")),
        duck,
        duckdb("limited", Map("shipRows" -> true, "maxRemoteRows" -> 100))
      )
    )
    val twoProvider = ConnectorProvider(workEnv)
    val twoRunner   = WvletScriptRunner(
      workEnv,
      WvletScriptRunnerConfig(
        interactive = false,
        profile = profileOfTwo,
        catalog = None,
        schema = None,
        precompileSourcePaths = false,
        resultLimit = Int.MaxValue
      ),
      QueryExecutor(twoProvider, profileOfTwo, workEnv),
      threads
    )
    def runTwo(q: String): QueryResult =
      val result =
        twoRunner.runStatement(
          QueryRequest(query = q, querySelection = QuerySelection.All, isDebugRun = true)
        )(using QueryProgressMonitor.noOp)
      result.getError.foreach(e => throw e)
      result
    try
      twoProvider
        .getDBConnector(profileOfTwo.connectors.last)
        .execute("create table many as select range as x from range(500)")
      runTwo("use connector w2")
      runTwo("from [['second']] as t(v) save to on_w2")
      runTwo("use connector duck")
      runTwo("model big in duck = { from limited.many }\nfrom big save to all_of_many")
      runTwo("from all_of_many agg _.count as n").toTSV shouldContain "500"
      // An input on the engine that isn't the profile's first
      runTwo("model from_w2 in duck = { from w2.on_w2 }\nfrom from_w2 save to copy_of_w2")
      runTwo("from copy_of_w2").toTSV shouldContain "second"
    finally
      twoRunner.close()
      twoProvider.close()
  }

  test("should refuse to save SQL of another connector") {
    run("use connector duck")
    try
      val e = intercept[WvletLangException](
        run("from sql\"select 'relay' as v\" in relay save to raw_rows")
      )
      e.getMessage shouldContain "runs on relay"
      run("from sql\"select 'own' as v\" in duck save to raw_rows")
      run("from raw_rows").toTSV shouldContain "own"
    finally
      run("use connector wvlet")
  }

  /** The queries that reached a DuckDB connector while `body` ran */
  private def queriesOf(c: ConnectorConfig)(body: => Unit): List[String] =
    val db = provider.getDBConnector(c)
    db.execute("call enable_logging('QueryLog')")
    try
      body
      db.runQuery("select message from duckdb_logs where type = 'QueryLog'") { rs =>
        val b = List.newBuilder[String]
        while rs.next() do
          b += rs.getString(1)
        b.result()
      }(using QueryProgressMonitor.noOp)
    finally
      db.execute("call disable_logging()")
      db.execute("call truncate_duckdb_logs()")

  private val csv =
    val file = java.io.File(s"${dir}/secrets.csv").getAbsoluteFile
    java.nio.file.Files.writeString(file.toPath, "k,name\n41,alpha\n43,beta\n")
    file.getPath

  run("from [[41], [43]] as t(k) save to dims.main.picked")

  // Each reads rows of the engine or a file, and matches 40 rows of facts. A statement over DuckDB
  // and files alone runs whole on DuckDB, so the file is read next to an engine table
  private def localQueries(c: String): List[(String, String)] = List(
    "engine table" ->
      s"from ${c}.facts as f join dims.main.picked as p on f.k = p.k agg _.count as n",
    "file" -> s"""from ${c}.facts as f
         |join '${csv}' as s on f.k = s.k
         |join dims.main.labels as l on s.k = l.k
         |agg _.count as n""".stripMargin,
    "values filtered by a table" -> s"""from ${c}.facts as f
         |join {
         |  from [[41], [43], [47]] as v(k)
         |  where v.k in (from dims.main.picked as p select p.k)
         |} as t on f.k = t.k
         |agg _.count as n""".stripMargin,
    "in subquery" -> s"""from ${c}.facts as f
         |where f.k in (from dims.main.picked as p select p.k)
         |agg _.count as n""".stripMargin
  )

  private def holdsKeys(sql: String): Boolean =
    sql.contains("\"k\" in") || sql.contains("\"k\" between")

  test("should send no local rows or join keys to a connector by default") {
    localQueries("closed").foreach { (name, q) =>
      val sent =
        queriesOf(closed) {
          run(q).toTSV.linesIterator.toList.last shouldBe "40"
        }
      sent.exists(_.contains("facts")) shouldBe true
      val leaks = sent.filter(q => q.contains("values") || holdsKeys(q))
      if leaks.nonEmpty then
        fail(s"${name} reached the connector: ${leaks.mkString("\n")}")
    }
  }

  test("should send local rows or join keys to a connector with acceptLocalRows") {
    localQueries("duck").foreach { (name, q) =>
      val sent =
        queriesOf(duck) {
          run(q).toTSV.linesIterator.toList.last shouldBe "40"
        }
      if !sent.exists(q => q.contains("values") || holdsKeys(q)) then
        fail(s"${name} was not sent: ${sent.mkString("\n")}")
    }
  }

  test("should ship values of the query to any connector") {
    // Next to a table of another connector, whose rows stay
    val (tsv, queries) = runShipped("""from closed.facts as f
        |join [[1], [2]] as v(k) on f.k = v.k
        |join west.regions as r on f.k = r.k
        |agg _.count as n""".stripMargin)
    queries.map(_._1).sorted shouldBe List("closed", "west")
    queries.toMap.apply("closed") shouldContain "values"
    queries.toMap.apply("west") shouldNotContain "values"
    tsv shouldContain "40"
  }

  test("should send another connector's join keys only with its shipRows") {
    def sent(dims: String): List[String] =
      queriesOf(closed) {
        run(s"from closed.facts as f where f.k in (from ${dims} as d select d.k) agg _.count as n")
          .toTSV shouldContain "40"
      }
    sent("west.regions").filter(holdsKeys) shouldBe Nil
    sent("shared.codes").exists(holdsKeys) shouldBe true
  }

  test("should not pass local rows sent to a pinned model on to a third connector") {
    def sentTo(c: ConnectorConfig): List[String] =
      val q =
        s"""model relayed in relay = { from dims.main.picked as p select p.k }
           |from ${c.name}.facts as f join relayed as m on f.k = m.k agg _.count as n""".stripMargin
      queriesOf(c)(run(q).toTSV shouldContain "40").filter(s =>
        s.contains("values") || holdsKeys(s)
      )
    sentTo(closed) shouldBe Nil
    sentTo(duck).nonEmpty shouldBe true
  }

  test("should fail a pinned model reading local rows without acceptLocalRows, naming it") {
    val sent =
      queriesOf(closed) {
        val e = intercept[WvletLangException] {
          run("""model labeled in closed = {
            |  from facts as f
            |  join dims.main.labels as l on f.k = l.k
            |  select f.id, l.label
            |}
            |from labeled""".stripMargin)
        }
        e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
        e.getMessage shouldContain "dims.main.labels"
        e.getMessage shouldContain "`acceptLocalRows: true`"
        e.getMessage shouldContain "connector closed"
      }
    sent.filter(s => s.contains("values") || s.contains("_wv_copy_")) shouldBe Nil
  }

  test("should say in explain which local inputs stay, and how to send them") {
    val text = output(s"explain ${labelTotals.replace("duck.", "closed.")}")
    text shouldNotContain "-- ships"
    text shouldContain "-- keeps the rows and join keys of dims.main.labels out of closed"
    text shouldContain "acceptLocalRows"
    output(s"explain ${labelTotals}") shouldNotContain "-- keeps"
  }

  test("should name acceptLocalRows when a kept input makes a connector send too many rows") {
    val e = intercept[WvletLangException] {
      run(labelTotals.replace("duck.", "capped."))
    }
    e.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
    e.getMessage shouldContain "maxRemoteRows"
    e.getMessage shouldContain "dims.main.labels"
    e.getMessage shouldContain "`acceptLocalRows: true`"
  }

  test("should join on the engine when an input is over the shipping limits") {
    val q =
      """from tight.facts as f
        |join dims.main.labels as l on f.k = l.k
        |agg _.count as n""".stripMargin
    val (tsv, queries) = runShipped(q)
    queries.foreach((_, sql) => sql shouldNotContain "values")
    tsv shouldContain "2000"
    // A filtered input fits
    val (filtered, shipped) = runShipped("""from tight.facts as f
        |join dims.main.labels as l on f.k = l.k
        |where l.k < 5
        |agg _.count as n""".stripMargin)
    shipped.head._2 shouldContain "values"
    filtered shouldContain "100"
  }

  test("should ship an empty input as a typed empty relation") {
    val (tsv, queries) = runShipped("""from duck.facts as f
        |join dims.main.labels as l on f.k = l.k
        |where l.k > 1000
        |agg _.count as n""".stripMargin)
    queries.head._2 shouldContain "where false"
    tsv shouldContain "0"
  }

  test("should inline a pinned model's input from another site") {
    val tsv =
      run("""model label_totals in duck = {
          |  from facts as f
          |  join dims.main.labels as l on f.k = l.k
          |  select l.label as label, f.amount as amount
          |  group by label
          |  agg amount.sum as total
          |}
          |from label_totals
          |order by label""".stripMargin).toTSV
    tsv.split("\n").length shouldBe 11
    tsv shouldContain "label 0\t"
    executor.lastCopies shouldBe Nil
  }

  private def copiesLeft(c: ConnectorConfig): Long =
    provider
      .getDBConnector(c)
      .runQuery(
        "select count(*) from duckdb_tables() where table_name like '\\_wv\\_copy\\_%' escape '\\'"
      ) { rs =>
        rs.next()
        rs.getLong(1)
      }(using QueryProgressMonitor.noOp)

  test("should copy a pinned model's input over the inline limits into a temporary table") {
    val tsv =
      run("""model joined in tight = {
          |  from facts as f
          |  join dims.main.labels as l on f.k = l.k
          |  select l.label as label
          |  group by label
          |  agg _.count as n
          |}
          |from joined
          |order by label""".stripMargin).toTSV
    tsv.split("\n").length shouldBe 11
    tsv shouldContain "label 0\t200"
    executor.lastCopies.size shouldBe 1
    executor.lastCopies.head shouldContain "_wv_copy_"
    copiesLeft(tight) shouldBe 0L
  }

  test("should read a 100K-row engine input through a temporary copy on DuckDB") {
    val file = java.io.File(s"${dir}/big.parquet").getAbsolutePath
    provider
      .getDBConnector(duck)
      .execute(
        s"copy (select range as id, range % 1000 as k from range(100000)) to '${file}' (format parquet)"
      )
    run(s"from '${file}' save to dims.main.big")
    val tsv =
      run("""model big_totals in duck = {
          |  from dims.main.big as b
          |  join facts as f on b.k = f.id
          |  agg _.count as n, b.id.sum as total
          |}
          |from big_totals""".stripMargin).toTSV
    // ids 0..99,999 whose k (id % 1000) matches one of the 2,000 fact ids: every row
    tsv shouldContain "100000\t4999950000"
    executor.lastCopies.size shouldBe 1
    copiesLeft(duck) shouldBe 0L
  }

  test("should drop a temporary copy when the pinned query fails") {
    val e = intercept[WvletLangException] {
      run("""model broken in tight = {
          |  from facts as f
          |  join dims.main.labels as l on f.k = l.k
          |  select l.label::int as n
          |}
          |from broken""".stripMargin)
    }
    executor.lastCopies.size shouldBe 1
    copiesLeft(tight) shouldBe 0L
  }

  test("should drop a temporary copy when the statement is cancelled") {
    val file = java.io.File(s"${dir}/many.parquet").getAbsolutePath
    provider
      .getDBConnector(duck)
      .execute(s"copy (select range as k from range(50000)) to '${file}' (format parquet)")
    run(s"from '${file}' save to dims.main.many")
    // 10 rows per insert: 5,000 inserts, so the copy is still loading when the cancel arrives
    var error: Option[Throwable] = None
    val thread                   = Thread(() =>
      error =
        Try(run("""model counted in tight = {
            |  from dims.main.many as m
            |  join facts as f on m.k = f.id
            |  agg _.count as n
            |}
            |from counted""".stripMargin)).failed.toOption
    )
    thread.start()
    val deadline = System.currentTimeMillis() + 60000
    while copiesLeft(tight) == 0L && thread.isAlive && System.currentTimeMillis() < deadline do
      Thread.sleep(5)
    thread.interrupt()
    thread.join(60000)
    error.isDefined shouldBe true
    error.get match
      case e: WvletLangException =>
        e.statusCode shouldBe StatusCode.QUERY_CANCELLED
      case other =>
        fail(s"Expected a cancelled query: ${other}")
    copiesLeft(tight) shouldBe 0L
  }

  test("should fail a pinned model whose input is over its copy limit, naming it") {
    val e = intercept[WvletLangException] {
      run("""model joined in no_copies = {
          |  from facts as f
          |  join dims.main.labels as l on f.k = l.k
          |  select f.id, l.label
          |}
          |from joined""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    e.getMessage shouldContain "dims.main.labels"
    e.getMessage shouldContain "100 rows"
    e.getMessage shouldContain "shipMaxRows 10"
    e.getMessage shouldContain "copyMaxRows 50"
  }

  test("should fail a pinned model reading rows that may not leave their connector") {
    val e = intercept[WvletLangException] {
      run("""model regional in duck = {
          |  from facts as f
          |  join west.regions as r on f.k = r.k
          |  select f.id, r.r
          |}
          |from regional""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "west.regions"
    e.getMessage shouldContain "shipRows: true"
  }

  test("should round-trip the type matrix through inline VALUES on DuckDB") {
    val types = Seq(
      DataType.LongType,
      DataType.IntType,
      DataType.DecimalType.of(38, 10),
      DataType.TimestampType(DataType.TimestampField.TIMESTAMP, withTimeZone = false),
      DataType.DateType,
      DataType.StringType,
      DataType.BooleanType,
      DataType.DoubleType
    )
    val rows = Seq(
      IndexedSeq[Any](
        9007199254740993L,
        -42L,
        "1234567890123456789012345678.0123456789",
        "2024-02-29 12:34:56.123456",
        "2024-02-29",
        "it's a \\ back'slash 日本",
        true,
        1.5
      ),
      IndexedSeq[Any](null, null, null, null, null, null, null, null),
      IndexedSeq[Any](
        -1L,
        0L,
        "-0.0000000001",
        "1970-01-01 00:00:00",
        "1970-01-01",
        "",
        false,
        Double.NaN
      ),
      IndexedSeq[Any](null, null, null, null, null, null, null, Double.NegativeInfinity)
    )
    val sql = FederationShipping.render(DBType.DuckDB, types, rows).get
    sql shouldContain "cast('1234567890123456789012345678.0123456789' as decimal(38, 10))"
    val names = (1 to types.size).map(i => s"c${i}").mkString(", ")
    val read  =
      provider
        .getDBConnector(duck)
        .runQuery(
          s"select ${(1 to types.size).map(i => s"cast(c${i} as varchar)").mkString(", ")} " +
            s"from ${sql} as t(${names})"
        ) { rs =>
          val b = Seq.newBuilder[Seq[String]]
          while rs.next() do
            b += (1 to types.size).map(i => rs.getString(i))
          b.result()
        }
    read shouldBe
      Seq(
        Seq(
          "9007199254740993",
          "-42",
          "1234567890123456789012345678.0123456789",
          "2024-02-29 12:34:56.123456",
          "2024-02-29",
          "it's a \\ back'slash 日本",
          "true",
          "1.5"
        ),
        Seq(null, null, null, null, null, null, null, null),
        Seq("-1", "0", "-0.0000000001", "1970-01-01 00:00:00", "1970-01-01", "", "false", "nan"),
        Seq(null, null, null, null, null, null, null, "-inf")
      )
    // A typed empty relation keeps the column types
    val empty = FederationShipping.render(DBType.DuckDB, types, Nil).get
    provider
      .getDBConnector(duck)
      .runQuery(s"describe select * from ${empty} as t(${names})") { rs =>
        val b = Seq.newBuilder[String]
        while rs.next() do
          b += rs.getString("column_type")
        b.result() shouldBe
          Seq(
            "BIGINT",
            "INTEGER",
            "DECIMAL(38,10)",
            "TIMESTAMP",
            "DATE",
            "VARCHAR",
            "BOOLEAN",
            "DOUBLE"
          )
      }
  }

  test("should write literals by each dialect's rules") {
    val ts = DataType.TimestampType(DataType.TimestampField.TIMESTAMP, withTimeZone = false)
    FederationShipping.literal(DBType.Trino, ts, "2024-01-01 00:00:00.5", typed = false) shouldBe
      Some("cast('2024-01-01 00:00:00.5' as timestamp(6))")
    FederationShipping.literal(DBType.Snowflake, ts, "2024-01-01 00:00:00", typed = false) shouldBe
      Some("cast('2024-01-01 00:00:00' as timestamp_ntz(6))")
    FederationShipping.literal(
      DBType.Snowflake,
      DataType.StringType,
      "a\\b'c",
      typed = false
    ) shouldBe Some("'a\\\\b''c'")
    FederationShipping.literal(DBType.Trino, DataType.StringType, "a\\b'c", typed = false) shouldBe
      Some("'a\\b''c'")
    FederationShipping.literal(DBType.Trino, DataType.LongType, null, typed = true) shouldBe
      Some("cast(null as bigint)")
    FederationShipping.literal(DBType.Trino, DataType.LongType, 5L, typed = false) shouldBe
      Some("5")
    FederationShipping.literal(
      DBType.Snowflake,
      DataType.DecimalType.of(38, 10),
      "1.0000000001",
      typed = false
    ) shouldBe Some("cast('1.0000000001' as decimal(38, 10))")
    // Types without a portable literal don't ship
    FederationShipping.sqlType(
      DBType.Trino,
      DataType.TimestampType(DataType.TimestampField.TIMESTAMP, withTimeZone = true)
    ) shouldBe None
  }

end FederationShippingTest
