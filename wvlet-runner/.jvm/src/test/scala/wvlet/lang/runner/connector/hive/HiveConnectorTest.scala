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
package wvlet.lang.runner.connector.hive

import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.connector.QueryStats
import wvlet.lang.compiler.query.QueryMetric
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.connector.hive.HiveConnector
import wvlet.lang.connector.hive.HiveConnectorFactory
import wvlet.lang.model.DataType
import wvlet.lang.runner.HiveTestEnv
import wvlet.lang.runner.QueryExecutor
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.WvletScriptRunner
import wvlet.lang.runner.WvletScriptRunnerConfig
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.SqlTableRows
import wvlet.uni.test.TestTag.Integration
import wvlet.uni.test.UniTest

import java.sql.SQLException
import java.util.concurrent.atomic.AtomicReference

/** The Hive connector on a real HiveServer2, see [[HiveTestEnv]] */
class HiveConnectorTest extends UniTest:
  if HiveTestEnv.address.isEmpty then
    skip(HiveTestEnv.missingMessage)

  private lazy val hive: HiveConnector = HiveConnectorFactory
    .create(HiveTestEnv.connectorConfig, WorkEnv())
    .asInstanceOf[HiveConnector]

  private val schema = "wv_connector_test"

  override def beforeAll: Unit =
    hive.execute(s"drop schema if exists ${schema} cascade")
    hive.createSchema("hive", schema)

  override def afterAll: Unit =
    hive.execute(s"drop schema if exists ${schema} cascade")
    hive.close()

  test("should list schemas, tables, and the types of columns", Integration) {
    hive.execute(s"""create table ${schema}.typed_t(
        |id int, amt decimal(10,2), tags array<string>, m map<string,int>,
        |st struct<a:int,b:array<double>>, ts timestamp, dt date, v varchar(5))""".stripMargin)
    // `_` in the name looked up matches any letter to the driver
    hive.execute(s"create table ${schema}.typedxt(x int)")
    hive.listSchemas("hive").map(_.name) shouldContain schema
    hive.getSchema("hive", schema).isDefined shouldBe true
    hive.listTables("hive", schema).map(_.name).sorted shouldBe List("typed_t", "typedxt")
    hive.listTables("other", schema) shouldBe Nil

    val t = hive.getTableDef("hive", schema, "typed_t").get
    t.tableName shouldBe TableName(Some("hive"), Some(schema), "typed_t")
    t.columns.map(_.name) shouldBe List("id", "amt", "tags", "m", "st", "ts", "dt", "v")
    t.columns.take(4).map(_.dataType) shouldBe
      List("int", "decimal(10,2)", "array(string)", "map(string,int)").map(DataType.parse)
    hive.getTableDef("hive", schema, "missing") shouldBe None
    hive.dropTable("hive", schema, "typedxt")
    hive.listTableDefs("hive", schema).map(_.name) shouldBe List("typed_t")
  }

  test("should read values with their types", Integration) {
    val r =
      SqlTableRows.query(
        hive,
        """select * from (select 1 as id, cast(1.5 as decimal(10,2)) as amt, array(1, null) as xs,
        |map('a', array(1.5D)) as m, named_struct('x', 1, 'y', 'z') as st, cast(3 as tinyint) as t,
        |date '2024-01-02' as dt, timestamp '2024-01-02 03:04:05' as ts, cast(null as int) as n) as q
        |""".stripMargin,
        10
      )(using QueryProgressMonitor.noOp)
    r.schema.fields.map(_.name.name) shouldBe
      List("id", "amt", "xs", "m", "st", "t", "dt", "ts", "n")
    val row = r.rows.head.toString
    row shouldContain "1.50"
    row shouldContain "2024-01-02 03:04:05"
    row shouldContain "null"
  }

  private class LastStats extends QueryProgressMonitor:
    val last                                               = AtomicReference[QueryStats]()
    override def newQuery(sql: String): Unit               = {}
    override def reportProgress(metric: QueryMetric): Unit =
      metric match
        case s: QueryStats =>
          last.set(s)
        case _ =>

    override def close(): Unit = {}

  test("should report the time and tasks of a statement", Integration) {
    hive.execute(s"create table ${schema}.counted stored as parquet as select 1 as a")
    val monitor = LastStats()
    hive.runQuery(s"select a, count(*) from ${schema}.counted group by a") { rs =>
      rs.next() shouldBe true
    }(using monitor)
    val stats = monitor.last.get()
    (stats.elapsedMs.get > 0) shouldBe true
    (stats.splitsTotal.get >= 1) shouldBe true
    stats.splitsCompleted shouldBe stats.splitsTotal
    stats.rowsProcessed shouldBe Some(1L)
  }

  test("should stop a query from another thread", Integration) {
    val slow =
      """select count(*) from (select a.x + b.x + d.x as y
        |from (select posexplode(split(space(3000), ' ')) as (x, v)) a
        |cross join (select posexplode(split(space(3000), ' ')) as (x, v)) b
        |cross join (select posexplode(split(space(3000), ' ')) as (x, v)) d) q
        |where y % 7 = 1""".stripMargin
    @volatile
    var canceller: Thread = null
    val start             = System.nanoTime()
    intercept[SQLException] {
      hive.executeCancellable(
        slow,
        stmt =>
          canceller = Thread(() =>
            Thread.sleep(2000)
            stmt.cancel()
          )
          canceller.start()
        ,
        () => canceller.join()
      )
    }.getMessage shouldContain "cancel"
    ((System.nanoTime() - start) / 1000000000L < 30) shouldBe true
    // The connector goes on
    hive.runQuery("select 1")(_.next()) shouldBe true
  }

  private def withRunner[A](connectors: ConnectorConfig*)(body: (String => QueryResult) => A): A =
    val workEnv  = WorkEnv(s"target/hive-connector-test/${System.nanoTime()}")
    val profile  = Profile("hive-test", connectors)
    val provider = ConnectorProvider(workEnv)
    val threads  = ThreadManager()
    val runner   = WvletScriptRunner(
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
    try
      body { q =>
        val r =
          runner.runStatement(
            QueryRequest(query = q, querySelection = QuerySelection.All, isDebugRun = true)
          )(using QueryProgressMonitor.noOp)
        r.getError.foreach(e => throw e)
        r
      }
    finally
      runner.close()
      threads.close()
      provider.close()

  end withRunner

  test("should join a Hive table with other rows on the Wvlet engine", Integration) {
    hive.execute(s"create table ${schema}.fed_t as select 1 as id, 'open' as status, 5 as `order`")
    withRunner(
      ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true),
      HiveTestEnv.connectorConfig
    ) { run =>
      run(s"""from hive.${schema}.fed_t as h
           |join [[1, 'x'], [2, 'y']] as t(k, v) on h.id = t.k
           |select h.status, h.`order` as o, t.v
           |test _.rows should be [['open', 5, 'x']]""".stripMargin)
      run(s"from hive.${schema}.fed_t\ntest _.rows should be [[1, 'open', 5]]")
    }
  }

  test("should write to a table named with its catalog", Integration) {
    withRunner(HiveTestEnv.connectorConfig.copy(default = true)) { run =>
      run(s"from [[1], [2]] as t(a)\nsave to hive.${schema}.saved_t")
      run(s"from [[3]] as t(a)\nappend to hive.${schema}.saved_t")
      run(s"from hive.${schema}.saved_t\norder by a\ntest _.rows should be [[1], [2], [3]]")
    }
  }

  test("should refuse a tool call before it runs", Integration) {
    withRunner(
      HiveTestEnv.connectorConfig.copy(default = true),
      // Without the refusal, the call would fail on its missing settings
      ConnectorConfig(name = "chat", `type` = "slack")
    ) { run =>
      val e = intercept[WvletLangException](run("call chat.post_message(channel: 'c', text: 't')"))
      e.getMessage shouldContain "not supported on Hive"
    }
  }

end HiveConnectorTest
