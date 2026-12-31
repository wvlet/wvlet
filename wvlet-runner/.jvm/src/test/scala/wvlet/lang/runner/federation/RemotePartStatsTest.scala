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
import wvlet.lang.runner.connector.RemoteEstimate
import wvlet.lang.runner.connector.RemotePartStats
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.io.ByteArrayOutputStream
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.FiniteDuration

/**
  * Estimates of remote parts: a 10-row part on one DuckDB connector, a 60K-row part on another, and
  * a connector whose `maxRemoteRows` is below its table's rows
  */
class RemotePartStatsTest extends UniTest:

  private val dir = s"target/federation-stats-test/${System.nanoTime()}"
  java.io.File(dir).mkdirs()

  private val workEnv = WorkEnv(dir, logLevel = LogLevel.WARN)

  private def duckdb(name: String, properties: Map[String, Any] = Map.empty) = ConnectorConfig(
    name = name,
    `type` = "duckdb",
    catalog = Some("memory"),
    schema = Some("main"),
    properties = properties
  )

  private val small   = duckdb("small")
  private val large   = duckdb("large")
  private val guarded = duckdb("guarded", Map("maxRemoteRows" -> 1000))

  private val profile = Profile(
    "federation-stats",
    Seq(ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true), small, large, guarded)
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
    .getDBConnector(small)
    .execute("create table dims as select range as k, 'name' || range as name from range(10)")

  provider
    .getDBConnector(large)
    .execute("create table facts as select range % 100 as k, range as v from range(60000)")

  provider
    .getDBConnector(guarded)
    .execute("create table events as select range % 10 as k from range(5000)")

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

  private def withStats[A](stats: RemotePartStats)(body: => A): A =
    executor.setRemoteStats(stats)
    try body
    finally executor.setRemoteStats(RemotePartStats(RemotePartStats.defaultTimeout))

  private def withOptions[A](options: FederationOptions)(body: => A): A =
    executor.setFederationOptions(options)
    try body
    finally executor.setFederationOptions(FederationOptions())

  // The small part on the probe (left) side, where the engine keeps it when both are unknown
  private val join =
    """from small.dims as d
      |join large.facts as f on d.k = f.k
      |select n = count(*), total = f.v.sum""".stripMargin

  /** The remote scan the engine builds its hash table on: the more deeply nested one */
  private def buildSite(explain: String): String =
    val scans =
      explain
        .linesIterator
        .filter(_.contains("remote "))
        .map(l => l.takeWhile(_ == ' ').length -> l)
        .toSeq
    scans.size shouldBe 2
    val built = scans.maxBy(_._1)._2
    if built.contains("remote small") then
      "small"
    else
      "large"

  test("should show each part's estimate in explain") {
    val text = output(s"explain ${join}")
    text shouldContain "part 1 on small (~10 rows)"
    text shouldContain "part 2 on large (~60000 rows)"
    text shouldContain "engine plan"
  }

  test("should build the hash table on the part estimated smaller") {
    buildSite(output(s"explain ${join}")) shouldBe "small"
    withOptions(FederationOptions().withDisabled(FederationOption.RemoteStats)) {
      val text = output(s"explain ${join}")
      text shouldContain "rows unknown"
      buildSite(text) shouldBe "large"
    }
    run(join).toTSV shouldContain "6000\t179727000"
  }

  test("should treat a part as unknown when its estimate times out") {
    val calls = AtomicInteger(0)
    val slow  = RemotePartStats(
      FiniteDuration(50, TimeUnit.MILLISECONDS),
      (_, _, _) =>
        calls.incrementAndGet()
        Thread.sleep(30000)
        RemoteEstimate(Some(1))
    )
    withStats(slow) {
      val started = System.nanoTime()
      run(join).toTSV shouldContain "6000\t179727000"
      output(s"explain ${join}") shouldContain "part 2 on large (rows unknown)"
      (System.nanoTime() - started) < TimeUnit.SECONDS.toNanos(20) shouldBe true
      // An estimate that is canceled before its thread starts isn't counted
      calls.get() <= 4 shouldBe true
    }
  }

  test("should treat a part as unknown when its estimate fails") {
    val failing = RemotePartStats(
      RemotePartStats.defaultTimeout,
      (_, _, _) => throw IllegalStateException("no stats")
    )
    withStats(failing) {
      run(join).toTSV shouldContain "6000\t179727000"
    }
  }

  test("should fetch the estimate of one part once per statement") {
    val calls    = AtomicInteger(0)
    val counting = RemotePartStats(
      RemotePartStats.defaultTimeout,
      (db, sql, cancel) =>
        calls.incrementAndGet()
        RemotePartStats.fetch(db, sql, cancel)
    )
    val db        = provider.getDBConnector(large)
    val statement = counting.forStatement()
    statement.of(db, "select * from facts")().rows shouldBe Some(60000L)
    statement.of(db, "select * from facts")().rows shouldBe Some(60000L)
    calls.get() shouldBe 1
    // Another statement asks again, as the table may have changed
    counting.forStatement().of(db, "select * from facts")()
    calls.get() shouldBe 2
  }

  test("should fail before any remote query when estimates exceed maxRemoteRows") {
    val e = intercept[WvletLangException] {
      run("""from guarded.events as e
          |join small.dims as d on e.k = d.k
          |select d.name""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
    // The plan-time message, not the one counting rows as they arrive
    e.getMessage shouldContain "would read about 5000 rows"
    e.getMessage shouldContain "connector 'guarded'"
    e.getMessage shouldContain "events"
    e.getMessage shouldContain "maxRemoteRows"
    // Without estimates, the rows are counted as they arrive
    withOptions(FederationOptions().withDisabled(FederationOption.RemoteStats)) {
      val e = intercept[WvletLangException] {
        run("""from guarded.events as e
            |join small.dims as d on e.k = d.k
            |select d.name""".stripMargin)
      }
      e.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
      e.getMessage shouldContain "read more than 1000 rows from connector 'guarded'"
    }
    // A filter brings the estimate under the limit
    run("""from guarded.events as e
        |join small.dims as d on e.k = d.k
        |where e.k = 1
        |select n = count(*)""".stripMargin).toTSV shouldContain "500"
  }

  test("should read Trino's SHOW STATS rows") {
    val e = RemotePartStats.trinoEstimate(
      Seq(
        "column_name",
        "data_size",
        "distinct_values_count",
        "nulls_fraction",
        "row_count",
        "low_value",
        "high_value"
      ),
      Seq(
        Seq(Some("k"), None, Some("100.0"), Some("0.0"), None, Some("0"), Some("99")),
        Seq(Some("name"), Some("600.0"), Some("NaN"), Some("0.0"), None, None, None),
        Seq(None, None, None, None, Some("60000.0"), None, None)
      )
    )
    e.rows shouldBe Some(60000L)
    e.distinct shouldBe Map("k" -> 100.0)
    RemotePartStats.trinoEstimate(Seq("column_name", "row_count"), Seq.empty).isUnknown shouldBe
      true
  }

  test("should read the root cardinality of a DuckDB JSON plan") {
    val json =
      """[{"name": "PROJECTION", "children": [{"name": "SEQ_SCAN ",
        |  "extra_info": {"Table": "t", "Estimated Cardinality": "42"}, "children": []}],
        |  "extra_info": {"Projections": "k"}}]""".stripMargin
    RemotePartStats.duckdbEstimate(json).rows shouldBe Some(42L)
    // Below a node without an estimate other than a projection (a limit), the rows are unknown
    RemotePartStats
      .duckdbEstimate("""[{"name": "STREAMING_LIMIT", "children": [{"name": "SEQ_SCAN ",
          |  "extra_info": {"Estimated Cardinality": "5000"}, "children": []}]}]""".stripMargin)
      .isUnknown shouldBe true
    RemotePartStats.duckdbEstimate("not json").isUnknown shouldBe true
  }

end RemotePartStatsTest
