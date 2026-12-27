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
package wvlet.lang.runner.connector.trino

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
import wvlet.uni.control.Control
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

/**
  * Temporary copies of a pinned model's inputs on Trino: a connector without `stagingSchema` fails
  * with the hint error, and one with it copies the input into that schema and drops it afterwards
  */
class TrinoPinnedCopyTest extends UniTest:
  private val server = TestTrinoServer().withMemoryPlugin
  private val dir    = s"target/trino-pinned-copy-test/${System.nanoTime()}"
  java.io.File(dir).mkdirs()
  private val workEnv = WorkEnv(dir, logLevel = LogLevel.WARN)

  private def trino(name: String, properties: Map[String, Any]) = ConnectorConfig(
    name = name,
    `type` = "trino",
    user = Some("test"),
    password = Some(""),
    host = Some(server.address),
    catalog = Some("memory"),
    schema = Some("main"),
    properties =
      Map("useSSL" -> false, "shipMaxRows" -> 10, "acceptLocalRows" -> true) ++ properties
  )

  private val td       = trino("td", Map.empty)
  private val tdStaged = trino("td_staged", Map("stagingSchema" -> "memory.staging"))

  private val profile = Profile(
    "trino-copies",
    Seq(ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true), td, tdStaged)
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

  private val trinoDb = provider.getDBConnector(td)
  trinoDb.createSchema("memory", "main")
  trinoDb.createSchema("memory", "staging")

  run(s"create database '${dir}/dims' as dims")
  run(
    (0 until 100)
      .map(i => s"[${i}, 'label ${i % 10}', ${i}.5]")
      .mkString("from [", ", ", "] as t(k, label, score)") + "\nsave to dims.main.labels"
  )

  override def afterAll: Unit = Control.closeResources(runner, threads, provider, server)

  private def run(q: String): QueryResult =
    val result =
      runner.runStatement(
        QueryRequest(query = q, querySelection = QuerySelection.All, isDebugRun = true)
      )(using QueryProgressMonitor.noOp)
    result.getError.foreach(e => throw e)
    result

  private def model(connector: String): String =
    s"""model label_counts in ${connector} = {
       |  from dims.main.labels as l
       |  group by l.label
       |  agg _.count as n
       |}
       |from label_counts
       |order by label""".stripMargin

  test("should name the input, its rows, the limits, and stagingSchema without a staging schema") {
    val e = intercept[WvletLangException](run(model("td")))
    e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    e.getMessage shouldContain "dims.main.labels"
    e.getMessage shouldContain "100 rows"
    e.getMessage shouldContain "shipMaxRows 10"
    e.getMessage shouldContain "shipMaxBytes"
    e.getMessage shouldContain "stagingSchema"
  }

  test("should copy the input into the staging schema and drop it afterwards") {
    val tsv = run(model("td_staged")).toTSV
    tsv.split("\n").length shouldBe 11
    tsv shouldContain "label 0\t10"
    executor.lastCopies.size shouldBe 1
    executor.lastCopies.head shouldContain "memory.staging._wv_copy_"
    trinoDb.listTables("memory", "staging").map(_.name).filter(_.startsWith("_wv_copy_")) shouldBe
      Nil
  }

end TrinoPinnedCopyTest
