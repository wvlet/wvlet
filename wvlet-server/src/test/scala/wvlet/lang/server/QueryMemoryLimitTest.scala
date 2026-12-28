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
package wvlet.lang.server

import wvlet.lang.api.v1.frontend.FrontendApi.QueryInfoRequest
import wvlet.lang.api.v1.query.QueryInfo
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.engine.distributed.WorkerLauncher
import wvlet.lang.engine.exec.MemoryPool
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.WvletScriptRunnerConfig
import wvlet.lang.runner.activity.InMemoryItemStore
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.test.UniTest

import java.nio.file.Files

/** Large queries on a server with the default limits and a small heap, in a JVM of its own */
class QueryMemoryLimitTest extends UniTest:
  test("should fail a query over the default limit before the heap runs out") {
    val p = ProcessBuilder(
      s"${System.getProperty("java.home")}/bin/java",
      "-Xmx256m",
      "-cp",
      WorkerLauncher.LocalProcess.currentClasspath,
      "wvlet.lang.server.QueryMemoryProbe"
    ).redirectErrorStream(true).start()
    val out = String(p.getInputStream.readAllBytes())
    p.waitFor()
    val results = out.linesIterator.filter(_.startsWith("probe ")).toList
    if results.size != QueryMemoryProbe.queries.size + 1 ||
      results.init.exists(!_.contains("exceeded its memory limit")) ||
      !results.last.contains("FINISHED")
    then
      fail(out)
  }

/** Runs each query on a server's query service and prints how it ended */
object QueryMemoryProbe:
  // Each keeps far more than the limit in an operator that can't spill
  val queries: List[(String, String)] = List(
    "except" ->
      "select count(*) from (select l_orderkey, l_comment from tpch.sf1.lineitem except select 1, 'a')",
    "list"   -> "select length(array_agg(l_comment)) from tpch.sf1.lineitem",
    "text"   -> "select length(string_agg(l_comment, ',')) from tpch.sf1.lineitem",
    "window" ->
      "select max(n) from (select row_number() over (order by l_comment, l_orderkey) as n, sum(l_quantity) over () as s from tpch.sf1.lineitem)",
    "as-of join" ->
      "select count(*) from tpch.sf1.orders o asof join tpch.sf1.lineitem l on o.o_custkey = l.l_partkey and o.o_orderkey >= l.l_orderkey"
  )

  def main(args: Array[String]): Unit =
    val dir      = Files.createTempDirectory("query-memory-probe")
    val workEnv  = WorkEnv(path = dir.toString)
    val provider = ConnectorProvider(workEnv)
    val threads  = ThreadManager()
    val config   = QueryManagerConfig()
    MemoryPool.setProcessPool(config.newMemoryPool())
    val engine   = ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true)
    val sessions = ScriptRunnerSessions(
      workEnv,
      WvletScriptRunnerConfig(
        interactive = false,
        profile = Profile(name = "test", connectors = Seq(engine)),
        catalog = None,
        schema = None
      ),
      provider,
      threads,
      TaskQueue(InMemoryItemStore()),
      ScriptRunnerSessions.DefaultIdleTimeout
    )
    val service = QueryService(sessions, config, QueryEventListener.noOp, QueryIdGenerator())

    def run(name: String, sql: String): Unit =
      val start = System.currentTimeMillis()
      val id    = service.enqueue(QueryRequest(query = sql, language = Some("sql"))).queryId
      def info: QueryInfo = service.fetchNext(QueryInfoRequest(id, "0"))
      while !info.status.isFinished && System.currentTimeMillis() - start < 60000 do
        Thread.sleep(20)
      val error = info.errors.map(_.message).mkString(" ").replaceAll("\\s+", " ")
      println(s"probe ${name}: ${info.status} in ${System.currentTimeMillis() - start} ms ${error}")

    queries.foreach(run(_, _))
    run("a small query afterwards", "select count(*) from tpch.tiny.nation")
    // Threads of the services would keep the process alive
    Runtime.getRuntime.halt(0)

  end main

end QueryMemoryProbe
