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

import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.LazyCatalog
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

/**
  * Per-call cost of a point read and a single-row update through Wvlet statements, next to the same
  * work through the keyed-table transaction API. Runs only with OLTP_BENCH set, e.g.
  * `OLTP_BENCH=20000 ./sbt "runnerJVM/testOnly *OltpCallOverheadTest"`
  */
class OltpCallOverheadTest extends UniTest:
  private val calls = sys.env.get("OLTP_BENCH").flatMap(_.toIntOption)

  test("should report the per-call cost of point reads and updates") {
    calls match
      case None =>
        skip("Set OLTP_BENCH=<calls> to measure")
      case Some(n) =>
        measure(n)
  }

  private def measure(n: Int): Unit =
    // An empty work folder, so compiling reads no other source files
    val workEnv = WorkEnv(path = "target/oltp-bench", logLevel = LogLevel.WARN)
    val app     = ConnectorConfig(
      name = "app",
      `type` = "oltp",
      properties = Map(
        "ddl" -> "create table accounts (id bigint primary key, name text, balance bigint);"
      )
    )
    val profile  = Profile("bench", Seq(ConnectorConfig(name = "wvlet", `type` = "wvlet"), app))
    val provider = ConnectorProvider(workEnv)
    val threads  = ThreadManager()
    def runnerOf(planCache: Boolean) = WvletScriptRunner(
      workEnv,
      WvletScriptRunnerConfig(
        interactive = false,
        profile = profile,
        catalog = None,
        schema = None,
        precompileSourcePaths = false
      ).withPlanCache(planCache),
      QueryExecutor(provider, profile, workEnv),
      threads
    )
    val runners = Seq("compiled" -> runnerOf(false), "cached" -> runnerOf(true))
    val store   = provider.getConnector(app).keyedTables.get
    val rows    = 1000

    def run(runner: WvletScriptRunner, q: String): QueryResult =
      val r =
        runner.runStatement(QueryRequest(query = q, isDebugRun = false))(using
          QueryProgressMonitor.noOp
        )
      r.getError.foreach(e => throw e)
      r

    try
      val load = store.begin()
      (0 until rows).foreach(i => load.put("accounts", Array[Any](i.toLong, s"u${i}", 100L)))
      load.commit()

      // Microseconds per call of `body(i)`, after a warm-up of the same length
      def perCall(label: String)(body: Int => Unit): Unit =
        (0 until n).foreach(body)
        val start = System.nanoTime()
        (0 until n).foreach(body)
        val us = (System.nanoTime() - start) / 1000.0 / n
        info(f"${label}%-52s ${us}%10.1f us/call")

      perCall("api: get") { i =>
        val t = store.begin()
        t.get("accounts", Seq((i % rows).toLong))
        t.rollback()
      }
      perCall("api: get + put + commit") { i =>
        val t = store.begin()
        val r = t.get("accounts", Seq((i % rows).toLong)).get
        r(2) = r(2).asInstanceOf[Long] + 1
        t.put("accounts", r)
        t.commit()
      }
      // Parsing and typing alone, which a cached plan skips
      val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = workEnv))
      compiler.addConnectorCatalog(
        "app",
        LazyCatalog(
          "app",
          app.dbType,
          () => ConnectorCatalogs.catalogOf(provider.getConnector(app), app, "app", "main")
        ),
        "main"
      )
      perCall("compile: from app.accounts where id = <k>") { i =>
        val r = compiler.compileSingleUnit(
          CompilationUnit.fromWvletString(s"from app.accounts where id = ${i % rows}")
        )
        if r.hasFailures then
          throw r.failureException
      }
      runners.foreach { (mode, runner) =>
        perCall(s"wvlet ${mode}: from app.accounts where id = <k>") { i =>
          run(runner, s"from app.accounts where id = ${i % rows}")
        }
        perCall(s"wvlet ${mode}: ... where id = <k> update balance") { i =>
          run(runner, s"from app.accounts where id = ${i % rows} update balance = balance + 1")
        }
      }
    finally
      runners.foreach(_._2.close())
      threads.close()
      provider.close()
    end try

  end measure

end OltpCallOverheadTest
