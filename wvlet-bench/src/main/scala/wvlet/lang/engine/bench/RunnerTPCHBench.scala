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
package wvlet.lang.engine.bench

import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.QueryExecutor
import wvlet.uni.log.LogSupport

/**
  * The TPC-H queries of spec/tpch through the runner's [[QueryExecutor]] on DuckDB, with DuckDB's
  * generated data (`engine-bench runner`): compile time, then the min, median, and max of `runs`
  * executions per query after one warm-up. No assertion; the numbers are logged.
  */
object RunnerTPCHBench extends LogSupport:

  def run(sf: Double, runs: Int): Unit =
    val specPath = "spec/tpch"
    val workEnv  = WorkEnv(path = specPath, logLevel = logger.getLogLevel)
    val profile  = Profile
      .defaultDuckDBProfile
      .withProperty("prepareTPCH", true)
      .withProperty("tpchScaleFactor", sf)

    val connectorProvider = ConnectorProvider(workEnv)
    val queryExecutor     = QueryExecutor(connectorProvider, profile, workEnv)
    try
      def millisSince(nano: Long): Double = (System.nanoTime() - nano) / 1000000.0

      // Bootstrapping DuckDB (native library load) and generating the data happen in the
      // connector's background thread; the first statement waits for them
      val setupStart             = System.nanoTime()
      val connector              = queryExecutor.getDBConnector(profile)
      given QueryProgressMonitor = QueryProgressMonitor.noOp
      connector.execute("select 1")
      info(f"DuckDB setup with dbgen(sf=${sf}): ${millisSince(setupStart)}%.1f ms")

      val compiler = Compiler(CompilerOptions(sourceFolders = List(specPath), workEnv = workEnv))
      compiler.setDefaultCatalog(connector.getCatalog("memory", "main"))

      val units = compiler
        .localCompilationUnits
        .filter(_.sourceFile.fileName.matches("q\\d+\\.wv"))
        .sortBy(_.sourceFile.fileName.stripPrefix("q").stripSuffix(".wv").toInt)

      var totalMedian = 0.0
      for unit <- units do
        val compileStart  = System.nanoTime()
        val compileResult = compiler.compileSingleUnit(unit)
        val compileMs     = millisSince(compileStart)
        if compileResult.hasFailures then
          throw BenchFailed(s"${unit.sourceFile.fileName}: ${compileResult.failureReport}")
        // Plain execution: the query files carry no test assertions, and the sf=0.01
        // expectations in spec/tpch/test would not hold at other scale factors anyway
        val ctx                   = compileResult.context.withDebugRun(false)
        def executeOnce(): Double =
          val start = System.nanoTime()
          queryExecutor.executeSingle(unit, ctx)
          millisSince(start)
        executeOnce() // warm-up
        val times  = (1 to runs).map(_ => executeOnce()).sorted
        val median =
          if times.size % 2 == 1 then
            times(times.size / 2)
          else
            (times(times.size / 2 - 1) + times(times.size / 2)) / 2
        totalMedian += median
        info(
          f"${unit.sourceFile.fileName}%-8s compile ${compileMs}%7.1f ms  exec min ${times
              .head}%8.1f ms  median ${median}%8.1f ms  max ${times.last}%8.1f ms"
        )
      info(f"sum of per-query median exec time over ${units.size} queries: ${totalMedian}%.1f ms")
    finally
      queryExecutor.close()
      connectorProvider.close()
    end try

  end run

end RunnerTPCHBench
