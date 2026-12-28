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
package wvlet.lang.engine.distributed

import wvlet.lang.api.v1.query.ResourceUsage
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.query.QueryMetric
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.compiler.query.QueryResources
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.exec.QueryToken
import wvlet.uni.test.UniTest

/** What the engine counts of a query's resources, on this process and on a cluster */
class QueryResourcesTest extends UniTest:
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = List("spec/tpch"), workEnv = WorkEnv("spec/tpch"))
  )

  private def engine(): WvletEngine =
    val e = WvletEngine(baseDir = "spec/tpch")
    EngineTPCHBench
      .tables
      .foreach(t => e.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet"))
    e

  private class Counting extends QueryProgressMonitor:
    val counted                                            = QueryResources()
    override def resources: Option[QueryResources]         = Some(counted)
    override def reportProgress(metric: QueryMetric): Unit = ()

  private def usageOf(e: WvletEngine, query: String): ResourceUsage =
    val unit    = compiler.localCompilationUnits.find(_.sourceFile.fileName == s"${query}.wv").get
    val monitor = Counting()
    given ctx: Context = compiler.compileSingleUnit(unit).context.withQueryProgressMonitor(monitor)
    e.execute(GenSQL.expand(EngineTPCHBench.queryOf(unit).get, ctx))
    monitor.counted.usage

  private def rowsOf(tables: String*): Long =
    val e = engine()
    tables.map(t => e.catalog.find(t).get.estimatedRows.get).sum

  test("should count the rows of the tables that a query reads, once each") {
    // Two scans: q3's joins read each table once, and read no result of the query as input
    usageOf(engine(), "q3").inputRows shouldBe Some(rowsOf("customer", "orders", "lineitem"))
  }

  test("should count a query whose rows are pulled one batch at a time") {
    val e              = engine()
    val unit           = compiler.localCompilationUnits.find(_.sourceFile.fileName == "q6.wv").get
    val monitor        = Counting()
    given ctx: Context = compiler.compileSingleUnit(unit).context.withQueryProgressMonitor(monitor)
    val stream         = e.openStream(GenSQL.expand(EngineTPCHBench.queryOf(unit).get, ctx))
    while stream.next() != null do
      (
    )
    stream.close()
    val streamed = monitor.counted.usage
    streamed.inputRows shouldBe usageOf(engine(), "q6").inputRows
    streamed.cpuNanos.exists(_ > 0) shouldBe true
    streamed.peakMemoryBytes.exists(_ > 0) shouldBe true
  }

  test("should read the same input on a cluster as on this process") {
    val local   = Seq("q1", "q3", "q15").map(q => q -> usageOf(engine(), q))
    val e       = engine()
    val cluster = LocalCluster(e, ClusterOptions().withWorkers(2).withWorkerThreads(2))
    try
      val distributed = e.withAccelerator(ClusterAccelerator(cluster))
      local.foreach { (q, l) =>
        val c = usageOf(distributed, q)
        (q, c.inputRows) shouldBe (q, l.inputRows)
        Seq(l, c).foreach { u =>
          u.cpuNanos.exists(_ > 0) shouldBe true
          u.inputBytes.exists(_ > 0) shouldBe true
          u.peakMemoryBytes.exists(_ > 0) shouldBe true
          u.spilledBytes.isDefined shouldBe true
        }
      }
    finally
      cluster.close()
  }

  test("should charge a thread's time to one query at a time") {
    def spin(millis: Long): Unit =
      val until = System.nanoTime() + millis * 1000000
      while System.nanoTime() < until do
        (
      )
    val outer = QueryResources()
    val inner = QueryResources()
    val bean  = java.lang.management.ManagementFactory.getThreadMXBean
    val start = bean.getCurrentThreadCpuTime
    QueryToken.asCountedQuery(outer) { _ =>
      spin(30)
      // Of another query, as when a worker's task runs a task of another one while it waits
      QueryToken.asCountedQuery(inner)(_ => spin(30))
      // Inside the same query
      QueryToken.asQuery(_ => spin(30))
    }
    val all = bean.getCurrentThreadCpuTime - start
    val o   = outer.usage.cpuNanos.get
    val i   = inner.usage.cpuNanos.get
    (o + i <= all) shouldBe true
    // Without double counting, and with nothing lost
    (o + i >= all * 9 / 10) shouldBe true
    (o > i) shouldBe true
  }

end QueryResourcesTest
