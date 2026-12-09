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

import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

/**
  * [[LocalCluster]] workers sharing one join build across their tasks (`distributed_shared_builds`)
  */
class LocalClusterSharedBuildsTest extends UniTest:
  private def engine(o: OptimizerOptions = OptimizerOptions()): WvletEngine =
    val e = WvletEngine(baseDir = "spec/tpch", optimizer = o)
    EngineTPCHBench
      .tables
      .foreach(t => e.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet"))
    e

  private def rows(e: WvletEngine, query: String): Seq[String] =
    val compiler = Compiler(
      CompilerOptions(sourceFolders = List("spec/tpch"), workEnv = WorkEnv("spec/tpch"))
    )
    val unit      = compiler.localCompilationUnits.find(_.sourceFile.fileName == s"${query}.wv").get
    val result    = compiler.compileSingleUnit(unit)
    given Context = result.context
    val q = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"${query}: ${result.failureException}"))
    e.execute(GenSQL.expand(q, summon[Context])).toExternalRows().map(_.mkString("|")).sorted

  // Every join's build broadcast, read by 8 tasks on each of 2 workers
  private def options = ClusterOptions()
    .withWorkers(2)
    .withSlots(4)
    .withTasks(8)
    .withWorkerThreads(2)
    .withBroadcastRows(1_000_000)
    .withChunkRows(500)
    .withPageRows(64)

  private val queries = (1 to 22).map(i => s"q${i}")

  private def run(o: OptimizerOptions): Long =
    val local   = engine()
    val e       = engine(o)
    val cluster = LocalCluster(e, options)
    try
      val onCluster = e.withAccelerator(ClusterAccelerator(cluster))
      queries.foreach(q => rows(onCluster, q) shouldBe rows(local, q))
      val n = cluster.counters.toMap.apply("shared_builds")
      info(s"shared builds: ${n}")
      n
    finally
      cluster.close()

  test("should share broadcast builds across a worker's tasks and return the same rows") {
    (run(OptimizerOptions()) > 0L) shouldBe true
  }

  test("should build in every task without distributed_shared_builds") {
    run(OptimizerOptions().withDisabled(Optimization.DistributedSharedBuilds)) shouldBe 0L
  }

end LocalClusterSharedBuildsTest
