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
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.nio.file.Files

/** [[LocalCluster]] workers keeping exchange pages within their memory share (`none` durability) */
class LocalClusterSpillTest extends UniTest:
  private val spillDir = Files.createTempDirectory("wvlet-spill-test").toFile

  override def afterAll: Unit = FileSystem.deleteRecursively(IOPath.parse(spillDir.getPath))

  private def engine(o: OptimizerOptions = OptimizerOptions()): WvletEngine =
    val e = WvletEngine(baseDir = "spec/tpch", optimizer = o).withSpillDirectory(spillDir.getPath)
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

  private val queries = Seq("q3", "q5", "q9", "q18", "q21")

  private def options = ClusterOptions()
    .withWorkers(2)
    .withWorkerThreads(2)
    .withBroadcastRows(0)
    .withChunkRows(500)
    .withPageRows(64)

  test("should spill finished attempts' pages past the workers' share and return the same rows") {
    val local = engine()
    val e     = engine()
    // A one-byte share: every finished attempt's pages move to its spool
    val cluster = LocalCluster(e, options.withExchangeMemoryBytes(1L))
    try
      val onCluster = e.withAccelerator(ClusterAccelerator(cluster))
      queries.foreach(q => rows(onCluster, q) shouldBe rows(local, q))
      (cluster.spilledBytes.sum > 0L) shouldBe true
      cluster.counters.toMap.apply("exchange_spilled_bytes") shouldBe cluster.spilledBytes.sum
    finally
      cluster.close()
    // The spools go with the cluster
    Option(spillDir.listFiles())
      .toSeq
      .flatten
      .filter(_.getName.startsWith("wvlet-exchange-")) shouldBe Nil
  }

  test("should keep pages in memory without distributed_exchange_spill") {
    val local   = engine()
    val e       = engine(OptimizerOptions().withDisabled(Optimization.DistributedExchangeSpill))
    val cluster = LocalCluster(e, options.withExchangeMemoryBytes(1L))
    try
      val onCluster = e.withAccelerator(ClusterAccelerator(cluster))
      queries.foreach(q => rows(onCluster, q) shouldBe rows(local, q))
      cluster.spilledBytes.sum shouldBe 0L
    finally
      cluster.close()
  }

end LocalClusterSpillTest
