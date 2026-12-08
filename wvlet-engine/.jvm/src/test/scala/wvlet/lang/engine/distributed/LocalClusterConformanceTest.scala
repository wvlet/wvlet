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

import wvlet.lang.engine.EngineConformance
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

/**
  * TPC-H and TPC-DS on an in-process cluster ([[LocalCluster]]) must return DuckDB's rows, with
  * small pages so that every exchange carries many: TPC-H on 2 workers with every join partitioned
  * and scans dealt to tasks in chunks of 1000 rows, TPC-DS on 4 workers with small joins broadcast
  * and scans sliced by row group
  */
class LocalClusterConformanceTest extends UniTest:

  private val tpchCluster = LocalCluster(
    WvletEngine(),
    ClusterOptions()
      .withWorkers(2)
      .withTasks(3)
      .withBuckets(4)
      .withBroadcastRows(0)
      .withPageRows(256)
      .withChunkRows(1000)
  )

  private val tpcdsCluster = LocalCluster(
    WvletEngine(),
    ClusterOptions().withWorkers(4).withTasks(4).withBuckets(8).withPageRows(512)
  )

  private val suites = Seq(
    "tpch" ->
      EngineConformance.tpch(
        OptimizerOptions(),
        declaredKeys = true,
        accelerator = Some(ClusterAccelerator(tpchCluster))
      ),
    "tpcds" ->
      EngineConformance.tpcds("spec/tpcds", accelerator = Some(ClusterAccelerator(tpcdsCluster)))
  )

  override def afterAll: Unit =
    suites.foreach(_._2.close())
    tpchCluster.close()
    tpcdsCluster.close()

  for
    (label, c) <- suites
    unit       <- c.units
  do
    val fileName = unit.sourceFile.fileName
    test(s"${label}:${fileName}") {
      c.run(unit)
        .foreach { r =>
          if !r.matched then
            fail(s"${r.name}: ${r.message}")
        }
    }

  test("should run every query as several stages") {
    debug(
      s"tpch: ${tpchCluster.stats.queries.get()} queries, ${tpchCluster
          .stats
          .stagesPlanned
          .get()} stages; " +
        s"tpcds: ${tpcdsCluster.stats.queries.get()} queries, ${tpcdsCluster
            .stats
            .stagesPlanned
            .get()} stages"
    )
    tpchCluster.stats.stagesPlanned.get() > tpchCluster.stats.queries.get() shouldBe true
    tpcdsCluster.stats.stagesPlanned.get() > tpcdsCluster.stats.queries.get() shouldBe true
  }

end LocalClusterConformanceTest
