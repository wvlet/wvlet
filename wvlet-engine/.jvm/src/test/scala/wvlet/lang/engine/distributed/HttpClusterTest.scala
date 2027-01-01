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
  * TPC-H and TPC-DS on [[HttpCluster]]s with [[HttpClusterWorker]]s on localhost must return
  * DuckDB's rows: every lease, fragment, heartbeat, commit, and page crosses HTTP. TPC-H runs on 3
  * workers with every join partitioned and a 1 KB page buffer, so producers spill most pages and
  * consumers read them from the spools; TPC-DS on 4 workers with small joins broadcast.
  */
class HttpClusterTest extends UniTest:
  private val token    = ClusterToken("test-token")
  private val spoolDir = java.io.File("target/http-cluster-test")

  private class Cluster(options: ClusterOptions):
    val coordinator = HttpCluster(WvletEngine(), options, "127.0.0.1", 0, token)
    val workers     =
      IndexedSeq.tabulate(options.workers) { i =>
        HttpClusterWorker(
          s"w${i}",
          WvletEngine(),
          s"http://127.0.0.1:${coordinator.boundPort}",
          "127.0.0.1",
          0,
          "127.0.0.1",
          token,
          options,
          Some(java.io.File(spoolDir, s"${coordinator.boundPort}-w${i}"))
        )
      }

    def close(): Unit =
      workers.foreach(_.close())
      coordinator.close()

  private val tpchCluster = Cluster(
    ClusterOptions()
      .withWorkers(3)
      .withTasks(3)
      .withBuckets(4)
      .withBroadcastRows(0)
      .withBroadcastBytes(0)
      .withPageRows(256)
      .withChunkRows(1000)
      .withBufferBytes(1 << 10)
      .withSpillAfterMillis(0)
  )

  private val tpcdsCluster = Cluster(
    ClusterOptions().withWorkers(4).withTasks(4).withBuckets(8).withPageRows(512)
  )

  private val suites = Seq(
    "tpch" ->
      EngineConformance.tpch(
        OptimizerOptions(),
        declaredKeys = true,
        accelerator = Some(ClusterAccelerator(tpchCluster.coordinator))
      ),
    "tpcds" ->
      EngineConformance.tpcds(
        "spec/tpcds",
        accelerator = Some(ClusterAccelerator(tpcdsCluster.coordinator))
      )
  )

  override def afterAll: Unit =
    suites.foreach(_._2.close())
    tpchCluster.close()
    tpcdsCluster.close()

  for
    (label, c) <- suites
    unit       <- c.units
  do
    test(s"${label}:${unit.sourceFile.fileName}") {
      c.run(unit)
        .foreach { r =>
          if !r.matched then
            fail(s"${r.name}: ${r.message}")
        }
    }

  test("should refuse a request without the cluster token") {
    val e = intercept[wvlet.lang.api.WvletLangException] {
      HttpCoordinatorClient(
        s"http://127.0.0.1:${tpchCluster.coordinator.boundPort}",
        ClusterToken("wrong")
      ).heartbeat("w0", WorkerLoad(), draining = false)
    }
    e.getMessage shouldContain "refused the cluster token"
  }

  test("should have run the queries as several stages on the workers") {
    for c <- Seq(tpchCluster, tpcdsCluster) do
      val s = c.coordinator.stats
      s.queries.get() > 0 shouldBe true
      // None was left to the local engine
      s.processBound.get() shouldBe 0L
      s.tasks.get() > s.queries.get() shouldBe true
  }

  test("should spill pages that consumers don't take in time") {
    tpchCluster.workers.map(_.spilledBytes).sum > 0L shouldBe true
  }

end HttpClusterTest
