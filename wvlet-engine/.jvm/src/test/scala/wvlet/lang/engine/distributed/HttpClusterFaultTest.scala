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
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

import java.util.concurrent.atomic.AtomicBoolean

/**
  * An [[HttpCluster]] that loses a worker: once its address refuses connections, its replayable
  * leaf tasks run again on the others, and consumers skip the pages they already read; a lost
  * consumer task runs the query again. Results still match DuckDB. The lease is the default one: a
  * short lease would also count a healthy worker that a loaded host holds up as lost.
  */
class HttpClusterFaultTest extends UniTest:

  private def eventually(cond: => Boolean): Unit =
    val deadline = System.currentTimeMillis() + 10000
    while !cond && System.currentTimeMillis() < deadline do
      Thread.sleep(10)
    cond shouldBe true

  private val token   = ClusterToken("fault-token")
  private val options = ClusterOptions()
    .withWorkers(3)
    .withSlots(1)
    .withTasks(3)
    .withBuckets(4)
    .withBroadcastRows(0)
    .withBroadcastBytes(0)
    .withPageRows(100)
    .withChunkRows(500)
    .withHeartbeatMillis(20)

  private def withCluster[A](f: (HttpCluster, IndexedSeq[HttpClusterWorker]) => A): A =
    // Stage 0, whose task a test kills, is a probe side that distributed_adaptive_broadcast
    // would merge into its join
    val coordinator = WvletEngine(optimizer =
      OptimizerOptions().withDisabled(Optimization.DistributedAdaptiveBroadcast)
    )
    val cluster = HttpCluster(coordinator, options, "127.0.0.1", 0, token)
    val workers =
      IndexedSeq.tabulate(options.workers) { i =>
        HttpClusterWorker(
          s"w${i}",
          WvletEngine(),
          s"http://127.0.0.1:${cluster.boundPort}",
          "127.0.0.1",
          0,
          "127.0.0.1",
          token,
          options,
          None
        )
      }
    try
      f(cluster, workers)
    finally
      workers.foreach(_.close())
      cluster.close()

  private def check(cluster: HttpCluster, query: String): Unit =
    val tpch = EngineConformance.tpch(
      OptimizerOptions(),
      declaredKeys = true,
      accelerator = Some(ClusterAccelerator(cluster))
    )
    try
      val unit = tpch.units.find(_.sourceFile.fileName == s"${query}.wv").get
      tpch
        .run(unit)
        .foreach { r =>
          if !r.matched then
            fail(s"${r.name}: ${r.message}")
        }
    finally
      tpch.close()

  test("should run a lost worker's replayable tasks again") {
    withCluster { (cluster, workers) =>
      val killed = AtomicBoolean(false)
      workers.foreach { w =>
        w.setOnTaskStart { a =>
          if a.stage == 0 && a.task == 1 && a.attempt == 1 && killed.compareAndSet(false, true) then
            w.kill()
        }
      }
      check(cluster, "q3")
      cluster.stats.lostWorkers.get() shouldBe 1L
      cluster.stats.taskRetries.get() >= 1L shouldBe true
    }
  }

  test("should run the query again when a worker with a consumer task is lost") {
    withCluster { (cluster, workers) =>
      val killed = AtomicBoolean(false)
      workers.foreach { w =>
        w.setOnTaskStart { a =>
          if a.stage > 0 && killed.compareAndSet(false, true) then
            w.kill()
        }
      }
      check(cluster, "q1")
      // A parallel read can run the query again before the lease expires
      eventually(cluster.stats.lostWorkers.get() == 1L)
      cluster.stats.queryRetries.get() shouldBe 1L
    }
  }

end HttpClusterFaultTest
