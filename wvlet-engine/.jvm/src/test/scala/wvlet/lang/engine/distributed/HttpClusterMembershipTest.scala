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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.EngineResult
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.exec.TaskRunner
import wvlet.uni.test.UniTest

import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

/** An [[HttpCluster]] that plans for the workers it has, as a server runs one */
class HttpClusterMembershipTest extends UniTest:
  private val token    = "membership-token"
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = List("spec/tpch"), workEnv = WorkEnv("spec/tpch"))
  )

  private val engine: WvletEngine =
    val e = WvletEngine(baseDir = "spec/tpch")
    EngineTPCHBench
      .tables
      .foreach(t => e.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet"))
    e

  private val options = ClusterOptions().withLiveSizing(true).withHeartbeatMillis(20)

  private def withCluster[A](o: ClusterOptions)(f: HttpCluster => A): A =
    val cluster = HttpCluster(engine, o, "127.0.0.1", 0, token)
    try f(cluster)
    finally cluster.close()

  private def worker(cluster: HttpCluster, id: String, slots: Int): HttpClusterWorker =
    HttpClusterWorker(
      id,
      WvletEngine(),
      s"http://127.0.0.1:${cluster.boundPort}",
      "127.0.0.1",
      0,
      "127.0.0.1",
      token,
      ClusterOptions().withSlots(slots).withHeartbeatMillis(20),
      None
    )

  private def withQuery[A](name: String)(f: Context ?=> wvlet.lang.model.plan.Relation => A): A =
    val unit      = compiler.localCompilationUnits.find(_.sourceFile.fileName == s"${name}.wv").get
    given Context = compiler.compileSingleUnit(unit).context
    f(GenSQL.expand(EngineTPCHBench.queryOf(unit).get, summon[Context]))

  private def rows(r: EngineResult): Seq[String] = r.toExternalRows().map(_.mkString("|")).sorted

  private def clusterOp(cluster: HttpCluster, query: String): ClusterOp =
    withQuery(query) { q =>
      val p = engine.runtimePlan(q)
      ClusterOp(cluster, cluster.prepare(p), p.schema)
    }

  // The most tasks of a stage
  private def width(cluster: HttpCluster): Int =
    clusterOp(cluster, "q3").plan.stages.stages.map(_.tasks).max

  private def eventually(cond: => Boolean): Unit =
    val deadline = System.currentTimeMillis() + 10_000
    while !cond && System.currentTimeMillis() < deadline do
      Thread.sleep(10)
    cond shouldBe true

  test("should plan each query for the workers live now") {
    withCluster(options.withLeaseMillis(300)) { cluster =>
      val w1 = worker(cluster, "w1", 2)
      try
        width(cluster) shouldBe 2
        cluster.threads shouldBe TaskRunner.default.parallelism
        val w2 = worker(cluster, "w2", 3)
        try
          width(cluster) shouldBe 5
          cluster.threads shouldBe TaskRunner.default.parallelism * 2
          val op = clusterOp(cluster, "q3")
          rows(EngineResult(op.schema, cluster.execute(op.plan))) shouldBe
            withQuery("q3")(q => rows(engine.execute(q)))
        finally
          w2.close()
        eventually(cluster.coordinator.liveWorkers == 1)
        width(cluster) shouldBe 2
      finally
        w1.close()
    }
  }

  test("should fail a query when no worker is connected") {
    withCluster(options.withNoWorkerMillis(200)) { cluster =>
      val e = intercept[WvletLangException](cluster.execute(clusterOp(cluster, "q6").plan))
      e.statusCode shouldBe StatusCode.QUERY_EXECUTION_FAILURE
      e.getMessage shouldContain "No cluster worker is connected"
    }
  }

  test("should wait for a worker that joins in time") {
    withCluster(options.withNoWorkerMillis(30_000)) { cluster =>
      val op     = clusterOp(cluster, "q6")
      val result = CompletableFuture.supplyAsync(() => cluster.execute(op.plan))
      Thread.sleep(100)
      result.isDone shouldBe false
      val w = worker(cluster, "w1", 2)
      try
        rows(EngineResult(op.schema, result.get(30, TimeUnit.SECONDS))) shouldBe
          withQuery("q6")(q => rows(engine.execute(q)))
      finally w.close()
    }
  }

  test("should keep queries local while no worker is live") {
    withCluster(options) { cluster =>
      val o        = ModeOptions().withDistributeBytes(0).withClusterStartMillis(0)
      val decision = ModeSelector(
        o,
        localThreads = 1,
        clusterThreads = cluster.threads,
        hasExchangeStore = false
      ).decide(InputSize(1L << 40, 1, 0))
      decision.mode shouldBe ExecutionMode.Local
      decision.explain shouldContain "no live worker"
    }
  }

  test("should refuse a worker of another build") {
    withCluster(options) { cluster =>
      val client = HttpCoordinatorClient(s"http://127.0.0.1:${cluster.boundPort}", token)
      val e      = intercept[WvletLangException] {
        client.register(WorkerRegistration(WorkerInfo("old", "http://h:1"), 2, 4, build = "0.0.1"))
      }
      e.getMessage shouldContain "0.0.1"
      cluster.coordinator.liveWorkers shouldBe 0
    }
  }

  test("should stop the workers' tasks when the query is cancelled") {
    withCluster(options) { cluster =>
      val w = worker(cluster, "w1", 2)
      try
        val started = CountDownLatch(1)
        w.setOnTaskStart { _ =>
          started.countDown()
          Thread.sleep(200)
        }
        val op     = clusterOp(cluster, "q3")
        val query  = CompletableFuture[QueryToken]()
        val result = CompletableFuture.supplyAsync { () =>
          QueryToken.asQuery { t =>
            query.complete(t)
            op.next()
          }
        }
        started.await(10, TimeUnit.SECONDS) shouldBe true
        // Not an interrupt of the query's thread: only the token says so
        query.get().cancel()
        val e = intercept[java.util.concurrent.ExecutionException](result.get(10, TimeUnit.SECONDS))
        e.getCause.asInstanceOf[WvletLangException].statusCode shouldBe StatusCode.QUERY_CANCELLED
        eventually(w.liveAttempts == 0)
      finally
        w.close()
    }
  }

end HttpClusterMembershipTest
