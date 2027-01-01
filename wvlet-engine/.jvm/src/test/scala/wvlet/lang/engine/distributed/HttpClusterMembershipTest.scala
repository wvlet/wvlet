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
import wvlet.lang.api.v1.frontend.ClusterWorkerStatus
import wvlet.lang.api.v1.frontend.WorkerCluster
import wvlet.lang.api.v1.query.ClusterQuery
import wvlet.lang.api.v1.query.ClusterTaskStatus
import wvlet.lang.api.v1.query.ResourceUsage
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
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

/** An [[HttpCluster]] that plans for the workers it has, as a server runs one */
class HttpClusterMembershipTest extends UniTest:
  private val token    = ClusterToken("membership-token")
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
      val p = engine.withAccelerator(ClusterAccelerator(cluster)).runtimePlan(q)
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

  // Shared, as each client has a thread of its own
  private lazy val http = java.net.http.HttpClient.newHttpClient()

  private def get(uri: String, header: (String, String)*): (Int, String) =
    val b = java.net.http.HttpRequest.newBuilder(java.net.URI(uri))
    header.foreach((k, v) => b.header(k, v))
    val r = http.send(b.build(), java.net.http.HttpResponse.BodyHandlers.ofString())
    (r.statusCode(), r.body())

  // Run `query` on one worker of one slot, look at it while its first task runs, then kill the
  // worker and let another one finish the query
  private def loseWorker(
      query: String
  )(running: (ClusterQuery, WorkerCluster) => Unit): ClusterQuery =
    withCluster(options.withLeaseMillis(300)) { cluster =>
      val w1      = worker(cluster, "w1", 1)
      val started = CountDownLatch(1)
      val release = CountDownLatch(1)
      w1.setOnTaskStart { _ =>
        started.countDown()
        release.await(30, TimeUnit.SECONDS)
      }
      val op = clusterOp(cluster, query)
      op.progress.current shouldBe None
      val result = CompletableFuture.supplyAsync(() => op.next())
      try
        started.await(10, TimeUnit.SECONDS) shouldBe true
        eventually(cluster.coordinator.status("auto").workers.head.heapUsedBytes > 0)
        // The task may start before the query's progress can be read
        eventually(op.progress.current.isDefined)
        running(op.progress.current.get, cluster.coordinator.status("auto"))
        w1.kill()
        // Otherwise w2 may read from w1 before its lease ends, which runs the whole query again
        eventually(cluster.coordinator.liveWorkers == 0)
        val w2 = worker(cluster, "w2", 1)
        try
          result.get(30, TimeUnit.SECONDS)
          cluster.coordinator.status("auto").workers.map(w => w.id -> w.live) shouldBe
            Seq("w1" -> false, "w2" -> true)
          op.progress.current.get
        finally
          w2.close()
      finally
        release.countDown()
        w1.close()
      end try
    }

  // Run `query` with one worker of one slot, and call `f` while its first task waits for the latch
  private def whileRunning(leaseMillis: Long, query: String = "q3")(
      f: (HttpCluster, HttpClusterWorker, CountDownLatch, CompletableFuture[Seq[String]]) => Unit
  ): Unit =
    withCluster(options.withLeaseMillis(leaseMillis)) { cluster =>
      val w1      = worker(cluster, "w1", 1)
      val started = CountDownLatch(1)
      val release = CountDownLatch(1)
      w1.setOnTaskStart { _ =>
        started.countDown()
        release.await(30, TimeUnit.SECONDS)
      }
      val op     = clusterOp(cluster, query)
      val result = CompletableFuture.supplyAsync(() =>
        rows(EngineResult(op.schema, cluster.execute(op.plan)))
      )
      try
        started.await(10, TimeUnit.SECONDS) shouldBe true
        f(cluster, w1, release, result)
        result.get(30, TimeUnit.SECONDS) shouldBe withQuery(query)(q => rows(engine.execute(q)))
      finally
        release.countDown()
        w1.close()
    }

  private def statuses(cluster: HttpCluster): Seq[(String, ClusterWorkerStatus)] = cluster
    .coordinator
    .status("auto")
    .workers
    .map(w => w.id -> w.status)

  private def shouldHaveRetriedNothing(cluster: HttpCluster): Unit =
    cluster.stats.lostWorkers.get() shouldBe 0L
    cluster.stats.taskRetries.get() shouldBe 0L
    cluster.stats.queryRetries.get() shouldBe 0L

  test("should let a draining worker finish its task and hand over its output") {
    whileRunning(leaseMillis = 10_000) { (cluster, w1, release, result) =>
      val drained = CompletableFuture.supplyAsync(() => w1.drain(30_000))
      eventually(statuses(cluster) == Seq("w1" -> ClusterWorkerStatus.DRAINING))
      cluster.coordinator.liveWorkers shouldBe 0
      val w2 = worker(cluster, "w2", 1)
      try
        val later = AtomicInteger()
        w1.setOnTaskStart(_ => later.incrementAndGet())
        eventually(cluster.coordinator.liveWorkers == 1)
        drained.isDone shouldBe false
        release.countDown()
        drained.get(30, TimeUnit.SECONDS) shouldBe true
        w1.close()
        result.get(30, TimeUnit.SECONDS)
        later.get() shouldBe 0
        statuses(cluster) shouldBe
          Seq("w1" -> ClusterWorkerStatus.LEFT, "w2" -> ClusterWorkerStatus.ACTIVE)
        shouldHaveRetriedNothing(cluster)
      finally
        w2.close()
    }
  }

  test("should let the last worker finish the running query before it leaves") {
    whileRunning(leaseMillis = 10_000) { (cluster, w1, release, result) =>
      val drained = CompletableFuture.supplyAsync(() => w1.drain(30_000))
      eventually(cluster.coordinator.liveWorkers == 0)
      release.countDown()
      result.get(30, TimeUnit.SECONDS)
      drained.get(30, TimeUnit.SECONDS) shouldBe true
      shouldHaveRetriedNothing(cluster)
    }
  }

  test("should stop waiting for a drain at its deadline, and let an idle worker leave at once") {
    whileRunning(leaseMillis = 10_000) { (cluster, w1, release, _) =>
      w1.drain(100) shouldBe false
      release.countDown()
    }
    withCluster(options) { cluster =>
      val w1 = worker(cluster, "w1", 1)
      eventually(cluster.coordinator.status("auto").workers.exists(_.heapUsedBytes > 0))
      w1.drain(30_000) shouldBe true
      w1.close()
      statuses(cluster) shouldBe Seq("w1" -> ClusterWorkerStatus.LEFT)
    }
  }

  test("should run a crashed worker's task again as soon as it restarts under the same id") {
    // Long before its lease of 60 s ends
    whileRunning(leaseMillis = 60_000) { (cluster, w1, _, result) =>
      w1.kill()
      val again = worker(cluster, "w1", 1)
      try
        result.get(30, TimeUnit.SECONDS)
        cluster.stats.lostWorkers.get() shouldBe 1L
      finally
        again.close()
    }
  }

  test("should let a draining worker finish a query that starts over") {
    whileRunning(leaseMillis = 300, query = "q6") { (cluster, w1, _, result) =>
      CompletableFuture.supplyAsync(() => w1.drain(30_000))
      eventually(cluster.coordinator.liveWorkers == 0)
      val w2 = worker(cluster, "w2", 1)
      try
        val drained = CompletableFuture.supplyAsync(() => w2.drain(30_000))
        eventually(statuses(cluster).forall(_._2 == ClusterWorkerStatus.DRAINING))
        // Holds a partial aggregation that can't be replayed
        w1.kill()
        result.get(30, TimeUnit.SECONDS)
        cluster.stats.queryRetries.get() shouldBe 1L
        drained.get(30, TimeUnit.SECONDS) shouldBe true
      finally
        w2.close()
    }
  }

  test("should keep a new worker that took the id of a draining one") {
    withCluster(options) { cluster =>
      val c                   = cluster.coordinator
      def register(port: Int) = c.register(
        WorkerRegistration(WorkerInfo("w1", s"http://127.0.0.1:${port}"), slots = 1, threads = 1)
      )
      register(1)
      register(2)
      c.heartbeat("w1", WorkerLoad(), draining = true).released shouldBe true
      c.heartbeat("w1", WorkerLoad(), draining = false).known shouldBe false
      register(2)
      c.heartbeat("w1", WorkerLoad(), draining = false).known shouldBe true
      c.liveWorkers shouldBe 1
    }
  }

  private val gb = 1L << 30

  // Queries on workers that lease nothing and only say what the queries hold there
  private def withIdleWorkers(o: ClusterOptions, queries: Int)(
      f: (HttpCluster, Seq[(String, CompletableFuture[?])]) => Unit
  ): Unit =
    // No process answers for them, so the coordinator must not find them silent
    withCluster(o.withHeartbeatMillis(20_000).withLeaseMillis(60_000)) { cluster =>
      Seq("w1", "w2").foreach(id =>
        cluster
          .coordinator
          .register(WorkerRegistration(WorkerInfo(id, s"http://${id}"), slots = 1, threads = 1))
      )
      val started = (0 until queries).map(_ => startQuery(cluster))
      try f(cluster, started.map((c, r) => c.progress.current.get.id -> r))
      finally started.foreach(_._1.cancel())
    }

  private def startQuery(cluster: HttpCluster): (ClusterCancel, CompletableFuture[?]) =
    val op     = clusterOp(cluster, "q6")
    val cancel = ClusterCancel()
    val result = CompletableFuture.supplyAsync(() => cluster.run(op.plan, cancel))
    eventually(cancel.progress.current.isDefined)
    (cancel, result)

  private def holds(cluster: HttpCluster, worker: String, bytes: (String, Long)*): Unit = cluster
    .coordinator
    .heartbeat(worker, WorkerLoad(heapMaxBytes = 10 * gb, queryBytes = bytes.toMap), false)

  private def failureOf(r: CompletableFuture[?]): WvletLangException =
    intercept[java.util.concurrent.ExecutionException](r.get(10, TimeUnit.SECONDS)).getCause match
      case e: WvletLangException =>
        e
      case e =>
        throw e

  test("should fail a query that holds more than its limit over all workers") {
    withIdleWorkers(options.withQueryMemoryBytes(3 * gb), queries = 2) { (cluster, queries) =>
      val Seq((big, bigResult), (small, smallResult)) = queries
      holds(cluster, "w1", big -> 2 * gb, small -> gb)
      bigResult.isDone shouldBe false
      holds(cluster, "w2", big -> 2 * gb)
      val e = failureOf(bigResult)
      e.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
      e.getMessage shouldContain "it holds 4096 MB on 2 workers"
      smallResult.isDone shouldBe false
      cluster.stats.queryRetries.get() shouldBe 0L
    }
  }

  test("should fail the query holding the most on a worker that stays short of memory") {
    withIdleWorkers(options.withLowMemoryKillMillis(100), queries = 3) { (cluster, queries) =>
      val Seq((a, aResult), (b, bResult), (c, cResult)) = queries
      def report(): Unit                                =
        // The most of all workers is c's, but not on the one that is short of memory
        holds(cluster, "w1", a -> 5 * gb, b -> 4 * gb)
        holds(cluster, "w2", c -> 6 * gb)
      report()
      Seq(aResult, bResult, cResult).exists(_.isDone) shouldBe false
      Thread.sleep(150)
      report()
      failureOf(aResult).getMessage shouldContain "killed to free memory"
      // Its tasks are still stopping
      report()
      bResult.isDone shouldBe false
      holds(cluster, "w1", b -> 8 * gb)
      failureOf(bResult).statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
      // The last query is left to its own limit
      holds(cluster, "w2", c -> 9 * gb)
      Thread.sleep(150)
      holds(cluster, "w2", c -> 9 * gb)
      cResult.isDone shouldBe false
      cluster.stats.memoryKills.get() shouldBe 2L
    }
  }

  test("should not fail a query for the last report of a worker that went silent") {
    // Their ports answer the coordinator, so the silent one isn't lost
    val sockets = Seq.fill(2)(java.net.ServerSocket(0))
    try
      withCluster(options.withLowMemoryKillMillis(50).withLeaseMillis(60_000)) { cluster =>
        sockets
          .zip(Seq("w1", "w2"))
          .foreach((s, id) =>
            cluster
              .coordinator
              .register(
                WorkerRegistration(
                  WorkerInfo(id, s"http://127.0.0.1:${s.getLocalPort}"),
                  slots = 1,
                  threads = 1
                )
              )
          )
        def idOf(c: ClusterCancel) = c.progress.current.get.id
        val (aCancel, aResult)     = startQuery(cluster)
        try
          // Short for longer than the limit, but a query that runs alone isn't killed
          holds(cluster, "w1", idOf(aCancel) -> 8 * gb)
          Thread.sleep(100)
          holds(cluster, "w1", idOf(aCancel) -> 8 * gb)
          // More than 3 heartbeats
          Thread.sleep(100)
          val (bCancel, bResult) = startQuery(cluster)
          try
            holds(cluster, "w2", idOf(bCancel) -> gb)
            Seq(aResult, bResult).exists(_.isDone) shouldBe false
            cluster.stats.memoryKills.get() shouldBe 0L
            cluster.stats.lostWorkers.get() shouldBe 0L
            // It counts again once it reports
            eventually {
              holds(cluster, "w1", idOf(aCancel) -> 8 * gb)
              cluster.stats.memoryKills.get() == 1L
            }
            failureOf(aResult).getMessage shouldContain "killed to free memory"
          finally
            bCancel.cancel()
        finally
          aCancel.cancel()
      }
    finally sockets.foreach(_.close())
    end try
  }

  test("should count what a worker's tasks hold against the limit") {
    withCluster(options.withQueryMemoryBytes(1)) { cluster =>
      val w = worker(cluster, "w1", 2)
      try
        // A heartbeat has to come while a task holds memory
        var stopped = false
        eventually {
          if !stopped then
            try
              cluster.execute(clusterOp(cluster, "q3").plan)
            catch
              case e: WvletLangException =>
                e.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
                stopped = true
          stopped
        }
      finally
        w.close()
    }
  }

  test("should report a running query's stages, its retried tasks, and the workers") {
    val done =
      loseWorker("q3") { (q, status) =>
        q.running shouldBe true
        val stage = q.stages.find(_.runningTasks == 1).get
        stage.status shouldBe ClusterTaskStatus.RUNNING
        stage.notableTasks.head.worker shouldBe Some("w1")
        status.runningQueries shouldBe 1
        status.runningTasks shouldBe 1
        (status.queuedTasks > 0) shouldBe true
        status.workers.map(w => (w.id, w.live, w.slots, w.runningTasks)) shouldBe
          Seq(("w1", true, 1, 1))
      }
    done.running shouldBe false
    done.attempt shouldBe 1
    done.stages.map(_.status).toSet shouldBe Set(ClusterTaskStatus.FINISHED)
    done.stages.map(_.retries).sum shouldBe 1
    val retried = done.stages.find(_.retries == 1).get.notableTasks.head
    retried.attempts shouldBe 2
    retried.worker shouldBe Some("w2")
    done.stages.last.outputRows shouldBe 10L
  }

  test("should report a query that started over") {
    // A lost partial aggregation can't be replayed
    val done = loseWorker("q6")((q, _) => q.attempt shouldBe 1)
    done.attempt shouldBe 2
    done.stages.map(_.retries).sum shouldBe 0
    done.running shouldBe false
  }

  test("should answer probes without a token and metrics only with it") {
    withCluster(options.withLeaseMillis(300)) { cluster =>
      val w = worker(cluster, "w1", 2)
      try
        val url = w.info.address
        get(s"${url}/health")._1 shouldBe 200
        eventually(get(s"${url}/ready")._1 == 200)
        get(s"${url}/metrics")._1 shouldBe 401
        get(s"${url}/metrics", "Authorization" -> "Bearer wrong")._1 shouldBe 401
        val (status, text) = get(s"${url}/metrics", "Authorization" -> s"Bearer ${token.current}")
        status shouldBe 200
        text shouldContain "wvlet_worker_slots 2\n"
        text shouldContain "wvlet_worker_connected 1\n"
        text shouldContain "# TYPE wvlet_worker_tasks counter\n"
        text shouldContain "wvlet_worker_tasks_total 0\n"
        text.endsWith("# EOF\n") shouldBe true
        get(s"http://127.0.0.1:${cluster.boundPort}/health")._1 shouldBe 200
      finally
        w.close()
    }
  }

  test("should answer not ready once the coordinator is gone") {
    val cluster = HttpCluster(engine, options, "127.0.0.1", 0, token)
    val w       = HttpClusterWorker(
      "w1",
      WvletEngine(),
      s"http://127.0.0.1:${cluster.boundPort}",
      "127.0.0.1",
      0,
      "127.0.0.1",
      token,
      ClusterOptions().withSlots(1).withHeartbeatMillis(20).withLeaseMillis(300),
      None
    )
    try
      eventually(get(s"${w.info.address}/ready")._1 == 200)
      cluster.close()
      eventually(get(s"${w.info.address}/ready")._1 == 503)
      get(s"${w.info.address}/health")._1 shouldBe 200
    finally
      w.close()
      cluster.close()
  }

  private def clusterOpOf(cluster: HttpCluster, query: String): ClusterOp =
    val unit   = CompilationUnit.fromWvletString(query)
    val result = compiler.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    given Context = result.context
    val q         = GenSQL.expand(EngineTPCHBench.queryOf(unit).get, summon[Context])
    val p         = engine.withAccelerator(ClusterAccelerator(cluster)).runtimePlan(q)
    ClusterOp(cluster, cluster.prepare(p), p.schema)

  test("should stop a task that reads its whole input before its first batch") {
    withCluster(options) { cluster =>
      val w = worker(cluster, "w1", 2)
      try
        // 3.6 billion pairs, counted within the first stage
        val op = clusterOpOf(
          cluster,
          """from lineitem as a
            |cross join lineitem as b
            |where a.l_partkey + b.l_suppkey > 0
            |select a.l_quantity * b.l_quantity as x
            |agg x.sum as total""".stripMargin
        )
        val cancel  = ClusterCancel()
        val started = CountDownLatch(1)
        w.setOnTaskStart(_ => started.countDown())
        val result = CompletableFuture.supplyAsync(() => cluster.run(op.plan, cancel))
        started.await(10, TimeUnit.SECONDS) shouldBe true
        Thread.sleep(500)
        w.liveAttempts > 0 shouldBe true
        result.isDone shouldBe false
        val t0 = System.nanoTime()
        cancel.cancel()
        eventually(w.liveAttempts == 0)
        (System.nanoTime() - t0) / 1_000_000 < 3_000 shouldBe true
        // The worker's slots take the next query
        rows(EngineResult(op.schema, cluster.execute(clusterOp(cluster, "q6").plan))).size shouldBe
          1
      finally
        w.close()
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
        val ended = op.progress.current.get
        ended.running shouldBe false
        ended.stages.map(_.runningTasks).sum shouldBe 0
        ended.stages.last.status shouldBe ClusterTaskStatus.STOPPED
      finally
        w.close()
    }
  }

  // Register a worker at `port` that never calls again, and wait until it counts as lost
  private def silentMillis(leaseMillis: Long, port: Int): Long =
    withCluster(options.withLeaseMillis(leaseMillis)) { cluster =>
      val started = System.currentTimeMillis()
      cluster
        .coordinator
        .register(
          WorkerRegistration(WorkerInfo("w1", s"http://127.0.0.1:${port}"), slots = 1, threads = 1)
        )
      eventually(cluster.stats.lostWorkers.get() == 1L)
      System.currentTimeMillis() - started
    }

  test(
    "should give a silent worker more time while its process is there, and none once it is gone"
  ) {
    val socket = java.net.ServerSocket(0)
    try silentMillis(leaseMillis = 500, socket.getLocalPort) >= 1_500L shouldBe true
    finally socket.close()
    // Nothing listens there now
    silentMillis(leaseMillis = 60_000, socket.getLocalPort) < 9_000L shouldBe true
  }

  test("should count any call of a worker as a sign of life") {
    withCluster(options.withLeaseMillis(200)) { cluster =>
      val c = cluster.coordinator
      c.register(WorkerRegistration(WorkerInfo("w1", "local"), slots = 1, threads = 1))
      (0 until 30).foreach { i =>
        c.lease("w1", leafOnly = false, 0, LeaseCall(1, i))
        Thread.sleep(20)
      }
      c.liveWorkers shouldBe 1
      eventually(c.liveWorkers == 0)
    }
    withCluster(options.withHeartbeatMillis(20_000)) { cluster =>
      val c = cluster.coordinator
      c.register(WorkerRegistration(WorkerInfo("w1", "local"), slots = 1, threads = 1))
      def heard = c.status("auto").workers.head.lastHeartbeatAt
      val ended = AttemptId("ended", 0, 0, 0)
      Seq[(String, () => Any)](
        "heartbeat" -> (() => c.heartbeat("w1", WorkerLoad(), draining = false)),
        "lease"     -> (() => c.lease("w1", leafOnly = false, 0, LeaseCall(1, 0))),
        "complete"  ->
          (() => c.complete("w1", ended, IndexedSeq.empty, Map.empty, Nil, ResourceUsage.unknown)),
        "fail" -> (() => c.fail("w1", ended, Exception("failed"), TaskFailure.Query))
      ).foreach { (name, call) =>
        val before = heard
        Thread.sleep(5)
        call()
        (name, heard.isAfter(before)) shouldBe (name, true)
      }
    }
  }

  private def withTwoWorkers(
      o: ClusterOptions
  )(f: (HttpCluster, HttpClusterWorker, HttpClusterWorker) => Unit): Unit =
    withCluster(o) { cluster =>
      val w1 = worker(cluster, "w1", 1)
      val w2 = worker(cluster, "w2", 1)
      try
        f(cluster, w1, w2)
      finally
        w1.close()
        w2.close()
    }

  private def runQ3(cluster: HttpCluster): Seq[String] =
    val op = clusterOp(cluster, "q3")
    rows(EngineResult(op.schema, cluster.execute(op.plan)))

  test("should run a query again without the worker it failed on, and suspend that worker") {
    withTwoWorkers(options) { (cluster, w1, _) =>
      w1.setOnTaskStart(_ => throw java.io.FileNotFoundException("/secret/orders.parquet"))
      val expected  = withQuery("q3")(q => rows(engine.execute(q)))
      def suspended = statuses(cluster).contains("w1" -> ClusterWorkerStatus.SUSPENDED)
      Iterator
        .continually(runQ3(cluster))
        .take(50)
        .takeWhile(_ => !suspended)
        .foreach(_ shouldBe expected)
      suspended shouldBe true
      cluster.stats.queryRetries.get() shouldBe ClusterCoordinator.Strikes.toLong
      val reason = cluster.coordinator.status("auto").workers.head.statusReason.get
      reason shouldContain "couldn't read or write files"
      // Other users see it
      reason.contains("secret") shouldBe false
      cluster.coordinator.liveWorkers shouldBe 1
      runQ3(cluster) shouldBe expected
      cluster.stats.queryRetries.get() shouldBe ClusterCoordinator.Strikes.toLong
    }
  }

  test("should not blame a worker for a query that fails everywhere") {
    withTwoWorkers(options) { (cluster, w1, w2) =>
      Seq(w1, w2).foreach(
        _.setOnTaskStart(_ => throw StatusCode.FILE_NOT_FOUND.newException("orders.parquet"))
      )
      (1 to ClusterCoordinator.Strikes).foreach { i =>
        intercept[WvletLangException](runQ3(cluster)).statusCode shouldBe StatusCode.FILE_NOT_FOUND
        cluster.stats.queryRetries.get() shouldBe i.toLong
      }
      statuses(cluster).map(_._2).distinct shouldBe Seq(ClusterWorkerStatus.ACTIVE)
    }
  }

  test("should report a task's own error when no run is left") {
    withTwoWorkers(options.withQueryAttempts(1)) { (cluster, w1, w2) =>
      Seq(w1, w2).foreach(
        _.setOnTaskStart(_ => throw StatusCode.PERMISSION_DENIED.newException("orders.parquet"))
      )
      intercept[WvletLangException](runQ3(cluster)).statusCode shouldBe StatusCode.PERMISSION_DENIED
    }
  }

  test("should not blame a worker on which the query then worked") {
    withCluster(options) { cluster =>
      val w1       = worker(cluster, "w1", 1)
      val expected = withQuery("q3")(q => rows(engine.execute(q)))
      try
        (1 to ClusterCoordinator.Strikes).foreach { i =>
          val w2      = worker(cluster, s"w2-${i}", 1)
          val release = CountDownLatch(1)
          try
            // w2 is busy until it leaves, so only w1 is there to run the query again
            w2.setOnTaskStart(_ => release.await(30, TimeUnit.SECONDS))
            val failed = AtomicBoolean()
            w1.setOnTaskStart { _ =>
              if failed.compareAndSet(false, true) then
                throw java.io.FileNotFoundException("orders.parquet")
            }
            val result = CompletableFuture.supplyAsync(() => runQ3(cluster))
            eventually(cluster.stats.queryRetries.get() == i.toLong)
            CompletableFuture.supplyAsync(() => w2.drain(30_000))
            eventually(cluster.coordinator.liveWorkers == 1)
            release.countDown()
            result.get(30, TimeUnit.SECONDS) shouldBe expected
          finally
            release.countDown()
            w2.close()
        }
        val w3 = worker(cluster, "w3", 1)
        try statuses(cluster).toMap.apply("w1") shouldBe ClusterWorkerStatus.ACTIVE
        finally w3.close()
      finally
        w1.close()
    }
  }

  test("should not run a query again for an error of its own") {
    withTwoWorkers(options) { (cluster, w1, w2) =>
      Seq(w1, w2).foreach(_.setOnTaskStart(_ => throw ArithmeticException("/ by zero")))
      intercept[WvletLangException](runQ3(cluster))
      cluster.stats.queryRetries.get() shouldBe 0L
    }
  }

  test("should tell a worker's failures from a query's") {
    TaskFailure.of(RuntimeException(java.nio.file.NoSuchFileException("x"))) shouldBe
      TaskFailure.Files
    TaskFailure.of(StatusCode.PERMISSION_DENIED.newException("x")) shouldBe TaskFailure.Access
    TaskFailure.of(CoordinatorUnreachable(java.io.IOException("x"))) shouldBe TaskFailure.LostInput
    TaskFailure.of(OutOfMemoryError()) shouldBe TaskFailure.Memory
    TaskFailure.of(NoClassDefFoundError("x")) shouldBe TaskFailure.Environment
    TaskFailure.of(ProducerLost(ProducerTask("q", 0, 0))) shouldBe TaskFailure.LostInput
    TaskFailure.of(StatusCode.RESOURCE_EXHAUSTED.newException("x")) shouldBe TaskFailure.Query
    TaskFailure.of(StackOverflowError()) shouldBe TaskFailure.Query
  }

end HttpClusterMembershipTest
