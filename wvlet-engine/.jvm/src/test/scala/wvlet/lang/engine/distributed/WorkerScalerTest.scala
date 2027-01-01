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
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.EngineResult
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.uni.test.UniTest

import java.io.File
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

import scala.jdk.CollectionConverters.*

/** A cluster whose workers a [[WorkerScaler]] starts and stops */
class WorkerScalerTest extends UniTest:
  private val token    = ClusterToken("scaler-token")
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = List("spec/tpch"), workEnv = WorkEnv("spec/tpch"))
  )

  private val engine: WvletEngine =
    val e = WvletEngine(baseDir = "spec/tpch")
    EngineTPCHBench
      .tables
      .foreach(t =>
        e.catalog.registerParquet(t, File(s"spec/tpch/data/${t}.parquet").getAbsolutePath)
      )
    e

  private val times = ScalerTimes(checkMillis = 20, retryMillis = 20, forgetMillis = 300)

  private def withScaler[A](
      policy: ScalingPolicy,
      times: ScalerTimes = times,
      waiting: () => WaitingJobs = () => WaitingJobs()
  )(starter: HttpCluster => WorkerStarter)(f: (HttpCluster, WorkerScaler) => A): A =
    val cluster = HttpCluster(engine, ClusterOptions().withLiveSizing(true), "127.0.0.1", 0, token)
    val scaler  = WorkerScaler(cluster.coordinator, policy, starter(cluster), waiting, times)
    try
      f(cluster, scaler)
    finally
      cluster.close()
      scaler.close()

  // Workers in this process, which end when the cluster releases them
  private class InProcess(cluster: HttpCluster, onTask: () => Unit = () => ())
      extends WorkerStarter:
    val slots   = 1
    val threads = 2
    // In the order they started
    val workers = ConcurrentLinkedQueue[HttpClusterWorker]()

    def start(id: String): StartedWorker =
      val alive = AtomicBoolean(true)
      val w     = HttpClusterWorker(
        id,
        WvletEngine(),
        s"http://127.0.0.1:${cluster.boundPort}",
        "127.0.0.1",
        0,
        "127.0.0.1",
        token,
        ClusterOptions().withSlots(slots),
        None
      )
      w.setOnTaskStart(_ => onTask())
      workers.add(w)
      new StartedWorker:
        def isAlive: Boolean = alive.get()
        def stop(): Unit     =
          if alive.getAndSet(false) then
            w.close()
        def describe: String = "in process"
        w.setOnReleased(() => stop())

  private def eventually(what: String, seconds: Int = 60)(cond: => Boolean): Unit =
    val deadline = System.currentTimeMillis() + seconds * 1000L
    while !cond && System.currentTimeMillis() < deadline do
      Thread.sleep(10)
    if !cond then
      fail(s"Timed out waiting for ${what}")

  private final class Query(name: String):
    private val unit =
      compiler.localCompilationUnits.find(_.sourceFile.fileName == s"${name}.wv").get

    // Before the query is looked up: a given is lazy
    private val context       = compiler.compileSingleUnit(unit).context
    given Context             = context
    private val relation      = GenSQL.expand(EngineTPCHBench.queryOf(unit).get, context)
    val expected: Seq[String] = rows(engine.execute(relation))

    def planFor(cluster: HttpCluster): RuntimePlan = engine
      .withAccelerator(ClusterAccelerator(cluster))
      .runtimePlan(relation)

  end Query

  private def rows(r: EngineResult): Seq[String] = r.toExternalRows().map(_.mkString("|")).sorted

  // Compiled once, as concurrent queries share them
  private lazy val queries = Seq("q1", "q3", "q5", "q6", "q12").map(Query(_))

  private def shouldRun(cluster: HttpCluster, i: Int): Unit =
    val q = queries(i % queries.size)
    val p = q.planFor(cluster)
    rows(EngineResult(p.schema, cluster.execute(cluster.prepare(p)))) shouldBe q.expected

  // A worker joins the cluster a moment before its starter adds it to the list
  private def firstWorker(starter: InProcess): HttpClusterWorker =
    eventually("the first worker in the list")(!starter.workers.isEmpty)
    starter.workers.peek()

  private def shouldHaveRetriedNothing(cluster: HttpCluster): Unit =
    cluster.stats.lostWorkers.get() shouldBe 0L
    cluster.stats.taskRetries.get() shouldBe 0L
    cluster.stats.queryRetries.get() shouldBe 0L

  test("should go from 0 to 4 worker processes and back under load, and rerun nothing") {
    queries.size shouldBe 5
    val dir     = File(s"target/worker-scaler/${System.nanoTime()}")
    var starter = Option.empty[LocalWorkerStarter]
    withScaler(ScalingPolicy(maxWorkers = 4, idleMillis = 1_500)) { cluster =>
      val s = LocalWorkerStarter(
        ClusterWorkerConfig(s"http://127.0.0.1:${cluster.boundPort}")
          .withHost("127.0.0.1")
          .withAdvertisedHost("127.0.0.1"),
        token,
        dir,
        maxWorkers = 4,
        heapBytes = Some(512L << 20)
      )
      starter = Some(s)
      s
    } { (cluster, scaler) =>
      def live = cluster.coordinator.liveWorkers
      Thread.sleep(200)
      live shouldBe 0
      scaler.status.wanted shouldBe 0

      val errors                 = ConcurrentLinkedQueue[Throwable]()
      val ran                    = AtomicInteger()
      val many                   = AtomicBoolean(true)
      val one                    = AtomicBoolean(true)
      def client(n: Int): Thread =
        val on =
          if n == 0 then
            one
          else
            many
        val t = Thread(() =>
          try
            while on.get() do
              shouldRun(cluster, ran.getAndIncrement())
          catch
            case e: Throwable =>
              errors.add(e): Unit
        )
        t.start()
        t
      val clients = (0 until 10).map(client)
      try
        eventually("4 workers")(live == 4 || !errors.isEmpty)
        val before = ran.get()
        eventually("queries on 4 workers")(ran.get() > before + 20 || !errors.isEmpty)
        // One client goes on, and doesn't need them all
        many.set(false)
        clients.tail.foreach(_.join(60_000))
        eventually("fewer workers beside a running client")(live < 4 || !errors.isEmpty)
        val shrunk = ran.get()
        eventually("queries on the rest")(ran.get() > shrunk + 5 || !errors.isEmpty)
      finally
        many.set(false)
        one.set(false)
        clients.foreach(_.join(60_000))
      errors.asScala.toSeq shouldBe Nil

      eventually("no worker")(
        cluster.coordinator.members.values.forall(_._1 == ClusterWorkerStatus.LEFT)
      )
      live shouldBe 0
      scaler.status.starting shouldBe 0
      eventually("the spools to go")(!dir.listFiles().exists(_.getName.endsWith(".spool")))
      shouldHaveRetriedNothing(cluster)

      // It starts again from 0
      shouldRun(cluster, 0)
      shouldHaveRetriedNothing(cluster)
      info(s"Ran ${ran.get()} queries on ${cluster.coordinator.members.size} workers")
    }
  }

  test("should keep a leaving worker when work comes back") {
    val started = CountDownLatch(1)
    val release = CountDownLatch(1)
    withScaler(ScalingPolicy(maxWorkers = 1, idleMillis = 0))(c =>
      InProcess(
        c,
        () =>
          started.countDown()
          release.await(30, TimeUnit.SECONDS)
      )
    ) { (cluster, _) =>
      val c      = cluster.coordinator
      val result = CompletableFuture.runAsync(() => shouldRun(cluster, 3))
      try
        started.await(30, TimeUnit.SECONDS) shouldBe true
        c.retire(c.members.keySet, 1).size shouldBe 1
        // Its task still runs, so the scaler takes it back
        eventually("the worker to stay")(c.liveWorkers == 1)
        c.members.size shouldBe 1
        release.countDown()
        result.get(30, TimeUnit.SECONDS)
        shouldHaveRetriedNothing(cluster)
      finally
        release.countDown()
    }
  }

  test("should start another worker beside one that an operator stopped") {
    val started = CountDownLatch(1)
    val release = CountDownLatch(1)
    val first   = AtomicBoolean(true)
    var starter = Option.empty[InProcess]
    withScaler(ScalingPolicy(maxWorkers = 2, idleMillis = 60_000)) { c =>
      starter = Some(
        InProcess(
          c,
          () =>
            // The query's last task: another one would take the only slot of the next worker, and wait
            // there for the held one
            if c.coordinator.status("").queuedTasks == 0 && first.getAndSet(false) then
              started.countDown()
              release.await(60, TimeUnit.SECONDS)
        )
      )
      starter.get
    } { (cluster, _) =>
      val c = cluster.coordinator
      // Only one worker, whose task doesn't end
      val held = CompletableFuture.runAsync(() => shouldRun(cluster, 3))
      try
        started.await(30, TimeUnit.SECONDS) shouldBe true
        val drained = CompletableFuture.supplyAsync(() => firstWorker(starter.get).drain(60_000))
        eventually("the drain")(c.members.values.exists(_._1 == ClusterWorkerStatus.DRAINING))
        CompletableFuture.runAsync(() => shouldRun(cluster, 3)).get(30, TimeUnit.SECONDS)
        held.isDone shouldBe false
        release.countDown()
        held.get(30, TimeUnit.SECONDS)
        drained.get(30, TimeUnit.SECONDS) shouldBe true
        c.members.values.count(_._1 == ClusterWorkerStatus.LEFT) shouldBe 1
        shouldHaveRetriedNothing(cluster)
      finally
        release.countDown()
    }
  }

  // Runs a query on a worker that never ends by itself, and returns how often it was stopped
  private def stopsOfLeftWorker(exitMillis: Long)(f: AtomicInteger => Unit): Unit =
    val stops = AtomicInteger()
    withScaler(ScalingPolicy(maxWorkers = 1, idleMillis = 0), times.withExitMillis(exitMillis)) {
      cluster =>
        val good = InProcess(cluster)
        new WorkerStarter:
          val slots                            = good.slots
          val threads                          = good.threads
          def start(id: String): StartedWorker =
            val w = good.start(id)
            new StartedWorker:
              def isAlive: Boolean = stops.get() == 0
              def stop(): Unit     =
                stops.incrementAndGet()
                w.stop()
              def describe: String = "stays"
    } { (cluster, _) =>
      shouldRun(cluster, 3)
      eventually("the worker to leave")(
        cluster.coordinator.members.values.exists(_._1 == ClusterWorkerStatus.LEFT)
      )
      f(stops)
    }

  test("should let a worker that left end by itself, and stop one that doesn't") {
    stopsOfLeftWorker(exitMillis = 600_000) { stops =>
      // Many checks
      Thread.sleep(300)
      stops.get() shouldBe 0
    }
    stopsOfLeftWorker(exitMillis = 100)(stops => eventually("the stop")(stops.get() == 1))
  }

  test("should pause between workers that end soon, also beside a steady one") {
    val tries = AtomicInteger()
    val jobs  = AtomicInteger(2)
    withScaler(
      ScalingPolicy(maxWorkers = 2, minWorkers = 1, idleMillis = 0),
      times.withSteadyMillis(100).withRetryMillis(300),
      () => WaitingJobs(withoutWorker = jobs.get())
    ) { cluster =>
      val good = InProcess(cluster)
      new WorkerStarter:
        val slots                            = good.slots
        val threads                          = good.threads
        def start(id: String): StartedWorker =
          val w = good.start(id)
          if tries.incrementAndGet() == 1 then
            w
          else
            new StartedWorker:
              def isAlive: Boolean =
                if cluster.coordinator.members.contains(id) then
                  w.stop()
                w.isAlive
              def stop(): Unit     = w.stop()
              def describe: String = "dies"
    } { (cluster, scaler) =>
      eventually("the failure")(scaler.failure.isDefined)
      scaler.failure.get shouldContain "ended soon after they started"
      // Pauses of 300, 600, and 1200 ms, instead of a start with every check
      Thread.sleep(500)
      tries.get() <= 5 shouldBe true
      // The steady one is enough now
      jobs.set(0)
      eventually("the failure to be forgotten")(scaler.failure.isEmpty)
      cluster.coordinator.liveWorkers shouldBe 1
    }
  }

  test("should fail waiting queries once starts keep failing, and try again later") {
    val broken = AtomicBoolean(true)
    val tries  = AtomicInteger()
    // The pause after the third failure outlasts the check that fails the query
    val slower = times.withRetryMillis(500).withForgetMillis(3_000)
    withScaler(ScalingPolicy(maxWorkers = 2, idleMillis = 0), slower) { cluster =>
      val good = InProcess(cluster)
      new WorkerStarter:
        val slots                            = good.slots
        val threads                          = good.threads
        def start(id: String): StartedWorker =
          tries.incrementAndGet()
          if !broken.get() then
            good.start(id)
          else if tries.get() % 2 == 0 then
            throw java.io.IOException("no such command")
          else
            new StartedWorker:
              def isAlive: Boolean = false
              def stop(): Unit     = ()
              def describe: String = "exit code 1"
    } { (cluster, scaler) =>
      cluster.threads shouldBe 4
      val e = intercept[WvletLangException](shouldRun(cluster, 3))
      e.statusCode shouldBe StatusCode.QUERY_EXECUTION_FAILURE
      e.getMessage shouldContain "No cluster worker is connected"
      e.getMessage shouldContain "couldn't start one, 3 times in a row"
      tries.get() shouldBe 3
      // Queries stay on the local engine meanwhile
      cluster.threads shouldBe 0
      eventually("the failure to be forgotten")(scaler.failure.isEmpty)
      broken.set(false)
      shouldRun(cluster, 3)
    }
  }

  test("should replace a worker that doesn't join") {
    val stopped = AtomicInteger()
    withScaler(ScalingPolicy(maxWorkers = 1, minWorkers = 1), times.withStartTimeoutMillis(2_000)) {
      cluster =>
        val good = InProcess(cluster)
        new WorkerStarter:
          val slots                            = 1
          val threads                          = 1
          private var n                        = 0
          def start(id: String): StartedWorker =
            n += 1
            if n > 1 then
              good.start(id)
            else
              new StartedWorker:
                def isAlive: Boolean = stopped.get() == 0
                def stop(): Unit     = stopped.incrementAndGet()
                def describe: String = "hangs"
    } { (cluster, scaler) =>
      eventually("a worker that joins")(cluster.coordinator.liveWorkers == 1)
      stopped.get() shouldBe 1
      eventually("no failure")(scaler.failure.isEmpty)
    }
  }

  test("should replace a worker that stopped answering, though its process lives") {
    val stops   = AtomicInteger()
    var starter = Option.empty[InProcess]
    withScaler(ScalingPolicy(maxWorkers = 1, minWorkers = 1)) { cluster =>
      val good = InProcess(cluster)
      starter = Some(good)
      new WorkerStarter:
        val slots                            = good.slots
        val threads                          = good.threads
        private var n                        = 0
        def start(id: String): StartedWorker =
          val w = good.start(id)
          n += 1
          if n > 1 then
            w
          else
            new StartedWorker:
              def isAlive: Boolean = stops.get() == 0
              def stop(): Unit     =
                stops.incrementAndGet()
                w.stop()
              def describe: String = "hangs"
    } { (cluster, _) =>
      val c = cluster.coordinator
      eventually("the first worker")(c.liveWorkers == 1)
      // It closes its port and sends no more heartbeats
      firstWorker(starter.get).kill()
      eventually("another worker")(
        c.members.values.map(_._1).toSet ==
          Set(ClusterWorkerStatus.LOST, ClusterWorkerStatus.ACTIVE)
      )
      eventually("the stop of the first")(stops.get() == 1)
      c.members.size shouldBe 2
    }
  }

  test("should plan for the workers that can start, as far as the input needs them") {
    withScaler(ScalingPolicy(maxWorkers = 3))(c =>
      new WorkerStarter:
        val slots                            = 2
        val threads                          = 40
        def start(id: String): StartedWorker =
          new StartedWorker:
            def isAlive: Boolean = true
            def stop(): Unit     = ()
            def describe: String = "never joins"
    ) { (cluster, _) =>
      cluster.threads shouldBe 120
      def width(minTaskBytes: Long): Int =
        val o = ClusterOptions().withLiveSizing(true).withMinTaskBytes(minTaskBytes)
        val c = HttpCluster(engine, o, "127.0.0.1", 0, token)
        try
          c.coordinator.supply = cluster.coordinator.supply
          c.prepare(queries.head.planFor(c)).stages.stages.map(_.tasks).max
        finally
          c.close()
      width(1L) shouldBe 6
      width(1L << 40) shouldBe 2

      // Large enough for 120 threads, although none is there yet
      val modes = ModeOptions().withDistributeBytes(0).withLocalThreads(1).withClusterStartMillis(0)
      val plan  = queries.head.planFor(cluster)
      // Not worth the start of a worker
      cluster.waitMillis shouldBe 3000L
      ClusterAccelerator(cluster, modes).decision(plan).map(_.mode) shouldBe
        Some(ExecutionMode.Local)
    }
  }

  test("should send a mid-size query to the cluster only once a worker is there") {
    withScaler(ScalingPolicy(maxWorkers = 1))(InProcess(_)) { (cluster, _) =>
      val modes = ModeOptions()
        .withDistributeBytes(0)
        .withLocalThreads(1)
        .withClusterStartMillis(0)
        .withClusterCost(1)
      val plan = queries.head.planFor(cluster)
      def mode = ClusterAccelerator(cluster, modes).decision(plan).map(_.mode)
      cluster.waitMillis shouldBe 3000L
      mode shouldBe Some(ExecutionMode.Local)
      shouldRun(cluster, 0)
      cluster.coordinator.liveWorkers shouldBe 1
      cluster.waitMillis shouldBe 0L
      mode shouldBe Some(ExecutionMode.Distributed)
      // Later queries expect what this start took
      eventually("the time of the start")(cluster.coordinator.supply.get.startMillis < 3000L)
    }
  }

end WorkerScalerTest
