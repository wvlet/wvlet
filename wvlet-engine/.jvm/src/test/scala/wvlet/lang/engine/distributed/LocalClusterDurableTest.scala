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
import wvlet.lang.api.v1.query.ResourceUsage
import wvlet.lang.api.v1.frontend.ClusterWorkerStatus
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.SpooledResult
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.cloud.storage.StorageException
import wvlet.uni.test.UniTest

import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/**
  * [[LocalCluster]] under `durable`: pages written behind to an object store, commits there, a lost
  * worker's committed output read from the store, and every object deleted with its query
  */
class LocalClusterDurableTest extends UniTest:
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = List("spec/tpch"), workEnv = WorkEnv("spec/tpch"))
  )

  private val root = ObjectUri("bucket", "exchange")

  private def engine(o: OptimizerOptions = OptimizerOptions()): WvletEngine =
    val e = WvletEngine(baseDir = "spec/tpch", optimizer = o)
    EngineTPCHBench
      .tables
      .foreach(t => e.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet"))
    e

  private def withQuery[A](name: String)(f: Context ?=> wvlet.lang.model.plan.Relation => A): A =
    val unit      = compiler.localCompilationUnits.find(_.sourceFile.fileName == s"${name}.wv").get
    given Context = compiler.compileSingleUnit(unit).context
    f(EngineTPCHBench.queryOf(unit).get)

  private def rows(e: WvletEngine, query: String): Seq[String] =
    withQuery(query)(q =>
      e.execute(GenSQL.expand(q, summon[Context])).toExternalRows().map(_.mkString("|")).sorted
    )

  private def options(store: MemoryObjectStore): ClusterOptions = ClusterOptions()
    .withWorkers(2)
    .withSlots(1)
    .withBroadcastRows(0)
    .withBroadcastBytes(0)
    .withChunkRows(500)
    .withPageRows(100)
    .withHeartbeatMillis(20)
    .withDurability(ExchangeDurability.Durable)
    .withExchangeStore(ExchangeStore(store, root).withSegmentBytes(4096))

  private def clusterOf(
      c: ClusterCoordinator,
      e: WvletEngine,
      onRun: ClusterPlan => Unit = _ => ()
  ): QueryCluster =
    new QueryCluster:
      def stats: ClusterStats                                          = c.stats
      def optimizer: OptimizerOptions                                  = e.optimizer
      def options: ClusterOptions                                      = c.options
      def prepare(plan: RuntimePlan): ClusterPlan                      = c.prepare(plan)
      def run(plan: ClusterPlan, cancel: ClusterCancel): SpooledResult =
        onRun(plan)
        c.run(plan, cancel)
      def write(plan: ClusterPlan, write: ClusterWrite, cancel: ClusterCancel): Unit = c.write(
        plan,
        write,
        cancel
      )

  // The pages of a cluster's only worker
  private def pagesOf(worker: () => ClusterWorker, o: ClusterOptions): PageTransport =
    new PageTransport:
      def fetcher(w: WorkerInfo, task: ProducerTask, attempt: Int, consumer: String) = PageTransport
        .direct(
          worker().output,
          AttemptId(task.query, task.stage, task.task, attempt),
          consumer,
          o.heartbeatMillis,
          1
        )

  private def objects(store: MemoryObjectStore): Seq[ObjectUri] = store
    .list(root.copy(key = "exchange/"), recursive = true)
    .filterNot(_.isDirectory)
    .map(_.uri)

  test("should need an exchange store for durable exchanges") {
    intercept[IllegalArgumentException] {
      LocalCluster(engine(), ClusterOptions().withDurability(ExchangeDurability.Durable))
    }
  }

  test("should write pages behind to the store, commit there, and delete them after the query") {
    val local   = rows(engine(), "q3")
    val store   = MemoryObjectStore()
    val e       = engine()
    val cluster = LocalCluster(e, options(store))
    try
      val written = ConcurrentHashMap.newKeySet[String]()
      store.afterWrite = (_, uri) => written.add(uri.key)
      rows(e.withAccelerator(ClusterAccelerator(cluster)), "q3") shouldBe local
      val keys = written.asScala.toSeq
      keys.exists(_.endsWith("/_commit")) shouldBe true
      keys.exists(_.endsWith("/index")) shouldBe true
      keys.exists(_.contains("/seg-")) shouldBe true
      objects(store) shouldBe Nil
      cluster.stats.queryRetries.get() shouldBe 0L
    finally
      cluster.close()
  }

  test("should run a query again when a re-planning decision can't be recorded") {
    val local = rows(engine(), "q1")
    // The request fails, or its answer is lost after the record was written
    for lostAnswer <- Seq(false, true) do
      val store                                      = MemoryObjectStore()
      val e                                          = engine()
      val cluster                                    = LocalCluster(e, options(store))
      val failed                                     = AtomicBoolean(false)
      def failOnce(op: String, uri: ObjectUri): Unit =
        if op == "putIfAbsent" && uri.key.contains("/_journal/decision/buckets-") &&
          failed.compareAndSet(false, true)
        then
          throw StorageException("ConnectionReset", "connection reset")
      if lostAnswer then
        store.afterWrite = failOnce
      else
        store.beforeRequest = failOnce
      try
        val query = CompletableFuture.supplyAsync(() =>
          rows(e.withAccelerator(ClusterAccelerator(cluster)), "q1")
        )
        query.get(30, TimeUnit.SECONDS) shouldBe local
        failed.get() shouldBe true
        cluster.stats.queryRetries.get() shouldBe 1L
        objects(store) shouldBe Nil
      finally
        cluster.close()
  }

  test("should end a query in the store although its thread is interrupted meanwhile") {
    val store   = MemoryObjectStore()
    val e       = engine()
    val cluster = LocalCluster(e, options(store))
    try
      val query       = Thread.currentThread()
      val interrupted = AtomicBoolean(false)
      store.beforeRequest =
        (op, uri) =>
          if op == "putIfAbsent" && uri.key.endsWith("/_epochs/1") then
            interrupted.set(true)
            query.interrupt()
            // As a request that waits for its answer
            Thread.sleep(20)
      try
        rows(e.withAccelerator(ClusterAccelerator(cluster)), "q3")
      catch
        case NonFatal(_) | _: InterruptedException =>
      finally
        Thread.interrupted()
      interrupted.get() shouldBe true
      objects(store) shouldBe Nil
    finally
      cluster.close()
  }

  test("should read a lost worker's committed output from the store instead of running it again") {
    val local   = rows(engine(), "q3")
    val store   = MemoryObjectStore()
    val e       = engine()
    val cluster = LocalCluster(e, options(store).withWorkers(3))
    try
      // Each worker runs one task at a time: the worker that first starts a second task, of a scan,
      // has committed its first, and dies. A lost scan runs again as a task, while a lost task
      // whose consumers were leased would run the query again
      val leaves =
        withQuery("q3")(q =>
          cluster
            .prepare(e.runtimePlan(GenSQL.expand(q, summon[Context])))
            .stages
            .stages
            .filter(_.inputs.isEmpty)
            .map(_.id)
            .toSet
        )
      val ran       = ConcurrentHashMap[Int, String]()
      val starts    = ConcurrentHashMap[String, Integer]()
      val committed = AtomicReference[String]()
      cluster.setOnAttemptStart { (a, worker) =>
        val task = s"${a.query}/${a.stage}/${a.task}"
        starts.merge(task, 1, Integer.sum)
        val first = ran.putIfAbsent(worker, task)
        if first != null && leaves(a.stage) && committed.compareAndSet(null, first) then
          cluster.killWorker(worker)
      }
      rows(e.withAccelerator(ClusterAccelerator(cluster)), "q3") shouldBe local
      cluster.stats.lostWorkers.get() shouldBe 1L
      cluster.stats.queryRetries.get() shouldBe 0L
      // Read from the store, not run again
      starts.get(committed.get()) shouldBe 1
      objects(store) shouldBe Nil
    finally
      cluster.close()
    end try
  }

  test("should resume a query on a new coordinator, running only tasks that didn't commit") {
    // q3's small build switched to broadcast
    resumes("broadcast-", options, crashAt = 6)(rows(_, "q3"))
  }

  test("should resume a query whose joins on one key run in one stage") {
    val sql =
      """select o_orderpriority, count(*) as c
        |from orders
        |where o_orderkey in (
        |    select l_orderkey from lineitem group by l_orderkey having sum(l_quantity) > 50
        |  )
        |  and o_orderkey in (
        |    select l_orderkey from lineitem where l_shipmode = 'AIR'
        |    group by l_orderkey having count(*) > 1
        |  )
        |group by o_orderpriority""".stripMargin
    def resume(decision: String, first: OptimizerOptions, second: OptimizerOptions) =
      resumes(decision, options(_).withAdaptiveEstimateRows(0), crashAt = 10, first, second) { e =>
        val unit   = CompilationUnit(SourceFile.fromString("q.sql", sql))
        val result = Compiler(
          CompilerOptions(
            sourceFolders = Nil,
            workEnv = WorkEnv("spec/tpch"),
            dbType = DBType.Wvlet
          )
        ).compileSingleUnit(unit)
        result.reportAllErrors
        given Context = result.context
        e.execute(GenSQL.expand(EngineTPCHBench.queryOf(unit).get, summon[Context]))
          .toExternalRows()
      }
    val on  = OptimizerOptions()
    val off = on.withDisabled(Optimization.DistributedCopartitionedJoins)
    resume("merge-", on, on)
    // The second coordinator runs the stages as the first did, whatever its own setting
    resume("merge-", on, off)
    resume("", off, on)
  }

  Seq(true, false).foreach { sparse =>
    test(
      s"should filter a resumed query's probes by the keys of builds that had committed in part, distributed_sparse_blooms = ${sparse}"
    ) {
      val partitioned =
        val o = OptimizerOptions().withDisabled(Optimization.DistributedAdaptiveBroadcast)
        if sparse then
          o
        else
          o.withDisabled(Optimization.DistributedSparseBlooms)
      // One task at a time
      def o(store: MemoryObjectStore) = options(store)
        .withWorkers(1)
        .withTasks(4)
        .withMinTaskBytes(1)
      val e = engine(partitioned)

      def undisturbed(query: String): (Seq[StageJoinFilter], ClusterStats) =
        val cluster = LocalCluster(e, o(MemoryObjectStore()))
        val tasks   = ConcurrentHashMap[Int, Integer]()
        cluster.setOnAttemptStart((a, _) => tasks.merge(a.stage, 1, Integer.sum))
        try
          rows(e.withAccelerator(ClusterAccelerator(cluster)), query)
          val plan =
            withQuery(query)(q => cluster.prepare(e.runtimePlan(GenSQL.expand(q, summon[Context]))))
          JoinFilters
            .candidates(plan.stages, Double.MaxValue)
            .map(_.head)
            .filter(f => tasks.getOrDefault(f.build, 0) >= 2) -> cluster.stats
        finally
          cluster.close()

      // Stop once the first task of `f`'s build has committed, and resume
      def resumed(query: String, f: StageJoinFilter): ClusterStats =
        val store = MemoryObjectStore()
        val first = LocalCluster(e, o(store))
        val id    = AtomicReference[String]()
        val tasks = java.util.concurrent.atomic.AtomicInteger()
        first.setOnAttemptStart { (a, _) =>
          if a.stage == f.build && tasks.incrementAndGet() == 2 then
            id.set(a.query)
            first.crash()
        }
        intercept[Exception](rows(e.withAccelerator(ClusterAccelerator(first)), query))
        awaitStopped(first)
        QueryJournal(store, root, id.get).recorded(s"decision/filter-${f.probe}") shouldBe None
        ExchangeStore(store, root)
          .markers
          .committed(ProducerTask(id.get, f.build, 0))
          .isDefined shouldBe true
        val second = LocalCluster(engine(partitioned), o(store))
        try
          second.coordinator.resume(id.get)
          second.stats
        finally
          second.close()

      // q18's build is an aggregation with a HAVING, whose tasks depend on its input's statistics
      Seq("q3", "q18").foreach { query =>
        val (filters, whole) = undisturbed(query)
        (whole.joinFilters.get() > 0) shouldBe true
        filters.nonEmpty shouldBe true
        filters
          .distinctBy(_.build)
          .foreach { f =>
            val stats = resumed(query, f)
            (stats.restoredTasks.get() > 0) shouldBe true
            stats.joinFilters.get() shouldBe whole.joinFilters.get()
            // As many rows go through the exchanges as without a restart
            stats.pageRows.get() shouldBe whole.pageRows.get()
          }
      }
    }
  }

  test("should leave a query to the coordinator that took it over") {
    val store = MemoryObjectStore()
    val e     = engine()
    val first = LocalCluster(e, options(store))
    val query = AtomicReference[String]()
    val seen  = java.util.concurrent.atomic.AtomicInteger()
    first.setOnAttemptStart { (a, _) =>
      if seen.incrementAndGet() == 6 && query.compareAndSet(null, a.query) then
        QueryJournal(store, root, a.query).claimEpoch() shouldBe Some(1)
    }
    try
      val failed = intercept[Exception](rows(e.withAccelerator(ClusterAccelerator(first)), "q3"))
      failed.getMessage shouldContain "Another server goes on"
      first.stats.queryRetries.get() shouldBe 0L
    finally
      first.close()
    val second = LocalCluster(engine(), options(store))
    try
      second.coordinator.resume(query.get).map(_.size).sum > 0 shouldBe true
      second.stats.restoredTasks.get() > 0 shouldBe true
      objects(store) shouldBe Nil
    finally
      second.close()
  }

  test("should not start a query over when it can't tell whether another coordinator runs it") {
    val store   = MemoryObjectStore()
    val cluster = LocalCluster(engine(), options(store))
    val queries = ConcurrentHashMap.newKeySet[String]()
    val seen    = java.util.concurrent.atomic.AtomicInteger()
    cluster.setOnAttemptStart { (a, _) =>
      queries.add(a.query)
      if seen.incrementAndGet() == 6 then
        QueryJournal(store, root, a.query).claimEpoch() shouldBe Some(1)
        store.beforeRequest =
          (op, uri) =>
            if op == "list" && uri.key.contains("/_epochs/") then
              throw StorageException("ServiceUnavailable", "try later", Some(503))
        // Another worker might do it
        throw IllegalStateException("the task failed")
    }
    try
      intercept[Exception](rows(engine().withAccelerator(ClusterAccelerator(cluster)), "q3"))
      seen.get() >= 6 shouldBe true
      queries.size shouldBe 1
    finally
      store.beforeRequest = (_, _) => ()
      cluster.close()
  }

  test("should resume a query on workers that its last coordinator told to drop it") {
    val store     = MemoryObjectStore()
    val e         = engine()
    val o         = options(store).withWorkers(1)
    var worker    = Option.empty[ClusterWorker]
    val transport = pagesOf(() => worker.get, o)
    val first     = ClusterCoordinator(e, o, transport)
    val api       = SwitchedCoordinator(first)
    val w         = ClusterWorker(WorkerInfo("w0", "local/w0"), e, api, transport, o)
    worker = Some(w)
    val seen = java.util.concurrent.atomic.AtomicInteger()
    w.onTaskStart =
      a =>
        if seen.incrementAndGet() == 6 then
          first.crash()
    w.start()
    val second = ClusterCoordinator(e, o, transport)
    try
      intercept[Exception](rows(e.withAccelerator(ClusterAccelerator(clusterOf(first, e))), "q3"))
      val query    = objects(store).head.key.split('/')(1)
      val deadline = System.currentTimeMillis() + 10_000
      while !api.ended.contains(query) && System.currentTimeMillis() < deadline do
        Thread.sleep(5)
      api.ended.contains(query) shouldBe true
      api.to = second
      val resumed = java
        .util
        .concurrent
        .CompletableFuture
        .supplyAsync(() => second.resume(query).map(_.size).sum)
      resumed.get(30, java.util.concurrent.TimeUnit.SECONDS) > 0 shouldBe true
    finally
      w.close()
      second.close()
  }

  test("should keep nothing of a query whose resume failed") {
    val store     = MemoryObjectStore()
    val e         = engine()
    val o         = options(store).withWorkers(1)
    var worker    = Option.empty[ClusterWorker]
    val transport = pagesOf(() => worker.get, o)
    val first     = ClusterCoordinator(e, o, transport)
    val w         = ClusterWorker(WorkerInfo("w0", "local/w0"), e, first, transport, o)
    worker = Some(w)
    w.onTaskStart = _ => first.crash()
    w.start()
    val second = ClusterCoordinator(e, o, transport)
    try
      intercept[Exception](rows(e.withAccelerator(ClusterAccelerator(clusterOf(first, e))), "q3"))
      w.close()
      val query = objects(store).head.key.split('/')(1)
      // The second read of a marker comes when the run already counts
      val reads = ConcurrentHashMap[String, Integer]()
      store.beforeRequest =
        (op, uri) =>
          if op == "get" && uri.key.endsWith("/_commit") && reads.merge(uri.key, 1, _ + _) == 2 then
            throw StorageException("ConnectionReset", "connection reset")
      intercept[Exception](second.resume(query)).getMessage shouldContain "connection reset"
      second.wantedSlots shouldBe 0
    finally
      w.close()
      second.close()
  }

  test("should run a task again when the store can't tell whether it committed") {
    val e           = engine()
    val expected    = rows(e, "q3")
    val store       = MemoryObjectStore()
    val o           = options(store).withWorkers(1)
    var worker      = Option.empty[ClusterWorker]
    val transport   = pagesOf(() => worker.get, o)
    val coordinator = ClusterCoordinator(e, o, transport)
    val api         = SwitchedCoordinator(coordinator)
    api.isRemote = true
    val failed = AtomicBoolean(false)
    store.beforeRequest =
      (op, uri) =>
        if op == "get" && uri.key.endsWith("/_commit") && failed.compareAndSet(false, true) then
          throw StorageException("ConnectionReset", "connection reset")
    val w = ClusterWorker(WorkerInfo("w0", "local/w0"), e, api, transport, o)
    worker = Some(w)
    w.start()
    try
      val accelerated = e.withAccelerator(ClusterAccelerator(clusterOf(coordinator, e)))
      val answer      = CompletableFuture.supplyAsync(() => rows(accelerated, "q3"))
      answer.get(30, TimeUnit.SECONDS) shouldBe expected
      failed.get() shouldBe true
      coordinator.stats.taskRetries.get() shouldBe 1L
      coordinator.stats.queryRetries.get() shouldBe 0L
    finally
      w.close()
      coordinator.close()
  }

  test("should ignore the failure of an attempt that was already lost") {
    val e        = engine()
    val expected = rows(e, "q3")
    val o      = options(MemoryObjectStore()).withWorkers(1).withDurability(ExchangeDurability.None)
    var worker = Option.empty[ClusterWorker]
    val transport   = pagesOf(() => worker.get, o)
    val coordinator = ClusterCoordinator(e, o, transport)
    val info        = WorkerInfo("w0", "local/w0")
    val reported    = CountDownLatch(1)
    coordinator.register(WorkerRegistration(info, slots = 1, threads = 1))
    // The same worker after a restart
    val w = ClusterWorker(info, e, coordinator, transport, o)
    w.onTaskStart = _ => reported.await(10, TimeUnit.SECONDS)
    worker = Some(w)
    try
      val accelerated = e.withAccelerator(ClusterAccelerator(clusterOf(coordinator, e)))
      val answer      = CompletableFuture.supplyAsync(() => rows(accelerated, "q3"))
      val lost = coordinator.lease("w0", leafOnly = true, 10_000, LeaseCall(1, 1)).get.attempt
      w.start()
      val deadline = System.currentTimeMillis() + 10_000
      while coordinator.stats.taskRetries.get() == 0 && System.currentTimeMillis() < deadline do
        Thread.sleep(5)
      coordinator.stats.taskRetries.get() shouldBe 1L
      coordinator.fail("w0", lost, IllegalStateException("late"), TaskFailure.Query)
      reported.countDown()
      answer.get(30, TimeUnit.SECONDS) shouldBe expected
      coordinator.stats.queryRetries.get() shouldBe 0L
    finally
      w.close()
      coordinator.close()
  }

  test("should finish a task that ran a leaf of a query cancelled meanwhile") {
    val e        = engine()
    val expected = rows(e, "q6")
    val o        = options(MemoryObjectStore())
      .withWorkers(1)
      .withSlots(2)
      .withDurability(ExchangeDurability.None)
    var worker      = Option.empty[ClusterWorker]
    val transport   = pagesOf(() => worker.get, o)
    val coordinator = ClusterCoordinator(e, o, transport)
    val api         = SwitchedCoordinator(coordinator)
    val w           = ClusterWorker(WorkerInfo("w0", "local/w0"), e, api, transport, o)
    worker = Some(w)
    val plan  = AtomicReference[ClusterPlan]()
    val query = AtomicReference[String]()
    // A task that waits for its producers, as a scan is held back on the other slot
    val held     = AtomicBoolean(false)
    val released = CountDownLatch(1)
    val waiting  = CompletableFuture[AttemptId]()
    api.hidesProducers = true
    w.onTaskStart =
      a =>
        query.compareAndSet(null, a.query)
        if a.query != query.get then
          throw IllegalStateException("unreported")
        else if plan.get.stages.stages(a.stage).inputs.nonEmpty then
          waiting.complete(a)
        else if held.compareAndSet(false, true) then
          released.await(20, TimeUnit.SECONDS)
    w.start()
    try
      val cluster     = clusterOf(coordinator, e, plan.set(_))
      val accelerated = e.withAccelerator(ClusterAccelerator(cluster))
      val answer      = CompletableFuture.supplyAsync(() => rows(accelerated, "q6"))
      val consumer    = waiting.get(10, TimeUnit.SECONDS)
      val cancel      = ClusterCancel()
      val other       = CompletableFuture.supplyAsync(() => coordinator.run(plan.get, cancel))
      val deadline    = System.currentTimeMillis() + 10_000
      while api.unreported.isEmpty && System.currentTimeMillis() < deadline do
        Thread.sleep(5)
      api.unreported.isEmpty shouldBe false
      api.completed.contains(consumer) shouldBe false
      cancel.cancel()
      intercept[Exception](other.get(10, TimeUnit.SECONDS))
      api.hidesProducers = false
      released.countDown()
      answer.get(10, TimeUnit.SECONDS) shouldBe expected
    finally
      released.countDown()
      w.close()
      coordinator.close()
    end try
  }

  test("should repeat a lease call that got no answer") {
    val calls                    = LeaseCalls()
    def fails(leafOnly: Boolean) =
      var sent = LeaseCall(0, 0)
      intercept[java.io.IOException](
        calls.run(leafOnly) { c =>
          sent = c
          throw java.io.IOException("connection reset")
        }
      )
      sent
    val first = calls.run(leafOnly = false)(identity)
    val any   = fails(leafOnly = false)
    any shouldBe first.copy(number = first.number + 1)
    // Its answer may be a task that a waiting one can't run
    val leaf = fails(leafOnly = true)
    leaf.caller == any.caller shouldBe false
    calls.run(leafOnly = true)(identity) shouldBe leaf
    calls.run(leafOnly = false)(identity) shouldBe any
    calls.run(leafOnly = false)(identity).number shouldBe any.number + 1
  }

  Seq(ExchangeDurability.None, ExchangeDurability.Durable).foreach { durability =>
    test(s"should run a task whose lease never reached its worker under ${durability}") {
      val e           = engine()
      val expected    = rows(e, "q3")
      val o           = options(MemoryObjectStore()).withWorkers(1).withDurability(durability)
      var worker      = Option.empty[ClusterWorker]
      val transport   = pagesOf(() => worker.get, o)
      val coordinator = ClusterCoordinator(e, o, transport)
      val api         = SwitchedCoordinator(coordinator)
      api.leasesToLose.set(2)
      api.repeatsCalls = true
      val w = ClusterWorker(WorkerInfo("w0", "local/w0"), e, api, transport, o)
      worker = Some(w)
      w.start()
      try
        val accelerated = e.withAccelerator(ClusterAccelerator(clusterOf(coordinator, e)))
        val answer      = java
          .util
          .concurrent
          .CompletableFuture
          .supplyAsync(() => rows(accelerated, "q3"))
        answer.get(30, java.util.concurrent.TimeUnit.SECONDS) shouldBe expected
        api.leasesToLose.get() shouldBe 0
      finally
        w.close()
        coordinator.close()
    }
  }

  // A thread that runs a query which is going to be cancelled
  private def queryThread(query: => Seq[String]): Thread =
    val body: Runnable =
      () =>
        try
          query: Unit
        catch
          case e: Throwable =>
            debug(s"The query ended: ${e}")
    Thread(body)

  test("should end an interrupted query whose first tasks are still to finish") {
    val e       = engine()
    val cluster = LocalCluster(
      e,
      options(MemoryObjectStore()).withDurability(ExchangeDurability.None)
    )
    val (started, released) = (CountDownLatch(1), CountDownLatch(1))
    cluster.setOnAttemptStart { (_, _) =>
      started.countDown()
      released.await(30, TimeUnit.SECONDS)
    }
    try
      val query = queryThread(rows(e.withAccelerator(ClusterAccelerator(cluster)), "q6"))
      query.start()
      started.await(10, TimeUnit.SECONDS) shouldBe true
      // Until it waits for the rows
      Thread.sleep(100)
      query.interrupt()
      query.join(5_000)
      query.isAlive shouldBe false
    finally
      released.countDown()
      cluster.close()
  }

  test("should finish a task that helped with a stopped task of another query") {
    // Parallel reads fail a task whose producer is gone instead of waiting for it
    val e = engine(OptimizerOptions().withDisabled(Optimization.DistributedParallelExchangeReads))
    val expected = rows(e, "q3")
    val o      = options(MemoryObjectStore()).withWorkers(1).withDurability(ExchangeDurability.None)
    var worker = Option.empty[ClusterWorker]
    val transport         = pagesOf(() => worker.get, o)
    val coordinator       = ClusterCoordinator(e, o, transport)
    val first             = AtomicReference[String]()
    val (helps, failOnce) = (CountDownLatch(1), CountDownLatch(1))
    // The first query's producers can't be found at first, so its task runs the other query's scan
    // meanwhile, whose failure can't be reported
    val api =
      new SwitchedCoordinator(coordinator):
        override def locate(task: ProducerTask, avoid: Int, waitMillis: Long) =
          if failOnce.getCount > 0 then
            helps.countDown()
            Thread.sleep(1)
            ProducerLocation.Wait
          else
            super.locate(task, avoid, waitMillis)
        override def fail(w: String, a: AttemptId, error: Throwable, cause: TaskFailure): Unit =
          failOnce.countDown()
          throw CoordinatorUnreachable(java.io.IOException("connection reset"))
    val w = ClusterWorker(WorkerInfo("w0", "local/w0"), e, api, transport, o)
    worker = Some(w)
    w.onTaskStart =
      a =>
        first.compareAndSet(null, a.query)
        if a.query != first.get() then
          throw IllegalStateException("a task of the other query")
    def run(query: String) = rows(
      e.withAccelerator(ClusterAccelerator(clusterOf(coordinator, e))),
      query
    )
    w.start()
    try
      val answer = CompletableFuture.supplyAsync(() => run("q3"))
      helps.await(10, TimeUnit.SECONDS) shouldBe true
      val other = queryThread(run("q6"))
      other.start()
      failOnce.await(10, TimeUnit.SECONDS) shouldBe true
      other.interrupt()
      answer.get(15, TimeUnit.SECONDS) shouldBe expected
      other.join(10_000)
      other.isAlive shouldBe false
    finally
      w.close()
      coordinator.close()
  }

  test("should not wait for a lost worker's task that nobody reads anymore") {
    val e         = engine()
    val expected  = rows(e, "q6")
    val o         = options(MemoryObjectStore()).withLeaseMillis(1000)
    val workers   = ConcurrentHashMap[String, ClusterWorker]()
    val transport =
      new PageTransport:
        def fetcher(w: WorkerInfo, task: ProducerTask, attempt: Int, consumer: String) = pagesOf(
          () => workers.get(w.id),
          o
        ).fetcher(w, task, attempt, consumer)
    val coordinator = ClusterCoordinator(e, o, transport)
    // The outcome of w0's first task, a scan, never arrives. Its pages do
    val api0 = SwitchedCoordinator(coordinator)
    api0.losesReports = true
    val api1                                         = SwitchedCoordinator(coordinator)
    def worker(id: String, api: SwitchedCoordinator) =
      val w = ClusterWorker(WorkerInfo(id, s"local/${id}"), e, api, transport, o)
      workers.put(id, w)
      w
    val w0      = worker("w0", api0)
    val w1      = worker("w1", api1)
    val scanned = java.util.concurrent.CountDownLatch(1)
    w0.onTaskStart = _ => scanned.countDown()
    val root    = AtomicReference[QueryStage]()
    val cluster = clusterOf(coordinator, e, plan => root.set(plan.stages.root))
    w0.start()
    try
      val answer = java
        .util
        .concurrent
        .CompletableFuture
        .supplyAsync(() => rows(e.withAccelerator(ClusterAccelerator(cluster)), "q6"))
      scanned.await(10, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
      w1.start()
      def isRead =
        root.get() != null &&
          api1.completed.asScala.count(_.stage == root.get().id) == root.get().tasks
      val deadline = System.currentTimeMillis() + 10_000
      while !isRead && System.currentTimeMillis() < deadline do
        Thread.sleep(5)
      isRead shouldBe true
      answer.isDone shouldBe false
      w0.kill()
      answer.get(30, java.util.concurrent.TimeUnit.SECONDS) shouldBe expected
    finally
      w0.close()
      w1.close()
      coordinator.close()
  }

  test("should delete what a query wrote when it isn't resumed") {
    val store = MemoryObjectStore()
    val e     = engine()
    val first = LocalCluster(e, options(store))
    val query = AtomicReference[String]()
    first.setOnAttemptStart { (a, _) =>
      if query.compareAndSet(null, a.query) then
        first.crash()
    }
    intercept[Exception](rows(e.withAccelerator(ClusterAccelerator(first)), "q3"))
    awaitStopped(first)
    objects(store).nonEmpty shouldBe true
    val second = LocalCluster(engine(), options(store))
    try
      second.coordinator.discard(query.get)
      objects(store) shouldBe Nil
      intercept[Exception](second.coordinator.resume(query.get)).getMessage shouldContain
        "no journaled plan"
    finally
      second.close()
  }

  // Tasks past their last check when the workers stopped may still commit: wait until none is left.
  // Closing the crashed cluster then deletes only its local files
  private def awaitStopped(crashed: LocalCluster): Unit =
    val deadline = System.nanoTime() + 30_000_000_000L
    while crashed.runningTasks > 0 && System.nanoTime() < deadline do
      Thread.sleep(1)
    crashed.runningTasks shouldBe 0
    crashed.close()

  // Crash the coordinator of `run`'s query at the start of its `crashAt`th attempt, and resume it on another, which reads back the
  // `decision` the first one recorded
  private def resumes(
      decision: String,
      options: MemoryObjectStore => ClusterOptions,
      crashAt: Int,
      firstOptimizer: OptimizerOptions = OptimizerOptions(),
      secondOptimizer: OptimizerOptions = OptimizerOptions()
  )(run: WvletEngine => Any): Unit =
    val store = MemoryObjectStore()
    val e     = engine(firstOptimizer)
    val first = LocalCluster(e, options(store))
    val query = AtomicReference[String]()
    val seen  = java.util.concurrent.atomic.AtomicInteger()
    first.setOnAttemptStart { (a, _) =>
      if seen.incrementAndGet() == crashAt && query.compareAndSet(null, a.query) then
        first.crash()
    }
    val failed = intercept[Exception] {
      run(e.withAccelerator(ClusterAccelerator(first)))
    }
    if query.get == null then
      throw failed
    awaitStopped(first)
    val committed =
      objects(store)
        .map(_.key)
        .filter(_.endsWith("/_commit"))
        .map(_.split('/').takeRight(3).init.mkString("/"))
        .toSet
    (committed.size > 0) shouldBe true
    objects(store).exists(_.key.contains(s"/_journal/decision/${decision}")) shouldBe true
    val plan = QueryJournal(store, root, query.get).recorded(ClusterCoordinator.PlanRecord).get

    val second = LocalCluster(engine(secondOptimizer), options(store))
    try
      val ran      = ConcurrentHashMap.newKeySet[String]()
      val attempts = ConcurrentHashMap.newKeySet[Integer]()
      second.setOnAttemptStart { (a, _) =>
        if a.query == query.get then
          ran.add(s"${a.stage}/${a.task}")
          attempts.add(a.attempt)
      }
      val resumed = second.coordinator.resume(query.get)
      // A run of its own of the same plan
      val fresh = second.coordinator.execute(ClusterWire.read(plan)(ClusterWire.readPlan))
      def text(bs: IndexedSeq[wvlet.lang.engine.vector.Batch]) =
        bs.flatMap(b => (0 until b.size).map(i => b.row(i).mkString("|"))).sorted
      (text(fresh).size > 0) shouldBe true
      text(resumed) shouldBe text(fresh)
      second.stats.resumedQueries.get() shouldBe 1L
      second.stats.restoredTasks.get() shouldBe committed.size.toLong
      // The resumed run's attempts are of its own epoch, and none of a committed task
      ran.asScala.filter(committed.contains) shouldBe Set.empty
      (ran.size > 0) shouldBe true
      attempts.asScala.filter(_ < QueryJournal.AttemptsPerEpoch) shouldBe Set.empty
      objects(store) shouldBe Nil
    finally
      second.close()

  end resumes

  // Lets stages start while those they read still run: without re-planning and join filters, which
  // hold a probe stage for its build
  private val streaming = OptimizerOptions()
    .withDisabled(Optimization.DistributedAdaptiveBroadcast)
    .withDisabled(Optimization.DistributedAdaptiveBuckets)
    .withDisabled(Optimization.DistributedBloomJoinFilters)

  private def planOf(store: MemoryObjectStore, query: String): ClusterPlan =
    ClusterWire.read(QueryJournal(store, root, query).recorded(ClusterCoordinator.PlanRecord).get)(
      ClusterWire.readPlan
    )

  // Tasks that started before every task of a stage they read committed
  private def earlyStarts(stageByStage: Boolean): (Seq[String], Seq[String]) =
    val store   = MemoryObjectStore()
    val e       = engine(streaming)
    val cluster = LocalCluster(e, options(store).withSlots(4).withStageByStage(stageByStage))
    try
      val early = java.util.concurrent.ConcurrentLinkedQueue[String]()
      cluster.setOnAttemptStart { (a, _) =>
        val plan    = planOf(store, a.query)
        val markers = ExchangeStore(store, root).markers
        plan
          .stages
          .stages(a.stage)
          .inputs
          .foreach { in =>
            val n = plan.stages.stages(in.stage).tasks
            if (0 until n).exists(t =>
                markers.committed(ProducerTask(a.query, in.stage, t)).isEmpty
              )
            then
              early.add(s"${a.stage}/${a.task} before ${in.stage}")
          }
      }
      val out = rows(e.withAccelerator(ClusterAccelerator(cluster)), "q3")
      (early.asScala.toSeq, out)
    finally
      cluster.close()

  end earlyStarts

  test("should start a stage only once the stages it reads committed, stage by stage") {
    val local                = rows(engine(), "q3")
    val (streamed, rowsBoth) = earlyStarts(stageByStage = false)
    rowsBoth shouldBe local
    // Without it, consumers start while their producers run
    (streamed.size > 0) shouldBe true
    val (staged, rowsStaged) = earlyStarts(stageByStage = true)
    rowsStaged shouldBe local
    staged shouldBe Nil
  }

  test("should run only the lost task again in any stage, stage by stage") {
    val local = rows(engine(), "q3")
    // Those that run: joins, aggregations, and the last stage, whose rows this process reads
    val stages =
      val ran     = ConcurrentHashMap.newKeySet[Int]()
      val e       = engine()
      val cluster = LocalCluster(e, options(MemoryObjectStore()).withStageByStage(true))
      try
        cluster.setOnAttemptStart((a, _) => ran.add(a.stage))
        rows(e.withAccelerator(ClusterAccelerator(cluster)), "q3") shouldBe local
      finally
        cluster.close()
      ran.asScala.toSeq.sorted
    stages.size > 3 shouldBe true
    stages.foreach { stage =>
      val store   = MemoryObjectStore()
      val e       = engine()
      val cluster = LocalCluster(
        e,
        options(store).withWorkers(3).withStageByStage(true).withLeaseMillis(300)
      )
      try
        val starts = ConcurrentHashMap[String, Integer]()
        val killed = AtomicReference[String]()
        cluster.setOnAttemptStart { (a, worker) =>
          val task = s"${a.stage}/${a.task}"
          starts.merge(task, 1, Integer.sum)
          if a.stage == stage && killed.compareAndSet(null, task) then
            cluster.killWorker(worker)
        }
        rows(e.withAccelerator(ClusterAccelerator(cluster)), "q3") shouldBe local
        cluster.stats.lostWorkers.get() shouldBe 1L
        cluster.stats.queryRetries.get() shouldBe 0L
        starts.asScala.filter(_._2 > 1).keySet.toSet shouldBe Set(killed.get())
        objects(store) shouldBe Nil
      finally
        cluster.close()
    }
  }

  // Run q3 on `workers` workers, where `fails` throws as an attempt starts
  private def runFailing(
      stageByStage: Boolean,
      workers: Int = 3,
      store: MemoryObjectStore = MemoryObjectStore(),
      optimizer: OptimizerOptions = OptimizerOptions()
  )(fails: (AttemptId, Int) => Unit)(check: (LocalCluster, () => Seq[String]) => Unit): Unit =
    val e       = engine(optimizer)
    val cluster = LocalCluster(
      e,
      options(store).withWorkers(workers).withStageByStage(stageByStage)
    )
    try
      cluster.setOnAttemptStart(fails)
      check(cluster, () => rows(e.withAccelerator(ClusterAccelerator(cluster)), "q3"))
      objects(store) shouldBe Nil
    finally
      cluster.close()

  private def diskFull(): Nothing = throw java.io.IOException("No space left on device")

  test("should run only the tasks that fail through their worker's fault on other workers") {
    val local = rows(engine(), "q3")
    val seen  = ConcurrentHashMap[(AttemptId, Int), Integer]()
    // Worker 0 takes one task, and fails it and every later one
    runFailing(stageByStage = true) { (a, worker) =>
      seen.put((a, worker), 1)
      if worker == 0 then
        diskFull()
    } { (cluster, run) =>
      run() shouldBe local
      cluster.stats.queryRetries.get() shouldBe 0L
      val onW0   = seen.keySet.asScala.filter(_._2 == 0).map(_._1)
      val starts = seen.keySet.asScala.toSeq.map(_._1).groupBy(a => (a.stage, a.task))
      onW0.nonEmpty shouldBe true
      onW0.map(_.query).toSet shouldBe seen.keySet.asScala.map(_._1.query).toSet
      // Only its tasks ran twice, and it got no other once it had failed
      starts.filter(_._2.size > 1).keySet.toSet shouldBe onW0.map(a => (a.stage, a.task)).toSet
      cluster.stats.taskRetries.get() shouldBe onW0.size.toLong
      onW0.size shouldBe 1
      // Other queries go around it too, once enough of them did better without it
      def suspended = cluster
        .coordinator
        .status("auto")
        .workers
        .exists(w => w.id == "w0" && w.status == ClusterWorkerStatus.SUSPENDED)
      Iterator.continually(run()).take(50).takeWhile(_ => !suspended).foreach(_ shouldBe local)
      suspended shouldBe true
      cluster.stats.queryRetries.get() shouldBe 0L
    }
  }

  test("should move a task in any stage to another worker, stage by stage") {
    val local  = rows(engine(), "q3")
    val stages = ConcurrentHashMap.newKeySet[Int]()
    runFailing(stageByStage = true)((a, _) => stages.add(a.stage))((_, run) => run() shouldBe local)
    stages.size > 3 shouldBe true
    stages
      .asScala
      .foreach { stage =>
        val failed = AtomicBoolean()
        runFailing(stageByStage = true) { (a, _) =>
          if a.stage == stage && failed.compareAndSet(false, true) then
            diskFull()
        } { (cluster, run) =>
          run() shouldBe local
          failed.get() shouldBe true
          cluster.stats.queryRetries.get() shouldBe 0L
          cluster.stats.taskRetries.get() shouldBe 1L
        }
      }
  }

  test("should move a scan whose readers have started") {
    val local   = rows(engine(), "q3")
    val store   = MemoryObjectStore()
    val held    = AtomicReference[AttemptId]()
    val reading = CountDownLatch(1)
    val started = AtomicBoolean()
    runFailing(stageByStage = false, store = store, optimizer = streaming) { (a, _) =>
      if held.compareAndSet(null, a) then
        started.set(reading.await(30, TimeUnit.SECONDS))
        diskFull()
      else if planOf(store, a.query).stages.stages(a.stage).inputs.exists(_.stage == held.get.stage)
      then
        reading.countDown()
    } { (cluster, run) =>
      run() shouldBe local
      started.get() shouldBe true
      cluster.stats.queryRetries.get() shouldBe 0L
      cluster.stats.taskRetries.get() shouldBe 1L
    }
  }

  test("should go on when a task fails on each worker") {
    val local  = rows(engine(), "q3")
    val failed = ConcurrentHashMap.newKeySet[Int]()
    val tasks  = ConcurrentHashMap[(Int, Int), Integer]()
    // As when the object store fails for a moment
    runFailing(stageByStage = true, workers = 2) { (a, worker) =>
      if tasks.putIfAbsent((a.stage, a.task), worker) == null && failed.add(worker) then
        diskFull()
    } { (cluster, run) =>
      run() shouldBe local
      failed.size shouldBe 2
      cluster.stats.queryRetries.get() shouldBe 0L
      cluster.stats.taskRetries.get() shouldBe 2L
    }
  }

  test("should fail a durable query whose task fails on a second worker too") {
    val attempts = ConcurrentHashMap.newKeySet[AttemptId]()
    // Another task that is still writing when the query fails
    val writing = AtomicReference[ObjectUri]()
    val started = CountDownLatch(1)
    val goOn    = CountDownLatch(1)
    val store   = MemoryObjectStore(beforeRequest =
      (op, uri) =>
        if op == "put" && uri.key.contains("/seg-") && writing.compareAndSet(null, uri) then
          started.countDown()
          goOn.await(30, TimeUnit.SECONDS)
    )
    runFailing(stageByStage = true, store = store) { (a, _) =>
      // A scan. Re-planning may leave stage 0 out
      if a.stage == 1 && a.task == 0 then
        attempts.add(a)
        started.await(30, TimeUnit.SECONDS) shouldBe true
        diskFull()
    } { (cluster, run) =>
      intercept[Exception](run()).getMessage shouldContain "No space left"
      attempts.size shouldBe 2
      cluster.stats.queryRetries.get() shouldBe 0L
      // No worker is blamed
      cluster.coordinator.status("auto").workers.flatMap(_.statusReason) shouldBe Nil
      // The delete at the query's end misses what a task writes after it
      goOn.countDown()
      val deadline = System.nanoTime() + 30_000_000_000L
      while cluster.liveAttempts > 0 && System.nanoTime() < deadline do
        Thread.sleep(10)
      cluster.liveAttempts shouldBe 0
      objects(store) shouldContain writing.get()
      // So a server deletes again later
      cluster.coordinator.discard(attempts.iterator.next().query)
    }
  }

  test("should need durable exchanges for a stage-by-stage schedule") {
    intercept[IllegalArgumentException] {
      LocalCluster(engine(), ClusterOptions().withStageByStage(true))
    }
  }

end LocalClusterDurableTest

/** The coordinator at one address, which another process replaces */
private class SwitchedCoordinator(
    @volatile
    var to: CoordinatorApi
) extends CoordinatorApi
    with wvlet.uni.test.Assertions:
  /** The queries that a coordinator told workers to drop */
  val ended = ConcurrentHashMap.newKeySet[String]()

  def register(r: WorkerRegistration) = to.register(r)
  def heartbeat(worker: String, load: WorkerLoad, draining: Boolean): HeartbeatReply =
    val r = to.heartbeat(worker, load, draining)
    r.endedQueries.foreach(ended.add)
    r

  /** The attempts whose completion arrived */
  val completed = ConcurrentHashMap.newKeySet[AttemptId]()

  /** Whether errors arrive as over HTTP, with their status code only */
  @volatile
  var isRemote = false

  /** Whether reports of finished tasks get lost */
  @volatile
  var losesReports = false

  /** Whether the call before each lease call arrives once more after it */
  @volatile
  var repeatsCalls = false

  /** How many leases still get lost on their way to a worker */
  val leasesToLose = java.util.concurrent.atomic.AtomicInteger()

  def lease(worker: String, leafOnly: Boolean, waitMillis: Long, call: LeaseCall) =
    val l = to.lease(worker, leafOnly, waitMillis, call)
    if repeatsCalls && call.number > 1 then
      // It would lease a task that no worker gets
      to.lease(worker, leafOnly, 0, call.copy(number = call.number - 1)) shouldBe None
    if l.isDefined && leasesToLose.getAndUpdate(n => math.max(0, n - 1)) > 0 then
      throw CoordinatorUnreachable(java.io.IOException("connection reset"))
    l

  /** Whether readers are told that their producers have no attempt yet */
  @volatile
  var hidesProducers = false

  def locate(task: ProducerTask, avoid: Int, waitMillis: Long) =
    if hidesProducers then
      Thread.sleep(5)
      ProducerLocation.Wait
    else
      to.locate(task, avoid, waitMillis)

  def complete(
      worker: String,
      attempt: AttemptId,
      stats: IndexedSeq[BucketStats],
      keys: Map[Int, KeyStats],
      files: Seq[WrittenFile],
      used: ResourceUsage
  ): Unit =
    if losesReports then
      throw CoordinatorUnreachable(java.io.IOException("connection reset"))
    try
      to.complete(worker, attempt, stats, keys, files, used)
    catch
      case e: Exception if isRemote =>
        throw StatusCode.QUERY_EXECUTION_FAILURE.newException(e.getMessage)
    completed.add(attempt)

  /** The attempts whose failure can't be reported */
  val unreported = ConcurrentHashMap.newKeySet[AttemptId]

  def fail(worker: String, attempt: AttemptId, error: Throwable, cause: TaskFailure): Unit =
    if error.getMessage == "unreported" then
      unreported.add(attempt)
      throw CoordinatorUnreachable(java.io.IOException("connection reset"))
    to.fail(worker, attempt, error, cause)

  def bloom(query: String, id: Long): Array[Byte] = to.bloom(query, id)

end SwitchedCoordinator
