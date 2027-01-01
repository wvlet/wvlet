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

import wvlet.lang.api.v1.query.PastRun
import wvlet.lang.api.v1.query.PlanFeatures
import wvlet.lang.api.v1.query.QueryEngine
import wvlet.lang.api.v1.query.QueryHistory
import wvlet.lang.api.v1.query.QueryOutcome
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.query.QueryMetric
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.runtime.JoinCondition
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.runtime.SharedCTE
import wvlet.lang.engine.vector.Schema
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.test.UniTest

import java.util.concurrent.ConcurrentHashMap

/**
  * [[ModeSelector]] and [[ClusterAccelerator]]: which queries a cluster runs
  * (`distributed_mode_selection`)
  */
class ClusterModeTest extends UniTest:
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = List("spec/tpch"), workEnv = WorkEnv("spec/tpch"))
  )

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

  private def inputOf(e: WvletEngine, query: String): InputSize =
    withQuery(query)(q => InputSize.of(e.runtimePlan(GenSQL.expand(q, summon[Context]))))

  // Cluster estimates that send every sized query to the cluster
  private val eager = ModeOptions()
    .withDistributeBytes(0)
    .withClusterStartMillis(0)
    .withClusterThreads(1000)
    .withLocalThreads(1)

  test("should size a query's input from its scans") {
    val e  = engine()
    val q6 = inputOf(e, "q6")
    q6.scans shouldBe 1
    q6.unknown shouldBe 0
    (q6.bytes > 0) shouldBe true
    // q1 reads more lineitem columns than q6
    val q1 = inputOf(e, "q1")
    (q1.bytes > q6.bytes) shouldBe true
    // A shared CTE counts once however many relations read it
    val scan =
      withQuery("q6")(q => InputSize.scansOf(e.runtimePlan(GenSQL.expand(q, summon[Context]))).head)
    val cte =
      new SharedCTE:
        def name: String      = "c"
        def body: RuntimePlan = scan
        def reader(schema: Schema, filter: Option[JoinCondition], setContext: Boolean): Operator =
          throw UnsupportedOperationException("not read")
    val reader = RuntimePlan.CTERef(cte, scan.output)
    InputSize.of(RuntimePlan.Union(IndexedSeq(reader, reader), scan.output)) shouldBe
      InputSize.of(scan)
  }

  test("should keep small queries on the local engine") {
    val local   = rows(engine(), "q3")
    val e       = engine()
    val cluster = LocalCluster(e, ClusterOptions().withWorkers(2).withWorkerThreads(2))
    try
      val a = ClusterAccelerator(cluster, ModeOptions())
      rows(e.withAccelerator(a), "q3") shouldBe local
      cluster.stats.queries.get() shouldBe 0L
    finally
      cluster.close()
  }

  test("should run queries on the cluster when it is expected to be faster") {
    val local   = rows(engine(), "q3")
    val e       = engine()
    val cluster = LocalCluster(e, ClusterOptions().withWorkers(2).withWorkerThreads(2))
    try
      rows(e.withAccelerator(ClusterAccelerator(cluster, eager)), "q3") shouldBe local
      (cluster.stats.queries.get() >= 1L) shouldBe true
    finally
      cluster.close()
  }

  test("should follow an explicit mode") {
    val e       = engine()
    val cluster = LocalCluster(e, ClusterOptions().withWorkers(2).withWorkerThreads(2))
    try
      rows(
        e.withAccelerator(ClusterAccelerator(cluster, eager.withMode(ExecutionMode.Local))),
        "q6"
      )
      cluster.stats.queries.get() shouldBe 0L
      rows(e.withAccelerator(ClusterAccelerator(cluster, ModeOptions.distributed)), "q6")
      cluster.stats.queries.get() shouldBe 1L
    finally
      cluster.close()
  }

  test("should run every query on the cluster without distributed_mode_selection") {
    val e       = engine(OptimizerOptions().withDisabled(Optimization.DistributedModeSelection))
    val cluster = LocalCluster(e, ClusterOptions().withWorkers(2).withWorkerThreads(2))
    try
      rows(e.withAccelerator(ClusterAccelerator(cluster, ModeOptions())), "q6")
      cluster.stats.queries.get() shouldBe 1L
    finally
      cluster.close()
  }

  private val now = 1_800_000_000_000L

  private def past(engine: QueryEngine, millis: Long*): Seq[PastRun] = millis
    .zipWithIndex
    .map { (ms, i) =>
      PastRun(
        engine,
        QueryOutcome.FINISHED,
        i + 1,
        now - 60_000 * (millis.size - i),
        Some(ms),
        PlanFeatures().copy(inputBytes = Some(1L << 30))
      )
    }

  private def failed(engine: QueryEngine, number: Long, outcome: QueryOutcome): PastRun = PastRun(
    engine,
    outcome,
    number,
    now - 1000,
    Some(5000L),
    PlanFeatures().copy(inputBytes = Some(1L << 30))
  )

  private def selector(o: ModeOptions, threads: Int = 20, waitMillis: Double = 0) = ModeSelector(
    o,
    o.localThreads.getOrElse(20),
    threads,
    hasExchangeStore = true,
    waitMillis = waitMillis
  )

  private def learned(
      s: ModeSelector,
      runs: Seq[PastRun],
      input: InputSize = InputSize(1L << 30, 1, 0)
  ): ModeDecision = s.learn(s.decide(input), QueryHistory(PlanFeatures(), runs), now)

  test("should run a query where its past runs were faster, and say so") {
    val s    = selector(ModeOptions())
    val runs =
      past(QueryEngine.Local, 60_000, 61_000, 60_000) ++ past(QueryEngine.Cluster, 9000, 9100, 9000)
    s.decide(InputSize(1L << 30, 1, 0)).mode shouldBe ExecutionMode.Local
    val d = learned(s, runs)
    d.mode shouldBe ExecutionMode.Distributed
    d.explain shouldContain "learned: cluster"
    // An unsized input says nothing against the runs
    learned(s, runs, InputSize(0, 1, 1)).mode shouldBe ExecutionMode.Distributed
    // The other way round, against the size rule
    val eagerly = selector(eager.withLocalThreads(1), threads = 1000)
    val back    = past(QueryEngine.Local, 900, 900, 910) ++ past(QueryEngine.Cluster, 9000, 9100)
    eagerly.decide(InputSize(1L << 30, 1, 0)).mode shouldBe ExecutionMode.Distributed
    learned(eagerly, back).mode shouldBe ExecutionMode.Local
  }

  test("should keep a query off the engine that ran out of memory or time") {
    val s = selector(ModeOptions())
    Seq(QueryOutcome.OUT_OF_MEMORY, QueryOutcome.TIMED_OUT).foreach { o =>
      learned(s, Seq(failed(QueryEngine.Local, 1, o))).mode shouldBe ExecutionMode.Distributed
    }
    learned(s, Seq(failed(QueryEngine.Local, 1, QueryOutcome.FAILED))).mode shouldBe
      ExecutionMode.Local
  }

  test("should learn nothing with a forced mode, without workers, or when turned off") {
    val runs =
      past(QueryEngine.Local, 60_000, 61_000, 60_000) ++ past(QueryEngine.Cluster, 9000, 9100, 9000)
    Seq(
      selector(ModeOptions().withMode(ExecutionMode.Local)),
      selector(ModeOptions().withLearning(ModeLearning.Off)),
      selector(ModeOptions(), threads = 0)
    ).foreach { s =>
      val d = learned(s, runs)
      d.mode shouldBe ExecutionMode.Local
      d.learned shouldBe None
    }
    // Without past runs, it is the rule's choice as before
    val s = selector(ModeOptions())
    learned(s, Nil) shouldBe s.decide(InputSize(1L << 30, 1, 0))
  }

  test("should not race on a cluster that past runs tell about") {
    // 5 s here and there
    val s = ModeSelector(
      ModeOptions().withDistributeBytes(0).withScanBytesPerMilli(1e6).withClusterStartMillis(0),
      20,
      64,
      hasExchangeStore = false,
      races = true
    )
    val input                    = InputSize(100_000_000_000L, 1, 0)
    def mode(runs: Seq[PastRun]) = learned(s, runs, input).mode
    s.decide(input).mode shouldBe ExecutionMode.Race
    mode(past(QueryEngine.Local, 5000)) shouldBe ExecutionMode.Race
    mode(Seq(failed(QueryEngine.Cluster, 1, QueryOutcome.OUT_OF_MEMORY))) shouldBe
      ExecutionMode.Local
    mode(past(QueryEngine.Local, 5000, 5000) ++ past(QueryEngine.Cluster, 9000, 9000)) shouldBe
      ExecutionMode.Local
  }

  test("should run a query that takes long on the cluster durable, whatever its size") {
    val runs =
      past(QueryEngine.Local, 9_000_000, 9_000_000) ++
        past(QueryEngine.Cluster, 5_000_000, 5_000_000)
    val d = learned(selector(ModeOptions()), runs)
    d.mode shouldBe ExecutionMode.Distributed
    d.durability shouldBe Some(ExchangeDurability.Durable)
  }

  test("should try the cluster for a repeated query only when asked to") {
    val runs = past(QueryEngine.Local, 60_000)
    learned(selector(ModeOptions()), runs).mode shouldBe ExecutionMode.Local
    learned(selector(ModeOptions().withLearning(ModeLearning.Trials)), runs).mode shouldBe
      ExecutionMode.Distributed
  }

  test("should count the start of the first worker") {
    // 10 s here, 4 s on the cluster
    val o     = ModeOptions().withDistributeBytes(0).withScanBytesPerMilli(1e6)
    val input = InputSize(200_000_000_000L, 1, 0)
    def mode(waitMillis: Double, runs: Seq[PastRun] = Nil) =
      learned(selector(o, threads = 200, waitMillis = waitMillis), runs, input).mode
    mode(0) shouldBe ExecutionMode.Distributed
    mode(21_000) shouldBe ExecutionMode.Local
    // Past runs don't tell of the wait either
    val runs = (past(QueryEngine.Local, 10_000, 10_000) ++ past(QueryEngine.Cluster, 4000, 4000))
      .map(_.copy(features = PlanFeatures().copy(inputBytes = Some(input.bytes))))
    mode(0, runs) shouldBe ExecutionMode.Distributed
    mode(21_000, runs) shouldBe ExecutionMode.Local
  }

  // A monitor that knows past runs, and keeps what the engine says
  private class Knowing(runs: Seq[PastRun]) extends QueryProgressMonitor:
    var placed                                                          = Vector.empty[String]
    override def reportProgress(metric: QueryMetric): Unit              = {}
    override def engineQueryPlaced(placement: String): Unit             = placed :+= placement
    var inputs                                                          = Vector.empty[Option[Long]]
    var rows                                                            = Vector.empty[Option[Long]]
    override def inputEstimated(b: Option[Long], r: Option[Long]): Unit =
      inputs :+= b
      rows :+= r

    override def history: Option[QueryHistory] = Some(QueryHistory(PlanFeatures(), runs))

  test("should try the cluster for a query whose subqueries are computed while planning") {
    // The rest of q11 and q22 reads little or nothing, which says nothing about the whole query
    val read = Seq(
      "q11" -> Seq("partsupp", "supplier", "nation"),
      "q22" -> Seq("customer", "orders", "customer")
    )
    read.foreach { (query, tables) =>
      val e       = engine()
      val cluster = LocalCluster(e, ClusterOptions().withWorkers(2).withWorkerThreads(2))
      def run(runs: Seq[PastRun]): Knowing =
        val a = e.withAccelerator(
          ClusterAccelerator(
            cluster,
            ModeOptions().withClusterThreads(4).withLearning(ModeLearning.Trials)
          )
        )
        val m = Knowing(runs)
        withQuery(query) { q =>
          a.execute(GenSQL.expand(q, summon[Context]))(using
            summon[Context].withQueryProgressMonitor(m)
          )
        }
        m
      try
        val first = run(Nil)
        first.placed.last shouldContain "the local engine"
        cluster.stats.queries.get() shouldBe 0L
        val bytes = first.inputs.last.get
        // The total of q11 comes from its groups, so that it reads each table once
        first.rows.last shouldBe Some(tables.map(t => e.catalog.find(t).get.estimatedRows.get).sum)
        val second = run(
          Seq(
            PastRun(
              QueryEngine.Local,
              QueryOutcome.FINISHED,
              1,
              System.currentTimeMillis() - 1000,
              Some(2000L),
              PlanFeatures().copy(inputBytes = Some(bytes))
            )
          )
        )
        second.placed.last shouldContain "a trial run"
        second.placed.last shouldContain "the cluster"
        second.inputs.last shouldBe Some(bytes)
        // Its subqueries ran there too
        cluster.stats.queries.get() > 1L shouldBe true
      finally
        cluster.close()
    }
  }

  test("should decide ahead of the plan as with it") {
    val s                                        = selector(ModeOptions())
    def ahead(runs: Seq[PastRun]): ExecutionMode =
      s.learnAhead(QueryHistory(PlanFeatures(), runs), now).get.mode
    s.learnAhead(QueryHistory(PlanFeatures(), Nil), now) shouldBe None
    ahead(
      past(QueryEngine.Local, 10_000) ++ past(QueryEngine.Cluster, 10_000, 2000).drop(1)
    ) shouldBe ExecutionMode.Distributed
    ahead(Seq(failed(QueryEngine.Local, 1, QueryOutcome.OUT_OF_MEMORY))) shouldBe
      ExecutionMode.Distributed
    // Run there once on request, which doesn't make the cluster the default of a small query
    ahead(past(QueryEngine.Cluster, 2000)) shouldBe ExecutionMode.Local
  }

  test("should move a query by its past runs, with its subqueries, and show why in explain") {
    val runs = Seq(failed(QueryEngine.Local, 1, QueryOutcome.OUT_OF_MEMORY)).map(
      _.copy(endedAt = System.currentTimeMillis() - 1000)
    )
    def run(o: OptimizerOptions, query: String): (Long, String, String) =
      val e       = engine(o)
      val cluster = LocalCluster(e, ClusterOptions().withWorkers(2).withWorkerThreads(2))
      try
        val a = e.withAccelerator(ClusterAccelerator(cluster, ModeOptions().withClusterThreads(4)))
        val m = Knowing(runs)
        val explain =
          withQuery(query) { q =>
            a.explainWithEstimates(GenSQL.expand(q, summon[Context]))(using
              summon[Context].withQueryProgressMonitor(Knowing(runs))
            )
          }
        // Only the subqueries that a plan needs run
        val explained = cluster.stats.queries.get()
        (query, explained > 0) shouldBe
          (query, query != "q6" && o.isEnabled(Optimization.DistributedLearnedModes))
        withQuery(query) { q =>
          a.execute(GenSQL.expand(q, summon[Context]))(using
            summon[Context].withQueryProgressMonitor(m)
          )
        }
        (cluster.stats.queries.get() - explained, m.placed.last, explain.linesIterator.next())
      finally
        cluster.close()
    // q11 and q22 compute subqueries while planning, which go where the query goes
    Seq("q6", "q11", "q22").foreach { q =>
      val (n, placed, explain) = run(OptimizerOptions(), q)
      (q, n > 1) shouldBe (q, q != "q6")
      placed shouldContain "learned: cluster"
      explain shouldContain "Runs on the cluster"
      explain shouldContain "learned: cluster"
    }
    val off               = OptimizerOptions().withDisabled(Optimization.DistributedLearnedModes)
    val (n, placed, plan) = run(off, "q6")
    n shouldBe 0L
    placed.contains("learned") shouldBe false
    plan shouldContain "Runs on the local engine"
  }

  test("should plan a query kept local as the local engine does") {
    // q15 reads a shared CTE, which the local engine computes at plan time to re-plan its joins
    val e       = engine()
    val cluster = LocalCluster(e, ClusterOptions().withWorkers(2).withWorkerThreads(2))
    try
      val withCluster = e.withAccelerator(ClusterAccelerator(cluster, ModeOptions()))
      withQuery("q15") { q =>
        val r = GenSQL.expand(q, summon[Context])
        withCluster.explain(r) shouldBe e.explain(r)
      }
    finally
      cluster.close()
  }

  test("should choose durable for long queries on a cluster with an exchange store") {
    val o = ModeOptions()
      .withDistributeBytes(0)
      .withScanBytesPerMilli(1)
      .withClusterCost(2)
      .withClusterStartMillis(0)
      .withDurableMillis(1000)
    val withStore = ModeSelector(o, localThreads = 4, clusterThreads = 16, hasExchangeStore = true)
    val noStore   = ModeSelector(o, localThreads = 4, clusterThreads = 16, hasExchangeStore = false)
    // 4 KB at 1 byte/ms: local 1000 ms, cluster 2 x 4000 / 16 = 500 ms
    val short = withStore.decide(InputSize(4000, 1, 0))
    short.mode shouldBe ExecutionMode.Distributed
    short.durability shouldBe Some(ExchangeDurability.None)
    // 64 KB: cluster 8000 ms
    val long = withStore.decide(InputSize(64000, 1, 0))
    long.mode shouldBe ExecutionMode.Distributed
    long.durability shouldBe Some(ExchangeDurability.Durable)
    noStore.decide(InputSize(64000, 1, 0)).durability shouldBe Some(ExchangeDurability.None)
    // The cluster isn't faster with as many threads as the local engine
    ModeSelector(o, localThreads = 16, clusterThreads = 16, hasExchangeStore = true)
      .decide(InputSize(64000, 1, 0))
      .mode shouldBe ExecutionMode.Local
    // Below distributeBytes
    ModeSelector(o.withDistributeBytes(1L << 20), 4, 16, true)
      .decide(InputSize(64000, 1, 0))
      .mode shouldBe ExecutionMode.Local
    // Overrides
    val forced = ModeSelector(o.withDurability(ExchangeDurability.None), 4, 16, true).decide(
      InputSize(64000, 1, 0)
    )
    forced.durability shouldBe Some(ExchangeDurability.None)
    forced.explain shouldContain "distributed, durability none"
    // A forced mode keeps the cluster's durability
    val mode = ModeSelector(o.withMode(ExecutionMode.Distributed), 4, 16, true).decide(
      InputSize(64000, 1, 0)
    )
    mode.durability shouldBe None
    mode.explain shouldContain "durability the cluster's (forced)"
    // Unless the cluster leaves the durability to the expected time
    def sized(bytes: Long, hasStore: Boolean = true) = ModeSelector(
      o.withMode(ExecutionMode.Distributed),
      4,
      16,
      hasStore,
      sizesForced = true
    ).decide(InputSize(bytes, 1, 0))
    sized(64000).durability shouldBe Some(ExchangeDurability.Durable)
    sized(64000).explain shouldContain "durability durable (forced; input 64000 bytes"
    sized(4000).durability shouldBe Some(ExchangeDurability.None)
    sized(64000, hasStore = false).durability shouldBe None
  }

  test("should run each query at the durability chosen for it") {
    val local   = rows(engine(), "q3")
    val store   = MemoryObjectStore()
    val root    = ObjectUri("bucket", "exchange")
    val e       = engine()
    val cluster = LocalCluster(
      e,
      ClusterOptions()
        .withWorkers(2)
        .withWorkerThreads(2)
        .withExchangeStore(ExchangeStore(store, root).withSegmentBytes(4096))
    )
    try
      val written = ConcurrentHashMap.newKeySet[String]()
      store.afterWrite = (_, uri) => written.add(uri.key)
      // Expected to finish well before durableMillis: none, at the cluster's durability
      rows(e.withAccelerator(ClusterAccelerator(cluster, eager)), "q3") shouldBe local
      written.isEmpty shouldBe true
      // Expected to run past durableMillis: pages written behind and committed in the store
      val durable = eager.withDurableMillis(0)
      rows(e.withAccelerator(ClusterAccelerator(cluster, durable)), "q3") shouldBe local
      written.isEmpty shouldBe false
      // The query's objects go with it
      store
        .list(root.copy(key = "exchange/"), recursive = true)
        .filterNot(_.isDirectory)
        .isEmpty shouldBe true
    finally
      cluster.close()
  }

  test("should refuse a durable query on a cluster without an exchange store") {
    val e       = engine()
    val cluster = LocalCluster(e, ClusterOptions().withWorkers(2).withWorkerThreads(2))
    try
      val forced = ModeOptions.distributed.withDurability(ExchangeDurability.Durable)
      intercept[wvlet.lang.api.WvletLangException] {
        rows(e.withAccelerator(ClusterAccelerator(cluster, forced)), "q6")
      }.getMessage shouldContain "exchange store"
    finally
      cluster.close()
  }

end ClusterModeTest
