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
    val q15 = inputOf(e, "q15")
    (q15.bytes > 0) shouldBe true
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
