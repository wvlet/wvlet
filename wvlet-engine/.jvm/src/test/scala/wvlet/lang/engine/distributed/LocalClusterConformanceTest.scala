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
import wvlet.lang.engine.catalog.BucketedTables
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.test.UniTest

import java.nio.file.Paths

/**
  * TPC-H and TPC-DS on an in-process cluster ([[LocalCluster]]) must return DuckDB's rows, with
  * small pages so that every exchange carries many: TPC-H on 2 workers with every join partitioned
  * by the cut and scans dealt to tasks in chunks of 1000 rows, TPC-DS on 4 workers with small joins
  * broadcast and scans sliced by row group. Re-planning is on: TPC-H switches builds of at most
  * 2000 rows to broadcast, waits for join inputs (so a hot probe bucket would split), and maps
  * buckets to tasks of 64 KB; TPC-DS maps buckets above aggregations to tasks of 256 KB. Shared
  * CTEs are computed once, and probe stages read only their builds' keys. TPC-H also runs with both
  * re-planning toggles off, shared CTEs computed per reader, and no join filters. Both also run
  * with `durable` exchanges in an in-memory object store, TPC-H stage by stage, and with every
  * partitioned join on column keys merged over sorted exchanges (`distributed_sort_merge_join` from
  * 0 rows), TPC-H on 2 tasks and TPC-DS on 4. TPC-H runs on 2 and 4 tasks with lineitem, orders,
  * part and partsupp as Iceberg tables bucketed on their keys, joined by bucket
  * (`distributed_bucket_join`, `distributed_bucket_join_chains`)
  */
class LocalClusterConformanceTest extends UniTest:

  private val tpchCluster = LocalCluster(
    WvletEngine(),
    ClusterOptions()
      .withWorkers(2)
      .withTasks(3)
      .withBuckets(4)
      .withBroadcastRows(0)
      .withBroadcastBytes(0)
      .withPageRows(256)
      .withChunkRows(1000)
      .withAdaptiveBroadcastRows(2000)
      .withWaitForJoinInputs(true)
      .withMinTaskBytes(64L << 10)
      .withJoinFilters(true)
  )

  private val staticEngine = WvletEngine(optimizer =
    OptimizerOptions()
      .withDisabled(Optimization.DistributedAdaptiveBroadcast)
      .withDisabled(Optimization.DistributedAdaptiveBuckets)
      .withDisabled(Optimization.DistributedSharedStages)
      .withDisabled(Optimization.DistributedJoinFilters)
  )

  private val staticCluster = LocalCluster(
    staticEngine,
    ClusterOptions()
      .withJoinFilters(true)
      .withWorkers(2)
      .withTasks(3)
      .withBuckets(4)
      .withBroadcastRows(0)
      .withBroadcastBytes(0)
      .withPageRows(256)
      .withChunkRows(1000)
  )

  private val tpcdsCluster = LocalCluster(
    WvletEngine(),
    ClusterOptions()
      .withWorkers(4)
      .withTasks(4)
      .withBuckets(8)
      .withPageRows(512)
      .withMinTaskBytes(256L << 10)
  )

  // Durable exchanges through an in-memory object store, with small segments
  private def durable(o: ClusterOptions): ClusterOptions = o
    .withDurability(ExchangeDurability.Durable)
    .withExchangeStore(
      ExchangeStore(MemoryObjectStore(), ObjectUri("bucket", "exchange")).withSegmentBytes(64 << 10)
    )

  private val tpchDurableCluster = LocalCluster(
    WvletEngine(),
    durable(tpchCluster.options).withStageByStage(true)
  )

  private val tpcdsDurableCluster = LocalCluster(WvletEngine(), durable(tpcdsCluster.options))

  private def mergeCluster(tasks: Int) = LocalCluster(
    WvletEngine(),
    ClusterOptions()
      .withWorkers(2)
      .withTasks(tasks)
      .withBuckets(4)
      .withBroadcastRows(0)
      .withBroadcastBytes(0)
      .withPageRows(256)
      .withChunkRows(1000)
      .withSortMergeRows(0)
      .withMergeJoins(true)
  )

  private val tpchMergeCluster  = mergeCluster(2)
  private val tpcdsMergeCluster = mergeCluster(4)

  // lineitem and orders as Iceberg tables in 8 buckets of the order key, part and partsupp in 8 of
  // the part key, read by bucket in joins and chains of joins on those keys
  private val bucketedPaths =
    val dir = Paths.get("target/engine-test/tpch-bucketed").toAbsolutePath
    Seq(
      ("lineitem", "l_orderkey"),
      ("orders", "o_orderkey"),
      ("part", "p_partkey"),
      ("partsupp", "ps_partkey")
    ).map { (t, key) =>
        val path = s"${dir}/${t}"
        BucketedTables.write(s"spec/tpch/data/${t}.parquet", path, key, 8, 2_000)
        t -> path
      }
      .toMap

  // Tables of at most 1000 rows (nation, region, supplier) broadcast, so chains of joins on a
  // bucket key pass broadcast joins
  private def bucketCluster(tasks: Int) = LocalCluster(
    WvletEngine(),
    ClusterOptions()
      .withWorkers(2)
      .withTasks(tasks)
      .withBuckets(4)
      .withBroadcastRows(1000)
      .withBroadcastBytes(0)
      .withPageRows(256)
  )

  private val tpchBucketClusters = Seq(2, 4).map(bucketCluster)

  private def bucketedTpch(c: LocalCluster) = EngineConformance.tpch(
    OptimizerOptions(),
    declaredKeys = true,
    accelerator = Some(ClusterAccelerator(c)),
    enginePaths = bucketedPaths
  )

  private val suites = Seq(
    "tpch" ->
      EngineConformance.tpch(
        OptimizerOptions(),
        declaredKeys = true,
        accelerator = Some(ClusterAccelerator(tpchCluster))
      ),
    "tpch-static" ->
      EngineConformance.tpch(
        OptimizerOptions(),
        declaredKeys = true,
        accelerator = Some(ClusterAccelerator(staticCluster))
      ),
    "tpcds" ->
      EngineConformance.tpcds("spec/tpcds", accelerator = Some(ClusterAccelerator(tpcdsCluster))),
    "tpch-durable" ->
      EngineConformance.tpch(
        OptimizerOptions(),
        declaredKeys = true,
        accelerator = Some(ClusterAccelerator(tpchDurableCluster))
      ),
    "tpcds-durable" ->
      EngineConformance.tpcds(
        "spec/tpcds",
        accelerator = Some(ClusterAccelerator(tpcdsDurableCluster))
      ),
    "tpch-merge" ->
      EngineConformance.tpch(
        OptimizerOptions(),
        declaredKeys = true,
        accelerator = Some(ClusterAccelerator(tpchMergeCluster))
      ),
    "tpcds-merge" ->
      EngineConformance.tpcds(
        "spec/tpcds",
        accelerator = Some(ClusterAccelerator(tpcdsMergeCluster))
      ),
    "tpch-bucketed-c2" -> bucketedTpch(tpchBucketClusters(0)),
    "tpch-bucketed-c4" -> bucketedTpch(tpchBucketClusters(1))
  )

  override def afterAll: Unit =
    suites.foreach(_._2.close())
    tpchCluster.close()
    staticCluster.close()
    tpcdsCluster.close()
    tpchDurableCluster.close()
    tpcdsDurableCluster.close()
    tpchMergeCluster.close()
    tpcdsMergeCluster.close()
    tpchBucketClusters.foreach(_.close())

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

  test("should merge joins over sorted exchanges with distributed_sort_merge_join from 0 rows") {
    debug(
      s"merged inputs: tpch ${tpchMergeCluster.stats.mergedInputs.get()}, " +
        s"tpcds ${tpcdsMergeCluster.stats.mergedInputs.get()}"
    )
    tpchMergeCluster.stats.mergedInputs.get() > 0 shouldBe true
    tpcdsMergeCluster.stats.mergedInputs.get() > 0 shouldBe true
    tpchCluster.stats.mergedInputs.get() shouldBe 0L
  }

  test("should join bucketed TPC-H tables by bucket, through chains of joins") {
    val joins = tpchBucketClusters.map(_.stats.bucketJoins.get())
    debug(s"bucket joins: ${joins.mkString(", ")}")
    joins.forall(_ > 0L) shouldBe true
    tpchCluster.stats.bucketJoins.get() shouldBe 0L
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

  test("should re-plan at barriers with re-planning on, and never with it off") {
    val on = Seq(tpchCluster.stats, tpcdsCluster.stats)
    debug(
      on.map(s =>
          s"${s.broadcastSwitches.get()} broadcast switches, ${s.bucketReplans.get()} bucket " +
            s"re-plans, ${s.bucketSplits.get()} splits"
        )
        .mkString("; ")
    )
    tpchCluster.stats.broadcastSwitches.get() > 0L shouldBe true
    on.forall(_.bucketReplans.get() > 0L) shouldBe true
    staticCluster.stats.broadcastSwitches.get() shouldBe 0L
    staticCluster.stats.bucketReplans.get() shouldBe 0L
  }

  test("should filter probe stages by their builds' keys with distributed_join_filters") {
    debug(s"tpch: ${tpchCluster.stats.joinFilters.get()} join filters")
    tpchCluster.stats.joinFilters.get() > 0L shouldBe true
    staticCluster.stats.joinFilters.get() shouldBe 0L
  }

end LocalClusterConformanceTest
