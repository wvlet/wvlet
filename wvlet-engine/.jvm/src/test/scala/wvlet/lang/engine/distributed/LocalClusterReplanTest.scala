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
import wvlet.uni.test.UniTest

/**
  * Each re-planning rewrite of a [[LocalCluster]]'s coordinator, forced on small inputs, returns
  * the local engine's rows, and doesn't happen with its toggle off
  */
class LocalClusterReplanTest extends UniTest:

  private def engine(o: OptimizerOptions = OptimizerOptions()): WvletEngine =
    val e = WvletEngine(baseDir = "spec/tpch", optimizer = o)
    EngineTPCHBench
      .tables
      .foreach(t => e.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet"))
    e

  // The query of `sql` expanded for the engine
  private def queryOf(sql: String): (wvlet.lang.model.plan.Relation, Context) =
    val unit = CompilationUnit(SourceFile.fromString("q.sql", sql))
    val c    = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("spec/tpch"), dbType = DBType.Wvlet)
    )
    val result = c.compileSingleUnit(unit)
    result.reportAllErrors
    given Context = result.context
    (GenSQL.expand(EngineTPCHBench.queryOf(unit).get, summon[Context]), summon[Context])

  private def rows(e: WvletEngine, sql: String): Seq[String] =
    val (q, ctx) = queryOf(sql)
    e.execute(q)(using ctx).toExternalRows().map(_.mkString("|")).sorted

  // Run `sql` on a cluster of `options` with the toggles of `o`, check its rows against the local
  // engine's, and return what the cluster did
  private def onCluster(sql: String, options: ClusterOptions, o: OptimizerOptions): ClusterStats =
    val local   = rows(engine(), sql)
    val e       = engine(o)
    val cluster = LocalCluster(e, options)
    try
      debug({
        val (q, ctx) = queryOf(sql)
        cluster.prepare(e.runtimePlan(q)(using ctx)).explain
      })
      rows(e.withAccelerator(ClusterAccelerator(cluster)), sql) shouldBe local
      cluster.stats
    finally
      cluster.close()

  private val base = ClusterOptions()
    .withWorkers(3)
    .withTasks(3)
    .withBuckets(8)
    .withBroadcastRows(0)
    .withBroadcastBytes(0)
    .withChunkRows(700)
    .withPageRows(128)

  // Every join is partitioned by the cut; nation and region are tiny builds
  private val tinyBuilds =
    """select n_name, r_name, count(*) as c, sum(c_acctbal) as b
      |from customer join nation on c_nationkey = n_nationkey
      |join region on n_regionkey = r_regionkey
      |group by n_name, r_name""".stripMargin

  test("should check a build broadcast by its estimate and keep it partitioned when too large") {
    // The byte limit broadcasts every build by its estimate; no build is a row-limit candidate
    val verified = base.withBroadcastBytes(64L << 20).withAdaptiveEstimateRows(0)
    val fits     = onCluster(tinyBuilds, verified, OptimizerOptions())
    fits.broadcastSwitches.get() > 0L shouldBe true
    // A build larger than each worker's limit, as when its estimate was too low, stays partitioned
    val tooLarge = onCluster(tinyBuilds, verified.withBroadcastWorkerBytes(1), OptimizerOptions())
    tooLarge.broadcastSwitches.get() shouldBe 0L
    // Without the toggle the cut broadcasts it, unchecked
    val off = onCluster(
      tinyBuilds,
      verified.withBroadcastWorkerBytes(1),
      OptimizerOptions().withDisabled(Optimization.DistributedVerifiedBroadcast)
    )
    off.broadcastSwitches.get() shouldBe 0L
    off.stagesPlanned.get() < tooLarge.stagesPlanned.get() shouldBe true
  }

  test("should keep a join partitioned when its few probe rows cost less than the copies") {
    val options = base
      .withBroadcastBytes(64L << 20)
      .withAdaptiveEstimateRows(0)
      .withTasks(12)
      .withBuckets(16)
      .withProbeCheckBytes(1)
    val unchecked = OptimizerOptions().withDisabled(Optimization.DistributedBroadcastProbeCheck)
    def switches(sql: String, options: ClusterOptions, o: OptimizerOptions) = onCluster(
      sql,
      options,
      o
    ).broadcastSwitches.get()
    // TPC-H q18: a few large orders probe with every customer
    val fewOrders =
      """select c_name, c_custkey, o_orderkey, sum(l_quantity) as q
        |from customer, orders, lineitem
        |where o_orderkey in (
        |    select l_orderkey from lineitem group by l_orderkey having sum(l_quantity) > 300
        |  )
        |  and c_custkey = o_custkey and o_orderkey = l_orderkey
        |group by c_name, c_custkey, o_orderkey""".stripMargin
    switches(fewOrders, options, unchecked) shouldBe 2L
    switches(fewOrders, options, OptimizerOptions()) shouldBe 1L
    // Copies of few bytes aren't worth checking
    switches(fewOrders, options.withProbeCheckBytes(1L << 30), OptimizerOptions()) shouldBe 2L
    // Every order probes with every customer
    val allOrders =
      """select c_mktsegment, count(*) as c
        |from orders join customer on o_custkey = c_custkey
        |group by c_mktsegment""".stripMargin
    switches(allOrders, options, unchecked) shouldBe 1L
    switches(allOrders, options, OptimizerOptions()) shouldBe 1L
  }

  test("should check a left build broadcast by its estimate and switch it when it fits") {
    // The filtered part builds the left input of its join with lineitem, which is past the byte
    // limit; part is within it
    val sql =
      """select l_returnflag, count(*) as c, sum(l_extendedprice) as p
        |from part join lineitem on p_partkey = l_partkey
        |where p_type like '%STEEL'
        |group by l_returnflag""".stripMargin
    val verified = base.withBroadcastBytes(1L << 20).withAdaptiveEstimateRows(0)
    val fits     = onCluster(sql, verified, OptimizerOptions())
    fits.broadcastSwitches.get() shouldBe 1L
    val tooLarge = onCluster(sql, verified.withBroadcastWorkerBytes(1), OptimizerOptions())
    tooLarge.broadcastSwitches.get() shouldBe 0L
    // Without the toggle the left build stays partitioned, unchecked
    val off = onCluster(
      sql,
      verified,
      OptimizerOptions().withDisabled(Optimization.DistributedVerifiedBroadcastLeft)
    )
    off.broadcastSwitches.get() shouldBe 0L
    off.stagesPlanned.get() shouldBe tooLarge.stagesPlanned.get()
  }

  test("should switch a partitioned join with a tiny build to broadcast") {
    val on = onCluster(
      tinyBuilds,
      base.withAdaptiveEstimateRows(1e12).withAdaptiveBroadcastRows(1000),
      OptimizerOptions()
    )
    on.broadcastSwitches.get() > 0L shouldBe true
    // A build larger than the threshold stays partitioned
    val large = onCluster(
      tinyBuilds,
      base.withAdaptiveEstimateRows(1e12).withAdaptiveBroadcastRows(1),
      OptimizerOptions()
    )
    large.broadcastSwitches.get() shouldBe 0L
    val off = onCluster(
      tinyBuilds,
      base.withAdaptiveEstimateRows(1e12).withAdaptiveBroadcastRows(1000),
      OptimizerOptions().withDisabled(Optimization.DistributedAdaptiveBroadcast)
    )
    off.broadcastSwitches.get() shouldBe 0L
  }

  test("should average integers whose sum overflows, with and without DISTINCT") {
    val large = "9000000000000000000 + l_linenumber"
    // Sums of doubles this large depend on the order of the rows in their last digits
    Seq(
      s"select round(avg(${large}) / 1e15) as a from lineitem",
      s"select round(avg(distinct ${large}) / 1e15) as a, count(*) as c from lineitem",
      s"select count(distinct l_partkey) as d, round(avg(${large}) / 1e15) as a, count(${large}) as c from lineitem"
    ).foreach(sql =>
      onCluster(sql, base, OptimizerOptions()).stagesPlanned.get() > 1L shouldBe true
    )
  }

  test("should join rows again by the same key without exchanging them again") {
    // As TPC-DS q95: both subqueries join by the order key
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
    // No build is a broadcast candidate
    val partitioned = base.withAdaptiveEstimateRows(0)
    val on          = onCluster(sql, partitioned, OptimizerOptions())
    on.copartitionedJoins.get() shouldBe 1L
    val off = onCluster(
      sql,
      partitioned,
      OptimizerOptions().withDisabled(Optimization.DistributedCopartitionedJoins)
    )
    off.copartitionedJoins.get() shouldBe 0L
    on.pageRows.get() < off.pageRows.get() shouldBe true
    // Builds that may be broadcast: merged once they turn out too large
    val verified = partitioned.withBroadcastBytes(64L << 20)
    val declined = onCluster(sql, verified.withBroadcastWorkerBytes(1), OptimizerOptions())
    declined.broadcastSwitches.get() shouldBe 0L
    declined.copartitionedJoins.get() shouldBe 1L
    onCluster(sql, verified, OptimizerOptions()).copartitionedJoins.get() shouldBe 0L
    // Turned down as copying them costs more than exchanging the probe
    val checked = onCluster(sql, verified.withProbeCheckBytes(1), OptimizerOptions())
    checked.broadcastSwitches.get() + checked.copartitionedJoins.get() > 0L shouldBe true
  }

  test("should coalesce small buckets of an aggregation's input") {
    val sql =
      """select l_returnflag, l_linestatus, count(*) as c, sum(l_quantity) as q
        |from lineitem group by l_returnflag, l_linestatus""".stripMargin
    val on = onCluster(sql, base.withMinTaskBytes(1L << 20), OptimizerOptions())
    on.bucketReplans.get() > 0L shouldBe true
    val off = onCluster(
      sql,
      base.withMinTaskBytes(1L << 20),
      OptimizerOptions().withDisabled(Optimization.DistributedAdaptiveBuckets)
    )
    off.bucketReplans.get() shouldBe 0L
  }

  test("should read a large aggregation input in more tasks than planned") {
    val sql =
      """select l_orderkey, count(*) as c, sum(l_quantity) as q
        |from lineitem group by l_orderkey""".stripMargin
    val small = base.withMinTaskBytes(1).withMaxTaskBytes(4L << 10)
    val on    = onCluster(sql, small, OptimizerOptions())
    on.largeInputStages.get() > 0L shouldBe true
    val off = onCluster(
      sql,
      small,
      OptimizerOptions().withDisabled(Optimization.DistributedLargeTaskInputs)
    )
    off.largeInputStages.get() shouldBe 0L
    on.tasks.get() > off.tasks.get() shouldBe true
  }

  test("should split a hot bucket of a join's probe side by producer task") {
    // 9 in 10 lineitem rows join nation on key 1
    val sql =
      """select n_name, count(*) as c, sum(l_quantity) as q
        |from (
        |  select l_quantity,
        |    case when l_orderkey % 10 < 9 then 1 else l_linenumber end as k
        |  from lineitem
        |) l join nation on l.k = n_nationkey
        |group by n_name""".stripMargin
    val skewed      = base.withWaitForJoinInputs(true).withMinTaskBytes(1)
    val noBroadcast = OptimizerOptions().withDisabled(Optimization.DistributedAdaptiveBroadcast)
    val on          = onCluster(sql, skewed, noBroadcast)
    on.bucketSplits.get() > 0L shouldBe true
    val off = onCluster(
      sql,
      skewed,
      noBroadcast.withDisabled(Optimization.DistributedAdaptiveBuckets)
    )
    off.bucketSplits.get() shouldBe 0L
  }

  test("should not split the groups of a final aggregation over a join on its key") {
    // 9 in 10 rows have key 1, and count(distinct) has no partial step
    val sql =
      """select l.k, count(distinct l_partkey) as c
        |from (
        |  select l_partkey,
        |    case when l_orderkey % 10 < 9 then 1 else l_linenumber end as k
        |  from lineitem
        |) l join (
        |  select l_linenumber as k from lineitem group by l_linenumber
        |) n on l.k = n.k
        |group by l.k""".stripMargin
    val stats = onCluster(
      sql,
      base.withAdaptiveEstimateRows(0).withWaitForJoinInputs(true).withMinTaskBytes(1),
      OptimizerOptions()
    )
    stats.copartitionedJoins.get() shouldBe 0L
  }

  test("should split a hot bucket on the right side of an inner join with distributed_skew_join") {
    // As in TPC-H q8 on skewed data: a small build on the left, a hot key on the right
    val sql =
      """select n_name, count(*) as c, sum(l_quantity) as q
        |from nation join (
        |  select l_quantity,
        |    case when l_orderkey % 10 < 9 then 1 else l_linenumber end as k
        |  from lineitem
        |) l on n_nationkey = l.k
        |group by n_name""".stripMargin
    val skewed      = base.withWaitForJoinInputs(true).withMinTaskBytes(1)
    val noBroadcast = OptimizerOptions().withDisabled(Optimization.DistributedAdaptiveBroadcast)
    val on          = onCluster(sql, skewed, noBroadcast)
    on.skewJoinSplits.get() > 0L shouldBe true
    val off = onCluster(sql, skewed, noBroadcast.withDisabled(Optimization.DistributedSkewJoin))
    off.skewJoinSplits.get() shouldBe 0L
  }

end LocalClusterReplanTest
