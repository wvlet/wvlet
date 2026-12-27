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
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetDatasetWriteOptions
import wvlet.uni.cloud.parquet.ParquetTableFormat
import wvlet.uni.test.UniTest
import wvlet.uni.weaver.Weaver

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.util.Comparator

case class ClusterBucketOrder(o_orderkey: Long, o_total: Long, o_name: String) derives Weaver
case class ClusterBucketLine(l_orderkey: Option[Long], l_qty: Long, l_name: String) derives Weaver
case class ClusterBucketName(n_name: String, n_group: Long) derives Weaver

/**
  * Joins of Iceberg tables bucketed alike on the join key run without an exchange
  * (`distributed_bucket_join`) and return the local engine's rows
  */
class LocalClusterBucketJoinTest extends UniTest:
  private val compiler  = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
  private val dir: Path = Paths.get("target/engine-test/cluster-bucket-join").toAbsolutePath

  /**
    * 50K orders and 80K lines over twice their key range, every 50th line key NULL: orders in 8
    * buckets of the key, lines in 8 buckets of the key and in 4, and 1000 names in a plain table
    */
  private lazy val (orders, lines, lines4, names) =
    if Files.exists(dir) then
      Files.walk(dir).sorted(Comparator.reverseOrder()).forEach(Files.delete)
    Files.createDirectories(dir)
    val iceberg = ParquetDatasetWriteOptions
      .default
      .withTableFormat(ParquetTableFormat.Iceberg)
      .withMaxRowsPerFile(4_000)
    val o   = (0 until 50_000).map(i => ClusterBucketOrder(i * 2L, i % 97, s"n${i % 1000}"))
    val rnd = scala.util.Random(7)
    val l   = (0 until 80_000).map { i =>
      ClusterBucketLine(
        Option.when(i % 50 != 0)(rnd.nextInt(100_000).toLong + 1),
        i % 11,
        s"n${rnd.nextInt(1200)}"
      )
    }
    Parquet.writeDataset(s"${dir}/orders", o, iceberg.withBucketBy("o_orderkey", 8))
    Parquet.writeDataset(s"${dir}/lines", l, iceberg.withBucketBy("l_orderkey", 8))
    Parquet.writeDataset(s"${dir}/lines4", l, iceberg.withBucketBy("l_orderkey", 4))
    Parquet.writeDataset(
      s"${dir}/names",
      (0 until 1000).map(i => ClusterBucketName(s"n${i}", i % 7)),
      ParquetDatasetWriteOptions.default
    )
    (s"${dir}/orders", s"${dir}/lines", s"${dir}/lines4", s"${dir}/names")

  private def options(disabled: Optimization*) = OptimizerOptions()
    .withValidatePlans(true)
    .withDisabled(disabled*)

  // Only the names table (1000 rows) is small enough to broadcast, with `broadcastNames`
  private def clusterOptions(tasks: Int, broadcastNames: Boolean) = ClusterOptions()
    .withWorkers(2)
    .withTasks(tasks)
    .withBroadcastRows(
      if broadcastNames then
        5_000
      else
        0
    )
    .withBroadcastBytes(0)
    .withPageRows(5_000)

  /** The cluster's plan, and its rows, which equal those of the local engine */
  private def check(query: String, tasks: Int, disabled: Optimization*): String =
    checkWith(query, tasks, false, disabled*)._1

  /**
    * The cluster's plan and its bucket joins over every planning of the query, with its rows equal
    * to those of the local engine
    */
  private def checkWith(
      query: String,
      tasks: Int,
      broadcastNames: Boolean,
      disabled: Optimization*
  ): (String, Long) =
    val unit   = CompilationUnit.fromWvletString(query)
    val result = compiler.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    given Context            = result.context
    val q                    = GenSQL.expand(EngineTPCHBench.queryOf(unit).get, summon[Context])
    def rows(e: WvletEngine) = e.execute(q).rows.toSeq.map(_.mkString(",")).sorted
    val local                = rows(WvletEngine(optimizer = options()))
    val e                    = WvletEngine(optimizer = options(disabled*))
    val c                    = LocalCluster(e, clusterOptions(tasks, broadcastNames))
    try
      val plan = c.prepare(e.runtimePlan(q)).explain
      debug(plan)
      rows(e.withAccelerator(ClusterAccelerator(c))) shouldBe local
      (plan, c.stats.bucketJoins.get())
    finally
      c.close()

  private def exchanges(plan: String): Int = plan.split("exchange\\[").length - 1

  private def join(kind: String, o: String, l: String) =
    s"""from '${l}' as l
       |  ${kind} '${o}' as o on l.l_orderkey = o.o_orderkey
       |where o.o_total is null or o.o_total < 90
       |group by l.l_qty
       |agg count(*) as n, count(l.l_orderkey) as lk, count(o.o_orderkey) as ok,
       |  sum(l.l_orderkey) as ls, sum(o.o_total) as t""".stripMargin

  test("should join tables bucketed alike without exchanging their rows") {
    Seq(2, 3, 8).foreach { tasks =>
      Seq("join", "left join", "right join", "full join").foreach { kind =>
        val q        = join(kind, orders, lines)
        val bucketed = check(q, tasks)
        val hashed   = check(q, tasks, Optimization.DistributedBucketJoin)
        exchanges(bucketed) shouldBe exchanges(hashed) - 2
      }
    }
  }

  test("should read bucketed tables through uni's dataset reader") {
    val q = join("join", orders, lines)
    exchanges(check(q, 4, Optimization.IcebergRowGroups)) shouldBe
      exchanges(check(q, 4, Optimization.IcebergRowGroups, Optimization.DistributedBucketJoin)) - 2
  }

  test("should exchange rows of tables with different bucket counts") {
    val q = join("join", orders, lines4)
    exchanges(check(q, 4)) shouldBe exchanges(check(q, 4, Optimization.DistributedBucketJoin))
  }

  /**
    * Chains of joins on the order key through a broadcast join, bucket joins, or outer joins save
    * the exchanges of each join after the first, and have more bucket joins than without chains
    */
  test("should join tables bucketed alike through joins of other bucket joins and broadcasts") {
    val chains = Seq(
      // lines ⋈ (orders ⋈ broadcast names)
      2 -> s"""from '${orders}' as o
         |  join '${names}' as n on o.o_name = n.n_name
         |  join '${lines}' as l on l.l_orderkey = o.o_orderkey
         |where n.n_group < 5
         |group by n.n_group
         |agg count(*) as c, sum(l.l_qty) as q, sum(o.o_total) as t""".stripMargin,
      // (lines ⋈ orders) semi and anti lines again, as TPC-H q21
      4 -> s"""from '${lines}' as l1
         |  join '${orders}' as o on l1.l_orderkey = o.o_orderkey
         |where exists {
         |    from '${lines}' as l2
         |    where l2.l_orderkey = l1.l_orderkey and l2.l_qty != l1.l_qty
         |  }
         |  and not exists {
         |    from '${lines}' as l3
         |    where l3.l_orderkey = l1.l_orderkey and l3.l_qty > l1.l_qty + 8
         |  }
         |group by l1.l_qty
         |agg count(*) as c, sum(o.o_total) as t""".stripMargin,
      // (lines left join orders) left join lines, on the orders' key
      2 -> s"""from '${lines}' as l1
         |  left join '${orders}' as o on l1.l_orderkey = o.o_orderkey
         |  left join '${lines}' as l2 on l2.l_orderkey = o.o_orderkey and l2.l_qty = 3
         |group by l1.l_qty
         |agg count(*) as c, count(o.o_orderkey) as ok, count(l2.l_orderkey) as lk,
         |  sum(l2.l_qty) as q""".stripMargin
    )
    for
      (saved, q) <- chains
      tasks      <- Seq(2, 3)
    do
      val (chained, joins)      = checkWith(q, tasks, true)
      val (single, singleJoins) = checkWith(
        q,
        tasks,
        true,
        Optimization.DistributedBucketJoinChains
      )
      debug(s"${joins} vs ${singleJoins} bucket joins")
      (joins > singleJoins) shouldBe true
      exchanges(chained) shouldBe exchanges(single) - saved
  }

  test("should broadcast a small left input that a join builds on, keeping the right by bucket") {
    // names ⋈ lines builds on the few names, as TPC-H q21's supplier ⋈ lineitem: broadcasting them
    // keeps lines by bucket, so its joins with orders and lines on the key need no exchange
    val q =
      s"""from '${names}' as n
         |  join '${lines}' as l1 on n.n_name = l1.l_name
         |  join '${orders}' as o on l1.l_orderkey = o.o_orderkey
         |where n.n_group = 3
         |  and exists {
         |    from '${lines}' as l2
         |    where l2.l_orderkey = l1.l_orderkey and l2.l_qty != l1.l_qty
         |  }
         |group by n.n_name
         |agg count(*) as c, sum(o.o_total) as t""".stripMargin
    Seq(2, 3).foreach { tasks =>
      val (on, joins)    = checkWith(q, tasks, true)
      val (off, noJoins) = checkWith(q, tasks, true, Optimization.DistributedBroadcastLeft)
      debug(s"${joins} vs ${noJoins} bucket joins")
      (joins > noJoins) shouldBe true
      exchanges(on) < exchanges(off) shouldBe true
    }
  }

  test("should emit each right row once when a right join broadcasts its left input") {
    // Unmatched lines (most names have n_group != 3) come out once, from the task reading them
    val q =
      s"""from '${names}' as n
         |  right join '${lines}' as l on n.n_name = l.l_name and n.n_group = 3
         |group by l.l_qty
         |agg count(*) as c, count(n.n_name) as matched, sum(l.l_orderkey) as k""".stripMargin
    Seq(2, 3).foreach { tasks =>
      val (on, _) = checkWith(q, tasks, true)
      on shouldContain "broadcast]"
      checkWith(q, tasks, true, Optimization.DistributedBroadcastLeft)
    }
  }

end LocalClusterBucketJoinTest
