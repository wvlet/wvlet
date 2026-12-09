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
import wvlet.lang.engine.exec.MergeJoinOp
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.Relation
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetDatasetWriteOptions
import wvlet.uni.test.UniTest
import wvlet.uni.weaver.Weaver

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.util.Comparator

case class ClusterMergeOrder(o_orderkey: Long, o_total: Long) derives Weaver
case class ClusterMergeLine(l_orderkey: Option[Long], l_qty: Long) derives Weaver

/**
  * Partitioned joins of a distributed query run as merge joins over sorted exchanges
  * (`distributed_merge_join`, `distributed_sort_merge_join`) and return the hash joins' rows
  */
class LocalClusterMergeJoinTest extends UniTest:
  private val compiler  = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
  private val dir: Path = Paths.get("target/engine-test/cluster-merge-join").toAbsolutePath

  /**
    * 200K orders on even keys and 300K lines over twice their range, every 50th line key NULL, in
    * files of 40K rows: sorted, and the orders unsorted too
    */
  private lazy val (orders, lines, unsortedOrders, unsortedLines) =
    if Files.exists(dir) then
      Files.walk(dir).sorted(Comparator.reverseOrder()).forEach(Files.delete)
    Files.createDirectories(dir)
    val byFile = ParquetDatasetWriteOptions.default.withMaxRowsPerFile(40_000)
    val o      = (0 until 200_000).map(i => ClusterMergeOrder(i * 2L, i % 97))
    val rnd    = scala.util.Random(7)
    val l      = (0 until 300_000).map { i =>
      ClusterMergeLine(Option.when(i % 50 != 0)(rnd.nextInt(400_000).toLong + 1), i % 11)
    }
    Parquet.writeDataset(s"${dir}/orders", o, byFile.withSortBy("o_orderkey"))
    Parquet.writeDataset(s"${dir}/lines", l, byFile.withSortBy("l_orderkey"))
    Parquet.writeDataset(s"${dir}/unsorted_orders", scala.util.Random(3).shuffle(o), byFile)
    Parquet.writeDataset(s"${dir}/unsorted_lines", l, byFile)
    (s"${dir}/orders", s"${dir}/lines", s"${dir}/unsorted_orders", s"${dir}/unsorted_lines")

  private def options(disabled: Optimization*) = OptimizerOptions()
    .withValidatePlans(true)
    .withMergeJoinMinBuildRows(10_000)
    .withDisabled(disabled*)

  private def clusterOptions(tasks: Int) = ClusterOptions()
    .withWorkers(2)
    .withTasks(tasks)
    .withBroadcastRows(0)
    .withBroadcastBytes(0)
    .withSortMergeRows(10_000)
    .withMergeJoins(true)
    .withPageRows(5_000)

  /** The cluster's plan, and its rows, which equal those of the local engine's hash joins */
  private def check(query: String, tasks: Int, disabled: Optimization*): String =
    val unit   = CompilationUnit.fromWvletString(query)
    val result = compiler.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    given Context            = result.context
    val q                    = GenSQL.expand(EngineTPCHBench.queryOf(unit).get, summon[Context])
    def rows(e: WvletEngine) = e.execute(q).rows.toSeq.map(_.mkString(",")).sorted
    val local                = rows(WvletEngine(optimizer = options(Optimization.MergeJoin)))
    val e                    = WvletEngine(optimizer = options(disabled*))
    val c                    = LocalCluster(e, clusterOptions(tasks))
    try
      val plan   = c.prepare(e.runtimePlan(q)).explain
      val merged = MergeJoinOp.batchesRead.get()
      debug(plan)
      rows(e.withAccelerator(ClusterAccelerator(c))) shouldBe local
      if plan.contains(":merge(") then
        (MergeJoinOp.batchesRead.get() > merged) shouldBe true
      plan
    finally
      c.close()

  private def join(kind: String, o: String, l: String) =
    s"""from '${l}' as l
       |  ${kind} '${o}' as o on l.l_orderkey = o.o_orderkey
       |group by l.l_qty
       |agg count(*) as n, count(l.l_orderkey) as lk, count(o.o_orderkey) as ok,
       |  sum(l.l_orderkey) as ls, sum(o.o_total) as t""".stripMargin

  test("should merge sorted sources' exchanges in each consumer task") {
    Seq(2, 4).foreach { tasks =>
      Seq("join", "left join", "right join", "full join").foreach { kind =>
        val plan = check(join(kind, orders, lines), tasks, Optimization.DistributedSortMergeJoin)
        plan.split(":merge\\(").length shouldBe 3
        plan.contains("Sort(") shouldBe false
      }
    }
  }

  test("should sort unsorted inputs in the producers for a merge join") {
    Seq(2, 4).foreach { tasks =>
      Seq("join", "left join").foreach { kind =>
        val plan = check(join(kind, unsortedOrders, unsortedLines), tasks)
        plan.split(":merge\\(").length shouldBe 3
        plan shouldContain "Sort("
      }
    }
  }

  test("should hash-join when distributed_merge_join is off") {
    val plan = check(
      join("join", orders, lines),
      4,
      Optimization.DistributedMergeJoin,
      Optimization.DistributedSortMergeJoin
    )
    plan.contains("merge(") shouldBe false
  }

end LocalClusterMergeJoinTest
