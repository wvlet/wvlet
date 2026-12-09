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
package wvlet.lang.engine

import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetDatasetWriteOptions
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest
import wvlet.uni.weaver.Weaver

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.util.Comparator

case class MergeOrder(o_orderkey: Long, o_total: Long) derives Weaver
case class MergeLine(l_orderkey: Option[Long], l_qty: Long) derives Weaver

/**
  * Joins of Parquet folders whose writer recorded `sorting_columns` run as merge joins
  * (`merge_join`) and return the rows the hash joins do
  */
class EngineMergeJoinTest extends UniTest:
  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
  private val on       = WvletEngine(optimizer =
    OptimizerOptions().withValidatePlans(true).withMergeJoinMinBuildRows(1_000_000)
  )

  private val off = on.withOptimizer(
    OptimizerOptions()
      .withValidatePlans(true)
      .withMergeJoinMinBuildRows(1_000_000)
      .withDisabled(Optimization.MergeJoin)
  )

  private val firstKeyOnly = on.withOptimizer(
    OptimizerOptions()
      .withValidatePlans(true)
      .withMergeJoinMinBuildRows(1_000_000)
      .withDisabled(Optimization.MergeJoinAnyKey)
  )

  // One merge on the calling thread
  private val serial = on.withOptimizer(
    OptimizerOptions()
      .withValidatePlans(true)
      .withMergeJoinMinBuildRows(1_000_000)
      .withDisabled(Optimization.ParallelMergeJoin)
  )

  private val dir: Path = Paths.get("target/engine-test/merge-join").toAbsolutePath

  /**
    * 1.2M orders on even keys, and 2M lines on keys spread over twice the orders' range (lines of
    * missing orders, orders without lines), every 50th line key NULL; files of 200K rows
    */
  private lazy val (orders, lines, unsortedOrders): (String, String, String) =
    if Files.exists(dir) then
      Files.walk(dir).sorted(Comparator.reverseOrder()).forEach(Files.delete)
    Files.createDirectories(dir)
    val byFile = ParquetDatasetWriteOptions.default.withMaxRowsPerFile(200_000)
    val o      = (0 until 1_200_000).map(i => MergeOrder(i * 2L, i % 97))
    val rnd    = scala.util.Random(7)
    val l      = (0 until 2_000_000).map { i =>
      MergeLine(Option.when(i % 50 != 0)(rnd.nextInt(2_400_000).toLong + 1), i % 11)
    }
    Parquet.writeDataset(s"${dir}/orders", o, byFile.withSortBy("o_orderkey"))
    Parquet.writeDataset(s"${dir}/lines", l, byFile.withSortBy("l_orderkey"))
    Parquet.writeDataset(s"${dir}/unsorted_orders", o, byFile)
    (s"${dir}/orders", s"${dir}/lines", s"${dir}/unsorted_orders")

  private def relation(query: String)(body: (Relation, Context) => Unit): Unit =
    val unit      = CompilationUnit.fromWvletString(query)
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}"))
    body(GenSQL.expand(q, summon[Context]), summon[Context])

  /**
    * The plan with merge joins, and the rows, which equal the hash joins' and those of one merge on
    * the calling thread
    */
  private def check(query: String): String =
    var plan = ""
    relation(query) { (q, ctx) =>
      given Context = ctx
      plan = on.explain(q)
      debug(plan)
      def rows(e: WvletEngine) = e.execute(q).rows.toSeq.map(_.mkString(",")).sorted
      val hashed               = rows(off)
      rows(on) shouldBe hashed
      rows(serial) shouldBe hashed
    }
    plan

  test("should read the writer's sort order from sorting_columns") {
    ParquetSource("orders", orders).sortedOn("o_orderkey") shouldBe true
    ParquetSource("orders", orders).sortedOn("o_total") shouldBe false
    ParquetSource("lines", lines).sortedOn("l_orderkey") shouldBe true
    ParquetSource("orders", unsortedOrders).sortedOn("o_orderkey") shouldBe false
  }

  test("should merge-join sorted inputs of every kind with a hash join's rows") {
    Seq("join", "left join", "right join", "full join").foreach { j =>
      val plan = check(s"""from '${lines}' as l
          |  ${j} '${orders}' as o on l.l_orderkey = o.o_orderkey
          |agg count(*) as n, count(l.l_orderkey) as lk, count(o.o_orderkey) as ok,
          |  sum(l.l_qty) as q, sum(o.o_total) as t""".stripMargin)
      plan shouldContain "MergeJoin["
      plan shouldContain "ranges="
    }
  }

  test("should merge-join key ranges under filters that skip row groups") {
    Seq("join", "full join").foreach { j =>
      val plan = check(s"""from '${lines}' as l
          |  ${j} '${orders}' as o on l.l_orderkey = o.o_orderkey
          |where l.l_orderkey between 300_001 and 1_700_000 or l.l_orderkey is null
          |agg count(*) as n, count(o.o_orderkey) as ok, sum(o.o_total) as t""".stripMargin)
      plan shouldContain "ranges="
    }
  }

  test("should merge on the sorted key when another key comes first") {
    val query =
      s"""from '${lines}' as l
        |  left join '${orders}' as o on l.l_qty = o.o_total and l.l_orderkey = o.o_orderkey
        |agg count(*) as n, count(o.o_orderkey) as ok, sum(o.o_total) as t""".stripMargin
    val plan = check(query)
    plan shouldContain "MergeJoin[Left]"
    relation(query) { (q, ctx) =>
      given Context = ctx
      firstKeyOnly.explain(q).contains("MergeJoin[") shouldBe false
    }
  }

  test("should merge-join semi and anti joins") {
    Seq("exists", "not exists").foreach { e =>
      val plan = check(s"""from '${lines}' as l
          |where ${e} { from '${orders}' as o where o.o_orderkey = l.l_orderkey }
          |agg count(*) as n, sum(l.l_qty) as q""".stripMargin)
      plan shouldContain "MergeJoin["
    }
  }

  test("should keep a hash join when an input records no sort order") {
    val plan = check(s"""from '${lines}' as l
        |  join '${unsortedOrders}' as o on l.l_orderkey = o.o_orderkey
        |agg count(*) as n, sum(o.o_total) as t""".stripMargin)
    plan.contains("MergeJoin[") shouldBe false
  }

  test("should keep a hash join under the default build rows") {
    val defaults = WvletEngine(optimizer = OptimizerOptions())
    relation(s"""from '${lines}' as l
        |  join '${orders}' as o on l.l_orderkey = o.o_orderkey
        |agg count(*) as n""".stripMargin) { (q, ctx) =>
      given Context = ctx
      defaults.explain(q).contains("MergeJoin[") shouldBe false
    }
  }

end EngineMergeJoinTest
