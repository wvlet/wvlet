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
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.uni.test.UniTest

/** The stages [[StageCutter]] cuts TPC-H queries into, with and without each of its toggles */
class StageCutterTest extends UniTest:
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = List("spec/tpch"), workEnv = WorkEnv("spec/tpch"))
  )

  private val engine =
    val e = WvletEngine(baseDir = "spec/tpch")
    EngineTPCHBench
      .tables
      .foreach(t => e.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet"))
    e

  private def planOf(query: String): RuntimePlan =
    val unit      = compiler.localCompilationUnits.find(_.sourceFile.fileName == s"${query}.wv").get
    val ctx       = compiler.compileSingleUnit(unit).context
    given Context = ctx
    engine.runtimePlan(GenSQL.expand(EngineTPCHBench.queryOf(unit).get, ctx))

  // The stages of a TPC-H query cut with the choices of these toggles
  private def stagesOf(
      query: String,
      o: OptimizerOptions = OptimizerOptions(),
      broadcastRows: Double = 100_000
  ): StagePlan =
    val plan   = planOf(query)
    val stages = StageCutter(CutOptions.of(o).withBroadcastRows(broadcastRows)).cut(plan)
    // Every fragment ships as bytes and decodes to a plan that explains the same
    stages
      .stages
      .foreach { s =>
        FragmentCodec.decode(FragmentCodec.encode(s.plan)).explain shouldBe s.plan.explain
      }
    stages

  private def nodes(p: StagePlan): Seq[RuntimePlan] =
    def all(n: RuntimePlan): Seq[RuntimePlan] = n +: n.children.flatMap(all)
    p.stages.flatMap(s => all(s.plan))

  test("should hash join inputs by their keys and read the result through a gather") {
    val p = stagesOf("q3", broadcastRows = 0)
    debug(p.explain)
    p.stages.size > 3 shouldBe true
    p.root.output shouldBe ExchangePartitioning.Gather
    p.root.tasks shouldBe 1
    p.stages.exists(_.output.isInstanceOf[ExchangePartitioning.Hash]) shouldBe true
    p.stages.exists(_.output == ExchangePartitioning.Broadcast) shouldBe false
    // Producers come before their consumers, and each is read by one stage
    p.stages.foreach(s => s.inputs.foreach(i => (i.stage < s.id) shouldBe true))
    p.stages.flatMap(_.inputs.map(_.stage)).distinct.size shouldBe p.stages.size - 1
    // The scans of the leaf stages are row-local, so their tasks can run again
    p.stages.filter(_.inputs.isEmpty).forall(_.replayable) shouldBe true
    p.stages.filter(_.inputs.nonEmpty).exists(_.replayable) shouldBe false
  }

  test("should broadcast small join inputs with distributed_broadcast_joins") {
    val on  = stagesOf("q3", broadcastRows = 1e9)
    val off = stagesOf(
      "q3",
      OptimizerOptions().withDisabled(Optimization.DistributedBroadcastJoins),
      broadcastRows = 1e9
    )
    on.stages.exists(_.output == ExchangePartitioning.Broadcast) shouldBe true
    off.stages.exists(_.output == ExchangePartitioning.Broadcast) shouldBe false
  }

  test("should aggregate in the producer tasks with distributed_partial_aggregation") {
    def aggregates(p: StagePlan) = nodes(p).count(_.isInstanceOf[RuntimePlan.Aggregate])
    // q1's avg is a sum and a count, divided above the merge
    val on  = stagesOf("q1")
    val off = stagesOf(
      "q1",
      OptimizerOptions().withDisabled(Optimization.DistributedPartialAggregation)
    )
    debug(on.explain)
    aggregates(on) shouldBe 2
    aggregates(off) shouldBe 1
    // A keyless aggregation merges in one task
    val q6 = stagesOf("q6")
    q6.root.tasks shouldBe 1
    aggregates(q6) shouldBe 2
  }

  test("should keep the top rows in the producer tasks with distributed_partial_limits") {
    def topN(p: StagePlan) = nodes(p).count {
      case s: RuntimePlan.Sort =>
        s.limit.nonEmpty
      case _ =>
        false
    }
    val on  = stagesOf("q3")
    val off = stagesOf("q3", OptimizerOptions().withDisabled(Optimization.DistributedPartialLimits))
    topN(on) shouldBe 2
    topN(off) shouldBe 1
  }

  private def sqlPlan(sql: String): RuntimePlan =
    val unit = CompilationUnit(SourceFile.fromString("q.sql", sql))
    val c    = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("spec/tpch"), dbType = DBType.Wvlet)
    )
    val ctx       = c.compileSingleUnit(unit).context
    given Context = ctx
    engine.runtimePlan(GenSQL.expand(EngineTPCHBench.queryOf(unit).get, ctx))

  test("should keep every row in the producer tasks of an OFFSET without LIMIT") {
    val stages = StageCutter(CutOptions()).cut(sqlPlan("select n_name from nation offset 5"))
    val limits = nodes(stages).collect { case l: RuntimePlan.Limit =>
      l
    }
    limits.size shouldBe 1
    limits.head.offset shouldBe 5L
  }

  test("should read shared CTEs as their bodies") {
    val plan = sqlPlan(
      """with r as (select n_regionkey as k, count(*) as c from nation group by n_regionkey)
        |select a.k, b.c from r a join r b on a.k = b.k""".stripMargin
    )
    def all(n: RuntimePlan): Seq[RuntimePlan] = n +: n.children.flatMap(all)
    all(plan).count(_.isInstanceOf[RuntimePlan.CTERef]) shouldBe 2
    val stages = StageCutter(CutOptions()).cut(plan)
    nodes(stages).count(_.isInstanceOf[RuntimePlan.CTERef]) shouldBe 0
    // Each reader aggregates the body again
    nodes(stages).count(_.isInstanceOf[RuntimePlan.Aggregate]) shouldBe 4
  }

end StageCutterTest
