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
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

/** Runtime join filters across stages ([[JoinFilters]]) */
class JoinFiltersTest extends UniTest:
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = List("spec/tpch"), workEnv = WorkEnv("spec/tpch"))
  )

  private val engine =
    val e = WvletEngine(baseDir = "spec/tpch")
    EngineTPCHBench
      .tables
      .foreach(t => e.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet"))
    e

  // q3 with every join partitioned
  private def q3: StagePlan =
    val unit      = compiler.localCompilationUnits.find(_.sourceFile.fileName == "q3.wv").get
    val ctx       = compiler.compileSingleUnit(unit).context
    given Context = ctx
    val plan      = engine.runtimePlan(GenSQL.expand(EngineTPCHBench.queryOf(unit).get, ctx))
    StageCutter(CutOptions().withTasks(4).withBroadcastRows(0).withBroadcastBytes(0)).cut(plan)

  private def all(n: RuntimePlan): Seq[RuntimePlan] = n +: n.children.flatMap(all)

  test("should find probe scan stages of partitioned joins with small builds") {
    val plan    = q3
    val filters = JoinFilters.find(plan, maxBuildRows = 1e9)
    debug(plan.explain)
    filters.nonEmpty shouldBe true
    filters.foreach { f =>
      // The probe reads scans only, and waits for a build it doesn't feed
      plan.stages(f.probe).inputs.isEmpty shouldBe true
      (f.build != f.probe) shouldBe true
      plan.stages(f.build).output.asInstanceOf[ExchangePartitioning.Hash].keys shouldContain
        f.buildColumn
    }
    // Builds estimated larger than the limit give none
    JoinFilters.find(plan, maxBuildRows = 0).isEmpty shouldBe true
  }

  test("should read only the build keys in the probe stage") {
    val plan  = q3
    val f     = JoinFilters.find(plan, maxBuildRows = 1e9).head
    val probe = plan.stages(f.probe)
    // Few keys with gaps: an IN list over the scan, and a row-group range on the scan
    val few = JoinFilters(probe, f, KeyStats(3, 40, Some(IndexedSeq(3L, 7L, 40L))))
    val in  = all(few.plan).collect { case RuntimePlan.Filter(_: RuntimePlan.Scan, c, _) =>
      c.expr
    }
    in.size shouldBe 1
    in.head.isInstanceOf[InList] shouldBe true
    all(few.plan)
      .collect { case s: RuntimePlan.Scan =>
        s.filter
      }
      .flatten
      .nonEmpty shouldBe true
    // Many keys: their range
    val many = JoinFilters(probe, f, KeyStats(3, 40, None))
    all(many.plan).exists {
      case RuntimePlan.Filter(_: RuntimePlan.Scan, c, _) =>
        c.expr.isInstanceOf[AndExpr]
      case _ =>
        false
    } shouldBe true
    // A range as wide as the probe column's drops nothing; a list or a narrow range does
    JoinFilters.selective(probe, f, KeyStats(Long.MinValue / 4, Long.MaxValue / 4, None)) shouldBe
      false
    JoinFilters.selective(probe, f, KeyStats(3, 40, Some(IndexedSeq(3L, 7L, 40L)))) shouldBe true
    JoinFilters.selective(probe, f, KeyStats(3, 4, None)) shouldBe true
    // The rewritten fragment ships
    FragmentCodec.decode(FragmentCodec.encode(few.plan)).explain shouldBe few.plan.explain
  }

  test("should collect and merge integer key statistics") {
    val c = KeyStatsCollector(0)
    c.add(
      Batch(Array[Vec](IntVec(PType.Int32, Array(5, 2, 9, 2), Array(false, false, false, true))), 4)
    )
    c.result shouldBe Some(KeyStats(2, 9, Some(IndexedSeq(2L, 5L, 9L))))
    KeyStats(2, 9, Some(IndexedSeq(2L, 9L))).merge(KeyStats(1, 3, None)) shouldBe
      KeyStats(1, 9, None)
    KeyStats.empty.merge(KeyStats(4, 4, Some(IndexedSeq(4L)))) shouldBe
      KeyStats(4, 4, Some(IndexedSeq(4L)))
    val s = KeyStatsCollector(0)
    s.add(Batch(Array[Vec](DoubleVec(Array(1.5), Array(false))), 1))
    s.result shouldBe None
  }

end JoinFiltersTest
