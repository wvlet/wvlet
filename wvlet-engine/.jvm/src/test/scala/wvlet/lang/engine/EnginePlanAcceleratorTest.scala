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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.engine.exec.OffloadedOp
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.runtime.PlanAccelerator
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Schema
import wvlet.uni.test.UniTest

/**
  * The [[PlanAccelerator]] hook: Lowering offers plan subtrees to the accelerator top-down, and the
  * `gpu_offload` optimization turns that off. A stub accelerator takes aggregations and runs them
  * through the CPU lowering it is given, so the results stay the CPU engine's.
  */
class EnginePlanAcceleratorTest extends UniTest:
  private class Stub(recomputes: Boolean = false) extends PlanAccelerator:
    var offered                                                                    = 0
    def name                                                                       = "stub"
    override def recomputesSharedCTEs: Boolean                                     = recomputes
    def accelerate(p: RuntimePlan, cpu: RuntimePlan => Operator): Option[Operator] =
      offered += 1
      p match
        case _: RuntimePlan.Aggregate =>
          Some(StubOp(cpu(p)))
        case _ =>
          None

  private class StubOp(inner: Operator) extends Operator:
    def schema: Schema                   = inner.schema
    protected def nextBatch(): Batch     = inner.next()
    override def children: Seq[Operator] = Seq(inner)
    override def name: String            = "Stub"

  private val compiler = Compiler(
    CompilerOptions(sourceFolders = List("spec/tpch"), workEnv = WorkEnv("spec/tpch"))
  )

  private def withQ6(f: Context ?=> wvlet.lang.model.plan.Relation => Unit): Unit =
    withQuery("q6")(f)

  private def withQuery(name: String)(f: Context ?=> wvlet.lang.model.plan.Relation => Unit): Unit =
    val unit      = compiler.localCompilationUnits.find(_.sourceFile.fileName == s"${name}.wv").get
    val ctx       = compiler.compileSingleUnit(unit).context
    given Context = ctx
    f(EngineTPCHBench.queryOf(unit).get)

  private def engine(): WvletEngine =
    val e = WvletEngine(baseDir = "spec/tpch")
    EngineTPCHBench
      .tables
      .foreach(t => e.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet"))
    e

  test("run the subtrees an accelerator takes as its operators") {
    withQ6 { q =>
      val cpu   = engine()
      val stub  = Stub()
      val accel = cpu.withAccelerator(stub)
      accel.explain(q) shouldContain "Stub"
      stub.offered shouldMatch {
        case n: Int if n > 0 =>
      }
      accel.execute(q).rows.toList shouldBe cpu.execute(q).rows.toList
    }
  }

  test("offer no plan to the accelerator with gpu_offload disabled") {
    withQ6 { q =>
      val stub = Stub()
      val off  = engine()
        .withAccelerator(stub)
        .withOptimizer(plan.OptimizerOptions().withDisabled(Optimization.GpuOffload))
      off.explain(q).contains("Stub") shouldBe false
      stub.offered shouldBe 0
    }
  }

  test("skip the plan-time CTE replan for an accelerator that recomputes shared CTEs") {
    // q15's two revenue subqueries share a filtered lineitem scan that joins read: by default the
    // planner computes it at plan time and lowers the re-planned query again
    withQuery("q15") { q =>
      val replanning  = Stub()
      val recomputing = Stub(recomputes = true)
      val expected    = engine().withAccelerator(replanning).execute(q).rows.toList
      val offeredBy   = replanning.offered
      engine().withAccelerator(recomputing).execute(q).rows.toList shouldBe expected
      // Lowered once instead of twice (counts in the failure message)
      (recomputing.offered, offeredBy) shouldMatch {
        case (n: Int, m: Int) if n < m =>
      }
      // The skip follows gpu_offload: with it off, the accelerator gets no plan and the query is
      // re-planned as on the CPU
      val off = Stub(recomputes = true)
      engine()
        .withAccelerator(off)
        .withOptimizer(plan.OptimizerOptions().withDisabled(Optimization.GpuOffload))
        .execute(q)
        .rows
        .toList shouldBe expected
      off.offered shouldBe 0
    }
  }

  // Takes aggregations for a device that fails with `error` whenever it runs
  private class Failing(error: => Throwable) extends PlanAccelerator:
    var fallbacks = List.empty[FailingOp]
    def name      = "failing"
    def accelerate(p: RuntimePlan, cpu: RuntimePlan => Operator): Option[Operator] =
      p match
        case _: RuntimePlan.Aggregate =>
          val op = FailingOp(p, () => cpu(p), () => error)
          fallbacks = op :: fallbacks
          Some(op)
        case _ =>
          None

  private class FailingOp(p: RuntimePlan, cpu: () => Operator, error: () => Throwable)
      extends OffloadedOp(cpu, readsSharedResults = FailingOp.readsCTE(p)):
    val schema: Schema                       = p.schema
    protected def offload(): Iterator[Batch] = throw error()
    override def name: String                = "Failing"

  private object FailingOp:
    def readsCTE(p: RuntimePlan): Boolean =
      p.isInstanceOf[RuntimePlan.CTERef] || p.children.exists(readsCTE)

  private val sql = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
  )

  private def withSQL[A](q: String)(f: Context ?=> wvlet.lang.model.plan.Relation => A): A =
    val unit      = CompilationUnit(SourceFile.fromString("q.sql", q))
    val ctx       = sql.compileSingleUnit(unit).context
    given Context = ctx
    f(EngineTPCHBench.queryOf(unit).get)

  // Run `q` with every aggregation falling back to the CPU, which must not change its rows
  private def checkFallback(q: String): Failing =
    withSQL(q) { r =>
      val failing = Failing(IllegalStateException("out of device memory"))
      val rows    = engine().withAccelerator(failing).execute(r).rows.toList.map(_.toString).sorted
      rows shouldBe engine().execute(r).rows.toList.map(_.toString).sorted
      failing.fallbacks.nonEmpty shouldBe true
      failing
    }

  test("keep the columns of a shared CTE that only the CPU fallback of an accelerator reads") {
    checkFallback("""with c as (
      select l_orderkey as k, l_linenumber as a, l_quantity as b from lineitem where l_orderkey < 500)
      select x.k, x.r, y.s
      from (select k, row_number() over (partition by k order by a) as r from c) x
      join (select k, sum(b) as s from c group by k) y on x.k = y.k""")
  }

  test("keep a shared CTE for a CPU fallback that reads it after its other readers") {
    checkFallback("""with c as (
      select l_orderkey as k, l_linenumber as a, l_quantity as b from lineitem where l_orderkey < 500)
      select k, a, row_number() over (partition by k order by a) as r from c
      union all
      select k, a, count(b) as r from c group by k, a""")
  }

  test("keep the duplicates of a shared CTE that only a CPU fallback reads") {
    checkFallback("""with c as (
      select o_orderkey as k from orders join lineitem on l_orderkey = o_orderkey)
      select c_custkey as n from customer where c_custkey in (select k from c)
      union all
      select count(*) as n from c""")
  }

  test("run the CPU fallback of an accelerator with the physical optimizations") {
    val failing = checkFallback(
      "select l_suppkey, sum(l_quantity) from lineitem group by l_suppkey"
    )
    failing.fallbacks.head.fallback.explain() shouldContain "Morsel"
  }

  test("lower the CPU fallback of an accelerator with every toggle of the query") {
    val failing = checkFallback("""select count(*) from orders join customer
        |on o_orderkey between c_custkey and c_custkey + 3""".stripMargin)
    failing.fallbacks.head.fallback.explain() shouldContain "range_index="
  }

  test("stop a cancelled query instead of running it on the CPU") {
    withSQL("select count(l_orderkey) from lineitem") { r =>
      val failing = Failing(StatusCode.QUERY_CANCELLED.newException("The query was cancelled"))
      val e       = intercept[WvletLangException](
        engine().withAccelerator(failing).execute(r).rows.toList
      )
      e.statusCode shouldBe StatusCode.QUERY_CANCELLED
    }
  }

end EnginePlanAcceleratorTest
