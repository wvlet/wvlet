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
import wvlet.lang.engine.exec.FilterOp
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.exec.ProjectOp
import wvlet.lang.engine.expr.CompiledExpr
import wvlet.lang.engine.expr.FusedArith
import wvlet.lang.engine.expr.VExpr
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

/**
  * `compiled_exprs`: lowering compiles the expressions of projections and filters, after common
  * subexpressions are shared, with the same rows and plan text; `fused_arith` then fuses nothing
  */
class EngineCompiledExprsTest extends UniTest:
  private val options = OptimizerOptions().withValidatePlans(true)
  private val on      = WvletEngine(optimizer = options)
  private val off     = on.withOptimizer(options.withDisabled(Optimization.CompiledExprs))

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private val digits = "[[0], [1], [2], [3], [4], [5], [6], [7], [8], [9]]"

  // Comparisons, AND / OR, a CASE over an integer, and COALESCE over generated keys
  private val query =
    s"""from ${digits} as a(x)
       |cross join ${digits} as b(y)
       |cross join ${digits} as c(z)
       |add x + 10 * y + 100 * z as k
       |where k % 7 + k % 3 > 2 and (k * 2 > 50 or k % 5 = 0)
       |add case k % 8 when 0 then 10 when 1 then 20 when 2 then 30 else k * 2 as v
       |add coalesce(case when k % 3 = 0 then k, k + 1, 0) as w
       |add case when k > 300 and v > 20 then 1 else 0 as big
       |agg _.count as n, v.sum as sv, w.sum as sw, big.sum as sb, v.max as mx""".stripMargin

  private def run[A](body: Relation => Context ?=> A): A =
    val unit           = CompilationUnit.fromWvletString(query)
    val r              = compiler.compileSingleUnit(unit)
    given ctx: Context = r.context
    val q              = queryOf(unit.executionPlan).getOrElse(fail(s"No query in ${query}"))
    body(q)

  private def queryOf(e: ExecutionPlan): Option[Relation] =
    e match
      case ExecuteQuery(q: Relation) =>
        Some(q)
      case ExecuteTasks(ts) =>
        ts.iterator.flatMap(queryOf).nextOption()
      case _ =>
        None

  /** The expressions of the physical plan's projections and filters that are `wrapper`s */
  private def count(e: WvletEngine, wrapper: VExpr => Boolean): Int =
    def countIn(x: VExpr): Int =
      (
        if wrapper(x) then
          1
        else
          0
      ) + x.children.map(countIn).sum
    def collect(op: Operator): Int =
      (
        op match
          case p: ProjectOp =>
            p.exprs.map(countIn).sum
          case f: FilterOp =>
            countIn(f.cond)
          case _ =>
            0
      ) + op.children.map(collect).sum
    run(q => collect(e.physicalPlan(q)))

  private def compiled(e: WvletEngine): Int = count(e, _.isInstanceOf[CompiledExpr])
  private def fused(e: WvletEngine): Int    = count(e, _.isInstanceOf[FusedArith])

  test("compile projections and filters only with compiled_exprs, and fuse them otherwise") {
    (compiled(on) >= 3) shouldBe true
    fused(on) shouldBe 0
    compiled(off) shouldBe 0
    (fused(off) >= 1) shouldBe true
  }

  test("print the same plan with and without compiled_exprs") {
    run(q => on.explain(q)) shouldBe run(q => off.explain(q))
  }

  test("return the same rows with and without compiled_exprs") {
    val r = run(q => on.execute(q)).rows.map(_.toSeq).toSeq
    r shouldBe run(q => off.execute(q)).rows.map(_.toSeq).toSeq
    r.size shouldBe 1
  }

end EngineCompiledExprsTest
