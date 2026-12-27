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
import wvlet.lang.engine.expr.FusedArith
import wvlet.lang.engine.expr.VExpr
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

/**
  * `fused_arith`: lowering fuses the numeric operator trees of projections and filters, after
  * common subexpressions are shared, with the same rows and plan text. It applies only with
  * `compiled_exprs` off, which takes these trees otherwise
  */
class EngineFusedArithTest extends UniTest:
  private val options = OptimizerOptions()
    .withValidatePlans(true)
    .withDisabled(Optimization.CompiledExprs)

  private val on  = WvletEngine(optimizer = options)
  private val off = on.withOptimizer(options.withDisabled(Optimization.FusedArith))

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private val digits = "[[0], [1], [2], [3], [4], [5], [6], [7], [8], [9]]"

  // Bitwise xor of 4-bit values in arithmetic, over generated keys
  private val query =
    s"""def bitv(a: int, p: int): int = (a % (2 * p) - a % p) / p
       |def xor4(a: int, b: int): int =
       |  ((bitv(a, 1) + bitv(b, 1)) % 2) + ((bitv(a, 2) + bitv(b, 2)) % 2) * 2 +
       |  ((bitv(a, 4) + bitv(b, 4)) % 2) * 4 + ((bitv(a, 8) + bitv(b, 8)) % 2) * 8
       |from ${digits} as a(x)
       |cross join ${digits} as b(y)
       |cross join ${digits} as c(z)
       |add x + 10 * y + 100 * z as k
       |where (k * 3 + k % 7) / 2.0 > 100
       |add (xor4(k % 16, k % 11) + xor4(k % 13, k % 9))::int as v
       |agg _.count as n, v.sum as s, v.max as mx, v.min as mn""".stripMargin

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

  /** The fused trees in the physical plan's projections and filters */
  private def fusedCount(e: WvletEngine): Int =
    def count(x: VExpr): Int =
      (
        x match
          case _: FusedArith =>
            1
          case _ =>
            0
      ) + x.children.map(count).sum
    def collect(op: Operator): Int =
      (
        op match
          case p: ProjectOp =>
            p.exprs.map(count).sum
          case f: FilterOp =>
            count(f.cond)
          case _ =>
            0
      ) + op.children.map(collect).sum
    run(q => collect(e.physicalPlan(q)))

  test("fuse numeric operator trees only with fused_arith") {
    (fusedCount(on) >= 2) shouldBe true
    fusedCount(off) shouldBe 0
  }

  test("print the same plan with and without fused_arith") {
    run(q => on.explain(q)) shouldBe run(q => off.explain(q))
  }

  test("return the same rows with and without fused_arith") {
    val r = run(q => on.execute(q)).rows.map(_.toSeq).toSeq
    r shouldBe run(q => off.execute(q)).rows.map(_.toSeq).toSeq
    r.size shouldBe 1
  }

end EngineFusedArithTest
