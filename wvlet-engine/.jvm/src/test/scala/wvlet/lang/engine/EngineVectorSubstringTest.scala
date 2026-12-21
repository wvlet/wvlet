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
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.exec.ProjectOp
import wvlet.lang.engine.expr.RowFn
import wvlet.lang.engine.expr.SubstringKernel
import wvlet.lang.engine.expr.VExpr
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

/**
  * `vector_substring` computes `substring(s, start, len)` with constant `start` and `len` over the
  * whole string vector, and returns the same rows as the row function
  */
class EngineVectorSubstringTest extends UniTest:
  private val options = OptimizerOptions()
    .withValidatePlans(true)
    .withDisabled(Optimization.CompiledExprs)

  private val on  = WvletEngine(optimizer = options)
  private val off = on.withOptimizer(options.withDisabled(Optimization.VectorSubstring))

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private val query =
    """from [
      |  [1, '0123456789abcdef'], [2, 'héllo'], [3, '日本語'], [4, '😀ab'], [5, 'a😀b'],
      |  [6, ''], [7, null]
      |] as t(id, s)
      |select id, s.substring(1, 1) as a, s.substring(2, 1) as b, s.substring(2, 3) as c,
      |  s.substring(0, 2) as d, s.substring(-2, 5) as e
      |order by id""".stripMargin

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

  private def physical(e: WvletEngine): Operator = run(q =>
    e.physicalPlan(GenSQL.expand(q, summon[Context]))
  )

  /** The substring calls anywhere in the physical plan's projections */
  private def substrings(e: WvletEngine): Seq[RowFn] =
    def in(x: VExpr): Seq[RowFn] =
      (
        x match
          case r: RowFn if r.name == "substring" =>
            Seq(r)
          case _ =>
            Nil
      ) ++ x.children.flatMap(in)
    def collect(op: Operator): Seq[RowFn] =
      (
        op match
          case p: ProjectOp =>
            p.exprs.flatMap(in)
          case _ =>
            Nil
      ) ++ op.children.flatMap(collect)
    collect(physical(e))

  private def rows(e: WvletEngine): Seq[String] = run(q =>
    e.execute(q).rows.map(_.mkString(",")).toSeq
  )

  test("compute substring calls with constant arguments as a kernel only with vector_substring") {
    val kernels = substrings(on)
      .map(_.f)
      .collect { case k: SubstringKernel =>
        (k.start, k.len)
      }
    kernels.toSet shouldBe Set((1L, 1L), (2L, 1L), (2L, 3L), (0L, 2L), (-2L, 5L))
    substrings(off).exists(_.f.isInstanceOf[SubstringKernel]) shouldBe false
  }

  test("return the same rows with and without vector_substring") {
    val r = rows(on)
    r shouldBe rows(off)
    r shouldBe
      Seq(
        "1,0,1,123,0,ef",
        "2,h,é,éll,h,lo",
        "3,日,本,本語,日,本語",
        "4,😀,a,ab,😀,ab",
        "5,a,😀,😀b,a,😀b",
        "6,,,,,",
        "7,null,null,null,null,null"
      )
  }

end EngineVectorSubstringTest
