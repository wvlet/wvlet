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
import wvlet.lang.engine.expr.Utf8Kernel
import wvlet.lang.engine.expr.VExpr
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

/**
  * `vector_utf8` computes `to_utf8` over the whole vector, writing the digits of an integer cast to
  * string directly, and returns the same rows as the row function
  */
class EngineVectorUtf8Test extends UniTest:
  private val options = OptimizerOptions()
    .withValidatePlans(true)
    .withDisabled(Optimization.CompiledExprs)

  private val on  = WvletEngine(optimizer = options)
  private val off = on.withOptimizer(options.withDisabled(Optimization.VectorUtf8))

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private val query =
    """from [
      |  [1, 0, 0, 'abc'], [2, -1, -1, 'héllo'], [3, 9223372036854775807, 2147483647, '日本語'],
      |  [4, -9223372036854775808, -2147483648, '😀'], [5, null, null, null]
      |] as t(id, k, i, s)
      |select id, k::string.to_utf8 as a, i::int::string.to_utf8 as b, s.to_utf8 as c,
      |  k::string.to_utf8.substring(1, 2) as d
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

  /** The to_utf8 and encode calls anywhere in the physical plan's projections */
  private def calls(e: WvletEngine): Seq[RowFn] =
    def in(x: VExpr): Seq[RowFn] =
      (
        x match
          case r: RowFn if Set("to_utf8", "encode").contains(r.name) =>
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

  test("compute to_utf8 calls as a kernel only with vector_utf8") {
    val on1 = calls(on)
    // CSE computes the repeated k::string.to_utf8 once
    on1.size shouldBe 3
    on1.forall(_.f == Utf8Kernel) shouldBe true
    calls(off).exists(_.f == Utf8Kernel) shouldBe false
  }

  test("return the same rows with and without vector_utf8") {
    val r = rows(on)
    r shouldBe rows(off)
    r.size shouldBe 5
    r(3) shouldContain "-9223372036854775808"
    r(3) shouldContain "-2147483648"
    r(4) shouldBe "5,null,null,null,null"
  }

end EngineVectorUtf8Test
