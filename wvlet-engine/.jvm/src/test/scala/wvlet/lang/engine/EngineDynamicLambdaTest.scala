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
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.runtime.PlanAccelerator
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.uni.test.UniTest

import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.*

/**
  * Lambdas over lists whose element types are known only per row (a CASE of lists of two types
  * here), used as aggregate arguments, group keys, window arguments, and FILTER conditions: the
  * binder matches each one with itself across its passes by [[ExprId]], which reads the body bound
  * with Any
  */
class EngineDynamicLambdaTest extends UniTest:
  // Records the row functions of lambdas over lists of unknown element types in each plan
  private class Collect extends PlanAccelerator:
    def name: String = "dynamic-lambdas"
    val found        = ConcurrentLinkedQueue[RowFn]()
    def accelerate(p: RuntimePlan, cpu: RuntimePlan => Operator): Option[Operator] =
      def visit(e: VExpr): Unit =
        e match
          case r: RowFn if r.ref == FnRef.Opaque("dynamic_lambda") =>
            found.add(r)
          case _ =>
        e.children.foreach(visit)
      RebindAccelerator.mapExprs(
        p,
        e =>
          visit(e)
          e
      )
      None

  private val collect = Collect()
  private val tpch    = EngineConformance.tpch(OptimizerOptions(), accelerator = Some(collect))

  override def afterAll: Unit = tpch.close()

  private val compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
  )

  // n + 1 for each nation key n (0 to 24)
  private val dyn =
    "list_reduce(case when n < 0 then [[1], 1] else [n, 1] end, lambda a, b: a + b, 0)"

  private val input = "(select n_nationkey as n from nation) as t"

  private def run(q: String): List[Seq[Double]] =
    collect.found.clear()
    val unit      = CompilationUnit(SourceFile.fromString("q.sql", q))
    val result    = compiler.compileSingleUnit(unit)
    given Context = result.context
    val rel       = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${q}"))
    val rows      = tpch.engine.execute(GenSQL.expand(rel, summon[Context])).rows.toList
    // The lambda is bound per row, and its id reads the body bound with Any
    val fns = collect.found.asScala.toList
    fns.nonEmpty shouldBe true
    fns.filterNot(LambdaFns.isKeyed).map(_.display) shouldBe Nil
    rows.map(_.map(_.asInstanceOf[Number].doubleValue).toSeq)

  private val keys = (1 to 25).map(k => Seq(k.toDouble, 1.0)).toList

  test("should aggregate a lambda over lists of unknown element types") {
    run(s"select sum(${dyn}) as s from ${input}") shouldBe List(Seq(325.0))
  }

  test("should group by a lambda over lists of unknown element types") {
    run(s"select ${dyn} as k, count(*) as c from ${input} group by ${dyn} order by k") shouldBe keys
    run(s"select ${dyn} as k, count(*) as c from ${input} group by 1 order by 1") shouldBe keys
  }

  test("should run a window over a lambda over lists of unknown element types") {
    run(s"select sum(${dyn}) over (order by n) as w from ${input} order by w").last shouldBe
      Seq(325.0)
  }

  test("should filter an aggregate by a lambda over lists of unknown element types") {
    run(s"select count(*) filter (where ${dyn} > 3) as f from ${input}") shouldBe List(Seq(22.0))
  }

end EngineDynamicLambdaTest
