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
import wvlet.lang.engine.expr.CaseWhen
import wvlet.lang.engine.expr.VExpr
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

/**
  * `case_lookup`: lowering marks CASE expressions to look up each row's branch in a table, with the
  * same rows as one comparison pass per WHEN
  */
class EngineCaseLookupTest extends UniTest:
  private val options = OptimizerOptions()
    .withValidatePlans(true)
    .withDisabled(Optimization.CompiledExprs)

  private val on  = WvletEngine(optimizer = options)
  private val off = on.withOptimizer(options.withDisabled(Optimization.CaseLookup))

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  // A simple CASE over a computed operand, with a NULL row and a digit no WHEN tests
  private val query =
    """from [[1, 'a7'], [2, 'b1'], [3, null], [4, 'cf'], [5, 'dz']] as t(id, s)
      |add case s.substring(2, 1)
      |    when '1' then 1
      |    when '7' then 7
      |    when 'f' then 15
      |    else -1
      |  as v
      |select id, v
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

  /** The lookup flags of the CASE expressions in the physical plan's projections */
  private def lookupFlags(e: WvletEngine): Seq[Boolean] =
    def cases(x: VExpr): Seq[Boolean] =
      (
        x match
          case c: CaseWhen =>
            Seq(c.lookup)
          case _ =>
            Nil
      ) ++ x.children.flatMap(cases)
    def collect(op: Operator): Seq[Boolean] =
      (
        op match
          case p: ProjectOp =>
            p.exprs.flatMap(cases)
          case _ =>
            Nil
      ) ++ op.children.flatMap(collect)
    run(q => collect(e.physicalPlan(GenSQL.expand(q, summon[Context]))))

  private def rows(e: WvletEngine): Seq[String] = run(q =>
    e.execute(q).rows.map(_.mkString(",")).toSeq
  )

  test("mark CASE expressions for lookup only with case_lookup") {
    lookupFlags(on) shouldBe Seq(true)
    lookupFlags(off) shouldBe Seq(false)
  }

  test("return the same rows with and without case_lookup") {
    val r = rows(on)
    r shouldBe rows(off)
    r shouldBe Seq("1,7", "2,1", "3,-1", "4,15", "5,-1")
  }

end EngineCaseLookupTest
