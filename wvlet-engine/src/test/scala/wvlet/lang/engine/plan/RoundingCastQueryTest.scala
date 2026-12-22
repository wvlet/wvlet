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
package wvlet.lang.engine.plan

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.WvletEngine
import wvlet.lang.model.plan.ExecuteQuery
import wvlet.lang.model.plan.ExecuteTasks
import wvlet.lang.model.plan.ExecutionPlan
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

/**
  * Queries that cast computed doubles to integers return the same rows from each evaluation of the
  * cast: compiled programs, fused trees, and the vector kernels (JVM, Scala.js, and Native)
  */
class RoundingCastQueryTest extends UniTest:
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
  )

  private val evaluations = Seq(
    "compiled" -> OptimizerOptions(),
    "fused"    -> OptimizerOptions().withDisabled(Optimization.CompiledExprs),
    "kernels"  ->
      OptimizerOptions().withDisabled(Optimization.CompiledExprs, Optimization.FusedArith)
  )

  private def rows(sql: String, options: OptimizerOptions): Seq[String] =
    val unit = CompilationUnit.fromSqlString(sql)
    val r    = compiler.compileSingleUnit(unit)
    r.reportAllErrors
    given Context                                = r.context
    def find(e: ExecutionPlan): Option[Relation] =
      e match
        case ExecuteQuery(q: Relation) =>
          Some(q)
        case ExecuteTasks(ts) =>
          ts.flatMap(find).headOption
        case _ =>
          None
    val q = find(unit.executionPlan).getOrElse(fail(s"No query: ${unit.executionPlan}"))
    WvletEngine()
      .withOptimizer(options)
      .execute(GenSQL.expand(q, summon[Context]))
      .batches
      .flatMap(b => (0 until b.size).map(i => b.columns.map(_.get(i)).mkString("|")))
      .toSeq

  // Computed by a join, so that the casts aren't evaluated while planning
  private def doubles(ys: String*): String =
    val rows = ys.map(y => s"(cast(${y} as double))").mkString(", ")
    s"(select l.y + r.z as y from (values ${rows}) as l(y) cross join (values (0), (0)) as r(z)) t"

  // One cast per query: two casts of `y / 2` would share it and leave no tree to compile or fuse
  private def cast(expr: String, options: OptimizerOptions, ys: String*): Seq[String] =
    rows(s"select ${expr} from ${doubles(ys*)}", options).distinct.sorted

  evaluations.foreach { (name, options) =>
    test(s"should round computed doubles half to even when cast to integers (${name})") {
      val ys = Seq("1", "3", "5", "-1", "-3")
      cast("cast(y / 2 as int)", options, ys*) shouldBe Seq("-2", "0", "2")
      cast("cast(y / 2 as bigint)", options, ys*) shouldBe Seq("-2", "0", "2")
      cast("cast(y / 2 as int) + 1", options, ys*) shouldBe Seq("-1", "1", "3")
    }

    test(s"should give NULL for a value past the type under try_cast (${name})") {
      val ys = Seq("3", "1e10", "1e300")
      cast("try_cast(y / 2 as int)", options, ys*) shouldBe Seq("2", "null")
      cast("try_cast(y / 2 as bigint)", options, ys*) shouldBe Seq("2", "5000000000", "null")
    }
  }

end RoundingCastQueryTest
