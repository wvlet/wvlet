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
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

/** After `group by k | agg ...`, `order by n.sum` orders the groups by an aggregation of rows */
class EngineOrderByAggregateTest extends UniTest:
  private val conformance = EngineConformance.tpch(OptimizerOptions().withValidatePlans(true))

  override def afterAll: Unit = conformance.close()

  private def rows(query: String): Seq[Seq[Any]] =
    val unit     = CompilationUnit(SourceFile.fromString("q.wv", query))
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.Wvlet))
    val r        = compiler.compileSingleUnit(unit)
    r.failureReport.headOption.foreach((_, e) => throw e)
    given Context = r.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}"))
    conformance.engine.execute(GenSQL.expand(q, summon[Context])).rows.toList.map(_.toSeq)

  // The sums of n are 1: 9, 2: 3, 3: 4; of n - 4 they are 1: 1, 2: -1, 3: -4
  private val groups = "from [[1, 4], [1, 5], [2, 3], [3, 2], [3, 2]] as t(k, n)\ngroup by k\n"

  test("order the groups by an aggregation of their rows") {
    rows(groups + "agg n.max as a\norder by n.sum") shouldBe Seq(Seq(2, 3), Seq(3, 2), Seq(1, 5))
    rows(groups + "agg n.max as a\norder by (n - 4).abs.sum desc, k") shouldBe
      Seq(Seq(3, 2), Seq(1, 5), Seq(2, 3))
  }

  test("order by an output column of agg") {
    rows(groups + "agg n.sum as n\norder by n") shouldBe Seq(Seq(2, 3L), Seq(3, 4L), Seq(1, 9L))
  }
