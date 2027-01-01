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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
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

/** `reachable(src, dst)` compiled and run on the engine (JVM, Scala.js, and Native) */
class ReachableQueryTest extends UniTest:
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
  )

  private val options = OptimizerOptions().withValidatePlans(true)

  private def compiled[A](query: String)(f: Context ?=> Relation => A): A =
    val unit = CompilationUnit.fromWvletString(query)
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
    f(GenSQL.expand(q, summon[Context]))

  private def explain(query: String, options: OptimizerOptions): String =
    compiled(query)(WvletEngine(optimizer = options).explain(_))

  private def run(query: String, engine: WvletEngine): (Seq[String], Seq[String]) =
    val res  = compiled(query)(engine.execute(_))
    val rows =
      res
        .batches
        .flatMap(b => (0 until b.size).map(i => b.columns.map(_.get(i)).mkString("|")))
        .toSeq
        .sorted
    (res.schema.names, rows)

  /** The rows, checked to equal those with each reachable toggle off */
  private def rows(query: String): Seq[String] =
    val (names, on) = run(query, WvletEngine(optimizer = options))
    for o <- Seq(Optimization.ReachableSeeds, Optimization.ParallelReachable) do
      val (_, off) = run(query, WvletEngine(optimizer = options.withDisabled(o)))
      off shouldBe on
    on

  private val org =
    """from [
    |  ['ann', 'bob'], ['ann', 'cat'], ['bob', 'dan'], ['dan', 'eve'], ['cat', null]
    |] as e(manager, report)""".stripMargin

  test("should list every node below each start with its shortest depth") {
    rows(s"${org} | reachable(manager, report)") shouldBe
      Seq("ann|bob|1", "ann|cat|1", "ann|dan|2", "ann|eve|3", "bob|dan|1", "bob|eve|2", "dan|eve|1")
  }

  test("should stop at max_depth") {
    rows(s"${org} | reachable(manager, report, max_depth = 2) | where origin = 'ann'") shouldBe
      Seq("ann|bob|1", "ann|cat|1", "ann|dan|2")
  }

  test("should walk only from the nodes a filter on origin keeps") {
    val query =
      s"${org} | reachable(manager, report) | where origin in ('bob', 'zed') and depth > 1"
    rows(query) shouldBe Seq("bob|eve|2")
    // The rows are the same when the filter runs after a walk from every node
    explain(query, options) shouldContain ", origin: "
    explain(query, options.withDisabled(Optimization.ReachableSeeds)) shouldNotContain ", origin: "
  }

  test("should end on cycles and list a start that a cycle returns to") {
    rows("""from [[1, 2], [2, 3], [3, 1], [3, 4]] as e(src, dst)
        || reachable(src, dst)
        || where origin = 1""".stripMargin) shouldBe Seq("1|1|3", "1|2|1", "1|3|2", "1|4|3")
  }

  test("should take its columns from an edge mapping") {
    rows("""extend e as edge[long] = {
        |  def edge_src = src
        |  def edge_dst = dst
        |}
        |from [[1, 2], [2, 3]] as e(src, dst)
        |cast as e
        |reachable(max_depth = 1)""".stripMargin) shouldBe Seq("1|2|1", "2|3|1")
  }

end ReachableQueryTest
