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

/** `connected_components(src, dst)` compiled and run on the engine (JVM, Scala.js, and Native) */
class ConnectedComponentsQueryTest extends UniTest:
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
  )

  private val options = OptimizerOptions().withValidatePlans(true)

  private def run(query: String, engine: WvletEngine): (Seq[String], Seq[String]) =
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
    val q    = find(unit.executionPlan).getOrElse(fail(s"No query: ${unit.executionPlan}"))
    val res  = engine.execute(GenSQL.expand(q, summon[Context]))
    val rows =
      res
        .batches
        .flatMap(b => (0 until b.size).map(i => b.columns.map(_.get(i)).mkString("|")))
        .toSeq
        .sorted
    (res.schema.names, rows)

  /** The rows with union-find, checked to equal those of min-label propagation */
  private def rows(query: String): Seq[String] =
    val (names, on) = run(query, WvletEngine(optimizer = options))
    val (_, off)    = run(
      query,
      WvletEngine(optimizer = options.withDisabled(Optimization.UnionFindComponents))
    )
    names shouldBe Seq("node", "component")
    off shouldBe on
    on

  test("should label each node with the smallest node of its component") {
    rows(
      """from [[1, 2], [3, 2], [5, 4], [4, 6], [7, 7], [null, 8], [9, null], [3, 10]] as e(src, dst)
        || connected_components(src, dst)""".stripMargin
    ) shouldBe Seq("10|1", "1|1", "2|1", "3|1", "4|4", "5|4", "6|4", "7|7")
  }

  test("should label string nodes by string order") {
    rows("""from [['b', 'c'], ['d', 'c'], ['x', 'y'], ['solo', 'solo']] as e(src, dst)
        || connected_components(src, dst)""".stripMargin) shouldBe
      Seq("b|b", "c|b", "d|b", "solo|solo", "x|x", "y|x")
  }

  test("should compose with the operators before and after it") {
    rows("""from [[1, 2, 'keep'], [2, 3, 'drop'], [3, 4, 'keep']] as e(src, dst, kind)
        || where kind = 'keep'
        || connected_components(src, dst)
        || where node != component
        || select node, component""".stripMargin) shouldBe Seq("2|1", "4|3")
  }

  test("should reject endpoints of two types") {
    val e = intercept[WvletLangException] {
      run(
        """from [[1, 'a']] as e(src, dst)
          || connected_components(src, dst)""".stripMargin,
        WvletEngine(optimizer = options)
      )
    }
    e.statusCode shouldBe StatusCode.TYPE_ERROR
  }

  test("should reject a call without two columns") {
    val e = intercept[WvletLangException] {
      run("from [[1, 2]] as e(src, dst) | connected_components(src)", WvletEngine())
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

end ConnectedComponentsQueryTest
