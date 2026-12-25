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

/** `apply nearest(column, query, k)` compiled and run on the engine (JVM, Scala.js, and Native) */
class NearestQueryTest extends UniTest:
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
  )

  private val options = OptimizerOptions().withValidatePlans(true)

  private def compile(query: String): (Relation, Context) =
    val unit = CompilationUnit.fromWvletString(query)
    val r    = compiler.compileSingleUnit(unit)
    r.reportAllErrors
    def find(e: ExecutionPlan): Option[Relation] =
      e match
        case ExecuteQuery(q: Relation) =>
          Some(q)
        case ExecuteTasks(ts) =>
          ts.flatMap(find).headOption
        case _ =>
          None
    val q = find(unit.executionPlan).getOrElse(fail(s"No query: ${unit.executionPlan}"))
    (GenSQL.expand(q, r.context), r.context)

  private def run(query: String, options: OptimizerOptions = options): Seq[Seq[Any]] =
    val (q, ctx)  = compile(query)
    given Context = ctx
    WvletEngine(optimizer = options)
      .execute(q)
      .batches
      .flatMap(b => (0 until b.size).map(i => b.columns.map(_.get(i)).toSeq))
      .toSeq

  /** The rows, checked to be the same without the parallel search */
  private def rows(query: String): Seq[Seq[Any]] =
    val on = run(query)
    run(query, options.withDisabled(Optimization.ParallelNearest)) shouldBe on
    on

  private val docs =
    """from [
      |  [1, 'a', [1.0, 0.0]],
      |  [2, 'b', [0.0, 2.0]],
      |  [3, 'a', null],
      |  [4, 'b', [3.0, 0.0]],
      |  [5, 'a', [-1.0, 0.0]],
      |  [6, 'a', [0.0, 0.0]]
      |] as docs(id, tenant, v)
      |""".stripMargin

  test("should return the nearest rows with their distance, ties in input order") {
    // A zero vector has no angle: its distance is NaN, after all others
    rows(s"${docs}apply nearest(v, [2.0, 0.0], 3)\nselect id, distance") shouldBe
      Seq(Seq(1, 0.0), Seq(4, 0.0), Seq(2, 1.0))
    rows(s"${docs}apply nearest(v, [2.0, 0.0], 100)\nselect id") shouldBe
      Seq(1, 4, 2, 5, 6).map(Seq(_))
  }

  test("should measure by the metric") {
    rows(
      s"${docs}apply nearest(v, [2.0, 0.0], 2, metric = 'euclidean')\nselect id, distance"
    ) shouldBe Seq(Seq(1, 1.0), Seq(4, 1.0))
    rows(
      s"${docs}apply nearest(v, [2.0, 0.0], 2, metric = 'inner_product')\nselect id, distance"
    ) shouldBe Seq(Seq(4, -6.0), Seq(1, -2.0))
  }

  test("should search the rows that a filter before it keeps") {
    rows(s"${docs}where tenant = 'b'\napply nearest(v, [2.0, 0.0], 2)\nselect id") shouldBe
      Seq(Seq(4), Seq(2))
    // A filter after it only drops rows from the result
    rows(s"${docs}apply nearest(v, [2.0, 0.0], 2)\nwhere tenant = 'b'\nselect id") shouldBe
      Seq(Seq(4))
  }

  test("should take constants, and find nothing for NULL") {
    rows(
      s"model near(q: array, n: int) = {\n${docs}apply nearest(v, q, n)\n}\nfrom near([0.0, 1.0], 1)\nselect id"
    ) shouldBe Seq(Seq(2))
    rows(s"${docs}apply nearest(v, null, 2)\nselect id") shouldBe Nil
    rows(s"${docs}where id = 3\napply nearest(v, [1.0, 0.0], 2)\nselect id") shouldBe Nil
    intercept[WvletLangException] {
      run(s"${docs}apply nearest(v, v, 2)")
    }.getMessage shouldContain "constant"
  }

  test("should take the query vector from a subquery") {
    val table                                 = s"model d = {\n${docs}}\n"
    def near(sub: String, args: String = "2") =
      s"${table}from d\napply nearest(v, (${sub}), ${args})\nselect id, distance"
    rows(near("from d where id = 2 select v")) shouldBe
      rows(s"${docs}apply nearest(v, [0.0, 2.0], 2)\nselect id, distance")
    rows(near("from d where id = 2 select v", "3, metric = 'euclidean'")) shouldBe
      rows(s"${docs}apply nearest(v, [0.0, 2.0], 3, metric = 'euclidean')\nselect id, distance")
    rows(near("(from d where id = 2 select v)::array[double]")).head shouldBe Seq(2, 0.0)
    // Rows like those of a document, from its id
    rows(s"""${table}model similar(doc: int, n: int) = {
         |  from d where id != doc
         |  apply nearest(v, (from d where id = doc select v), n)
         |}
         |from similar(1, 1) select id""".stripMargin) shouldBe Seq(Seq(4))
    // Another search may tell the vector
    rows(near("from d apply nearest(v, [0.0, 1.0], 1) select v")).head shouldBe Seq(2, 0.0)
  }

  test("should run the subquery of the query vector once") {
    val found =
      run("""from [[1, [1.0, 0.0]], [2, [0.0, 1.0]], [3, [1.0, 1.0]]] as d(id, v)
        |apply nearest(v, (from [[1]] as r(x) select [random(), random()] as q), 3, metric = 'inner_product')
        |select id, distance""".stripMargin).map(r => r(0) -> r(1).asInstanceOf[Double]).toMap
    // The distances are -x, -y, and -(x + y) of one query vector
    (math.abs(found(1) + found(2) - found(3)) < 1e-9) shouldBe true
  }

  test("should fail when the subquery doesn't return one vector") {
    def failure(sub: String): String =
      intercept[WvletLangException] {
        run(s"model d = {\n${docs}}\nfrom d\napply nearest(v, (${sub}), 2)")
      }.getMessage
    val oneVector = "The subquery of nearest must return one vector"
    failure("from d where id = 9 select v") shouldContain oneVector
    failure("from d where id = 3 select v") shouldContain oneVector
    failure("(from d where id = 9 select v)::array[double]") shouldContain oneVector
    failure("from d select v") shouldContain "more than one row"
    failure("from d where id = 1") shouldContain "returns 3 columns, where one is expected"
    failure("from d where id = 1 select tenant") shouldContain
      "The query vector of nearest must be an array of numbers, not string"
    failure("from d where id = 1 select [1.0] as q") shouldContain "same dimensions"
  }

  test("should fail for vectors of other dimensions") {
    intercept[WvletLangException] {
      run(s"${docs}apply nearest(v, [1.0, 0.0, 0.0], 2)")
    }.getMessage shouldContain "same dimensions, but got 2 and 3"
  }

end NearestQueryTest
