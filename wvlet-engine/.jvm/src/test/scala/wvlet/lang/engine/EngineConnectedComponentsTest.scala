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

import wvlet.lang.engine.exec.ConnectedComponentsOpTest
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

import scala.util.Random

/**
  * `connected_components` on the engine returns DuckDB's rows for the generated `WITH RECURSIVE …
  * USING KEY` query, over random graphs with integer and string keys
  */
class EngineConnectedComponentsTest extends UniTest:
  private val conformance = EngineConformance.tpch(OptimizerOptions().withValidatePlans(true))

  override def afterAll: Unit = conformance.close()

  private def query(edges: Seq[ConnectedComponentsOpTest.Edge], key: Int => String): String =
    val rows = edges.map((a, b) =>
      s"[${a.map(key).getOrElse("null")}, ${b.map(key).getOrElse("null")}]"
    )
    s"""from [${rows.mkString(", ")}] as e(src, dst)
       |apply connected_components(src, dst)""".stripMargin

  private def check(query: String): Unit =
    val r = conformance.compareQuery(query)
    if !r.matched then
      fail(r.message)
    if r.message.startsWith("skipped") then
      fail(r.message)

  test("should match DuckDB for integer keys") {
    for seed <- 0 until 8 do
      val rnd = Random(seed)
      val ids = rnd.shuffle((0 until 2000).map(i => i * 7919L - 5000)).toIndexedSeq
      check(query(ConnectedComponentsOpTest.graph(rnd), n => ids(n).toString))
  }

  test("should match DuckDB for string keys") {
    for seed <- 0 until 4 do
      val rnd = Random(seed)
      check(query(ConnectedComponentsOpTest.graph(rnd), n => s"'id-${n * 31 % 2003}'"))
  }

  test("should match DuckDB over a table and before other operators") {
    check("""from nation
        |apply connected_components(n_regionkey, n_nationkey)
        || where node != component
        || agg _.count""".stripMargin)
  }

  test("should match DuckDB over a set operation and a limit") {
    check("""from nation
        || select n_regionkey as src, n_nationkey as dst
        |concat {
        |  from region
        |  | select r_regionkey as src, r_regionkey as dst
        |}
        |apply connected_components(src, dst)""".stripMargin)
    check("""from nation
        || order by n_nationkey
        || limit 10
        |apply connected_components(n_regionkey, n_nationkey)""".stripMargin)
  }

end EngineConnectedComponentsTest
