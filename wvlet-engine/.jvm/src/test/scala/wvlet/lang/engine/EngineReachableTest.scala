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

import wvlet.lang.engine.exec.ReachableOpTest
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

import scala.util.Random

/**
  * `reachable` on the engine returns DuckDB's rows for the generated `WITH RECURSIVE … USING KEY`
  * query, over random directed graphs with integer and string keys
  */
class EngineReachableTest extends UniTest:
  private val conformance = EngineConformance.tpch(OptimizerOptions().withValidatePlans(true))

  override def afterAll: Unit = conformance.close()

  private def query(edges: Seq[ReachableOpTest.Edge], key: Int => String, rest: String): String =
    // Edges with a NULL endpoint last, so the first row gives both columns their type
    val rows = edges
      .sortBy((a, b) => a.isEmpty || b.isEmpty)
      .map((a, b) => s"[${a.map(key).getOrElse("null")}, ${b.map(key).getOrElse("null")}]")
    s"""from [${rows.mkString(", ")}] as e(src, dst)
       |apply ${rest}""".stripMargin

  private def check(query: String): Unit =
    val r = conformance.compareQuery(query)
    if !r.matched then
      fail(r.message)
    if r.message.startsWith("skipped") then
      fail(r.message)

  test("should match DuckDB for integer keys") {
    for seed <- 0 until 6 do
      val rnd = Random(seed)
      val ids = rnd.shuffle((0 until 2000).map(i => i * 7919L - 5000)).toIndexedSeq
      check(query(ReachableOpTest.graph(rnd), n => ids(n).toString, "reachable(src, dst)"))
  }

  test("should match DuckDB for string keys, a depth limit, and a filter on origin") {
    for seed <- 0 until 4 do
      val rnd = Random(seed)
      val g   = ReachableOpTest.graph(rnd)
      check(query(g, n => s"'id-${n * 31 % 2003}'", "reachable(src, dst, max_depth = 3)"))
      check(
        query(
          g,
          n => s"'id-${n * 31 % 2003}'",
          "reachable(src, dst) | where origin < 'id-5' and depth >= 2"
        )
      )
  }

  test("should match DuckDB over a table and before other operators") {
    check("""from nation
        |apply reachable(n_regionkey, n_nationkey)
        || agg _.count""".stripMargin)
  }

end EngineReachableTest
