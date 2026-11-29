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
import wvlet.uni.test.UniTest

class EngineHeadTest extends UniTest:
  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def head(q: String, keep: Int, countUpTo: Option[Long]): EngineResult =
    val unit           = CompilationUnit.fromWvletString(q)
    val r              = compiler.compileSingleUnit(unit)
    given ctx: Context = r.context
    WvletEngine().executeHead(
      EngineTPCHBench.queryOf(unit).getOrElse(fail("No query")),
      keep,
      countUpTo
    )

  // 15000 rows
  private val orders = "from tpch.tiny.orders"

  test("should keep the first rows and count all of them") {
    val r = head(orders, 40, None)
    r.rows.size shouldBe 40
    (r.rowCount, r.numRows, r.hasMoreRows) shouldBe (15000L, 15000, false)
    val all = head(orders, 20000, None)
    r.rows.toSeq shouldBe all.rows.take(40).toSeq
    all.rows.size shouldBe 15000
  }

  test("should stop counting at the cap") {
    val r = head(orders, 40, Some(10000L))
    r.rows.size shouldBe 40
    (r.rowCount, r.hasMoreRows) shouldBe (10000L, true)
  }

  test("should be exact at the cap and below it") {
    for n <- Seq(0, 1, 39, 40, 41, 9999, 10000) do
      val r = head(s"${orders} limit ${n}", 40, Some(10000L))
      (r.rowCount, r.hasMoreRows, r.rows.size) shouldBe (n.toLong, false, math.min(n, 40))
    head(s"${orders} limit 10001", 40, Some(10000L)).hasMoreRows shouldBe true
  }

  test("should raise the cap to the rows kept") {
    val r = head(orders, 12000, Some(100L))
    (r.rows.size, r.rowCount, r.hasMoreRows) shouldBe (12000, 12000L, true)
    val all = head(orders, 15000, Some(100L))
    (all.rows.size, all.rowCount, all.hasMoreRows) shouldBe (15000, 15000L, false)
  }

  test("should count without keeping rows") {
    val r = head(orders, 0, None)
    (r.rows.size, r.rowCount) shouldBe (0, 15000L)
  }

  test("should stop a large query early") {
    val start = System.nanoTime()
    val r     = head("from tpch.sf100.lineitem", 40, Some(10000L))
    (r.rows.size, r.hasMoreRows) shouldBe (40, true)
    // Generating all 600M rows takes minutes
    ((System.nanoTime() - start) < 60000000000L) shouldBe true
  }

end EngineHeadTest
