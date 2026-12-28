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
package wvlet.lang.engine.dispatch

import wvlet.lang.api.v1.query.TemplateScope
import wvlet.lang.api.v1.query.PlanFeatures
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.distributed.InputSize
import wvlet.uni.test.UniTest

/** The numbers of a plan that the engine tells */
class PlanFeaturesTest extends UniTest:
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = List("spec/tpch"), workEnv = WorkEnv("spec/tpch"))
  )

  private val engine =
    val e = WvletEngine(baseDir = "spec/tpch")
    Seq("customer", "orders", "lineitem").foreach(t =>
      e.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet")
    )
    e

  private def featuresOf(query: String, sizeOf: InputSize => InputSize = identity): PlanFeatures =
    val unit = compiler.localCompilationUnits.find(_.sourceFile.fileName == query).get
    val ctx  = compiler.compileSingleUnit(unit).context
    val q    = GenSQL.expand(EngineTPCHBench.queryOf(unit).get, ctx)
    val plan = engine.runtimePlan(q)(using ctx)
    val f    = QueryTemplates.of(q, TemplateScope("alice", "default"))._2
    QueryTemplates.withInput(f, plan, sizeOf(InputSize.of(plan)))

  private def rowsOf(tables: String*): Long =
    tables.map(t => engine.catalog.find(t).get.estimatedRows.get).sum

  test("should add the input of the tables that a query reads") {
    val f = featuresOf("q3.wv")
    f.copy(inputBytes = None) shouldBe
      PlanFeatures(
        scans = 3,
        joins = 2,
        aggregates = 1,
        sorts = 1,
        inputRows = Some(rowsOf("customer", "orders", "lineitem"))
      )
    f.inputBytes.exists(_ > 0) shouldBe true
    // q6 reads four columns of one table
    val one = featuresOf("q6.wv")
    one.inputRows shouldBe Some(rowsOf("lineitem"))
    one.inputBytes.exists(b => b > 0 && f.inputBytes.exists(_ > b)) shouldBe true
  }

  test("should not tell the bytes when a table doesn't") {
    featuresOf("q3.wv", _.copy(unknown = 1)).inputBytes shouldBe None
  }

end PlanFeaturesTest
