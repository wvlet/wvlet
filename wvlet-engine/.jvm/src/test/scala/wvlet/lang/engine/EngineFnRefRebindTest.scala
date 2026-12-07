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

import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

/**
  * Every row function in the plans of spec/basic, TPC-H, and TPC-DS must be made again from its
  * [[wvlet.lang.engine.expr.FnRef]] into a function that returns DuckDB's rows, as a worker process
  * would make it. Only the kinds in [[EngineFnRefRebindTest.opaqueKinds]] may stay closures
  */
class EngineFnRefRebindTest extends UniTest:
  import EngineFnRefRebindTest.*

  private val rebind = RebindAccelerator()

  private val suites = Seq(
    "basic" -> EngineConformance("spec/basic", Nil, _ => (), accelerator = Some(rebind)),
    "tpch"  ->
      EngineConformance.tpch(OptimizerOptions(), declaredKeys = true, accelerator = Some(rebind)),
    "tpcds" -> EngineConformance.tpcds("spec/tpcds", accelerator = Some(rebind))
  )

  override def afterAll: Unit = suites.foreach(_._2.close())

  for
    (label, c) <- suites
    unit       <- c.units
  do
    val fileName = unit.sourceFile.fileName
    test(s"${label}:${fileName}") {
      if label == "basic" && EngineBasicSpecTest.knownGaps.contains(fileName) then
        ignore("Depends on DuckDB-specific catalogs, functions, or types")
      c.run(unit)
        .foreach { r =>
          if !r.matched then
            fail(s"${r.name}: ${r.message}")
        }
    }

  test("should make every row function again but the known opaque kinds") {
    debug(s"${rebind.reboundCount} row functions made again; opaque: ${rebind.opaqueFunctions}")
    rebind.reboundCount > 0 shouldBe true
    rebind.opaqueFunctions.filterNot(f => opaqueKinds.exists(k => f.startsWith(s"${k}: "))) shouldBe
      Set.empty
  }

end EngineFnRefRebindTest

object EngineFnRefRebindTest:
  /** Kinds of row functions that no registry entry makes yet. This list must only shrink */
  val opaqueKinds: Set[String] = Set("lambda")
