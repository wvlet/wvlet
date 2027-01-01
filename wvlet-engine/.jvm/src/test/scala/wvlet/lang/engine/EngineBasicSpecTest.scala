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

import scala.util.control.NonFatal

/**
  * Queries in spec/basic on the engine must return the same rows as DuckDB, with every runtime plan
  * checked by the plan validator
  */
class EngineBasicSpecTest extends UniTest:
  import EngineBasicSpecTest.knownGaps

  private val conformance = EngineConformance(
    "spec/basic",
    Nil,
    _ => (),
    OptimizerOptions().withValidatePlans(true)
  )

  override def afterAll: Unit = conformance.close()

  test("list only known gaps that exist") {
    (knownGaps -- conformance.units.map(_.sourceFile.fileName)) shouldBe Set.empty
  }

  for unit <- conformance.units do
    test(unit.sourceFile.fileName) {
      if knownGaps.contains(unit.sourceFile.fileName) then
        val results =
          try
            conformance.run(unit)
          catch
            case NonFatal(e) =>
              debug(e)
              Nil
        if results.nonEmpty && results.forall(_.matched) then
          fail("All queries of this file match now: remove it from knownGaps")
        ignore("Depends on DuckDB-specific catalogs, functions, or types")
      conformance
        .run(unit)
        .foreach { r =>
          debug(s"${r.name}: ${r.message}")
          if !r.matched && !r.skipped then
            fail(s"${r.name}: ${r.message}")
        }
    }

end EngineBasicSpecTest

object EngineBasicSpecTest:
  /**
    * Specs whose results depend on DuckDB itself rather than on query semantics: DuckDB's system
    * catalogs (`system`, `temp`) in SHOW CATALOGS / SHOW SCHEMAS / wv_schemas(), the
    * `duckdb_functions()` and `parquet_metadata()` table functions (the latter reads a file the
    * runner specs write, so it only runs after them), and the `inet` type. This list must only
    * shrink
    */
  val knownGaps: Set[String] = Set(
    "execute.wv",
    "from_table_function.wv",
    "information_schema.wv",
    "save-with-options.wv",
    "show-catalogs.wv",
    "show-schemas.wv"
  )
