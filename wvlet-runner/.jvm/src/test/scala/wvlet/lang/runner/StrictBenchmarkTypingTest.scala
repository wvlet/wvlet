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
package wvlet.lang.runner

import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.test.UniTest

/** The TPC-H and TPC-DS queries type-check under `--strict`, date arithmetic included */
class StrictBenchmarkTypingTest extends UniTest:

  private def check(specPath: String, profile: Profile): Unit =
    val workEnv  = WorkEnv(path = specPath, logLevel = logger.getLogLevel)
    val provider = ConnectorProvider(workEnv)
    val executor = QueryExecutor(provider, profile, workEnv)
    try
      val engine   = profile.defaultEngine
      val compiler = Compiler(
        CompilerOptions(sourceFolders = List(specPath), workEnv = workEnv, dbType = engine.dbType)
          .withFailOnTypeErrors(true)
      )
      compiler.setDefaultCatalog(
        ConnectorCatalogs.catalogOf(
          executor.getConnector(engine),
          engine,
          WvletEngineSession.defaultCatalogName(engine).getOrElse("memory"),
          "main"
        )
      )
      val failures = compiler
        .localCompilationUnits
        .flatMap { unit =>
          try
            compiler.compileSingleUnit(unit)
            None
          catch
            case e: Exception =>
              Some(s"${unit.sourceFile.fileName}: ${e.getMessage}")
        }
      failures shouldBe Nil
    finally
      executor.close()
      provider.close()

  end check

  test("type-check the TPC-H queries") {
    check("spec/tpch", Profile.defaultDuckDBProfile.withProperty("prepareTPCH", true))
  }

  test("type-check the TPC-DS queries") {
    check("spec/tpcds", Profile.defaultDuckDBProfile.withProperty("prepareTPCDS", true))
  }

end StrictBenchmarkTypingTest
