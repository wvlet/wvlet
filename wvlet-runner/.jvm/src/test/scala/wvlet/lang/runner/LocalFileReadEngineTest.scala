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

import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.InMemoryCatalog
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.model.DataType
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.test.UniTest

import java.nio.file.Files

/**
  * A query reading only local files runs on the in-process wvlet engine when the active engine
  * can't read local files (here a Trino connector that is never contacted)
  */
class LocalFileReadEngineTest extends UniTest:

  private val workEnv = WorkEnv()
  // Port 1 never answers: the test fails if the query is sent to Trino
  private val trino = ConnectorConfig(
    name = "trino",
    `type` = "trino",
    default = true,
    host = Some("localhost"),
    port = Some(1)
  )

  // Without the DuckDB factories, a read that falls back to DuckDB fails instead of passing
  private val provider = ConnectorProvider(
    workEnv,
    ConnectorProvider
      .defaultFactories
      .filterNot(f => f.connectorType == "duckdb" || f.connectorType == "generic")
  )

  private val executor = QueryExecutor(provider, Profile("remote", Seq(trino)), workEnv)
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = List("."), workEnv = workEnv, dbType = DBType.Trino)
  )

  override def afterAll: Unit =
    executor.close()
    provider.close()

  test("run a local file read on the wvlet engine for a Trino profile") {
    val unit = CompilationUnit.fromWvletString("from 'spec/tpch/data/region.parquet' select r_name")
    val result = executor.executeSingle(
      unit,
      compiler.compileSingleUnit(unit).context.withDebugRun(true)
    )
    val tsv = result.toTSV
    tsv shouldContain "ASIA"
    tsv shouldContain "EUROPE"
  }

  private def run(wv: String): QueryResult =
    val unit = CompilationUnit.fromWvletString(wv)
    executor.executeSingle(unit, compiler.compileSingleUnit(unit).context.withDebugRun(true))

  test("save rows of a local file to another one for a Trino profile") {
    val out = Files.createTempDirectory("wv-local-save").resolve("names.csv")
    run(s"from 'spec/tpch/data/region.parquet' select r_name save to '${out}'").hasError shouldBe
      false
    val csv = Files.readString(out)
    csv shouldContain "ASIA"
    csv shouldContain "EUROPE"
  }

  test("not look for a warehouse table on the wvlet engine when a save also reads a local file") {
    val catalog = InMemoryCatalog("memory", Nil, DBType.Trino)
    catalog.createSchema(
      Catalog.TableSchema(Some("memory"), "main"),
      Catalog.CreateMode.CREATE_IF_NOT_EXISTS
    )
    catalog.createTable(
      Catalog.TableDef(
        Catalog.TableName(Some("memory"), Some("main"), "warehouse_regions"),
        Seq(Catalog.TableColumn("r_name", DataType.StringType))
      ),
      Catalog.CreateMode.CREATE_IF_NOT_EXISTS
    )
    compiler.setDefaultCatalog(catalog)
    compiler.setDefaultSchema("main")
    val out = Files.createTempDirectory("wv-local-save").resolve("names.csv")
    val e   = intercept[Exception] {
      run(s"""from 'spec/tpch/data/region.parquet' as f
          |join warehouse_regions as w on f.r_name = w.r_name
          |select f.r_name
          |save to '${out}'""".stripMargin)
    }
    // Sent to Trino, which has the table
    e.getMessage shouldContain "localhost:1"
  }

  test("expect the error of a local file read in a test") {
    val result = run("""from 'spec/tpch/data/region.parquet' select r_name::int as n
        |test _.error should contain 'AFRICA'""".stripMargin)
    result.getError shouldBe None
  }

end LocalFileReadEngineTest
