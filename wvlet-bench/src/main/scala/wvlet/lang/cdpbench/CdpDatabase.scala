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
package wvlet.lang.cdpbench

import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.connector.Connector
import wvlet.lang.runner.QueryExecutor
import wvlet.lang.runner.QueryExecutorConfig
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.log.LogLevel

import java.nio.file.Files
import java.nio.file.Path

/**
  * A session of the runner on the Wvlet engine for a benchmark: its profile `name` has one
  * connector, whose tables are in `warehouse`, and its records are in `workDir`
  */
private[cdpbench] class CdpDatabase(name: String, workDir: Path, warehouse: Path)
    extends AutoCloseable:

  // A work folder of its own keeps the flow-run records out of ~/.cache/wvlet, and lets them be
  // read back per step. WorkEnv puts its target folder next to a folder's .wv files
  Files.createDirectories(workDir)
  Files.writeString(workDir.resolve("bench.wv"), s"-- work folder of ${name}\n")

  val workEnv: WorkEnv = WorkEnv(path = workDir.toString, logLevel = LogLevel.WARN)

  private val profile = Profile(
    name = name,
    connectors = Seq(
      ConnectorConfig(
        name = "wvlet",
        `type` = "wvlet",
        properties = Map("warehouse" -> warehouse.toString)
      )
    )
  )

  private val engine   = profile.defaultEngine
  private val provider = ConnectorProvider(workEnv)
  // Readers compare whole tables, so the last query returns every row, not a preview
  val executor: QueryExecutor = QueryExecutor(
    provider,
    profile,
    workEnv,
    QueryExecutorConfig().withFinalQueryAllRows(true)
  )

  lazy val connector: Connector = executor.getConnector(engine)
  private lazy val catalog      = ConnectorCatalogs.catalogOf(
    connector,
    engine,
    WvletEngineSession.defaultCatalogName(engine).getOrElse("memory"),
    "main"
  )

  // A compiler per statement: a compiler's global context keeps every unit it compiled, so one
  // compiler for a whole run grows until the heap runs out
  def newCompiler: Compiler =
    val c = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = workEnv, dbType = engine.dbType)
    )
    c.setDefaultCatalog(catalog)
    c

  override def close(): Unit =
    executor.close()
    provider.close()

end CdpDatabase
