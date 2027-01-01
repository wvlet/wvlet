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

import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.connector.ConnectorFactory
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.control.Control

import java.io.ByteArrayOutputStream

/** A script runner with connectors of its own, as a process of the CLI has */
class TestScriptRunner(
    profile: Profile,
    workEnv: WorkEnv,
    factories: Seq[ConnectorFactory] = ConnectorProvider.defaultFactories,
    configure: WvletScriptRunnerConfig => WvletScriptRunnerConfig = identity
) extends AutoCloseable:
  val provider: ConnectorProvider = ConnectorProvider(workEnv, factories = factories)
  val executor: QueryExecutor     = QueryExecutor(provider, profile, workEnv)
  private val threads             = ThreadManager()

  val runner: WvletScriptRunner = WvletScriptRunner(
    workEnv,
    configure(
      WvletScriptRunnerConfig(
        interactive = false,
        profile = profile,
        catalog = None,
        schema = None,
        precompileSourcePaths = false
      )
    ),
    executor,
    threads
  )

  /** The result of a request, or its error thrown */
  def run(request: QueryRequest): QueryResult =
    val result = runner.runStatement(request)(using QueryProgressMonitor.noOp)
    result.getError.foreach(e => throw e)
    result

  /** Runs every statement of the text as a debug run, which also runs its tests */
  def runAll(query: String, language: Option[String] = None): QueryResult = run(
    QueryRequest(
      query = query,
      querySelection = QuerySelection.All,
      isDebugRun = true,
      language = language
    )
  )

  /** The rows of the query as TSV lines, without the header */
  def rows(query: String): Seq[String] =
    run(QueryRequest(query = query)).toTSV.linesIterator.filter(_.nonEmpty).drop(1).toSeq

  /** What `runAll` prints */
  def output(query: String): String =
    val out = ByteArrayOutputStream()
    Console.withOut(out)(runAll(query))
    out.toString

  override def close(): Unit = Control.closeResources(runner, threads, provider)

end TestScriptRunner

object TestScriptRunner:
  /** An in-memory DuckDB as a connector of a profile */
  def duckdb(name: String, properties: Map[String, Any] = Map.empty): ConnectorConfig =
    ConnectorConfig(
      name = name,
      `type` = "duckdb",
      catalog = Some("memory"),
      schema = Some("main"),
      properties = properties
    )
