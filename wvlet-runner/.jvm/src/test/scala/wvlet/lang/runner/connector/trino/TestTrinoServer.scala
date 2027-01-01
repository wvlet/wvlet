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
package wvlet.lang.runner.connector.trino

import io.trino.plugin.memory.MemoryPlugin
import io.trino.server.testing.TestingTrinoServer
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.connector.trino.TrinoConfig
import wvlet.uni.log.LogSupport
import wvlet.uni.log.Logger

import java.util.logging.Level
import scala.jdk.CollectionConverters.*

class TestTrinoServer(properties: Map[String, String] = Map.empty)
    extends AutoCloseable
    with LogSupport:
  private def setLogLevel(loggerName: String, level: Level): Unit =
    val l = java.util.logging.Logger.getLogger(loggerName)
    l.setLevel(level)

  private val trino = Logger
    .rootLogger
    .suppressLogs {
      setLogLevel("io.airlift", Level.WARNING)
      val server = TestingTrinoServer.builder().setProperties(properties.asJava).build()
      setLogLevel("io.trino", Level.WARNING)
      setLogLevel("Bootstrap", Level.WARNING)
      server
    }

  def withMemoryPlugin: TestTrinoServer =
    trino.installPlugin(MemoryPlugin())
    trino.createCatalog("memory", "memory")
    this

  /** A second catalog of the memory plugin */
  def withMemoryCatalog(name: String): TestTrinoServer =
    trino.createCatalog(name, "memory")
    this

  /**
    * Adds the `iceberg` catalog over a file metastore in `metastore`, reading local `file:` paths,
    * with `register_table` and `add_files` enabled
    */
  def withIcebergPlugin(metastore: java.nio.file.Path): TestTrinoServer =
    trino.installPlugin(io.trino.plugin.iceberg.IcebergPlugin())
    trino.createCatalog(
      "iceberg",
      "iceberg",
      Map(
        "iceberg.catalog.type"                     -> "TESTING_FILE_METASTORE",
        "hive.metastore.catalog.dir"               -> s"file://${metastore.toAbsolutePath}",
        "fs.local.enabled"                         -> "true",
        "local.location"                           -> "/",
        "iceberg.register-table-procedure.enabled" -> "true",
        "iceberg.add-files-procedure.enabled"      -> "true"
      ).asJava
    )
    this

  def address: String = trino.getAddress.toString

  /** The settings of a connector to this server in a profile */
  def connectorConfig(
      name: String = "trino",
      catalog: String = "memory",
      schema: String = "main",
      properties: Map[String, Any] = Map.empty
  ): ConnectorConfig = ConnectorConfig(
    name = name,
    `type` = "trino",
    user = Some("test"),
    password = Some(""),
    host = Some(address),
    catalog = Some(catalog),
    schema = Some(schema),
    properties = Map("useSSL" -> false) ++ properties
  )

  /** A profile whose only connector is this server */
  def profile: Profile = Profile(
    name = s"local-trino@${address}",
    connectors = Seq(connectorConfig())
  )

  /** The settings of a [[wvlet.lang.connector.trino.TrinoConnector]] to this server */
  def config(catalog: String = "memory", schema: String = "main"): TrinoConfig = TrinoConfig(
    catalog = catalog,
    schema = schema,
    hostAndPort = address,
    useSSL = false,
    user = Some("test"),
    password = Some("")
  )

  override def close(): Unit =
    for q <- trino.getQueryManager.getQueries.asScala do
      if !q.getState.isDone then
        trino.getQueryManager.cancelQuery(q.getQueryId)
    Logger
      .rootLogger
      .suppressLogs {
        trino.close()
      }

    // io.airlift redirects stdout/stderr to loggers, so we need to clear all handlers
    Logger.init

end TestTrinoServer
