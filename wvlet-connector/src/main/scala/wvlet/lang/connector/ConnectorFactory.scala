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
package wvlet.lang.connector

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.connector.JdbcDriver
import wvlet.lang.connector.duckdb.DuckDBConnectorFactories
import wvlet.lang.connector.hive.HiveConnectorFactories
import wvlet.lang.connector.snowflake.SnowflakeConnectorFactories
import wvlet.uni.log.LogSupport

import java.util.ServiceConfigurationError
import java.util.ServiceLoader
import scala.jdk.CollectionConverters.*

/**
  * Creates a [[Connector]] from a profile's [[ConnectorConfig]]. Each connector module lists its
  * factories through a [[ConnectorFactoryProvider]] registered in `META-INF/services`. Connectors
  * whose JDBC driver wvlet does not bundle (DuckDB, Snowflake, Hive) register only when their
  * [[JdbcDriver]] is on the classpath or installed.
  */
trait ConnectorFactory:
  /** The `type` value in the connector config this factory handles, e.g. "duckdb" */
  def connectorType: String

  /**
    * Whether the created connectors are SQL engines. Lets callers classify connectors from their
    * config type without instantiating them (which may open a connection)
    */
  def isEngine: Boolean = true

  def create(config: ConnectorConfig, workEnv: WorkEnv): Connector

/**
  * ServiceLoader entry point of a connector module. Factories are Scala objects, which
  * ServiceLoader cannot instantiate, so each module registers a provider class (named in
  * `META-INF/services/wvlet.lang.connector.ConnectorFactoryProvider`) that returns them.
  */
trait ConnectorFactoryProvider:
  def factories: Seq[ConnectorFactory]

/** Connector factories discovered on the classpath, and install hints for missing ones */
object ConnectorFactoryRegistry extends LogSupport:

  /**
    * Connector types that need a JDBC driver wvlet does not bundle. Used to tell users how to
    * install a connector whose driver is missing.
    */
  val optionalConnectorDrivers: Map[String, JdbcDriver] = Map(
    "duckdb"    -> JdbcDriver.duckdb,
    "generic"   -> JdbcDriver.duckdb,
    "snowflake" -> JdbcDriver.snowflake,
    "hive"      -> JdbcDriver.hive
  )

  /** All factories registered on the classpath, discovered once */
  lazy val factories: Seq[ConnectorFactory] = discover()

  private def discover(): Seq[ConnectorFactory] =
    // Merge the providers visible to the context class loader (sbt test layers, embedding apps)
    // and to the loader of this class, as either may see a module the other does not
    val loaders =
      Seq(
        Option(Thread.currentThread().getContextClassLoader),
        Option(classOf[ConnectorFactoryProvider].getClassLoader)
      ).flatten.distinct
    val factories = loaders.flatMap(loadProviders).flatMap(_.factories)
    // Keep the first factory per type for a stable registry when a module appears twice
    factories.foldLeft(List.empty[ConnectorFactory]) { (acc, f) =>
      if acc.exists(_.connectorType == f.connectorType) then
        acc
      else
        acc :+ f
    }

  // Load providers one at a time, so a broken module jar (e.g. a mismatched version copied into
  // lib/) drops only its own connectors instead of the whole registry
  private def loadProviders(cl: ClassLoader): List[ConnectorFactoryProvider] =
    val it        = ServiceLoader.load(classOf[ConnectorFactoryProvider], cl).iterator()
    val providers = List.newBuilder[ConnectorFactoryProvider]
    var hasNext   = true
    while hasNext do
      try
        hasNext = it.hasNext
        if hasNext then
          providers += it.next()
      catch
        case e: ServiceConfigurationError =>
          warn(s"Skipping a connector module that failed to load: ${e.getMessage}")
    providers.result()

  /** Whether the connector type needs a JDBC driver that wvlet does not bundle */
  def isOptional(connectorType: String): Boolean = optionalConnectorDrivers.contains(
    connectorType.toLowerCase
  )

  private def driverOf(connectorType: String): JdbcDriver = optionalConnectorDrivers.getOrElse(
    connectorType.toLowerCase,
    throw IllegalArgumentException(s"${connectorType} does not need an optional JDBC driver")
  )

  private def describe(connectorType: String, connectorName: String): String =
    s"The ${connectorType.toLowerCase} connector (for '${connectorName}')"

  /**
    * Error for an optional connector type (see [[optionalConnectorDrivers]]) whose driver is not
    * installed, telling how to install it
    */
  def notInstalled(connectorType: String, connectorName: String): WvletLangException = driverOf(
    connectorType
  ).notInstalled(describe(connectorType, connectorName))

  /**
    * Install the driver of an optional connector type if it is missing (see [[JdbcDriver.ensure]]),
    * and return the factories that the driver enables
    */
  def installFactories(connectorType: String, connectorName: String): Seq[ConnectorFactory] =
    val driver = driverOf(connectorType)
    JdbcDriver.ensure(driver, describe(connectorType, connectorName))
    if driver == JdbcDriver.duckdb then
      DuckDBConnectorFactories.all
    else if driver == JdbcDriver.hive then
      HiveConnectorFactories.all
    else
      SnowflakeConnectorFactories.all

end ConnectorFactoryRegistry
