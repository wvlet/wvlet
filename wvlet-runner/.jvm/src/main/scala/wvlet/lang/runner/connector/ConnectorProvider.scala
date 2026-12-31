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
package wvlet.lang.runner.connector

import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.connector.JdbcDriver
import wvlet.lang.connector.Connector
import wvlet.lang.connector.ConnectorFactory
import wvlet.lang.connector.ConnectorFactoryRegistry
import wvlet.lang.connector.DBConnector
import wvlet.lang.engine.catalog.LocationCredentials
import wvlet.lang.engine.runtime.PlanAccelerator
import wvlet.lang.runner.CloseAll
import wvlet.lang.runner.engine.SharedDatabases
import wvlet.lang.runner.engine.WvletEngineConnector
import wvlet.uni.log.LogSupport

import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters.*

/**
  * Resolves [[Connector]] instances from a profile's connector configs through a
  * [[ConnectorFactory]] registry, caching one live connector per distinct [[ConnectorConfig]]. By
  * default the registry holds the factories found on the classpath ([[ConnectorFactoryRegistry]]),
  * so connectors whose JDBC driver wvlet does not bundle (DuckDB, Snowflake) are used when their
  * driver is available.
  *
  * @param installDrivers
  *   install the driver of such a connector on first use (see [[JdbcDriver.ensure]]) instead of
  *   failing with how to install it
  * @param cluster
  *   the cluster that queries of the in-process wvlet engine may run on
  * @param locationCredentials
  *   what the in-process wvlet engine reads the named locations of a server with
  * @param sharedDatabases
  *   the databases that a server shares by name, for [[ConnectorCatalogs.shareDatabases]]
  */
class ConnectorProvider(
    workEnv: WorkEnv,
    factories: Seq[ConnectorFactory] = ConnectorProvider.defaultFactories,
    installDrivers: Boolean = JdbcDriver.autoInstallEnabled,
    cluster: Option[PlanAccelerator] = None,
    locationCredentials: Option[LocationCredentials] = None,
    val sharedDatabases: Option[SharedDatabases] = None
) extends LogSupport
    with AutoCloseable:

  private val factoryMap: Map[String, ConnectorFactory] =
    factories.map(f => f.connectorType -> f).toMap

  // Keyed by ConnectorConfig value equality: precise (unlike whole-Profile keys, which fork a
  // connector on any unrelated profile edit) and sound (unlike name keys — differently configured
  // connectors may share a name across ad-hoc profiles).
  private val connectorCache = ConcurrentHashMap[ConnectorConfig, Connector]()

  override def close(): Unit = CloseAll(connectorCache.values().asScala.toSeq*)

  // computeIfAbsent (not the Scala wrapper's getOrElseUpdate) so a race on first use cannot
  // create two live connectors and silently leak the losing one
  /** Whether configs of this type create SQL engines, decided without instantiating one */
  def isEngineType(connectorType: String): Boolean = factoryMap
    .get(connectorType.toLowerCase)
    .forall(_.isEngine)

  def getConnector(config: ConnectorConfig): Connector = connectorCache.computeIfAbsent(
    config,
    c =>
      val connector = createConnector(c)
      connector match
        case w: WvletEngineConnector =>
          cluster.foreach(w.session.useCluster)
          locationCredentials.foreach(w.session.useLocationCredentials)
        case _ =>
      connector
  )

  /** The in-process engines that were used so far */
  def openEngines: List[WvletEngineConnector] = ConnectorProvider.enginesOf(connectorCache)

  /**
    * The connectors of this provider for one client of a server. What `use` changes in a session of
    * the in-process engine holds for that client alone, and so do the `credentials` that it reads
    * named locations with. Closing it closes no connector
    */
  def forClient(credentials: Option[LocationCredentials] = None): ConnectorProvider =
    ConnectorProvider.OfClient(this, workEnv, credentials)

  /**
    * Whether this provider can create connectors of the type, directly or (for a type that is not
    * an optional module) through the generic DuckDB fallback
    */
  def isAvailable(connectorType: String): Boolean =
    val tpe = connectorType.toLowerCase
    factoryMap.contains(tpe) ||
    (!ConnectorFactoryRegistry.isOptional(tpe) && factoryMap.contains("generic"))

  private def createConnector(config: ConnectorConfig): Connector =
    val tpe = config.`type`.toLowerCase
    factoryMap.get(tpe) match
      case Some(factory) =>
        factory.create(config, workEnv)
      case None if ConnectorFactoryRegistry.isOptional(tpe) =>
        // A known connector whose driver is missing: install it, or tell how to, rather than
        // silently running on another engine
        if !installDrivers then
          throw ConnectorFactoryRegistry.notInstalled(tpe, config.name)
        ConnectorFactoryRegistry
          .installFactories(tpe, config.name)
          .find(_.connectorType == tpe)
          .getOrElse(throw ConnectorFactoryRegistry.notInstalled(tpe, config.name))
          .create(config, workEnv)
      case None =>
        factoryMap.get("generic") match
          case Some(generic) =>
            // Preserve the compile-only fallback for engines without a runtime connector
            // (-t hive etc.)
            warn(
              s"Connector for type '${config
                  .`type`}' is not available. Using the generic DuckDB fallback"
            )
            generic.create(config.copy(`type` = "generic"), workEnv)
          case None =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"No connector for type '${config.`type`}' (for '${config
                    .name}'). Available: ${factoryMap.keys.toSeq.sorted.mkString(", ")}"
              )
    end match

  end createConnector

  /** Resolve the profile's default engine as a SQL engine connector */
  def getConnector(profile: Profile): DBConnector = getDBConnector(profile.defaultEngine)

  /** Resolve a connector config as a SQL engine connector */
  def getDBConnector(config: ConnectorConfig): DBConnector =
    getConnector(config) match
      case db: DBConnector =>
        db
      case other =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Connector '${other.name}' (${other.connectorType}) is not a SQL engine")

  def getConnector(dbType: DBType, profileName: Option[String]): DBConnector =
    val profile = profileName
      .flatMap(Profile.getProfile)
      .getOrElse(Profile.defaultProfileFor(dbType))
    getConnector(profile)

end ConnectorProvider

object ConnectorProvider:
  /** The connector factories registered on the classpath through `META-INF/services` */
  def defaultFactories: Seq[ConnectorFactory] = ConnectorFactoryRegistry.factories

  private def enginesOf(
      connectors: ConcurrentHashMap[ConnectorConfig, ? <: Connector]
  ): List[WvletEngineConnector] =
    connectors
      .values()
      .asScala
      .collect { case w: WvletEngineConnector =>
        w
      }
      .toList

  private class OfClient(
      shared: ConnectorProvider,
      workEnv: WorkEnv,
      credentials: Option[LocationCredentials]
  ) extends ConnectorProvider(workEnv, sharedDatabases = shared.sharedDatabases):
    private val sessions = ConcurrentHashMap[ConnectorConfig, WvletEngineConnector]()

    override def getConnector(config: ConnectorConfig): Connector =
      shared.getConnector(config) match
        case w: WvletEngineConnector =>
          sessions.computeIfAbsent(
            config,
            c =>
              val session = w.session.forClient()
              credentials.foreach(session.useLocationCredentials)
              WvletEngineConnector(c, session)
          )
        case other =>
          other

    override def openEngines: List[WvletEngineConnector] = enginesOf(sessions)

    override def isEngineType(connectorType: String): Boolean = shared.isEngineType(connectorType)

    override def isAvailable(connectorType: String): Boolean = shared.isAvailable(connectorType)

    override def forClient(credentials: Option[LocationCredentials]): ConnectorProvider = shared
      .forClient(credentials)

    override def close(): Unit = sessions.values().forEach(_.session.endClient())

  end OfClient

end ConnectorProvider
