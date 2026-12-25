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
package wvlet.lang.runner.engine

import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.connector.Connector
import wvlet.lang.connector.ConnectorFactory
import wvlet.lang.connector.ConnectorFactoryProvider

/** Registers the in-process wvlet engine connector, and the catalogs whose tables it reads */
class WvletEngineConnectorFactories extends ConnectorFactoryProvider:
  override def factories: Seq[ConnectorFactory] =
    WvletEngineConnectorFactory +:
      ConnectorConfig.hostedCatalogTypes.toSeq.map(HostedCatalogConnectorFactory(_))

/**
  * A hosted catalog of the profile as a connector. It has no capability of its own: the in-process
  * wvlet engine of the profile reads its tables
  */
class HostedCatalogConnector(config: ConnectorConfig) extends Connector:
  override def name: String          = config.name
  override def connectorType: String = config.`type`.toLowerCase
  override def close(): Unit         = ()

class HostedCatalogConnectorFactory(override val connectorType: String) extends ConnectorFactory:
  override def isEngine: Boolean                                            = false
  override def create(config: ConnectorConfig, workEnv: WorkEnv): Connector =
    HostedCatalogConnector(config)
