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
package wvlet.lang.connector.hive

import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.connector.Connector
import wvlet.lang.connector.ConnectorFactory

object HiveConnectorFactory extends ConnectorFactory:
  override def connectorType: String = "hive"

  override def create(config: ConnectorConfig, workEnv: WorkEnv): Connector = HiveConnector(
    configOf(config),
    workEnv
  ).withName(config.name)

  private[hive] def configOf(config: ConnectorConfig): HiveConfig =
    val host = config
      .host
      .getOrElse(
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Hive connector '${config.name}' requires 'host' (HiveServer2's address)")
      )
    def settings(key: String): Map[String, String] =
      config.properties.get(key) match
        case None =>
          Map.empty
        case Some(m: Map[?, ?]) =>
          m.map((k, v) => k.toString -> v.toString)
        case Some(_) =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"'${key}' of Hive connector '${config.name}' must be an object")
    val (name, port) =
      host.split(":", 2) match
        case Array(h, p) =>
          h ->
            p.toIntOption
              .getOrElse(
                throw StatusCode
                  .INVALID_ARGUMENT
                  .newException(s"Invalid port of Hive connector '${config.name}': ${p}")
              )
        case _ =>
          host -> config.port.getOrElse(HiveConfig.DefaultPort)
    HiveConfig(
      host = name,
      port = port,
      catalog = config.catalog.getOrElse(config.name),
      schema = config.connectionSchema,
      user = config.user,
      password = config.password,
      driverOptions = settings("jdbc"),
      session = settings("session")
    )

  end configOf

end HiveConnectorFactory
