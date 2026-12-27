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
package wvlet.lang.connector.trino

import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.analyzer.trino.TrinoConfig as TrinoXPConfig
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.connector.Connector
import wvlet.lang.connector.ConnectorFactory

object TrinoConnectorFactory extends ConnectorFactory:
  override def connectorType: String = "trino"

  override def create(config: ConnectorConfig, workEnv: WorkEnv): Connector =
    val useSSL      = TrinoXPConfig.useHttpsOf(config)
    val host        = config.host.getOrElse("localhost")
    val hostAndPort =
      if host.contains(":") then
        host
      else
        config.port.map(port => s"${host}:${port}").getOrElse(host)
    TrinoConnector(
      TrinoConfig(
        catalog = config.catalog.getOrElse("default"),
        schema = config.schema.getOrElse("default"),
        hostAndPort = hostAndPort,
        useSSL = useSSL,
        user = config.user,
        password = config.password,
        token = config.properties.get("token").map(_.toString)
      ),
      workEnv
    ).withName(config.name)

end TrinoConnectorFactory
