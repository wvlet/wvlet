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
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.analyzer.trino.TrinoSqlConnector
import wvlet.uni.test.UniTest

class TrinoConnectorFactoryTest extends UniTest:
  private def httpConfig(config: ConnectorConfig) =
    TrinoConnectorFactory.create(config, WorkEnv()) match
      case c: TrinoConnector =>
        c.asSqlConnector.asInstanceOf[TrinoSqlConnector].config

  test("should send the profile's token property as a bearer token") {
    val config = httpConfig(
      ConnectorConfig(
        name = "td",
        `type` = "trino",
        host = Some("api-presto.treasuredata.com"),
        properties = Map("token" -> "oauth-token")
      )
    )
    config.token shouldBe Some("oauth-token")
    config.password shouldBe None
  }

  test("should send the profile's password for Basic auth") {
    val config = httpConfig(
      ConnectorConfig(
        name = "trino",
        `type` = "trino",
        host = Some("trino.example.com"),
        user = Some("alice"),
        password = Some("secret")
      )
    )
    config.user shouldBe "alice"
    config.password shouldBe Some("secret")
    config.token shouldBe None
  }

end TrinoConnectorFactoryTest
