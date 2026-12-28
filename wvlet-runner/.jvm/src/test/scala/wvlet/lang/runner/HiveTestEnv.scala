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

import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.connector.JdbcDriver

/**
  * The HiveServer2 that tests run on, as `WVLET_TEST_HIVE=<host>:<port>`. See design/testing.md for
  * the container
  */
object HiveTestEnv:
  val address: Option[String] = sys.env.get("WVLET_TEST_HIVE").filter(_.nonEmpty)

  val missingMessage: String = "WVLET_TEST_HIVE is not set"

  /** The folder on the server that has `<table>/<table>.parquet` for each file of spec/tpch/data */
  val tpchFolder: String = "/tmp/wvlet-tpch"

  /** Downloads the driver if needed, which isn't on the classpath of the tests */
  def connectorConfig: ConnectorConfig =
    if !JdbcDriver.hive.isAvailable then
      JdbcDriver.install(JdbcDriver.hive)
    ConnectorConfig(name = "hive", `type` = "hive", host = address, user = Some("hive"))
