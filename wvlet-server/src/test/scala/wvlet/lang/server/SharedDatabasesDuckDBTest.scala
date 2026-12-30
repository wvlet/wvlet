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
package wvlet.lang.server

import wvlet.lang.access.*
import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.ConnectorConfig

import java.nio.file.Files

/** The same on a server whose queries run on DuckDB */
class SharedDatabasesDuckDBTest extends SharedDatabasesFixture:
  override protected def connectors: Seq[ConnectorConfig] = Seq(
    ConnectorConfig(name = "duck", `type` = "duckdb", default = true),
    engine.copy(default = false)
  )

  test("should read a shared database while DuckDB is active, and hide it without a grant") {
    val eu = SecurableObject.location("eu")
    withServer(
      grant(Privilege.read, eu, eva),
      grant(Privilege.write, eu, eva),
      grant(Privilege.create, SecurableObject.org("acme"), eva)
    ) { s =>
      s.run(root, "create schema staging")
      s.run(root, "create database 's3://lake/ops/sales' as sales")
      s.run(root, "use wvlet\nfrom [['sales row']] as r(v) save to sales.main.t", "writer")
      val hidden = Set(StatusCode.TABLE_NOT_FOUND, StatusCode.CATALOG_NOT_FOUND)
      for q <- Seq("from sales.main.t", "from sales.t") do
        hidden shouldContain s.codeOf(gus, q)
      s.access.grant(grant(Privilege.read, SecurableObject.catalog("sales"), gus))
      for q <- Seq("from sales.main.t", "from sales.t") do
        s.run(gus, q) shouldBe Seq("sales row")
      hidden shouldContain s.codeOf(eva, "from sales.main.t")
      // DuckDB's own names, too
      for n <- Seq("staging", "duck", "sales") do
        s.codeOf(eva, s"create database 's3://lake/eu/d_${n}' as ${n}") shouldBe
          StatusCode.INVALID_ARGUMENT
      s.codeOf(root, "import database ':memory:' as sales") shouldBe StatusCode.INVALID_ARGUMENT
      s.run(eva, "create database 's3://lake/eu/d_free' as free")
      // An edit can't take the name of a connector
      Files.writeString(
        file,
        DatabaseConfig.render(Seq("duck" -> DatabaseEntry("s3://lake/ops/duck")))
      )
      s.run(root, "from [['duck row']] as r(v) save to in_duck", "other")
      s.run(root, "from duck.main.in_duck", "other") shouldBe Seq("duck row")
    }
  }

end SharedDatabasesDuckDBTest
