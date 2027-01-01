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

import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.connector.trino.TrinoConfig
import wvlet.lang.connector.trino.TrinoConnector
import wvlet.lang.runner.QueryExecutor
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.WvletScriptRunner
import wvlet.lang.runner.WvletScriptRunnerConfig
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.test.UniTest

import java.nio.file.Files

/** Names of a catalog other than the one of the session */
class TrinoOtherCatalogTest extends UniTest:
  private given QueryProgressMonitor = QueryProgressMonitor.noOp

  private lazy val server = TestTrinoServer().withMemoryPlugin.withMemoryCatalog("other")
  private lazy val trino  = TrinoConnector(
    TrinoConfig(
      catalog = "memory",
      schema = "default",
      hostAndPort = server.address,
      useSSL = false,
      user = Some("test"),
      password = Some("")
    ),
    WorkEnv(".")
  )

  override def beforeAll: Unit =
    trino.asSqlConnector.execute("create schema other.sales")
    trino.asSqlConnector.execute("create table other.sales.orders(id bigint, note varchar)")

  override def afterAll: Unit =
    trino.close()
    server.close()

  test("list the schemas, tables, and columns of another catalog") {
    trino.listSchemaNames("other") shouldContain "sales"
    trino.listTables("other", "sales").map(_.fullName) shouldBe List("other.sales.orders")
    val columns = List("id", "note")
    trino.listTableDefs("other", "sales").map(_.columns.map(_.name)) shouldBe List(columns)
    trino.getTableDef("other", "sales", "orders").map(_.columns.map(_.name)) shouldBe Some(columns)
    trino.getTableDef("Other", "SALES", "Orders").map(_.columns.map(_.name)) shouldBe Some(columns)
    trino.getTableDef("memory", "sales", "orders") shouldBe None
    // No such catalog
    trino.listSchemaNames("nope") shouldBe Nil
    trino.listTables("nope", "sales") shouldBe Nil
    trino.listTableDefs("nope", "sales") shouldBe Nil
    trino.getTableDef("nope", "sales", "orders") shouldBe None
  }

  test("query a table of another catalog, and show what the catalog has") {
    val address = server.address.stripPrefix("http://").split(":")

    def config(isDefault: Boolean) = ConnectorConfig(
      name = "trino",
      `type` = "trino",
      default = isDefault,
      user = Some("test"),
      host = Some(address(0)),
      port = Some(address(1).toInt),
      catalog = Some("memory"),
      schema = Some("default"),
      useHttps = Some(false)
    )

    def rowsOn(connectors: ConnectorConfig*)(queries: String*): List[List[String]] =
      val workEnv  = WorkEnv(Files.createTempDirectory("trino-other-catalog").toString)
      val profile  = Profile("test", connectors)
      val provider = ConnectorProvider(workEnv)
      val threads  = ThreadManager()
      val runner   = WvletScriptRunner(
        workEnv,
        WvletScriptRunnerConfig(
          interactive = false,
          profile = profile,
          catalog = profile.defaultEngine.catalog,
          schema = profile.defaultEngine.schema,
          precompileSourcePaths = false
        ),
        QueryExecutor(provider, profile, workEnv),
        threads
      )
      try
        queries
          .toList
          .map { q =>
            val r = runner.runStatement(
              QueryRequest(query = q, querySelection = QuerySelection.All, isDebugRun = true)
            )
            r.getError.foreach(e => throw e)
            r.toTSV.linesIterator.drop(1).toList.sorted
          }
      finally
        runner.close()
        threads.close()
        provider.close()
    end rowsOn

    // On Trino itself
    val List(tables, schemas, columns) =
      rowsOn(config(isDefault = true))(
        "show tables in other.sales",
        "show schemas in other",
        "show columns in other.sales.orders"
      ): @unchecked
    tables shouldBe List("orders")
    schemas shouldContain "other\tsales"
    columns.map(_.takeWhile(_ != '\t')) shouldBe List("id", "note")

    // A table that exists is appended to, also when its name is written in another case
    rowsOn(config(isDefault = true))(
      "from [[1, 'a']] as t(id, note) append to other.sales.orders",
      "from [[2, 'b']] as t(id, note) append to OTHER.Sales.Orders",
      "from other.sales.orders select note, id"
    ).last shouldBe List("a\t1", "b\t2")

    // As a connector next to the Wvlet engine
    rowsOn(
      ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true),
      config(isDefault = false)
    )(
      "from trino.other.sales.orders select note, id agg _.count",
      "show tables in trino.other.sales"
    ) shouldBe List(List("2"), List("orders"))
  }

end TrinoOtherCatalogTest
