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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.LazyCatalog
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.connector.Connector
import wvlet.lang.connector.ConnectorFactory
import wvlet.lang.connector.duckdb.DuckDBConnector
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.test.UniTest

/** Copies of other connectors' tables into a DuckDB database that runs a query or a flow stage */
class HostedDuckDBCopyTest extends UniTest:
  private val workEnv = WorkEnv()

  // A DuckDB that says it is hosted elsewhere, as no test can sign in to such a service
  private object HostedFactory extends ConnectorFactory:
    override def connectorType: String                                        = "duckdb"
    override def create(config: ConnectorConfig, workEnv: WorkEnv): Connector =
      val connector =
        new DuckDBConnector(workEnv):
          override def isHostedElsewhere: Boolean = config.name == "db"
      connector.withName(config.name)

  private class Env(isHosted: Boolean, shipRows: Set[String]) extends AutoCloseable:
    private val duckdb = ConnectorConfig(name = "db", `type` = "duckdb", default = true)

    private val app = ConnectorConfig(
      name = "app",
      `type` = "oltp",
      properties =
        Map("ddl" -> "create table accounts (id bigint primary key, name text);") ++
          Option.when(shipRows("app"))("shipRows" -> true)
    )

    private val other = ConnectorConfig(
      name = "other",
      `type` = "duckdb",
      properties = Option.when(shipRows("other"))("shipRows" -> true).toMap
    )

    private val profile  = Profile(name = "dev", connectors = Seq(duckdb, app, other))
    private val provider = ConnectorProvider(
      workEnv,
      factories =
        if isHosted then
          ConnectorProvider.defaultFactories.filter(_.connectorType != "duckdb") :+ HostedFactory
        else
          ConnectorProvider.defaultFactories
    )

    val db = provider.getDBConnector(duckdb)
    provider.getDBConnector(other).execute("create table events as select 7 as id")

    private val executor = QueryExecutor(provider, profile, workEnv)
    private val compiler = Compiler(
      CompilerOptions(sourceFolders = List("."), workEnv = workEnv, catalog = Some("memory"))
    )

    private def catalogOf(c: ConnectorConfig, name: String) = ConnectorCatalogs.catalogOf(
      provider.getConnector(c),
      c,
      name,
      "main"
    )

    Seq(duckdb -> "memory", app -> "app", other -> "memory").foreach { (c, name) =>
      compiler.addConnectorCatalog(
        c.name,
        LazyCatalog(name, c.dbType, () => catalogOf(c, name)),
        "main"
      )
    }

    compiler.setDefaultCatalog(catalogOf(duckdb, "memory"))
    compiler.setDefaultSchema("main")

    locally {
      val txn = provider.getConnector(app).keyedTables.get.begin()
      txn.put("accounts", Array(1L, "alice"))
      txn.commit()
    }

    def run(statement: String): QueryResult =
      val unit    = CompilationUnit.fromWvletString(statement)
      val context = compiler.compileSingleUnit(unit).context
      executor.executeSingle(unit, context)

    override def close(): Unit =
      executor.close()
      provider.close()

  end Env

  private def withEnv(isHosted: Boolean, shipRows: Set[String])(body: Env => Unit): Unit =
    val env = Env(isHosted, shipRows)
    try body(env)
    finally env.close()

  private val query = "from app.accounts select name"
  private val flow  = "flow f = {\n  stage a = from other.events\n}\nrun flow f"

  test("should refuse to copy tables into a DuckDB that is hosted elsewhere") {
    withEnv(isHosted = true, shipRows = Set.empty) { env =>
      Seq(query -> "app.accounts", flow -> "other.events").foreach { (statement, table) =>
        val message =
          try
            // A flow run returns its stages with their errors
            env.run(statement).toTSV
          catch
            case e: WvletLangException =>
              e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
              e.getMessage
        message shouldContain s"${table} would be copied into the database of db"
        message shouldContain "shipRows: true"
      }
      env
        .db
        .queryJsonRows("select table_name from duckdb_tables()")
        .filter(t => t.contains("accounts") || t.contains("__src")) shouldBe Nil
    }
  }

  test("should refuse before the first copy when only some connectors allow it") {
    withEnv(isHosted = true, shipRows = Set("other")) { env =>
      val stages =
        env
          .run("""flow f = {
            |  stage a = from other.events where id in (from app.accounts select id)
            |}
            |run flow f""".stripMargin)
          .toTSV
      stages shouldContain "app.accounts would be copied into the database of db"
      stages shouldNotContain "other.events would be copied"
      env
        .db
        .queryJsonRows("select table_name from duckdb_tables()")
        .filter(_.contains("__src")) shouldBe Nil
    }
  }

  test("should copy them when their connector allows it, or into a DuckDB of this machine") {
    for (isHosted, shipRows) <- Seq(true -> Set("app", "other"), false -> Set.empty[String]) do
      withEnv(isHosted, shipRows) { env =>
        env.run(query).toTSV shouldContain "alice"
        val stages = env.run(flow).toTSV
        stages shouldContain "success"
        stages shouldNotContain "failed"
      }
  }

end HostedDuckDBCopyTest
