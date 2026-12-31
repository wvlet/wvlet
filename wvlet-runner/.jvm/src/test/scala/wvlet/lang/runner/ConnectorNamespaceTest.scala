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
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.test.UniTest

/**
  * End-to-end tests for `from <connector>.<table>` resolution and `use <connector>` switching with
  * a profile that activates two DuckDB connectors (#1861 Phase 2)
  */
class ConnectorNamespaceTest extends UniTest:

  private val workEnv = WorkEnv()
  private val first   = ConnectorConfig(
    name = "first",
    `type` = "duckdb",
    default = true,
    catalog = Some("memory"),
    schema = Some("main")
  )

  private val second = ConnectorConfig(
    name = "second",
    `type` = "duckdb",
    catalog = Some("memory"),
    schema = Some("main")
  )

  private val profile = Profile(name = "multi", connectors = Seq(first, second))

  private val provider = ConnectorProvider(workEnv)
  private val executor = QueryExecutor(provider, profile, workEnv)

  private val compiler = Compiler(
    CompilerOptions(sourceFolders = List("."), workEnv = workEnv, catalog = Some("memory"))
  )

  // Register both connectors by name, as WvletCompiler/WvletScriptRunner do from a profile
  profile
    .connectors
    .foreach { c =>
      val schema                                   = c.schema.getOrElse("main")
      def lazyCatalogOf(name: String): LazyCatalog = LazyCatalog(
        name,
        c.dbType,
        () => provider.getDBConnector(c).getCatalog(name, schema)
      )
      compiler.addConnectorCatalog(
        c.name,
        lazyCatalogOf(c.catalog.get),
        schema,
        catalogProvider = Some(lazyCatalogOf)
      )
    }

  compiler.setDefaultCatalog(provider.getDBConnector(first).getCatalog("memory", "main"))
  compiler.setDefaultSchema("main")

  provider.getDBConnector(first).execute("create table only_first as select 41 as id")
  // A table that only exists on the second connector's in-memory database
  provider.getDBConnector(second).execute("create table events as select 42 as id")
  // A second catalog attached to the second connector, for 4-part name resolution
  provider.getDBConnector(second).execute("attach ':memory:' as extra")
  provider.getDBConnector(second).execute("create table extra.main.remote_events as select 7 as id")

  override def afterAll: Unit =
    executor.close()
    provider.close()

  private def run(statement: String): QueryResult =
    val unit   = CompilationUnit.fromWvletString(statement)
    val result = compiler.compileSingleUnit(unit)
    executor.executeSingle(unit, result.context)

  test("should run a statement on another connector whole while the active one stays") {
    run("use first") shouldBe QueryResult.empty
    run("from second.events").toTSV shouldContain "42"
    run("from only_first").toTSV shouldContain "41"
  }

  test("should run a connector-qualified query after switching with use <connector>") {
    run("use second") shouldBe QueryResult.empty
    val result = run("from second.events")
    result.toTSV shouldContain "42"
  }

  test("should resolve connector-qualified schema.table references") {
    val result = run("from second.main.events")
    result.toTSV shouldContain "42"
  }

  test("should run use and a connector-qualified query within a single unit") {
    // The guard must evaluate against the engine active when the query runs, not when the
    // unit starts — otherwise the documented `use x` + `from x.t` batch pattern breaks
    run("use first") shouldBe QueryResult.empty
    val result = run("""use second
        |from second.events""".stripMargin)
    result.toTSV shouldContain "42"
    run("use first") shouldBe QueryResult.empty
  }

  test("should fail with a clear error for an unknown connector in use") {
    val exception = intercept[WvletLangException] {
      run("use connector no_such_connector")
    }
    exception.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    exception.message shouldContain "not defined in profile"
  }

  test("should resolve a 4-part reference to the connector's configured catalog") {
    run("use second") shouldBe QueryResult.empty
    run("from second.memory.main.events").toTSV shouldContain "42"
  }

  test("should resolve a 4-part reference to another catalog of the same connector") {
    // `extra` is a second catalog attached to the second connector's database
    run("from second.extra.main.remote_events").toTSV shouldContain "7"
  }

  test("should run a 4-part reference on its connector while another engine is active") {
    run("use first") shouldBe QueryResult.empty
    run("from second.extra.main.remote_events").toTSV shouldContain "7"
  }

  test("should save the rows of the tables that a statement names, not of others with their name") {
    val db = provider.getDBConnector(second)
    db.execute("create schema a")
    db.execute("create schema b")
    db.execute("create table a.orders as select 1 as id, 'a' as src")
    db.execute("create table b.orders as select 1 as id, 'b' as src")
    db.execute("create table main.orders as select 1 as id, 'main' as src")
    run("use first") shouldBe QueryResult.empty
    run("from second.extra.main.remote_events save to copied_events")
    run("from copied_events").toTSV shouldContain "7"

    run("""from second.a.orders as x
        |join second.b.orders as y on x.id = y.id
        |select x.src as x_src, y.src as y_src
        |save to copied_orders""".stripMargin)
    run("from copied_orders").toTSV shouldContain "a\tb"
  }

  test("should join tables of two connectors on the wvlet engine") {
    run("use first") shouldBe QueryResult.empty
    provider
      .getDBConnector(first)
      .execute("create or replace table labels as select 42 as id, 'answer' as label")
    run("from labels as l join second.events as e on l.id = e.id select l.label, e.id")
      .toTSV shouldContain "answer"
  }

  test("should drop the copies of a save when copying a later table fails") {
    val target = provider.getDBConnector(first)
    val source = provider.getDBConnector(second)
    source.execute("create table readable as select 1 as id")
    // Its rows can't be read, though its columns are known
    source.execute("create view unreadable as select error('no rows')::int as id")
    run("use first")
    val e = intercept[Throwable] {
      val r = run(
        "from second.readable as a join second.unreadable as b on a.id = b.id select a.id save to joined"
      )
      r.getError.foreach(e => throw e)
    }
    e.getMessage shouldContain "no rows"
    val left =
      target.runQuery("select count(*) from duckdb_tables() where table_name like '%readable%'") {
        rs =>
          rs.next()
          rs.getInt(1)
      }
    left shouldBe 0
  }

end ConnectorNamespaceTest
