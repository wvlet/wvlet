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
import wvlet.lang.catalog.LazyCatalog
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.test.UniTest

/**
  * Flows run from `wvlet run` (`run flow`) on the in-process wvlet engine, staging tables of
  * another connector into the engine
  */
class EngineFlowStagingTest extends UniTest:

  private val workEnv = WorkEnv()
  private val engine  = ConnectorConfig(name = "local", `type` = "wvlet", default = true)
  private val remote  = ConnectorConfig(
    name = "remote",
    `type` = "duckdb",
    catalog = Some("memory"),
    schema = Some("main")
  )

  // Another database, which takes rows of the engine's tables
  private val accepting = remote.copy(
    name = "accepting",
    properties = Map("acceptLocalRows" -> true)
  )

  private val profile = Profile(
    name = "engine_staging",
    connectors = Seq(engine, remote, accepting)
  )

  private val provider = ConnectorProvider(workEnv)
  private val executor = QueryExecutor(provider, profile, workEnv)

  private val compiler = Compiler(CompilerOptions(sourceFolders = List("."), workEnv = workEnv))

  private def lazyCatalogOf(name: String): LazyCatalog = LazyCatalog(
    name,
    remote.dbType,
    () => provider.getDBConnector(remote).getCatalog(name, "main")
  )

  compiler.addConnectorCatalog(
    remote.name,
    lazyCatalogOf("memory"),
    "main",
    catalogProvider = Some(lazyCatalogOf)
  )

  private def acceptingCatalogOf(name: String): LazyCatalog = LazyCatalog(
    name,
    accepting.dbType,
    () => provider.getDBConnector(accepting).getCatalog(name, "main")
  )

  compiler.addConnectorCatalog(
    accepting.name,
    acceptingCatalogOf("memory"),
    "main",
    catalogProvider = Some(acceptingCatalogOf)
  )

  provider
    .getDBConnector(remote)
    .execute("create table remote_events as select * from (values (1, 'a'), (2, 'b')) t(id, tag)")

  override def afterAll: Unit =
    executor.close()
    provider.close()

  private def run(statement: String): QueryResult =
    val unit   = CompilationUnit.fromWvletString(statement)
    val result = compiler.compileSingleUnit(unit)
    executor.executeSingle(unit, result.context)

  test("run a flow from a query on the engine, staging a table of another connector") {
    val result = run("""flow engine_staging_flow = {
        |  stage copied = from remote.remote_events
        |  stage saved = from copied | save to staged_copy
        |}
        |
        |run flow engine_staging_flow""".stripMargin)
    result.isSuccess shouldBe true
    val summary = result.toPrettyBox()
    summary shouldContain "copied"
    summary shouldContain "saved"
    summary shouldNotContain "failed"
    run("from staged_copy order by id").toTSV.linesIterator.drop(1).toList shouldBe
      List("1\ta", "2\tb")
  }

  test("read a stage's filter and columns from the connector, with no staging copy") {
    val db = provider.getDBConnector(remote)
    db.execute("call enable_logging('QueryLog')")
    val result =
      try run("""flow engine_pushdown_flow = {
            |  stage picked = from remote.remote_events | where id = 2 | select tag
            |  stage checked = from picked | where tag = 'b' | select count(*) as cnt
            |}
            |
            |run flow engine_pushdown_flow""".stripMargin)
      finally db.execute("call disable_logging()")
    debug(result.toPrettyBox())
    result.isSuccess shouldBe true
    val queries = db.queryJsonRows(
      "select message from duckdb_logs where type = 'QueryLog' and message like '%remote_events%'"
    )
    debug(queries.mkString("\n"))
    // One part reading only the filtered column, instead of `select *` copied as JSON lines
    queries.exists(q => q.contains("select tag") && q.contains("where id = 2")) shouldBe true
    queries.exists(_.contains("select *")) shouldBe false
  }

  test("send an earlier stage's join keys only to a connector with acceptLocalRows") {
    def queriesOf(c: ConnectorConfig): Seq[String] =
      val db = provider.getDBConnector(c)
      db.execute("create table key_facts as select range % 100 as k from range(2000)")
      db.execute("call enable_logging('QueryLog')")
      val result =
        try run(
            s"""flow keys_to_${c.name} = {
              |  stage picked = from [[41], [43]] as t(k)
              |  stage joined = from picked as p | join ${c
                .name}.key_facts as f on p.k = f.k | select f.k
              |}
              |
              |run flow keys_to_${c.name}""".stripMargin
          )
        finally db.execute("call disable_logging()")
      result.isSuccess shouldBe true
      result.toPrettyBox() shouldNotContain "failed"
      db.queryJsonRows(
        "select message from duckdb_logs where type = 'QueryLog' and message like '%key_facts%'"
      )
    val kept = queriesOf(remote)
    kept.nonEmpty shouldBe true
    kept.filter(q => q.contains(" in (41") || q.contains("between 41")) shouldBe Nil
    val sent = queriesOf(accepting)
    sent.exists(_.contains(" in (41, 43)")) shouldBe true
  }

end EngineFlowStagingTest
