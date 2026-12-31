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
import wvlet.lang.model.plan.FlowDef
import wvlet.uni.test.UniTest

import scala.concurrent.duration.*

/**
  * Flows with per-stage engine selection (`stage x in <connector>`) and cross-connector staged
  * inputs (#1861 Phase 2)
  */
class FlowConnectorStagingTest extends UniTest:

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

  // Source data on the second (non-default) connector
  provider
    .getDBConnector(second)
    .execute("create table remote_events as select * from (values (1, 'a'), (2, 'b')) t(id, tag)")

  // A second catalog attached to the second connector, for 4-part staged references
  provider.getDBConnector(second).execute("attach ':memory:' as extra")
  provider
    .getDBConnector(second)
    .execute("create table extra.main.extra_events as select * from (values (9, 'x')) t(id, tag)")

  override def afterAll: Unit =
    executor.close()
    provider.close()

  private def run(statement: String): QueryResult =
    val unit   = CompilationUnit.fromWvletString(statement)
    val result = compiler.compileSingleUnit(unit)
    executor.executeSingle(unit, result.context)

  /** The state of each stage. A failed stage is a row of the result of `run flow`, not an error */
  private def runFlow(flow: String): Seq[(Any, Any)] =
    val name = flow.trim.split("\\s+")(1)
    run(s"${flow.stripMargin}\n\nrun flow ${name}") match
      case QueryResultList(rs) =>
        rs.collect { case t: TableRows =>
            t.rows.map(r => r("stage") -> r("state"))
          }
          .flatten
      case t: TableRows =>
        t.rows.map(r => r("stage") -> r("state"))
      case other =>
        fail(s"Unexpected result: ${other}")

  private def tablesOf(c: ConnectorConfig): List[String] = provider
    .getDBConnector(c)
    .queryJsonRows("select table_name from duckdb_tables() order by table_name")

  test("should stage a cross-connector table into the stage's engine") {
    provider
      .getDBConnector(second)
      .execute("""create table typed_events as select * from (values
        |  (1, 1.50::decimal(10,2), date '2026-01-02', '007'),
        |  (2, null, null, null)) t(id, price, day, code)""".stripMargin)
    runFlow("""flow staging_flow = {
        |  stage copied = from second.typed_events
        |  stage saved = from copied | save to staged_events
        |}""") shouldBe Seq("copied" -> "success", "saved" -> "success")
    provider
      .getDBConnector(first)
      .queryJsonRows("""select id, price::varchar as price, typeof(price) as price_type,
        |  day::varchar as day, typeof(day) as day_type, code
        |from staged_events order by id""".stripMargin) shouldBe
      List(
        """{"id":1,"price":"1.50","price_type":"DECIMAL(10,2)","day":"2026-01-02","day_type":"DATE","code":"007"}""",
        """{"id":2,"price":null,"price_type":"DECIMAL(10,2)","day":null,"day_type":"DATE","code":null}"""
      )
  }

  test("should stage a 4-part cross-connector table into the stage's engine") {
    runFlow("""flow four_part_flow = {
        |  stage copied = from second.extra.main.extra_events
        |  stage saved = from copied | save to extra_copy
        |}""") shouldBe Seq("copied" -> "success", "saved" -> "success")
    provider.getDBConnector(first).queryJsonRows("from extra_copy") shouldBe
      List("""{"id":9,"tag":"x"}""")
  }

  test("should drop the copies of a stage that was stopped") {
    val db = provider.getDBConnector(first)
    db.execute("create table big as select range as id from range(1000000)")
    val unit = CompilationUnit.fromWvletString("""flow stopped_flow = {
        |  stage slow with { timeout: 60s } = from big as a
        |    cross join big as b
        |    cross join second.remote_events as e
        |    select max(a.id * b.id * e.id) as m
        |}""".stripMargin)
    val context               = compiler.compileSingleUnit(unit).context.withCompilationUnit(unit)
    var flow: Option[FlowDef] = None
    unit
      .resolvedPlan
      .traverse { case f: FlowDef =>
        flow = Some(f)
      }
    val result =
      FlowExecutor(
        db,
        workEnv,
        engineResolver = Some(name =>
          provider.getDBConnector(profile.connectors.find(_.name == name).get)
        ),
        defaultEngineName = "first",
        maxStatementTime = Some(1.second)
      ).execute(flow.get)(using context)
    result.stageResult("slow").flatMap(_.error).get.getMessage shouldContain "maxQueryRunTime"
    // The attempt that was stopped cleans up by itself
    def copies() = db.queryJsonRows(
      "select table_name from duckdb_tables() where table_name like '%__src%'"
    )
    val until = System.currentTimeMillis() + 20000
    while copies().nonEmpty && System.currentTimeMillis() < until do
      Thread.sleep(50)
    copies() shouldBe Nil
  }

  test("should run a stage on an explicitly selected engine") {
    // `in first` names the default engine explicitly; resolution must go through the
    // engine-name path (not the default fallback)
    val before = tablesOf(first)
    runFlow("""flow on_engine_flow = {
        |  stage base in first = from second.remote_events | select id
        |  stage out in first = from base | save to first_ids
        |}""") shouldBe Seq("base" -> "success", "out" -> "success")
    provider.getDBConnector(first).queryJsonRows("from first_ids order by id") shouldBe
      List("""{"id":1}""", """{"id":2}""")
    // Kept until the run is cleaned up, as without `in first`
    tablesOf(first).diff(before).count(_.contains("_base\"")) shouldBe 1
  }

  test("should run stages after each other on another engine, and drop their run tables") {
    val before = tablesOf(second)
    runFlow("""flow second_engine_flow = {
        |  stage a in second = from remote_events | where id > 1
        |  stage b in second = from a | select id, tag | save to second_events
        |}""") shouldBe Seq("a" -> "success", "b" -> "success")
    provider.getDBConnector(second).queryJsonRows("from second_events") shouldBe
      List("""{"id":2,"tag":"b"}""")
    tablesOf(second).diff(before) shouldBe List("""{"table_name":"second_events"}""")
  }

  test("should refuse a stage that reads a stage of another engine, before any runs") {
    val e = intercept[WvletLangException] {
      runFlow("""flow two_engines_flow = {
          |  stage a in second = from remote_events | save to never_written
          |  stage b in first = from a
          |}""")
    }
    e.getMessage shouldContain "Stage b runs on 'first' but reads stage a"
    tablesOf(second).filter(_.contains("never_written")) shouldBe Nil
  }

  test("should reject stage on with a hint to use in") {
    val e = intercept[WvletLangException] {
      run("""flow old_syntax_flow = {
          |  stage base on first = from second.remote_events | select id
          |}""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.SYNTAX_ERROR
    e.getMessage shouldContain "stage base in <connector>"
  }

end FlowConnectorStagingTest
