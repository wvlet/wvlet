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

import wvlet.lang.api.v1.editor.EditorApi.*
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.WvletScriptRunnerConfig
import wvlet.lang.runner.activity.InMemoryItemStore
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.test.UniTest

/** Compile errors, completion, hover, and catalog listings for the server UI's editors */
class EditorApiImplTest extends UniTest:

  private val workDir = new java.io.File("target/editor-api-test")
  workDir.mkdirs()
  private val workEnv = WorkEnv(path = workDir.getPath)

  private val first = ConnectorConfig(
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

  private val provider      = ConnectorProvider(workEnv)
  private val threadManager = ThreadManager()

  private val sessions = ScriptRunnerSessions(
    workEnv,
    WvletScriptRunnerConfig(
      interactive = false,
      profile = Profile(name = "editor", connectors = Seq(first, second)),
      catalog = first.catalog,
      schema = first.schema
    ),
    provider,
    threadManager,
    TaskQueue(InMemoryItemStore()),
    ScriptRunnerSessions.DefaultIdleTimeout
  )

  provider
    .getDBConnector(first)
    .execute("create table people as select 1 as person_id, 'alice' as person_name")

  provider.getDBConnector(second).execute("create table events as select 42 as event_id")

  private val api = EditorApiImpl(sessions)

  override def afterAll: Unit =
    sessions.close()
    threadManager.close()
    provider.close()

  private given QueryProgressMonitor = QueryProgressMonitor.noOp

  test("should report no errors for a query that compiles") {
    api.checkQuery(EditorTextRequest("from people", Some("ok"))).diagnostics shouldBe Nil
  }

  test("should report a syntax error with its line and column") {
    val d = api.checkQuery(EditorTextRequest("from people\n| where (", Some("syntax"))).diagnostics
    d.size shouldBe 1
    d.head.line shouldBe 2
    (d.head.column > 0) shouldBe true
    d.head.message.contains("\n") shouldBe false
  }

  test("should complete the columns of a table in the session's catalog") {
    val text  = "from people\n| select "
    val items = api.completeQuery(EditorPositionRequest(text, text.length, Some("complete"))).items
    items.map(_.label) shouldContain "person_name"
  }

  test("should show a column's type on hover") {
    val text  = "from people\n| select person_name"
    val hover = api.hoverQuery(EditorPositionRequest(text, text.length - 3, Some("hover")))
    hover.content shouldContain "person_name"
  }

  test("should list the tables and columns of the current schema") {
    val listing = api.listCatalog(CatalogRequest(Some("catalog")))
    listing.error shouldBe None
    listing.schema shouldBe "main"
    listing.schemas shouldContain "main"
    val people = listing.tables.find(_.name == "people")
    people.map(_.columns.map(_.name)) shouldBe Some(Seq("person_id", "person_name"))
  }

  test("should follow the session's use statement") {
    val sid = Some("switched")
    sessions
      .runnerFor(sid)
      .runStatement(QueryRequest(query = "use second", querySelection = QuerySelection.All))
      .isSuccess shouldBe true
    api.listCatalog(CatalogRequest(sid)).tables.map(_.name) shouldContain "events"
    val text = "from events\n| select "
    api
      .completeQuery(EditorPositionRequest(text, text.length, sid))
      .items
      .map(_.label) shouldContain "event_id"
  }

end EditorApiImplTest
