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
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.analyzer.duckdb.DuckDB
import wvlet.lang.compiler.analyzer.duckdb.DuckDBSqlConnector
import wvlet.lang.compiler.connector.QueryHandle
import wvlet.lang.compiler.connector.QueryResult as SqlResult
import wvlet.lang.compiler.connector.QueryResultRow
import wvlet.lang.compiler.connector.SqlConnector
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.model.DataType
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.model.plan.Save
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import scala.collection.mutable.ListBuffer

/** The stage engines that need no JDBC, on the JVM, Node.js, and Native */
class FlowStageEngineTest extends UniTest:

  private val noHooks = StatementHooks(_ => (), () => ())

  /** The stages of a flow, lowered, and the context that they were compiled in */
  private def stagesOf(dbType: DBType, body: String): (FlowLowering.LoweredFlow, Context) =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val unit     = CompilationUnit.fromWvletString(s"flow F = {\n${body}\n}")
    val result   = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    var flows = List.empty[FlowDef]
    unit
      .resolvedPlan
      .traverse { case f: FlowDef =>
        flows = f :: flows
      }
    (
      FlowLowering.lower(flows.head),
      result.context.withCompilationUnit(unit).newContext(Symbol.NoSymbol)
    )

  private def tableOf(stage: String): String = s"__wv_flow_test_${stage}"

  /** Run each stage of the flow in order, as a flow run does */
  private def runStages(engine: FlowStageEngine, body: String): Context =
    val (flow, ctx) = stagesOf(engine.dbType, body)
    given Context   = ctx
    flow
      .stages
      .foreach { ls =>
        FlowLowering.rewriteStageRefs(
          ls.body.get,
          ls.name,
          flow.stageNames,
          tableOf,
          flow.routeFilters
        ) match
          case s: Save =>
            engine.save(s, noHooks)
          case r =>
            engine.createTableAs(tableOf(ls.name), r, noHooks)
      }
    ctx

  private def withWvlet[A](f: FlowStageEngine => A): A =
    val session = WvletEngineSession(ConnectorConfig(name = "wvlet", `type` = "wvlet"), ".")
    try f(WvletStageEngine(session))
    finally session.close()

  test("wvlet: should read and write tables by the connector's name") {
    val session = WvletEngineSession(ConnectorConfig(name = "local", `type` = "wvlet"), ".")
    try
      val engine = WvletStageEngine(session)
      runStages(
        engine,
        """  stage a = from [[1], [2]] as t(x) save to local.main.src
          |  stage b = from local.main.src save to local.copied""".stripMargin
      )
      engine.savedRowCount("copied") shouldBe Some(2L)
    finally
      session.close()
  }

  private def withDuckDB[A](f: FlowStageEngine => A): A =
    if !DuckDB.canExecute then
      ignore("DuckDB execution is not available on this platform")
    val connector = DuckDBSqlConnector.withNewSession()
    try f(SqlConnectorStageEngine(DBType.DuckDB, connector))
    finally connector.close()

  private def withTempFile[A](name: String)(f: IOPath => A): A =
    val dir = FileSystem.createTempDirectory("stage-engine")
    try f(dir.resolve(name))
    finally FileSystem.deleteRecursively(dir)

  for (name, withEngine) <- Seq[(String, (FlowStageEngine => Unit) => Unit)](
      "wvlet"  -> (withWvlet(_)),
      "DuckDB" -> (withDuckDB(_))
    )
  do
    test(s"${name}: should tell whether the target of a save exists") {
      withEngine { engine =>
        given Context = runStages(engine, "  stage a = from [[1]] as t(x) save to made")
        Seq("made", "main.made", "MADE").foreach(engine.targetExists(_) shouldBe true)
        Seq("other", "main.other", "nowhere.made").foreach(engine.targetExists(_) shouldBe false)
      }
    }

  test("DuckDB: should find a target that is a view of a missing table") {
    if !DuckDB.canExecute then
      ignore("DuckDB execution is not available on this platform")
    val connector = DuckDBSqlConnector.withNewSession()
    try
      val engine = SqlConnectorStageEngine(DBType.DuckDB, connector)
      // A given is lazy, and the view needs the table
      val ctx                    = runStages(engine, "  stage a = from [[1]] as t(x) save to base")
      given Context              = ctx
      given QueryProgressMonitor = QueryProgressMonitor.noOp
      connector.execute("create view v as select * from base")
      connector.execute("drop table base")
      Seq("v", "main.v").foreach(engine.targetExists(_) shouldBe true)
      Seq("base", "main.base").foreach(engine.targetExists(_) shouldBe false)
    finally
      connector.close()
  }

  test("DuckDB: should fail when it can't tell whether the target of a save exists") {
    if !DuckDB.canExecute then
      ignore("DuckDB execution is not available on this platform")
    val connector = DuckDBSqlConnector.withNewSession()
    val engine    = SqlConnectorStageEngine(DBType.DuckDB, connector)
    given Context = stagesOf(DBType.DuckDB, "  stage a = from [[1]] as t(x)")._2
    connector.close()
    intercept[Exception](engine.targetExists("made"))
  }

  // What every engine does the same
  private def contract(name: String, withEngine: (FlowStageEngine => Unit) => Unit): Unit =
    test(s"${name}: should read stages, count their rows, and drop them") {
      withEngine { engine =>
        val ctx = runStages(
          engine,
          """  stage src = from [[1, 'a'], [2, 'b'], [3, null]] as t(id, name)
            |  stage big = from src | where id > 1
            |  stage both = merge src, big""".stripMargin
        )
        given Context = ctx
        engine.rowCount(tableOf("src")) shouldBe Some(3L)
        engine.rowCount(tableOf("both")) shouldBe Some(5L)
        engine.rowValues(tableOf("big"), List("name", "id")).toSet shouldBe
          Set(List(Some("b"), Some("2")), List(None, Some("3")))
        engine.activationSource.jsonRows(tableOf("src"), 10).toSet shouldBe
          Set("""{"id":1,"name":"a"}""", """{"id":2,"name":"b"}""", """{"id":3,"name":null}""")
        engine.activationSource.jsonRows(tableOf("src"), 1).size shouldBe 1
        engine.dropTable(tableOf("src"))
        engine.tableExists(tableOf("src")) shouldBe false
        engine.tableExists(tableOf("big")) shouldBe true
        // Dropping a missing table is not an error
        engine.dropTable(tableOf("src"))
      }
    }

    test(s"${name}: should send each row to one target of a route") {
      withEngine { engine =>
        val ctx = runStages(
          engine,
          """  stage src = from [[1], [20], [null]] as t(id)
            |  stage check = from src | route {
            |    case _.id > 10 -> high
            |    else -> low
            |  }
            |  stage high = from check
            |  stage low = from check""".stripMargin
        )
        given Context = ctx
        engine.rowValues(tableOf("high"), List("id")) shouldBe List(List(Some("20")))
        engine.rowValues(tableOf("low"), List("id")).toSet shouldBe Set(List(Some("1")), List(None))
      }
    }

    test(s"${name}: should put texts together as in a query") {
      withEngine { engine =>
        val ctx = runStages(
          engine,
          """  stage src = from [[5, 3, 'x', null], [9, 2, 'y', 'z']] as t(a, b, s1, s2)
            |  stage texts = from src | select s"${a}-${b}" as ab, s1 + '_' + s2 as name
            |  stage check = from src | route {
            |    case _.s1 + _.s2 = 'yz' -> yz
            |    else -> others
            |  }
            |  stage yz = from check
            |  stage others = from check""".stripMargin
        )
        given Context = ctx
        engine.rowValues(tableOf("texts"), List("ab", "name")).toSet shouldBe
          Set(List(Some("5-3"), Some("x_")), List(Some("9-2"), Some("y_z")))
        engine.rowValues(tableOf("yz"), List("a")) shouldBe List(List(Some("9")))
        engine.rowValues(tableOf("others"), List("a")) shouldBe List(List(Some("5")))
      }
    }

    test(s"${name}: should save to a table and replace it") {
      withEngine { engine =>
        runStages(
          engine,
          """  stage a = from [[1]] as t(x) save to saved
            |  stage b = from [[2], [3]] as t(x) save to saved""".stripMargin
        )
        engine.savedRowCount("saved") shouldBe Some(2L)
      }
    }

    test(s"${name}: should tell when the condition of a sensor holds") {
      withEngine { engine =>
        val (flow, ctx) = stagesOf(
          engine.dbType,
          """  stage src = from [[1], [2]] as t(id)
            |  stage two = from src | wait until _.id = 2
            |  stage three = from src | wait until _.id = 3""".stripMargin
        )
        given Context              = ctx
        val src                    = flow.stages.head
        def holds(i: Int): Boolean = engine.hasRows(
          FlowLowering.sensorPollRelation(
            flow.stages(i).waitUntil.head,
            flow.stageNames,
            tableOf,
            flow.routeFilters,
            flow.stages(i).name
          )
        )
        engine.createTableAs(tableOf("src"), src.body.get, noHooks)
        holds(1) shouldBe true
        holds(2) shouldBe false
      }
    }

    test(s"${name}: should replace a table with given rows") {
      withEngine { engine =>
        val ctx       = stagesOf(engine.dbType, "  stage a = from [[1]] as t(x)")._2
        given Context = ctx
        val columns   = List(
          "state"    -> DataType.StringType,
          "attempts" -> DataType.LongType,
          "at" -> DataType.TimestampType(DataType.TimestampField.TIMESTAMP, withTimeZone = false)
        )
        engine.replaceTableWithRows(
          "summary",
          columns,
          List(List("it's", 2L, "2026-01-02 03:04:05"), List(null, 1L, null))
        )
        engine.rowValues("summary", List("state", "attempts")) shouldBe
          List(List(Some("it's"), Some("2")), List(None, Some("1")))
        // Engines write a time with or without a "T" and a fraction
        engine
          .rowValues("summary", List("at"))
          .map(_.head.map(_.replace('T', ' ').take(19))) shouldBe
          List(Some("2026-01-02 03:04:05"), None)
        engine.replaceTableWithRows("summary", columns, Nil)
        engine.rowCount("summary") shouldBe Some(0L)
      }
    }

    test(s"${name}: should write a stage to a file") {
      withEngine { engine =>
        val ctx       = runStages(engine, "  stage src = from [[1, 'a']] as t(id, name)")
        given Context = ctx
        withTempFile("it's.csv") { path =>
          FileActivationSink().activate(
            ActivationRequest(
              "file",
              Map("path" -> path.path),
              "src",
              tableOf("src"),
              engine.activationSource
            )
          )
          FileSystem.readString(path).trim.linesIterator.toList shouldBe List("id,name", "1,a")
        }
      }
    }

    test(s"${name}: should fail a stage whose query fails") {
      withEngine { engine =>
        intercept[Exception] {
          runStages(engine, "  stage bad = from [['z']] as t(x) | select x::int as x")
        }
      }
    }
  end contract

  contract("wvlet", withWvlet(_))
  contract("duckdb", withDuckDB(_))

  test("wvlet: should append to a saved table") {
    withWvlet { engine =>
      runStages(
        engine,
        """  stage a = from [[1]] as t(x) save to saved
          |  stage b = from [[2]] as t(x) append to saved""".stripMargin
      )
      engine.savedRowCount("saved") shouldBe Some(2L)
    }
  }

  test("wvlet: should call methods in the clauses of a merge") {
    withWvlet { engine =>
      runStages(
        engine,
        """  stage a = from [['a', 1]] as t(x, n) save to merged
          |  stage b = from [['a', -5], ['b', -6]] as t(x, n) append to merged on x
          |    when matched and new.x.upper = 'A' then delete
          |    when unmatched then insert x = new.x.upper, n = new.n.abs""".stripMargin
      )
      engine.savedRowCount("merged") shouldBe Some(1L)
    }
  }

  test("duckdb: should read decimals, dates, and lists as JSON") {
    withDuckDB { engine =>
      val ctx = runStages(
        engine,
        """  stage src = from [[1]] as t(id)
          |    select 12.30 as d, '2026-01-02'::date as day, [1, 2] as xs""".stripMargin
      )
      given Context = ctx
      engine.activationSource.jsonRows(tableOf("src"), 10) shouldBe
        List("""{"d":"12.30","day":"2026-01-02","xs":[1,2]}""")
    }
  }

  test("should reject a file format before writing") {
    val e = intercept[WvletLangException] {
      FlowStageEngine.copyToFileSQL("t", "out.xml", "xml")
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  /** Records statements, and answers queries with one row of text */
  private class RecordingConnector extends SqlConnector:
    val statements = ListBuffer.empty[String]
    override def submit(sql: String)(using QueryProgressMonitor): QueryHandle =
      statements += sql
      DuckDBSqlConnector.completedHandle(
        SqlResult(
          List(DataType.NamedType(wvlet.lang.compiler.Name.termName("n"), DataType.LongType)),
          List(QueryResultRow(List(Some("1"))))
        )
      )

    override def close(): Unit = ()

  test("should replace a table on Trino by dropping it first") {
    val connector = RecordingConnector()
    val engine    = SqlConnectorStageEngine(DBType.Trino, connector)
    runStages(engine, "  stage src = from [[1]] as t(id)")
    connector.statements.size shouldBe 2
    connector.statements(0) shouldBe s"""drop table if exists "${tableOf("src")}""""
    connector.statements(1) shouldContain s"""create table "${tableOf("src")}" as"""
    // A count could scan the whole table
    engine.rowCount(tableOf("src")) shouldBe None
  }

  test("should register a handle while a statement runs") {
    val events      = ListBuffer.empty[String]
    val (flow, ctx) = stagesOf(DBType.Trino, "  stage src = from [[1]] as t(id)")
    SqlConnectorStageEngine(DBType.Trino, RecordingConnector()).createTableAs(
      tableOf("src"),
      flow.stages.head.body.get,
      StatementHooks(_ => events += "register", () => events += "deregister")
    )(using ctx)
    events.toList shouldBe List("register", "deregister")
  }

end FlowStageEngineTest
