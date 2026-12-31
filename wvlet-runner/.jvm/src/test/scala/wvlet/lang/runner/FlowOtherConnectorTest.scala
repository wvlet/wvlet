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
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.connector.JdbcDriver
import wvlet.lang.runner.FlowRunLauncher.LoadedFlows
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.util.Properties
import scala.util.Using

/** Flows of a work folder that read tables of the profile's other connectors */
class FlowOtherConnectorTest extends UniTest:

  private class Project(files: Map[String, String], engineName: String = "wvlet"):
    val dir: Path      = Files.createTempDirectory("wvlet-flow-connectors")
    val database: Path = dir.resolve("app.db")

    // Before WorkEnv: a folder without a .wv file keeps its target in the user's cache
    (files + ("empty.wv" -> "")).foreach((name, text) => Files.writeString(dir.resolve(name), text))
    val workEnv: WorkEnv = WorkEnv(dir.toString, logLevel = LogLevel.WARN)

    val profile: Profile = Profile(
      "connectors",
      Seq(
        ConnectorConfig(
          name = engineName,
          `type` = "wvlet",
          properties = Map("lstore" -> dir.resolve("lake").toString)
        ),
        ConnectorConfig(
          name = "duck",
          `type` = "duckdb",
          properties = Map("path" -> database.toString)
        ),
        ConnectorConfig(
          name = "broken",
          `type` = "duckdb",
          properties = Map("path" -> dir.resolve("no/such/folder/x.db").toString)
        )
      ).map(c => c.withDefault(c.name == engineName))
    )

    /** Runs SQL on the database file, which fails while this process has it open to write */
    def sql(statement: String): Unit =
      Using.resource(JdbcDriver.duckdb.connect(s"jdbc:duckdb:${database}")) { conn =>
        Using.resource(conn.createStatement())(_.execute(statement))
      }

    def openReadOnly(): Unit =
      val readOnly = Properties()
      readOnly.setProperty("duckdb.read_only", "true")
      java.sql.DriverManager.getConnection(s"jdbc:duckdb:${database}", readOnly).close()

    def load(): LoadedFlows = FlowRunLauncher.loadFlows(dir.toString, workEnv, Some(profile))

    def run(name: String, loaded: LoadedFlows = load()): FlowExecutionResult =
      Using.resource(FlowRunStore.ofType(FlowRunStore.STORE_TYPE_FILE, workEnv)) { store =>
        FlowRunLauncher.execute(loaded, name, profile, workEnv, store)
      }

    /** The rows that a stage delivered to a file */
    def rows(file: String): List[String] =
      Files
        .readString(dir.resolve(file))
        .linesIterator
        .map(_.replace(" ", ""))
        .filter(_.nonEmpty)
        .toList

    def out(file: String): String = s"activate('file', path: '${dir.resolve(file)}', format: 'csv')"

  end Project

  private def check(r: FlowExecutionResult): Unit =
    r.stageResults.flatMap(_.error).map(_.getMessage) shouldBe Nil
    r.hasError shouldBe false

  test("should read a table of another connector, by its short and full names") {
    val p = Project(Map.empty)
    Files.writeString(
      p.dir.resolve("f.wv"),
      s"""flow Read = {
         |  stage big = from duck.main.t1 where id > 1
         |  stage joined = from big | join duck.t1 as b on big.id = b.id | select b.id, b.name
         |  stage sent = from joined | ${p.out("out.csv")}
         |}""".stripMargin
    )
    p.sql("create table t1 as select * from (values (1, 'a'), (2, 'b')) t(id, name)")
    val loaded = p.load()
    // Loaded flows don't keep the database open. DuckDB rejects another mode while it is
    p.openReadOnly()
    check(p.run("Read", loaded))
    p.rows("out.csv") shouldBe List("id,name", "2,b")
  }

  test("should name the catalog of a DuckDB connector as DuckDB does") {
    Seq("my.app.db", "main.db", "plain", "a b.db", ".hidden.db", "My-App.duckdb").foreach { file =>
      val path   = Files.createTempDirectory("wvlet-duckdb-names").resolve(file).toString
      val config = ConnectorConfig(
        name = "duck",
        `type` = "duckdb",
        properties = Map("path" -> path)
      )
      val actual =
        Using.resource(JdbcDriver.duckdb.connect(s"jdbc:duckdb:${path}")) { conn =>
          Using.resource(conn.createStatement()) { stmt =>
            val rs = stmt.executeQuery("select current_database()")
            rs.next()
            rs.getString(1)
          }
        }
      ConnectorCatalogs.catalogNameOf(config) shouldBe actual
      ConnectorCatalogs.catalogNameOf(config.copy(catalog = Some("c"))) shouldBe "c"
    }
    Seq(Map.empty, Map("path" -> ":memory:")).foreach { properties =>
      ConnectorCatalogs.catalogNameOf(
        ConnectorConfig(name = "d", `type` = "duckdb", properties = properties)
      ) shouldBe "memory"
    }
  }

  test(
    "should read a stage engine's own table by its connector's name, as it is when the stage runs"
  ) {
    Seq("wvlet", "local").foreach { engine =>
      val p = Project(
        Map("f.wv" -> s"""flow One = { stage a = from [[1]] as t(id) | save to src }
            |flow Two = {
            |  stage a = from [[1, 'x']] as t(id, name) | save to src
            |  stage b = from ${engine}.main.src | save to copied
            |    depends on a
            |}
            |flow Check = { stage c = from copied | select name | save to names }""".stripMargin),
        engineName = engine
      )
      check(p.run("One"))
      check(p.run("Two"))
      check(p.run("Check"))
    }
  }

  test("should run the flows of a file that names a connector that can't be opened") {
    val p = Project(Map("f.wv" -> """flow Ok = { stage a = from [[1]] as t(id) }
            |flow Bad = { stage a = from broken.main.t1 }""".stripMargin))
    val loaded = p.load()
    loaded.flows.map(_._2.name.name) shouldBe List("Ok", "Bad")
    check(p.run("Ok", loaded))
    p.run("Bad", loaded).stageResults.flatMap(_.error).head.getMessage shouldContain
      "broken.main.t1"
  }

  test("should fail a stage that reads a missing table") {
    val p = Project(Map("f.wv" -> "flow Missing = { stage a = from duck.main.nope }"))
    val r = p.run("Missing")
    r.hasError shouldBe true
    r.stageResults.flatMap(_.error).head.getMessage shouldContain "nope"
  }

  test("should deliver the rows of a stage that runs on another connector") {
    val p = Project(Map.empty)
    Files.writeString(
      p.dir.resolve("f.wv"),
      s"""flow Send = {
         |  stage sent in duck = from [[1, 'a'], [2, 'b']] as t(id, name) | ${p.out("out.csv")}
         |}""".stripMargin
    )
    check(p.run("Send"))
    p.rows("out.csv") shouldBe List("id,name", "1,a", "2,b")
  }

end FlowOtherConnectorTest
