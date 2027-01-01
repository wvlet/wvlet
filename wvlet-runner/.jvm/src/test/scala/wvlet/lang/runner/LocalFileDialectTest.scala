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

import wvlet.lang.api.LinePosition
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.lsp.StdLibReference
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.connector.Connector
import wvlet.lang.connector.ConnectorFactory
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.SQLFunction
import wvlet.lang.connector.DBConnector
import wvlet.lang.connector.hive.HiveConfig
import wvlet.lang.connector.hive.HiveConnector
import wvlet.lang.connector.trino.TrinoConfig
import wvlet.lang.connector.trino.TrinoConnector
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.nio.file.Files
import scala.util.Try

/**
  * A query of local files runs on the wvlet engine under any profile, so its functions must be
  * those of the engine, not of the profile's database. The databases here are never contacted
  */
class LocalFileDialectTest extends UniTest:

  private val dir = Files.createTempDirectory("wvlet-local-file-dialect")
  Files.writeString(dir.resolve("one.json"), """[{"id": 1, "age": 24}]""")
  // Keeps the log in the folder
  Files.writeString(dir.resolve("empty.wv"), "")
  Files.writeString(dir.resolve("ages.json"), """[{"id": 1, "age": 10}, {"id": 2, "age": 24}]""")

  // Databases without tables that fail each statement, as nothing listens at port 1
  private trait NoTables extends DBConnector:
    override def sharedCatalogKey: Option[String]                            = None
    override def getCatalogNames: List[String]                               = List("main")
    override def listSchemas(catalog: String): List[Catalog.TableSchema]     = Nil
    override def listFunctions(catalog: String): List[SQLFunction]           = Nil
    override def listTables(c: String, s: String): List[Catalog.TableName]   = Nil
    override def listTableDefs(c: String, s: String): List[Catalog.TableDef] = Nil
    override def getTableDef(c: String, s: String, t: String): Option[Catalog.TableDef] = None

  private class Databases(override val connectorType: String) extends ConnectorFactory:
    override def create(config: ConnectorConfig, workEnv: WorkEnv): Connector =
      val connector =
        connectorType match
          case "hive" =>
            new HiveConnector(HiveConfig(host = "localhost", port = 1), workEnv) with NoTables
          case "trino" =>
            new TrinoConnector(TrinoConfig("main", "default", "localhost:1"), workEnv) with NoTables
      connector.withName(config.name)

  private val standIns = List("hive", "trino").map(Databases(_))

  private class Session(dbType: String) extends AutoCloseable:
    private val workEnv = WorkEnv(dir.toString, logLevel = LogLevel.WARN)
    private val profile = Profile(
      "local-files",
      Seq(
        if dbType == "wvlet" then
          ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true)
        else
          ConnectorConfig(name = dbType, `type` = dbType, default = true)
        ,
        ConnectorConfig(
          name = "app",
          `type` = "oltp",
          properties = Map("ddl" -> "create table ages (id bigint primary key, age bigint);")
        )
      )
    )

    private val provider = ConnectorProvider(
      workEnv,
      ConnectorProvider
        .defaultFactories
        .filterNot(f => standIns.exists(_.connectorType == f.connectorType)) ++ standIns
    )

    private val threads = ThreadManager()
    private val runner  = WvletScriptRunner(
      workEnv,
      WvletScriptRunnerConfig(
        interactive = false,
        profile = profile,
        catalog = Option.when(dbType != "wvlet")("main"),
        schema = Option.when(dbType != "wvlet")("default"),
        precompileSourcePaths = false
      ),
      QueryExecutor(provider, profile, workEnv),
      threads
    )

    /** The rows of the last query, as TSV lines without the header */
    def run(
        q: String,
        selection: QuerySelection = QuerySelection.All,
        line: Int = 0,
        groupPreview: Boolean = false
    ): Seq[String] =
      val position =
        if line == 0 then
          LinePosition.NoPosition
        else
          LinePosition(line, 1)
      val r =
        runner.runStatement(
          QueryRequest(
            query = q,
            querySelection = selection,
            linePosition = position,
            groupPreview = groupPreview
          )
        )(using QueryProgressMonitor.noOp)
      r.getAllErrors.headOption.foreach(throw _)
      r.toTSV.linesIterator.filter(_.nonEmpty).drop(1).toSeq

    override def close(): Unit =
      runner.close()
      threads.close()
      provider.close()

  end Session

  private val engine    = Session("wvlet")
  private val databases = Seq("hive", "trino").map(t => t -> Session(t))

  override def afterAll: Unit = (engine :: databases.map(_._2).toList).foreach(_.close())

  private val ageGroups = "from 'ages.json' select id, (age / 5).to_int * 5 as g"

  for (name, db) <- databases do
    test(s"should round as the engine does in a query of a file under ${name}") {
      db.run(ageGroups) shouldBe Seq("1\t10", "2\t20")
    }

    test(s"should give every stdlib example the engine's result on a file under ${name}") {
      val examples = StdLibReference
        .entries
        .flatMap(_.examples)
        .map(_.trim)
        .distinct
        .filterNot(e => e.startsWith("from ") || e.startsWith("select "))
      def query(e: String) = s"from 'one.json' select ${e} as v"
      // Examples with a new value in each run can't be compared
      val expected = examples.flatMap { e =>
        for
          a <- Try(engine.run(query(e))).toOption
          b <- Try(engine.run(query(e))).toOption
          if a == b
        yield e -> a
      }
      (expected.size > 200) shouldBe true
      val wrong = expected.flatMap { (e, rows) =>
        val actual = Try(db.run(query(e)))
        Option.unless(actual.toOption.contains(rows))(
          s"${e}: expected ${rows.mkString(", ")}, but got ${actual.fold(
              _.getMessage.linesIterator.next(),
              _.mkString(", ")
            )}"
        )
      }
      if wrong.nonEmpty then
        fail(s"${wrong.size} of ${expected.size} differ:\n${wrong.mkString("\n")}")
    }

    test(s"should round as the engine does in a saved file under ${name}") {
      val out = dir.resolve(s"saved-${name}.csv")
      db.run(s"${ageGroups}\nsave to '${out}'")
      Files.readString(out).linesIterator.drop(1).toSeq shouldBe Seq("1,10", "2,20")
    }

    test(s"should round as the engine does in rows written to an OLTP table under ${name}") {
      db.run("from 'ages.json' select id, (age / 5).to_int * 5 as age append to app.ages")
      db.run("from app.ages select id, age order by id") shouldBe Seq("1\t10", "2\t20")
      db.run("from app.ages where id = 2 update age = (24 / 5).to_int")
      db.run("from app.ages where id = 2 select age") shouldBe Seq("4")
    }

    test(s"should round as the engine does in a loop and with a val under ${name}") {
      db.run(s"""val n = 5
           |for i in [5] {
           |  from 'ages.json' select (age / i).to_int * n as g
           |  test _.rows should be {[10], [20]}
           |}""".stripMargin)
    }

    test(s"should round as the engine does beside a statement of ${name} only") {
      val script = s"${ageGroups};\nselect no_such_function_of_the_engine(1) as x"
      db.run(script, QuerySelection.Single, line = 1) shouldBe Seq("1\t10", "2\t20")
    }

    test(s"should round as the engine does in an OLTP table beside a statement of ${name} only") {
      db.run("from [[11, 24]] as t(id, age) append to app.ages")
      val query = "from app.ages where id > 10 select (age / 5).to_int * 5 as g"
      try
        val other = "select no_such_function_of_the_engine(1) as x"
        db.run(s"${query};\n${other}", QuerySelection.Single, line = 1) shouldBe Seq("20")
        // With the models that it reads, and without one that compiles only for the database
        val models =
          s"""model fives = { ${query} }
             |model sums = { from fives select g + 1 as g }
             |model others = { ${other} }
             |from sums;
             |${other}""".stripMargin
        db.run(models, QuerySelection.Single, line = 4) shouldBe Seq("21")
      finally
        db.run("from app.ages where id > 10 delete")
    }

    test(s"should round as the engine does in a val that reads a file or a table under ${name}") {
      // Written with the first warning
      val log      = dir.resolve("target/wvlet-out.log")
      def warnings =
        if Files.exists(log) then
          Files.readString(log).linesIterator.filter(_.contains("with the functions of")).toList
        else
          Nil
      val before = warnings
      db.run("from [[31, 24], [32, 10]] as t(id, age) append to app.ages")
      try
        for
          table <- Seq("app.ages", "'ages.json'")
          // Also beside a statement that compiles only for the database
          other <- Seq("", "\nmodel other = { select no_such_function_of_the_engine(1) as x }")
        do
          db.run(s"""model fives = { from app.ages where age = 24 select (age / 5).to_int as r }
               |val m = (from fives)
               |for i in [1, 2] {
               |  val n = (from ${table} where age = 24 select (age / 5).to_int * i as r)
               |  val both = [(from ${table} where age = 24 select (age / 5).to_int * m as r), n]
               |  from 'one.json' select m as a, n - 4 * i as b, both[1] as c, both[2] - 4 * i as d
               |  test _.rows should be {[4, 0, 16, 0]}
               |}${other}""".stripMargin)
      finally db.run("from app.ages where id > 30 delete")
      warnings shouldBe before
    }

    test(s"should round as the engine does in a selected part of a query under ${name}") {
      val script =
        """from 'ages.json'
          |add (age / 5).to_int as n
          |add n * 5 as g
          |where g > 1000""".stripMargin
      db.run(script, QuerySelection.Subquery, line = 2) shouldBe Seq("1\t10\t2", "2\t24\t4")
    }

    test(s"should round as the engine does in the queries of a loop under ${name}") {
      db.run("""for n in (from 'ages.json' select (age / 5).to_int as n where n = 4) {
        |  from 'one.json' select n as v
        |  test _.rows should be {[4]}
        |}""".stripMargin)
      // 24 / 5 rounds to 5, which would end the loop after its first iteration
      db.run("""for i in [1, 2] until (from 'ages.json' where (age / 5).to_int = 5) {
        |  from 'one.json' select i as v
        |}""".stripMargin) shouldBe Seq("1", "v", "2")
    }

    test(s"should preview the groups of a file as the engine does under ${name}") {
      val query = "from 'ages.json' group by (age / 5).to_int as n"
      db.run(query, groupPreview = true) shouldBe engine.run(query, groupPreview = true)
    }

    test(s"should save to the file that a loop names under ${name}") {
      db.run(s"""for i in [5] {
           |  from 'ages.json' select (age / i).to_int as n save to '${dir}/loop-${name}.csv'
           |}""".stripMargin)
      Files.readString(dir.resolve(s"loop-${name}.csv")).linesIterator.drop(1).toSeq shouldBe
        Seq("2", "4")
    }
  end for

end LocalFileDialectTest
