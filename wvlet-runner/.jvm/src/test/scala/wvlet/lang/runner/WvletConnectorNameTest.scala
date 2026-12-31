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

import wvlet.lang.access.*
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.nio.file.Files

/** Tables of a wvlet engine by the name of its connector, which the profile chooses */
class WvletConnectorNameTest extends UniTest:

  private class Session extends AutoCloseable:
    private val dir = Files.createTempDirectory("wvlet-connector-name")
    Files.writeString(dir.resolve("empty.wv"), "")
    val workEnv = WorkEnv(dir.toString, logLevel = LogLevel.WARN)

    private def engine(name: String, isDefault: Boolean) = ConnectorConfig(
      name = name,
      `type` = "wvlet",
      default = isDefault,
      properties = Map("lstore" -> dir.resolve(s"lake-${name}").toString)
    )

    val profile         = Profile("named", Seq(engine("local", true), engine("other", false)))
    val provider        = ConnectorProvider(workEnv)
    val executor        = QueryExecutor(provider, profile, workEnv)
    private val threads = ThreadManager()
    private val runner  = WvletScriptRunner(
      workEnv,
      WvletScriptRunnerConfig(
        interactive = false,
        profile = profile,
        catalog = None,
        schema = None
      ),
      executor,
      threads
    )

    /** The rows of one statement, as TSV lines without the header */
    def run(q: String): Seq[String] =
      val r = runner.runStatement(QueryRequest(query = q))(using QueryProgressMonitor.noOp)
      r.getAllErrors.headOption.foreach(throw _)
      r.toTSV.linesIterator.filter(_.nonEmpty).drop(1).toSeq

    def newCompiler(): Compiler =
      val compiler = Compiler(
        CompilerOptions(sourceFolders = Nil, workEnv = workEnv, dbType = DBType.Wvlet)
      )
      val engine = profile.defaultEngine
      compiler.setDefaultCatalog(
        ConnectorCatalogs.catalogOf(provider.getConnector(engine), engine, "wvlet", "main")
      )
      ConnectorCatalogs.register(
        compiler,
        profile,
        provider.getConnector,
        c => provider.isEngineType(c.`type`)
      )
      compiler

    override def close(): Unit =
      runner.close()
      threads.close()
      provider.close()

  end Session

  private def withSession(body: Session => Unit): Unit =
    val s = Session()
    try
      s.run("from [[1]] as t(id) save to src")
      body(s)
    finally
      s.close()

  test("should read and write tables by the connector's name") {
    withSession { s =>
      s.run("from local.main.src") shouldBe Seq("1")
      s.run("from local.src") shouldBe Seq("1")
      s.run("from [[7]] as t(id) save to local.main.w1")
      s.run("from [[8]] as t(id) append to local.w1")
      s.run("from w1 order by id") shouldBe Seq("7", "8")
      s.run("describe local.main.w1").size shouldBe 1
      s.run("drop table local.main.w1")
      s.run("show tables") shouldBe Seq("src")
    }
  }

  test("should name schemas by the connector's name") {
    withSession { s =>
      s.run("create schema local.s1")
      s.run("from [[2]] as t(id) save to local.s1.t1")
      s.run("from s1.t1") shouldBe Seq("2")
      s.run("show tables in local.s1") shouldBe Seq("t1")
      s.run("show tables in local") shouldBe Seq("src")
      s.run("show schemas in local").exists(_.contains("s1")) shouldBe true
    }
  }

  test("should take the connector before a schema of the same name, in reads and writes") {
    withSession { s =>
      s.run("create schema local")
      s.run("from [[3]] as t(id) save to local.src")
      s.run("from src") shouldBe Seq("3")
      s.run("from local.src") shouldBe Seq("3")
      s.run("from [[4]] as t(id) save to wvlet.local.src")
      s.run("from src") shouldBe Seq("3")
      s.run("from local.local.src") shouldBe Seq("4")
    }
  }

  test("should keep to the connector's own schemas after `use` of a database") {
    withSession { s =>
      s.run("create schema s1")
      s.run(s"create database '${s.workEnv.path}/prod' as prod")
      s.run("use prod")
      s.run("create schema s1")
      s.run("from [[2]] as t(id) save to src")
      s.run("from [[3]] as t(id) save to prod.s1.t1")
      s.run("drop schema local.s1")
      s.run("from prod.s1.t1") shouldBe Seq("3")
      s.run("from src") shouldBe Seq("2")
      s.run("from local.src") shouldBe Seq("1")
      s.run("use local")
      s.run("from src") shouldBe Seq("1")
      s.run("show schemas in local").exists(_.contains("s1")) shouldBe false
    }
  }

  test("should show the history of a table that has the connector's name") {
    withSession { s =>
      s.run("from [[1]] as t(id) save to local")
      s.run("show versions in local").size shouldBe 1
    }
  }

  test("should read the columns that a script saved by the connector's name") {
    withSession { s =>
      Seq("src", "local.src", "local.main.src").foreach { to =>
        Seq("src", "local.src", "local.main.src").foreach { from =>
          val unit = CompilationUnit.fromWvletString(
            s"from [[1, 'x']] as t(id, name) save to ${to}\n;\nfrom ${from} select name"
          )
          val compiler = s.newCompiler()
          val result   = compiler.compileSingleUnit(unit)
          result.reportAllErrors
          s.executor.executeSingle(unit, result.context).getAllErrors.map(_.getMessage) shouldBe Nil
          s.run("from [[1]] as t(id) save to src")
        }
      }
    }
  }

  test("should run a flow that reads and writes by the connector's name") {
    withSession { s =>
      s.run("flow F = { stage a = from local.main.src | save to local.main.w }\nrun flow F")
      s.run("from w") shouldBe Seq("1")
    }
  }

  test("should not take the table of another wvlet connector for its own") {
    withSession { s =>
      Seq("from other.main.src", "from [[1]] as t(id) save to other.main.w").foreach { q =>
        refusals shouldContain intercept[WvletLangException](s.run(q)).statusCode
      }
      s.run("use connector other")
      s.run("from [[2]] as t(id) save to src")
      s.run("from other.main.src") shouldBe Seq("2")
      s.run("from local.main.src") shouldBe Seq("1")
    }
  }

  private val refusals = Set(
    StatusCode.PERMISSION_DENIED,
    StatusCode.TABLE_NOT_FOUND,
    StatusCode.SCHEMA_NOT_FOUND,
    StatusCode.CATALOG_NOT_FOUND
  )

  test("should apply the grants of a table by every name") {
    withSession { s =>
      s.run("from [[5]] as t(id) save to secrets")
      s.run("create schema local")
      s.run("from [[6]] as t(id) save to wvlet.local.src")
      s.run("create schema other")
      s.run("from [[6]] as t(id) save to wvlet.other.src")
      val compiler                                     = s.newCompiler()
      val access                                       = InMemoryAccessControl(AccessPolicy())
      def rows(p: Principal, q: String): Seq[Seq[Any]] =
        compiler.setAccessControl(p, access)
        val unit   = CompilationUnit.fromWvletString(q)
        val result = compiler.compileSingleUnit(unit)
        if result.hasFailures then
          throw result.failureException
        def flatten(r: QueryResult): Seq[QueryResult] =
          r match
            case l: QueryResultList =>
              l.list.flatMap(flatten)
            case p: PlanResult =>
              flatten(p.result)
            case other =>
              Seq(other)
        val all = flatten(s.executor.executeSingle(unit, result.context))
        all.flatMap(_.getError).headOption.foreach(throw _)
        all
          .collect { case t: TableRows =>
            t.rows.map(_.values.toSeq)
          }
          .flatten
      def run(p: Principal, q: String): Unit = rows(p, q)
      Seq(
        "grant run_job on org acme to org acme",
        "grant usage on catalog wvlet to user alice",
        "grant usage on schema local.main to user alice",
        "grant read on table local.main.src to user alice",
        "grant write on table local.src to user alice"
      ).foreach(run(Principal.admin, _))

      val alice = Principal("alice", org = Some("acme"))
      // Listed by the access check for users, and by the engine for admins
      Seq(alice, Principal.admin).foreach { p =>
        rows(p, "show tables in local").contains(Seq("src")) shouldBe true
      }
      Seq("src", "main.src", "local.src", "local.main.src", "wvlet.main.src").foreach { t =>
        run(alice, s"from ${t}")
        run(alice, s"from [[9]] as t(id) append to ${t}")
      }
      // The engine takes another wvlet connector's name for a schema
      def refuses(q: String): Unit =
        refusals shouldContain intercept[WvletLangException](run(alice, q)).statusCode
      refuses("from [[9]] as t(id) append to other.src")
      s.run("from wvlet.other.src") shouldBe Seq("6")

      Seq("secrets", "local.secrets", "local.main.secrets", "wvlet.local.src").foreach { t =>
        refuses(s"from ${t}")
        refuses(s"from [[9]] as t(id) append to ${t}")
      }
      s.run("from src select count(*) as c") shouldBe Seq("6")
      s.run("from wvlet.local.src") shouldBe Seq("6")
      s.run("from secrets") shouldBe Seq("5")
    }
  }

  test("refuse to drop a table of another connector") {
    val s = Session()
    try
      s.run("use connector other")
      s.run("from [[1]] as t(id) save to kept")
      s.run("use connector local")
      val e = intercept[WvletLangException](s.run("drop table other.main.kept if exists"))
      e.getMessage shouldContain "use connector other"
      // Its own name still works
      s.run("drop table local.main.none if exists")
      s.run("use connector other")
      s.run("from kept") shouldBe Seq("1")
      s.run("drop table other.main.kept")
    finally
      s.close()
  }

end WvletConnectorNameTest
