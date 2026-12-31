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
package wvlet.lang.runner.access

import wvlet.lang.access.*
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.*
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.nio.file.Files

/** Queries of a user on DuckDB, which runs the generated SQL as its text says */
class RawSQLAccessTest extends UniTest:
  private val workEnv = WorkEnv(path = ".", logLevel = LogLevel.WARN)
  private val folder  = Files.createTempDirectory("raw-sql-access")
  private val profile = Profile(
    "two-databases",
    Seq(
      ConnectorConfig("d1", "duckdb", catalog = Some("memory"), schema = Some("main")),
      ConnectorConfig("d2", "duckdb", catalog = Some("other"), schema = Some("main")).withProperty(
        "path",
        folder.resolve("other.duckdb").toString
      )
    )
  )

  private val access = InMemoryAccessControl(
    AccessPolicy(grants =
      Seq(
        "run_job on org acme to org acme",
        "usage on catalog memory to user alice",
        "usage on schema memory.main to user alice",
        "usage on catalog other to user alice",
        "usage on schema other.main to user alice",
        "read on table other.main.d2_orders to user alice",
        "read on table memory.main.acl_orders to user alice"
      ).map { s =>
        val Array(priv, rest) = s.split(" on ")
        val Array(on, to)     = rest.split(" to ")
        Grant(Privilege.parse(priv), SecurableObject.parse(on), Grantee.parse(to))
      }
    )
  )

  private val alice    = Principal("alice", org = Some("acme"))
  private val provider = ConnectorProvider(workEnv)

  override def afterAll: Unit =
    provider.close()
    Files.deleteIfExists(folder.resolve("other.duckdb"))
    Files.deleteIfExists(folder)

  private def withRunner[A](body: ((Principal, String) => Seq[Seq[Any]]) => A): A =
    val executor = QueryExecutor(provider, profile, workEnv)
    val engine   = profile.defaultEngine
    val compiler = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = workEnv, dbType = engine.dbType)
    )
    compiler.setDefaultCatalog(
      ConnectorCatalogs.catalogOf(executor.getConnector(engine), engine, "memory", "main")
    )
    compiler.setDefaultConnectionName(engine.name)
    ConnectorCatalogs.register(compiler, profile, executor.getConnector, executor.isEngineConnector)

    def flatten(q: QueryResult): Seq[QueryResult] =
      q match
        case l: QueryResultList =>
          l.list.flatMap(flatten)
        case p: PlanResult =>
          flatten(p.result)
        case other =>
          Seq(other)

    def run(principal: Principal, text: String): Seq[Seq[Any]] =
      compiler.setAccessControl(principal, access)
      val unit   = CompilationUnit.fromWvletString(text)
      val result = compiler.compileSingleUnit(unit)
      if result.hasFailures then
        throw result.failureException
      val all = flatten(executor.executeSingle(unit, result.context))
      all.flatMap(_.getError).headOption.foreach(throw _)
      all
        .collect { case t: TableRows =>
          t.rows.map(_.values.toSeq)
        }
        .lastOption
        .getOrElse(Nil)

    try
      run(
        Principal.admin,
        """from [['mine']] as t(v) save to acl_orders
          |from [['hidden']] as t(v) save to acl_hidden""".stripMargin
      )
      body(run)
    finally
      executor.close()

  end withRunner

  private val hidden = "(select max(v) from acl_hidden)"

  test("should not read a table through raw SQL that the user may not send") {
    withRunner { run =>
      run(alice, "from acl_orders") shouldBe Seq(Seq("mine"))
      intercept[WvletLangException](run(alice, s"from acl_orders select zz\"${hidden}\" as m"))
        .statusCode shouldBe StatusCode.SYNTAX_ERROR
      for q <- Seq(
          s"from acl_orders select sql\"${hidden}\" as m",
          "from json\"(select * from acl_hidden)\"",
          s"def leak: string = sql\"${hidden}\"\nfrom acl_orders select leak as m",
          s"type string = {\n  def trim: string = sql\"${hidden}\"\n}\nfrom acl_orders select v.trim as m"
        )
      do
        intercept[WvletLangException](run(alice, q)).statusCode shouldBe
          StatusCode.PERMISSION_DENIED
      run(
        Principal.admin,
        s"def leak: string = sql\"${hidden}\"\nfrom acl_orders select leak as m"
      ) shouldBe Seq(Seq("hidden"))
    }
  }

  test("should read and write the schema that use schema chose") {
    withRunner { run =>
      val admin = Principal.admin
      run(admin, "create schema mine")
      run(admin, "from [['in mine']] as t(v) save to mine.acl_hidden")
      val grants = Seq("usage on schema memory.mine", "read on schema memory.mine").map { s =>
        val Array(priv, on) = s.split(" on ")
        Grant(Privilege.parse(priv), SecurableObject.parse(on), Grantee.User("alice"))
      }
      access.grantAll(grants)
      // In one script, the table was looked up before the switch
      intercept[WvletLangException](run(alice, "use schema mine\nfrom acl_hidden"))
        .statusCode shouldBe StatusCode.PERMISSION_DENIED
      run(alice, "use schema mine")
      run(alice, "from acl_hidden") shouldBe Seq(Seq("in mine"))
      run(alice, "from acl_hidden select acl_hidden.v") shouldBe Seq(Seq("in mine"))
      run(admin, "with acl_x as { from acl_hidden }\nfrom acl_x") shouldBe Seq(Seq("in mine"))
      run(alice, "from main.acl_orders where v not in (from acl_hidden)") shouldBe Seq(Seq("mine"))

      run(admin, "from [['new']] as t(v) save to acl_hidden")
      run(admin, "from [['more']] as t(v) append to acl_hidden")
      run(admin, "from acl_hidden where v = 'new' delete")
      run(admin, "from mine.acl_hidden") shouldBe Seq(Seq("more"))
      run(admin, "from main.acl_hidden") shouldBe Seq(Seq("hidden"))
      run(admin, "rename table acl_hidden to acl_renamed")
      run(admin, "drop table acl_renamed")
      run(admin, "from main.acl_hidden") shouldBe Seq(Seq("hidden"))
      run(admin, "use schema main")
      run(admin, "from acl_hidden") shouldBe Seq(Seq("hidden"))
      run(admin, "drop schema mine")
    }
  }

  test("should not run the text of a comment") {
    withRunner { run =>
      run(
        alice,
        "---\n*/ select v from acl_hidden union all /*\n---\nfrom acl_orders\nselect 'mine' as v"
      ) shouldBe Seq(Seq("mine"))
      run(
        alice,
        "/* /* */ from [['a']] as t(x) where x = '*/ select v from acl_hidden -- '"
      ) shouldBe Nil
    }
  }

  test("should not read another connection's table through the name of a readable one") {
    withRunner { run =>
      run(
        Principal.admin,
        """use connector d2
          |from [['d2', 1]] as t(v, w) save to acl_orders
          |from [['d2o']] as t(v) save to d2_orders
          |use connector d1""".stripMargin
      )
      for q <- Seq(
          "from acl_orders select v",
          "from main.acl_orders",
          "transaction {\n  use connector d2\n  from acl_orders\n}",
          "model m = { from acl_orders }\nfrom m"
        )
      do
        intercept[WvletLangException](run(alice, s"use connector d2\n${q}")).statusCode shouldBe
          StatusCode.PERMISSION_DENIED
      run(alice, "use connector d2\nfrom d2.main.d2_orders") shouldBe Seq(Seq("d2o"))
      run(Principal.admin, "use connector d1")
      run(alice, "from acl_orders") shouldBe Seq(Seq("mine"))
    }
  }

end RawSQLAccessTest
