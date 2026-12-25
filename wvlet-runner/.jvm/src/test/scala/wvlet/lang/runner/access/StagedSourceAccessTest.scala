/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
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
import wvlet.lang.catalog.LazyCatalog
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.connector.Connector
import wvlet.lang.connector.ConnectorFactory
import wvlet.lang.connector.ToolResult
import wvlet.lang.connector.ToolSpec
import wvlet.lang.runner.*
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.json.JSON
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

/**
  * Reading tables of other connectors under a policy: the grants on the tables decide, not grants
  * on the tables a statement makes to hold their rows
  */
class StagedSourceAccessTest extends UniTest:
  private val workEnv = WorkEnv(path = ".", logLevel = LogLevel.WARN)
  private val app     = ConnectorConfig(
    name = "app",
    `type` = "oltp",
    properties = Map("ddl" -> """create table accounts (id bigint primary key, balance bigint);
          |create table secrets (id bigint primary key, v text);""".stripMargin)
  )

  private val engine = ConnectorConfig(name = "wvlet", `type` = "wvlet")
  private val duckdb = ConnectorConfig(
    name = "dw",
    `type` = "duckdb",
    catalog = Some("memory"),
    schema = Some("main")
  )

  private val bots = Seq("bot", "other_bot").map(n => ConnectorConfig(name = n, `type` = "bot"))

  // The texts that the bots were given, which is the start of a table's rows when a flow delivers one
  private val delivered = scala.collection.mutable.ListBuffer.empty[String]

  private object BotFactory extends ConnectorFactory:
    override def connectorType: String                                        = "bot"
    override def isEngine: Boolean                                            = false
    override def create(config: ConnectorConfig, workEnv: WorkEnv): Connector =
      new Connector:
        override def name: String          = config.name
        override def connectorType: String = "bot"
        override def close(): Unit         = ()
        override def tools: Seq[ToolSpec]  = Seq(
          ToolSpec(
            "ping",
            "",
            JSON
              .parse("""{"properties": {"text": {"type": "string"}}}""")
              .asInstanceOf[JSON.JSONObject]
          )
        )
        override def invoke(tool: String, args: JSON.JSONObject): ToolResult =
          args.get("text").foreach(t => delivered += t.toString)
          ToolResult(JSON.JSONString("pong"))

  private val alice = Principal("alice", org = Some("acme"))

  /** Runs statements with `default` as the engine */
  private class Runner(default: ConnectorConfig):
    private val profile = Profile(
      "staged",
      (Seq(engine, duckdb, app) ++ bots).map(c => c.withDefault(c.name == default.name))
    )

    private val provider = ConnectorProvider(
      workEnv,
      factories = ConnectorProvider.defaultFactories :+ BotFactory
    )

    private val executor = QueryExecutor(provider, profile, workEnv)
    private val compiler = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = workEnv, dbType = default.dbType)
    )

    private def catalogNameOf(c: ConnectorConfig) = c.catalog.getOrElse(c.name)

    profile
      .connectors
      .foreach { c =>
        compiler.addConnectorCatalog(
          c.name,
          LazyCatalog(
            catalogNameOf(c),
            c.dbType,
            () => ConnectorCatalogs.catalogOf(executor.getConnector(c), c, catalogNameOf(c), "main")
          ),
          "main"
        )
      }

    compiler.setDefaultCatalog(
      ConnectorCatalogs.catalogOf(
        executor.getConnector(profile.defaultEngine),
        profile.defaultEngine,
        catalogNameOf(default),
        "main"
      )
    )

    compiler.setDefaultSchema("main")
    compiler.setDefaultConnectionName(default.name)

    private val access = InMemoryAccessControl(
      AccessPolicy(grants =
        Seq(
          Grant(Privilege.run_job, SecurableObject.org("acme"), Grantee.Org("acme")),
          Grant(Privilege.usage, SecurableObject.catalog("app"), Grantee.User("alice")),
          Grant(Privilege.usage, SecurableObject.schema("app", "main"), Grantee.User("alice")),
          Grant(
            Privilege.read,
            SecurableObject.table("app", "main", "accounts"),
            Grantee.User("alice")
          ),
          Grant(Privilege.usage, SecurableObject.connection("bot"), Grantee.User("alice")),
          Grant(Privilege.usage, SecurableObject.catalog("memory"), Grantee.User("alice")),
          Grant(Privilege.usage, SecurableObject.schema("memory", "main"), Grantee.User("alice")),
          Grant(
            Privilege.read,
            SecurableObject.table("memory", "main", "orders"),
            Grantee.User("alice")
          ),
          // All tables of the engine, as an analyst's own work area may be granted
          Grant(Privilege.usage, SecurableObject.catalog("wvlet"), Grantee.User("alice")),
          Grant(Privilege.ownership, SecurableObject.schema("wvlet", "main"), Grantee.User("alice"))
        )
      )
    )

    def run(principal: Principal, text: String): Seq[Seq[Any]] =
      compiler.setAccessControl(principal, access)
      val unit   = CompilationUnit.fromWvletString(text)
      val result = compiler.compileSingleUnit(unit)
      if result.hasFailures then
        throw result.failureException
      def flatten(q: QueryResult): Seq[QueryResult] =
        q match
          case l: QueryResultList =>
            l.list.flatMap(flatten)
          case p: PlanResult =>
            flatten(p.result)
          case other =>
            Seq(other)
      val all = flatten(executor.executeSingle(unit, result.context))
      all.flatMap(_.getError).headOption.foreach(throw _)
      all
        .collect { case t: TableRows =>
          t.rows.map(_.values.toSeq)
        }
        .lastOption
        .getOrElse(Nil)

    def failure(text: String): StatusCode =
      intercept[WvletLangException](run(alice, text)).statusCode

    def close(): Unit =
      executor.close()
      provider.close()

    run(Principal.admin, "append to app.accounts { from [[1, 10], [2, 20]] as t(id, balance) }")
    run(Principal.admin, "append to app.secrets { from [[1, 'x']] as t(id, v) }")

  end Runner

  private def withRunner(default: ConnectorConfig)(body: Runner => Unit): Unit =
    val r = Runner(default)
    try body(r)
    finally r.close()

  Seq(engine, duckdb).foreach { default =>
    test(s"should read a granted table of another connector on ${default.name}") {
      withRunner(default) { r =>
        r.run(alice, "from app.accounts select id, balance order by id") shouldBe
          Seq(Seq(1L, 10L), Seq(2L, 20L))
        r.run(alice, "model rich = { from app.accounts where balance > 10 }\nfrom rich select id")
          .shouldBe(Seq(Seq(2L)))
        r.failure("from app.secrets") shouldBe StatusCode.PERMISSION_DENIED
        r.failure("from app.accounts join app.secrets on accounts.id = secrets.id") shouldBe
          StatusCode.PERMISSION_DENIED
      }
    }
  }

  test("should read a granted table through a part that runs on its SQL connector") {
    withRunner(engine) { r =>
      r.run(
        Principal.admin,
        """use connector dw
          |from [[1, 'a'], [2, 'b']] as t(id, item) save to orders
          |from [[1]] as t(id) save to salaries
          |use connector wvlet""".stripMargin
      )
      r.run(
        alice,
        """from dw.orders
          |join app.accounts on orders.id = accounts.id
          |where item = 'b'
          |select item, balance""".stripMargin
      ) shouldBe Seq(Seq("b", 20L))
      r.failure("from dw.salaries") shouldBe StatusCode.PERMISSION_DENIED
    }
  }

  test("should not find another statement's table, even with read on its schema") {
    withRunner(engine) { r =>
      Seq(
        "__wv_src_app_secrets_01",
        "__WV_SRC_app_secrets_01",
        "__wv_part_dw_01",
        "__wv_flow_01_stage",
        "__wv_flow_01_stage__src1",
        "__wv_call_01",
        "_wv_copy_01"
      ).foreach { t =>
        r.run(Principal.admin, s"from [[1]] as t(id) save to `${t}`")
        r.failure(s"from `${t}`") shouldBe StatusCode.TABLE_NOT_FOUND
        r.failure(s"from main.`${t}`") shouldBe StatusCode.TABLE_NOT_FOUND
        r.failure(s"describe `${t}`") shouldBe StatusCode.TABLE_NOT_FOUND
        r.failure(s"from `${t}` describe") shouldBe StatusCode.TABLE_NOT_FOUND
        r.failure(s"append to `${t}` { from [[2]] as t(id) }") shouldBe StatusCode.TABLE_NOT_FOUND
        r.failure(s"drop table `${t}`") shouldBe StatusCode.TABLE_NOT_FOUND
        r.run(Principal.admin, s"from `${t}`") shouldBe Seq(Seq(1))
      }
      r.run(Principal.admin, "from [[1]] as t(id) save to shared")
      r.run(alice, "from shared") shouldBe Seq(Seq(1))
      r.run(alice, "from shared describe") shouldBe Seq(Seq("id", "int"))
      r.run(alice, "show tables").flatten shouldBe Seq("shared")
      r.run(Principal.admin, "show tables").flatten.size shouldBe 7
    }
  }

  Seq(engine, duckdb).foreach { default =>
    test(s"should read the summary of a flow run on ${default.name}") {
      withRunner(default) { r =>
        val flow =
          """flow rich = {
            |  stage big = from app.accounts where balance > 10
            |  stage ids = from big select id
            |}
            |flow leak = {
            |  stage all = from app.secrets
            |}
            |""".stripMargin
        r.run(alice, s"${flow}\nrun flow rich\nselect stage, state") shouldBe
          Seq(Seq("big", "success"), Seq("ids", "success"))
        r.run(alice, s"${flow}\nrun flow leak\nselect state") shouldBe Seq(Seq("failed"))
      }
    }

    test(s"should deliver a stage and a run summary on ${default.name}") {
      withRunner(default) { r =>
        delivered.clear()
        r.run(
          alice,
          """flow told with { on_finish: activate('bot', tool: 'ping') } = {
            |  stage big = from app.accounts where balance > 10
            |  stage send = from big | activate('bot', tool: 'ping')
            |}
            |run flow told
            |select state""".stripMargin
        ) shouldBe Seq(Seq("success"), Seq("success"))
        delivered.size shouldBe 2
        delivered.head shouldContain "20"
        delivered.last shouldContain "told"
      }
    }

    test(s"should read the result of a tool call on ${default.name}") {
      withRunner(default) { r =>
        r.run(alice, "call bot.ping()\nselect status") shouldBe Seq(Seq("ok"))
        r.failure("call other_bot.ping()") shouldBe StatusCode.PERMISSION_DENIED
        // Not even with usage of the connection: they decide which files this process reads
        Seq("add_files", "remove_files").foreach { p =>
          r.failure(s"call bot.${p}('t', files: '/data/a.mpc1')") shouldBe
            StatusCode.PERMISSION_DENIED
        }
      }
    }
  }

end StagedSourceAccessTest
