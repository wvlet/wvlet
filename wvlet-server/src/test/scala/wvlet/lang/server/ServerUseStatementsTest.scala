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

import wvlet.lang.access.AccessPolicy
import wvlet.lang.access.Grant
import wvlet.lang.access.Grantee
import wvlet.lang.access.InMemoryAccessControl
import wvlet.lang.access.Principal
import wvlet.lang.access.Privilege
import wvlet.lang.access.SecurableObject
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.QueryResultList
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.WvletScriptRunnerConfig
import wvlet.lang.runner.activity.InMemoryItemStore
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.test.UniTest

import java.nio.file.Files
import scala.concurrent.duration.Duration

/**
  * `use database` and `use branch` of one client of a server, which must not change what the names
  * in another client's statements mean
  */
class ServerUseStatementsTest extends UniTest:
  private given QueryProgressMonitor = QueryProgressMonitor.noOp

  private val carol = Principal("carol", org = Some("acme"))

  // Those of an object without a grant
  private val refusals = Set(
    StatusCode.PERMISSION_DENIED,
    StatusCode.TABLE_NOT_FOUND,
    StatusCode.SCHEMA_NOT_FOUND,
    StatusCode.CATALOG_NOT_FOUND
  )

  private class Server(
      properties: Map[String, Any],
      policy: Option[AccessPolicy] = None,
      idleTimeout: Duration = ScriptRunnerSessions.DefaultIdleTimeout,
      clock: () => Long = () => System.currentTimeMillis()
  ) extends AutoCloseable:
    private val workEnv = WorkEnv(path = Files.createTempDirectory("wv-use").toString)
    private val engine  = ConnectorConfig(
      name = "wvlet",
      `type` = "wvlet",
      default = true,
      properties = properties
    )

    private val provider      = ConnectorProvider(workEnv)
    private val threadManager = ThreadManager()
    private val config        =
      val c = WvletScriptRunnerConfig(
        interactive = false,
        profile = Profile(name = "server", connectors = Seq(engine)),
        catalog = None,
        schema = None
      )
      policy.fold(c)(p => c.withAccessControl(InMemoryAccessControl(p)))

    val sessions = ScriptRunnerSessions(
      workEnv,
      config,
      provider,
      threadManager,
      TaskQueue(InMemoryItemStore()),
      idleTimeout,
      clock = clock
    )

    def result(client: String, query: String, principal: Principal = Principal.admin): QueryResult =
      sessions
        .runnerFor(Some(client), principal = principal)
        .runStatement(QueryRequest(query = query, querySelection = QuerySelection.All))

    /** Fails for want of a grant, where an object without one may look as if it weren't there */
    def refused(client: String, query: String, principal: Principal): Unit =
      result(client, query, principal).getError match
        case Some(e: WvletLangException) if refusals.contains(e.statusCode) =>
        case other                                                          =>
          fail(s"${query}: ${other}")

    /** The rows of the last statement of `query`, as text */
    def run(client: String, query: String, principal: Principal = Principal.admin): Seq[String] =
      val r = result(client, query, principal)
      r.getError.foreach(e => throw e)
      val last =
        r match
          case l: QueryResultList =>
            l.list.last
          case other =>
            other
      last.toTSV.linesIterator.drop(1).filter(_.nonEmpty).toSeq

    override def close(): Unit =
      sessions.close()
      threadManager.close()
      provider.close()

  end Server

  private def tempFolder(name: String): String =
    Files.createTempDirectory("wv-use-db").resolve(name).toString

  private def withServer[A](body: Server => A): A = withServer(None)(body)

  private def withServer[A](policy: Option[AccessPolicy], storage: String = "lstore")(
      body: Server => A
  ): A =
    val s = Server(Map(storage -> tempFolder("own")), policy)
    try body(s)
    finally s.close()

  test("should keep use database to the client that ran it") {
    withServer { s =>
      s.run("a", "from [[1]] as t(id) save to events")
      s.run("a", s"create database '${tempFolder("other")}' as other")
      s.run("a", "from [[2]] as t(id) save to other.main.events")
      s.run("a", "use database other")

      s.run("a", "from events") shouldBe Seq("2")
      s.run("b", "from events") shouldBe Seq("1")
      s.run("b", "from [[10]] as t(id) append to events")
      s.run("b", "from [[11]] as t(id) save to made")
      s.run("a", "from [[20]] as t(id) append to events")

      s.run("b", "from wvlet.main.events order by id") shouldBe Seq("1", "10")
      s.run("b", "from other.main.events order by id") shouldBe Seq("2", "20")
      s.run("b", "from wvlet.main.made") shouldBe Seq("11")
      s.run("b", "show tables") shouldBe Seq("events", "made")
      s.run("a", "show tables") shouldBe Seq("events")

      // A client that comes back to its session finds its choice, and can take it back
      s.run("a", "from events order by id") shouldBe Seq("2", "20")
      s.run("a", "use database wvlet")
      s.run("a", "from events order by id") shouldBe Seq("1", "10")
    }
  }

  test("should keep use branch to the client that ran it") {
    withServer { s =>
      s.run("a", "from [[1]] as t(id) save to events")
      s.run("a", "create branch dev")
      s.run("a", "use branch dev")
      s.run("a", "from [[2]] as t(id) append to events")
      s.run("a", "from [['x']] as t(name) save to only_dev")

      s.run("b", "from events") shouldBe Seq("1")
      s.result("b", "from only_dev").isSuccess shouldBe false
      s.run("b", "show tables") shouldBe Seq("events")
      s.run("b", "from [[3]] as t(id) append to events")
      // The branch and main have a table of one name with other columns
      s.run("b", "from [[7, 8]] as t(p, q) save to only_dev")

      s.run("a", "from events order by id") shouldBe Seq("1", "2")
      s.run("a", "from only_dev select name") shouldBe Seq("x")
      s.run("b", "from events order by id") shouldBe Seq("1", "3")
      s.run("b", "from only_dev select q") shouldBe Seq("8")
      s.run("a", "show tables") shouldBe Seq("events", "only_dev")

      s.run("a", "use branch main")
      s.run("a", "from events order by id") shouldBe Seq("1", "3")
      s.run("a", "from only_dev select q") shouldBe Seq("8")
    }
  }

  test("should keep the schemas and dropped tables of a branch to its client") {
    withServer { s =>
      s.run("a", "from [[1]] as t(id) save to events")
      s.run("a", "create schema s")
      s.run("a", "from [[1]] as t(id) save to s.t")
      s.run("a", "create branch dev\nuse branch dev")
      s.run("a", "drop table events")
      s.run("a", "from [['x']] as t(name) save to s.t")
      s.run("a", "create schema only_dev")
      s.run("a", "from [[3]] as t(id) save to only_dev.t")

      s.result("a", "from events").isSuccess shouldBe false
      s.run("a", "from s.t select name") shouldBe Seq("x")
      s.run("a", "from only_dev.t") shouldBe Seq("3")
      s.run("b", "from events") shouldBe Seq("1")
      s.run("b", "from s.t select id") shouldBe Seq("1")
      s.result("b", "from only_dev.t").isSuccess shouldBe false
      s.run("b", "show tables in s") shouldBe Seq("t")

      s.run("a", "use branch main")
      s.run("a", "from events") shouldBe Seq("1")
      s.run("a", "from s.t select id") shouldBe Seq("1")
    }
  }

  test("should switch the branch of the connector's schema alone with a database per schema") {
    withServer(None, storage = "lstoreSchemas") { s =>
      s.run("a", "from [[1]] as t(id) save to events")
      s.run("a", "from [[1]] as t(id) save to s.t")
      s.run("a", "create branch dev\nuse branch dev")
      s.run("a", "from [[2]] as t(id) append to events")
      s.run("b", "from [[3]] as t(id) append to s.t")

      s.run("a", "from events order by id") shouldBe Seq("1", "2")
      s.run("b", "from events") shouldBe Seq("1")
      s.run("a", "from s.t order by id") shouldBe Seq("1", "3")
    }
  }

  test("should run a flow on the database and branch of its client") {
    val flow =
      """flow copy = {
        |  stage src = from events
        |  stage out = from src
        |    append to copies
        |}
        |run flow copy""".stripMargin
    withServer { s =>
      s.run("a", "from [[1]] as t(id) save to events")
      s.run("a", "create branch dev\nuse branch dev")
      s.run("a", "from [[2]] as t(id) save to events")
      s.run("a", flow)
      s.run("b", flow)
      s.run("a", "from copies") shouldBe Seq("2")
      s.run("b", "from copies") shouldBe Seq("1")

      s.run("a", s"create database '${tempFolder("other")}' as other")
      s.run("a", "from [[3]] as t(id) save to other.main.events")
      s.run("a", "use database other")
      s.run("a", flow)
      s.run("b", flow)
      s.run("a", "from other.main.copies") shouldBe Seq("3")
      s.run("b", "from copies") shouldBe Seq("1", "1")
    }
  }

  test("should refuse to drop a branch that another client is on") {
    withServer { s =>
      s.run("a", "from [[1]] as t(id) save to events")
      s.run("a", "create branch dev\nuse branch dev")
      s.result("b", "drop branch dev").getError.get.getMessage shouldContain
        "in use by another session"
      s.run("a", "from [[2]] as t(id) append to events")
      s.run("a", "from events order by id") shouldBe Seq("1", "2")

      s.run("a", "use branch main")
      s.run("b", "drop branch dev")
    }
  }

  test("should drop the branch of a client that ended") {
    var now = 0L
    val s   = Server(
      Map("lstore" -> tempFolder("own")),
      idleTimeout = Duration(200, "ms"),
      clock = () => now
    )
    try
      s.run("a", "from [[1]] as t(id) save to events\ncreate branch dev\nuse branch dev")
      now += 300
      s.run("b", "drop branch dev")
      s.run("b", "from events") shouldBe Seq("1")
    finally
      s.close()
  }

  test("should keep the branch of a client while its statement runs longer than the idle time") {
    var now = 0L
    val s   = Server(
      Map("lstore" -> tempFolder("own")),
      idleTimeout = Duration(200, "ms"),
      clock = () => now
    )
    try
      s.run("a", "from [[1]] as t(id) save to events\ncreate branch dev\nuse branch dev")
      s.sessions
        .withRunner(Some("a")) { _ =>
          now += 300
          s.result("b", "drop branch dev").isSuccess shouldBe false
        }
      s.run("a", "from [[2]] as t(id) append to events")
      s.run("a", "from events order by id") shouldBe Seq("1", "2")
      s.run("b", "from events") shouldBe Seq("1")
    finally
      s.close()
  }

  test("should give two clients on one branch the same tables") {
    withServer { s =>
      s.run("a", "from [[1]] as t(id) save to events")
      s.run("a", "create branch dev")
      s.run("a", "use branch dev")
      s.run("b", "use branch dev")
      s.run("a", "from [[2]] as t(id) append to events")
      s.run("b", "from events order by id") shouldBe Seq("1", "2")
      s.run("b", "from [[3]] as t(id) save to made")
      s.run("a", "from made") shouldBe Seq("3")
      s.run("c", "from events") shouldBe Seq("1")
    }
  }

  test("should keep the branch of an imported database to the client that chose it") {
    withServer { s =>
      s.run("a", "from [[1]] as t(id) save to events")
      s.run("a", s"create database '${tempFolder("other")}' as other")
      s.run("a", "from [[2]] as t(id) save to other.main.events")
      s.run("a", "use database other\ncreate branch dev\nuse branch dev")
      s.run("a", "from [[3]] as t(id) append to events")

      s.run("a", "from events order by id") shouldBe Seq("2", "3")
      s.run("b", "from other.main.events") shouldBe Seq("2")
      // The branch is one of the imported database alone
      s.run("a", "from wvlet.main.events") shouldBe Seq("1")
      s.run("b", "from [[4]] as t(id) append to events")
      s.run("a", "from wvlet.main.events order by id") shouldBe Seq("1", "4")
    }
  }

  test("should run a transaction block on the database and branch of its client") {
    withServer { s =>
      s.run("a", "from [[1]] as t(id) save to events")
      s.run("a", "create branch dev")
      s.run("a", "use branch dev")
      s.run(
        "a",
        """transaction {
          |  from [[2]] as t(id) append to events
          |  from [[5]] as t(id) save to in_block
          |}""".stripMargin
      )
      s.run("b", "transaction { from [[3]] as t(id) append to events }")

      s.run("a", "from events order by id") shouldBe Seq("1", "2")
      s.run("a", "from in_block") shouldBe Seq("5")
      s.run("b", "from events order by id") shouldBe Seq("1", "3")
      s.result("b", "from in_block").isSuccess shouldBe false
    }
  }

  test("should share imports and tables in memory between clients, also with one on a branch") {
    withServer { s =>
      s.run("a", "from [[1]] as t(id) save to events")
      s.run("a", "create branch dev")
      s.run("a", "use branch dev")
      s.run("b", s"create database '${tempFolder("late")}' as late")
      s.run("b", "from [[9]] as t(id) save to late.main.t9")
      s.run("a", "from late.main.t9") shouldBe Seq("9")
      s.run("b", "import database ':memory:' as mem")
      s.run(
        "b",
        """use database mem
          |table k = {
          |  id: long primary key
          |}
          |create table k
          |use database wvlet""".stripMargin
      )
      s.run("a", "from [[1]] as t(id) append to mem.main.k")
      // The constraint that client b declared holds for client a too
      s.result("a", "from [[1]] as t(id) append to mem.main.k").isSuccess shouldBe false
      s.run("b", "from mem.main.k") shouldBe Seq("1")
    }
  }

  test("should not let use database of an admin change the names of other users") {
    val main   = SecurableObject.schema("wvlet", "main")
    val policy = AccessPolicy(grants =
      Seq(
        Grant(Privilege.run_job, SecurableObject.org("acme"), Grantee.Org("acme")),
        Grant(Privilege.usage, SecurableObject.catalog("wvlet"), Grantee.User("carol")),
        Grant(Privilege.usage, main, Grantee.User("carol")),
        Grant(
          Privilege.read,
          SecurableObject.table("wvlet", "main", "events"),
          Grantee.User("carol")
        )
      )
    )
    withServer(Some(policy)) { s =>
      s.run("a", "from [[1]] as t(id) save to events")
      s.run("a", s"create database '${tempFolder("other")}' as other")
      s.run("a", "from [[2]] as t(id) save to other.main.events")
      s.run("c", "from events", carol) shouldBe Seq("1")
      s.run("a", "use database other")
      s.run("a", "from events") shouldBe Seq("2")
      s.run("c", "from events", carol) shouldBe Seq("1")
      s.refused("c", "from other.main.events", carol)
      // Not without usage on it
      s.refused("c", "use database other", carol)
      s.run("a", "create branch dev\nuse branch dev")
      s.run("a", "use database wvlet\ncreate branch dev\nuse branch dev")
      s.run("a", "from [[5]] as t(id) append to events")
      s.run("c", "from events", carol) shouldBe Seq("1")
    }
  }

  test("should let a user switch the database for their own client only") {
    val dave = Principal("dave", org = Some("acme"))
    def on(user: Principal, grants: (Privilege, SecurableObject)*): Seq[Grant] = grants.map(
      (p, o) => Grant(p, o, Grantee.User(user.user))
    )
    val own    = SecurableObject.catalog("wvlet")
    val other  = SecurableObject.catalog("other")
    val policy = AccessPolicy(grants =
      Seq(Grant(Privilege.run_job, SecurableObject.org("acme"), Grantee.Org("acme"))) ++
        // carol may do everything in the other database, and dave everything in the connector's own
        on(carol, Privilege.usage -> own, Privilege.ownership -> other) ++
        on(dave, Privilege.ownership -> own, Privilege.usage -> other)
    )
    val flow =
      """flow copy = {
        |  stage src = from events
        |  stage out = from src
        |    append to copies
        |}
        |run flow copy""".stripMargin
    val block = "transaction { from [[4]] as t(id) append to events }"
    withServer(Some(policy)) { s =>
      s.run("a", "from [[1]] as t(id) save to events")
      s.run("a", s"create database '${tempFolder("other")}' as other")
      s.run("a", "from [[2]] as t(id) save to other.main.events")
      s.refused("c", "from events", carol)
      // The compilers of these clients didn't see the import
      s.run("c", "use other", carol)
      s.run("d", "use database other", dave)
      s.run("c", "from events", carol) shouldBe Seq("2")
      s.run("c", "show tables", carol) shouldBe Seq("events")
      s.run("a", "from events") shouldBe Seq("1")

      // A block and a flow run on the database too, and are refused without a grant on it
      s.run("c", block, carol)
      s.run("c", flow, carol)
      s.run("a", "from other.main.copies order by id") shouldBe Seq("2", "4")
      s.run("a", "from events") shouldBe Seq("1")
      for q <- Seq("from events", "from other.events", "from main.events") do
        s.run("c", s"${q} order by id", carol) shouldBe Seq("2", "4")
        s.refused("d", q, dave)
      s.refused("d", block, dave)
      s.refused("d", "drop table events", dave)
      s.run("c", "from events save to dropped", carol)
      s.run("c", "drop table dropped", carol)
      s.run("d", flow, dave).mkString shouldContain "failed"
      s.run("a", "from other.main.events order by id") shouldBe Seq("2", "4")
      s.run("a", "from other.main.copies order by id") shouldBe Seq("2", "4")

      // Together with a branch, which stays with the client as well
      s.run("a", "use database other\ncreate branch dev\nuse database wvlet")
      s.run("c", "use branch dev", carol)
      s.run("c", "from [[5]] as t(id) append to events", carol)
      s.run("c", "from events order by id", carol) shouldBe Seq("2", "4", "5")
      s.run("a", "from other.main.events order by id") shouldBe Seq("2", "4")
      s.refused("d", "use branch dev\nfrom events", dave)

      s.run("d", "use database wvlet", dave)
      s.run("d", "from events", dave) shouldBe Seq("1")
      s.run("d", block, dave)
      s.run("a", "from events order by id") shouldBe Seq("1", "4")
    }
  }

end ServerUseStatementsTest
