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

import wvlet.lang.access.Principal
import wvlet.lang.access.Privilege
import wvlet.lang.access.SecurableObject
import wvlet.lang.api.StatusCode
import wvlet.lang.api.v1.frontend.FrontendApi.QueryInfoRequest
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.server.job.MachineConfig
import wvlet.lang.test.DocBlock
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.test.UniTest

import java.nio.file.Files

/**
  * Runs the `wvlet` blocks of the pages about a server with users, on servers with the settings
  * files that the pages show, as the people that the pages name. A statement that a grant allows
  * has to be refused before it. `DocPagesTest` runs the pages that need no server.
  *
  * The roles of locations are left out: `TwoOrgsServerTest` has a store that checks them.
  */
class DocServerPagesTest extends UniTest:
  import DocServerPagesTest.*

  private val s3           = FakeS3Server()
  private val policyBefore = RemoteAccess.policy

  override def afterAll: Unit =
    RemoteAccess.setProcessPolicy(policyBefore)
    s3.close()

  private val profile: Profile =
    val p = Profile.defaultWvletProfile
    p.copy(connectors =
      p.connectors
        .map(c =>
          c.copy(properties =
            c.properties ++
              Map(
                "s3Endpoint"  -> s3.url,
                "s3Region"    -> "us-east-1",
                "s3PathStyle" -> true,
                "s3Anonymous" -> true
              )
          )
        )
    )

  /** The rows of the last statement, or the code and message of the error */
  private type Answer = Either[(StatusCode, String), Seq[Seq[String]]]

  /** A server with these settings files, each a name with its text */
  private class Server(files: Map[String, String], allowRemote: Seq[String] = Nil):
    private val home     = Files.createTempDirectory("wv-doc-server")
    private val settings = Files.createDirectory(home.resolve("server"))
    for (name, text) <- files do
      Files.writeString(settings.resolve(name), text)

    val config: WvletServerConfig = ServerFiles(settings.toString)
      .load(WvletServerOptions())
      .copy(
        workDir = Files.createDirectory(home.resolve("work")).toString,
        host = "127.0.0.1",
        jobsDir = Some(home.resolve("jobs").toString),
        projectsDir = Some(home.resolve("projects").toString),
        // The people here come without a sign-in
        authToken = Some("doc-server-token"),
        allowRemote = allowRemote
      )

    def withSession[A](body: Session => A): A = WvletServer
      .testDesign(config)
      .bindInstance[Profile](profile)
      .withSession(s => body(Session(s.build[QueryService], config)))

  private class Session(service: QueryService, config: WvletServerConfig):
    def jobsDir: String = config.resolvedJobsDir

    def ask(as: Principal, query: String): Answer =
      val id =
        service
          .enqueue(QueryRequest(query = query, querySelection = QuerySelection.All), as)
          .queryId
      val deadline = System.currentTimeMillis() + 60000
      var d        = service.detail(id)
      while !d.summary.status.isFinished do
        if System.currentTimeMillis() > deadline then
          fail(s"Timed out: ${query}")
        Thread.sleep(5)
        d = service.detail(id)
      d.errors.headOption match
        case Some(e) =>
          Left(e.statusCode -> e.message)
        case None =>
          val rows = service.fetchNext(QueryInfoRequest(id, "0"), as).result.toSeq.flatMap(_.rows)
          Right(rows.map(_.map(String.valueOf)))

    def run(as: Principal, query: String): Seq[Seq[String]] =
      ask(as, query) match
        case Right(rows) =>
          rows
        case Left((code, message)) =>
          fail(s"${as.user}: ${query}\n${code}: ${message}")

    /** The query must fail because of the grants. Another error, such as a typo, is no refusal */
    def refused(as: Principal, query: String, codes: Set[StatusCode] = refusals): Unit =
      ask(as, query) match
        case Left((code, _)) if codes(code) =>
        case other                          =>
          fail(s"${as.user} should be refused: ${query}\n${other}")

    /** Runs a block with grants, which must be what lets each of these people run the query */
    def grants(as: Principal, block: String)(allowed: (Principal, String)*): Unit =
      allowed.foreach(refused(_, _))
      run(as, block)
      allowed.foreach(run(_, _))

    def holds(p: Principal, privilege: Privilege, on: SecurableObject): Boolean = config
      .loadAccessControl()
      .check(p, on, privilege)

    /** The same for a privilege that no query uses */
    def grantsPrivilege(as: Principal, block: String)(
        allowed: (Principal, Privilege, SecurableObject)*
    ): Unit =
      def held = allowed.map(holds(_, _, _))
      held shouldBe allowed.map(_ => false)
      run(as, block)
      held shouldBe allowed.map(_ => true)

  end Session

  /** A page whose `wvlet` blocks are all to be taken by a text in them */
  private class Page(path: String):
    private val blocks   = DocBlock.extract(Files.readString(DocBlock.docs.resolve(path)))
    private val examples = blocks.filter(b =>
      b.lang == "wvlet" && !b.hasMark("run") && !b.hasMark("skip")
    )

    private val taken = Set.newBuilder[Int]

    private def only(found: List[DocBlock], text: String): DocBlock =
      if found.size != 1 then
        fail(s"'${text}' is in ${found.size} blocks of ${path}: ${found.map(_.line)}")
      found.head

    def block(text: String): String =
      val b = only(examples.filter(_.code.contains(text)), text)
      taken += b.line
      b.code

    /** The settings file that the page shows, with the text in it */
    def file(name: String, text: String): String =
      only(
        blocks.filter(b => b.title.exists(_.endsWith(s"/${name}")) && b.code.contains(text)),
        text
      ).code

    def settings(text: String): String =
      only(blocks.filter(b => b.lang.startsWith("json") && b.code.contains(text)), text).code

    def checkAllTaken(): Unit =
      val lines = taken.result()
      examples.map(_.line).filterNot(lines) shouldBe Nil

  end Page

  private def withoutRoles(locations: String): String = LocationConfig
    .parse(locations)
    .paths
    .map((name, path) => s""""${name}": {"path": "${path}"}""")
    .mkString("""{"locations": {""", ", ", "}}")

  test("should run the examples of usage:team-server.md") {
    val page   = Page("usage/team-server.md")
    val server = Server(
      Map(
        "server.jsonc"    -> page.file("server.jsonc", "oidcOrgClaim"),
        "access.json"     -> page.file("access.json", "run_job"),
        "locations.jsonc" -> withoutRoles(page.file("locations.jsonc", "acme_files"))
      )
    )
    server.withSession { s =>
      val admin  = Principal("admin@example.com")
      val ann    = Principal("ann@example.com", groups = Set("acme-data"), org = Some("acme"))
      val amy    = Principal("amy@example.com", groups = Set("acme-data"), org = Some("acme"))
      val gus    = Principal("gus@example.com", groups = Set("globex-data"), org = Some("globex"))
      val orders = "s3://acme-bucket/files/orders.parquet"
      s.run(admin, s"from [[1, 'pen'], [2, 'ink']] as t(id, product) save to '${orders}'")

      val create = page.block("create database 's3://lake-bucket/acme/sales'")
      val folder = page.block("grant create on org acme")
      s.refused(ann, create)
      s.grants(admin, folder)(ann -> s"from '${orders}'")
      s.run(admin, folder.replace("acme", "globex"))

      s.run(ann, create)
      s.run(ann, page.block("save to sales.main.orders"))
      s.refused(gus, "from sales.main.orders", notFound)
      s.grants(ann, page.block("grant read on database sales to group"))(
        amy -> "from sales.main.orders"
      )
      s.run(gus, "create database 's3://lake-bucket/globex/support' as support")

      s.run(ann, page.block("create schema sales.shared"))
      s.run(ann, page.block("save to sales.shared.products"))
      val shared = "from sales.shared.products"
      s.refused(gus, shared, notFound)
      s.run(ann, page.block("grant usage on database sales to org globex"))
      s.run(gus, s"${shared} order by product") shouldBe Seq(Seq("ink", "1"), Seq("pen", "1"))

      // The lines of the check, each with what the comment beside it says
      val lines =
        page
          .block("show catalogs")
          .linesIterator
          .map { l =>
            val i = l.indexOf("--")
            l.take(i).trim -> l.drop(i + 2).trim
          }
          .toList
      lines.map(_._2.takeWhile(_ != ' ')) shouldBe List("sales", "not", "PERMISSION_DENIED", "only")
      val List(catalogs, hidden, denied, tables) = lines.map(_._1): @unchecked
      s.run(gus, catalogs).map(_.head) shouldContain "sales"
      s.refused(gus, hidden, notFound)
      s.refused(gus, denied, Set(StatusCode.PERMISSION_DENIED))
      s.run(gus, tables).flatten.filter(_.startsWith("sales")) shouldBe Seq("sales.shared.products")

      s.run(ann, page.block("revoke read on table"))
      s.refused(gus, shared, Set(StatusCode.PERMISSION_DENIED))
      // The page says that the names stay
      s.run(gus, "show tables in sales.shared").flatten shouldContain "products"
    }
    page.checkAllTaken()
  }

  test("should run the examples of usage:remote-server.md") {
    val page   = Page("usage/remote-server.md")
    val runJob =
      """{"admins": ["admin@example.com"],
        | "grants": [{"privilege": "run_job", "on": "org acme", "to": "org acme"}]}""".stripMargin
    val admin                                 = Principal("admin@example.com")
    def person(name: String, groups: String*) = Principal(
      s"${name}@example.com",
      groups = groups.toSet,
      org = Some("acme")
    )
    val alice = person("alice", "analysts")

    // Files, databases, and machines
    val server = Server(
      Map(
        "server.jsonc"    -> page.file("server.jsonc", "oidcClientId"),
        "access.json"     -> runJob,
        "locations.jsonc" -> page.file("locations.jsonc", "\"hr\"")
      ),
      allowRemote = Seq("s3://my-bucket/raw/", "s3://my-bucket/lake/")
    )
    server.withSession { s =>
      val dana  = person("dana")
      val erin  = person("erin", "exporters")
      val etl   = person("etl")
      val dev   = person("dev", "developers")
      val files = "from 's3://my-bucket/sales/2026/*.parquet'"
      for path <- Seq("sales/2026/a.parquet", "hr/a.parquet") do
        s.run(admin, s"from [[1, 'finished']] as t(id, status) save to 's3://my-bucket/${path}'")

      // The server writes no file outside of a location
      s3.store
        .put(
          ObjectUri("my-bucket", "raw/orders.parquet"),
          s3.store.get(ObjectUri("my-bucket", "hr/a.parquet"))
        )

      s.grants(admin, page.block("grant read on location hr"))(
        alice -> files,
        dana  -> "from 's3://my-bucket/hr/a.parquet'"
      )
      s.refused(alice, "from 's3://my-bucket/hr/a.parquet'", Set(StatusCode.PERMISSION_DENIED))

      s.run(admin, "from [[1, 'finished'], [2, 'open']] as t(id, status) save to orders")
      s.run(admin, "grant usage on catalog wvlet to org acme")
      s.run(admin, "grant read on schema wvlet.main to org acme")
      s.grants(admin, page.block("grant write on location sales to group exporters"))(
        erin -> page.block("save to 's3://my-bucket/sales/export/orders.parquet'")
      )
      s.run(alice, "from 's3://my-bucket/sales/export/orders.parquet'") shouldBe
        Seq(Seq("1", "finished"))

      s.run(admin, page.block("create database 's3://my-bucket/lake/sales'"))
      s.refused(alice, "from sales.orders", notFound)
      s.run(alice, "show catalogs").map(_.head) shouldNotContain "sales"
      s.grants(admin, page.block("grant read on database sales to group"))(
        alice -> "from sales.orders"
      )
      s.refused(dana, "from sales.orders", notFound)

      s.grants(admin, page.block("grant create on org acme to group"))(
        alice -> "create database 's3://my-bucket/sales/mine' as mine"
      )
      s.run(alice, "grant read on database mine to user 'dana@example.com'")

      val memory = SecurableObject.schema("memory", "main")
      s.grantsPrivilege(admin, page.block("grant create on schema memory.main"))(
        (etl, Privilege.usage, SecurableObject.catalog("memory")),
        (etl, Privilege.create, memory)
      )

      // The names of the page's machines and pools
      val machines = MachineConfig.parse(page.file("machines.jsonc", "bench-1")).machines.keySet
      machines shouldContain "bench-1"
      s.grantsPrivilege(admin, page.block("grant serve on machine"))(
        (dev, Privilege.run_task, SecurableObject.machine("bench-1")),
        (Principal("bench-1-runner"), Privilege.serve, SecurableObject.machine("bench-1"))
      )
      MachineConfig.parse(page.settings("\"launcher\": \"local\"")).pools.keySet shouldContain
        "small"
      s.grantsPrivilege(admin, page.block("grant run_task on machine small"))(
        (dev, Privilege.run_task, SecurableObject.machine("small"))
      )
    }

    // The server has written the usage once it stopped
    server.withSession { s =>
      val usage = page.block("wvlet_server.query_usage")
      s.refused(alice, usage.replace("<jobs-dir>", s.jobsDir))
      s.run(admin, usage.replace("<jobs-dir>", s.jobsDir)).map(_.take(2)) shouldContain
        Seq("acme", "alice@example.com")
    }

    // Changing the policy that the page shows. Its groups are in the file
    val lake = Files.createTempDirectory("wv-doc-lake")
    Server(
      Map(
        "server.jsonc" -> page.file("server.jsonc", "oidcClientId"),
        "access.json"  -> page.file("access.json", "orgAdmins")
      )
    ).withSession { s =>
      val aliceOfFile = Principal("alice@example.com", org = Some("acme"))
      val bob         = Principal("bob@example.com", org = Some("acme"))
      val daily       = "sales.analytics.daily"
      s.run(admin, s"create database '${lake}/sales' as sales")
      s.run(admin, "create schema sales.analytics")
      s.run(admin, s"from [[1]] as t(id) save to ${daily}")
      s.run(bob, s"from ${daily}")
      s.run(aliceOfFile, s"from ${daily} where id = 1 delete")
      s.grants(admin, page.block("revoke write on table"))(
        bob -> s"from [[2]] as t(id) append to ${daily}"
      )
      s.holds(
        Principal("ci-finance"),
        Privilege.deploy,
        SecurableObject.project("finance_etl")
      ) shouldBe true
      s.refused(
        aliceOfFile,
        s"from ${daily} where id = 2 delete",
        Set(StatusCode.PERMISSION_DENIED)
      )
      s.run(bob, s"from ${daily}") shouldBe Seq(Seq("2"))
    }
    page.checkAllTaken()
  }

end DocServerPagesTest

object DocServerPagesTest:
  private val notFound: Set[StatusCode] = Set(
    StatusCode.TABLE_NOT_FOUND,
    StatusCode.SCHEMA_NOT_FOUND,
    StatusCode.CATALOG_NOT_FOUND
  )

  private val refusals: Set[StatusCode] = notFound + StatusCode.PERMISSION_DENIED

end DocServerPagesTest
