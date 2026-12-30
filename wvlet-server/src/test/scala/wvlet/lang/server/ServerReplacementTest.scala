package wvlet.lang.server

import wvlet.lang.api.v1.flow.FlowApi
import wvlet.lang.runner.FlowRunRecord
import wvlet.lang.api.v1.access.AccessApi.AuditEventListRequest
import wvlet.lang.api.v1.frontend.FrontendRPC
import wvlet.lang.api.v1.job.JobListRequest
import wvlet.lang.compiler.WvletProject
import wvlet.lang.runner.connector.ProjectClient
import wvlet.lang.runner.connector.WvletServerClient
import wvlet.lang.server.auth.ApiKeyAuthenticator
import wvlet.lang.server.state.StateOwnership
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*
import wvlet.uni.test.UniTest

import java.io.File
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.util.concurrent.TimeUnit

/** Servers whose state is in a bucket (`stateStore`), each on a host with a disk of its own */
class ServerReplacementTest extends UniTest:
  private val (alice, root) = ("alice-key", "root-key")
  private val orders        = File("spec/tpch/data/orders.parquet").getAbsolutePath
  private val http          = HttpClient.newHttpClient()

  /** A server on a new host, which has nothing but the operator's settings */
  private class Host(s3: FakeS3Server, files: Map[String, String] = Map.empty, storage: String = "")
      extends AutoCloseable:
    private val home = Files.createTempDirectory("replaced-host").toRealPath()
    private val work = Files.createDirectory(home.resolve("work"))

    private def write(name: String, text: String): Unit =
      val p = home.resolve(name)
      Files.createDirectories(p.getParent)
      Files.writeString(p, text)

    write(
      "server/server.jsonc",
      """{"stateStore": "s3://state/wvlet", "allowRemote": ["s3://state/open/"]}"""
    )

    write(
      "server/api-keys.json",
      Seq((alice, "alice", false), (root, "root", true))
        .map { (k, user, admin) =>
          s"""{"sha256": "${ApiKeyAuthenticator.sha256Hex(k)}", "user": "${user}",
             |  "org": "acme", "admin": ${admin}}""".stripMargin
        }
        .mkString("""{"keys": [""", ",", "]}")
    )

    write(
      "server/access.json",
      """{"grants": [
        |  {"privilege": "run_job", "on": "org acme", "to": "org acme"},
        |  {"privilege": "usage", "on": "catalog wvlet", "to": "org acme"},
        |  {"privilege": "usage", "on": "schema wvlet.main", "to": "org acme"}
        |]}""".stripMargin
    )

    write(
      "profiles.json",
      s"""{"profiles": [{"name": "local", "connectors": [
         |  {"name": "wvlet", "type": "wvlet", "catalog": "wvlet", "schema": "main",
         |   "properties": {"tables": {"orders": "${orders}"}, "s3Endpoint": "${s3.url}",
         |                  "s3Region": "us-east-1", "s3PathStyle": true${storage}}}]}]}"""
        .stripMargin
    )

    files.foreach((name, text) => write(s"server/${name}", text))

    val server: ServerProcess = ServerProcess.startWith(
      home,
      home,
      work,
      FakeS3Server.environment() ++
        Map("AWS_ENDPOINT_URL" -> s3.url, "AWS_ENDPOINT_URL_S3" -> s3.url),
      "--port",
      "0",
      "--profile",
      "local"
    )

    lazy val url: String = s"http://localhost:${server.awaitPort()}"

    def send(path: String, key: String = root, body: Option[String] = None): (Int, String) =
      val r = HttpRequest
        .newBuilder(URI.create(s"${url}${path}"))
        .timeout(Duration.ofSeconds(60))
        .header("Authorization", s"Bearer ${key}")
      body.fold(r.GET())(b => r.POST(HttpRequest.BodyPublishers.ofString(b)))
      val a = http.send(r.build(), HttpResponse.BodyHandlers.ofString())
      (a.statusCode(), a.body())

    /** The answer to a query, which holds its status and errors */
    def query(key: String, q: String): String =
      send(
        "/v1/queries",
        key,
        Some(JSONObject(Seq("query" -> JSONString(q), "waitMillis" -> JSONLong(30000))).toJSON)
      )._2

    /** The answer to a query with the pages of its rows, which may not be in the first answer */
    def rowsOf(key: String, q: String): String =
      def field(text: String, name: String): Option[String] =
        JSON.parse(text) match
          case o: JSONObject =>
            o.get(name)
              .collect { case JSONString(s) =>
                s
              }
          case _ =>
            None
      val first = query(key, q)
      Iterator
        .iterate(Option(first)) { answer =>
          for
            text  <- answer
            token <- field(text, "nextPageToken")
            id    <- field(first, "queryId")
          yield send(
            s"/v1/queries/${id}/results",
            key,
            Some(JSONObject(Seq("pageToken" -> JSONString(token))).toJSON)
          )._2
        }
        .takeWhile(_.isDefined)
        .take(10)
        .flatten
        .mkString("\n")

    /** The id and the secret of a new token */
    def newToken(key: String): (String, String) =
      val (status, text) = send("/v1/tokens", key, Some("""{"name": "job", "expiresInDays": 7}"""))
      if status != 200 then
        fail(s"No token: ${status} ${text}")
      JSON.parse(text) match
        case o: JSONObject =>
          (o.get("id"), o.get("token")) match
            case (Some(JSONString(id)), Some(JSONString(token))) =>
              (id, token)
            case _ =>
              fail(text)
        case _ =>
          fail(text)

    def revoke(id: String): Unit = send(s"/v1/tokens/${id}/revoke", root, Some(""))._1 shouldBe 200

    def rpc[A](f: FrontendRPC.RPCSyncClient => A): A =
      val c = WvletServerClient.newRPCClient(url, Some(root))
      try f(c)
      finally c.close()

    def deploy(): Unit =
      val dir = Files.createDirectory(home.resolve("project"))
      Files.writeString(dir.resolve("wvlet.json"), """{"name": "etl"}""")
      Files.writeString(
        dir.resolve("f.wv"),
        """flow yearly with { schedule: cron('0 0 1 1 *') } = {
          |  stage a = from [[1]] as t(x)
          |}
          |flow fill = {
          |  stage s = from [[42]] as t(x) save to answers
          |}""".stripMargin
      )
      val c = ProjectClient(url, Some(root))
      try c.deploy(WvletProject.of(dir.toString)).revision shouldBe 1
      finally c.close()

    def kill(): Unit = server.process.destroyForcibly().waitFor()

    def signal(name: String): Unit =
      ProcessBuilder("kill", s"-${name}", server.process.pid().toString).start().waitFor() shouldBe
        0

    override def close(): Unit = kill()

  end Host

  private def withS3[A](body: FakeS3Server => A): A =
    val s3 = FakeS3Server()
    try body(s3)
    finally s3.close()

  private def withHost[A](s3: FakeS3Server): (Host => A) => A = withHost(Host(s3))

  private def withHost[A](h: Host)(body: Host => A): A =
    try
      h.url
      body(h)
    catch
      case e: Throwable =>
        warn(s"The server's output:\n${h.server.output.takeRight(6000)}")
        throw e
    finally
      h.close()

  private def eventually(what: String)(cond: => Boolean): Unit =
    val deadline = System.currentTimeMillis() + 60_000
    while !cond && System.currentTimeMillis() < deadline do
      Thread.sleep(100)
    if !cond then
      fail(s"Timed out waiting for ${what}")

  private val read     = "from orders select o_orderkey limit 1"
  private val finished = "\"status\":\"FINISHED\""

  test("go on with everything on a host with an empty disk after the server was killed") {
    withS3 { s3 =>
      val shared           = "s3://state/open/sales"
      val (token, revoked) =
        withHost(s3) { a =>
          a.query(alice, read).contains(finished) shouldBe false
          a.query(root, "grant read on table wvlet.main.orders to user alice") shouldContain
            finished
          a.query(alice, read) shouldContain finished
          a.query(
            root,
            s"create database '${shared}' as sales\nfrom [[7]] as t(x) save to sales.main.seven"
          ) shouldContain finished
          a.deploy()
          val (_, kept)  = a.newToken(alice)
          val (id, gone) = a.newToken(alice)
          a.query(gone, read) shouldContain finished
          a.revoke(id)
          a.send("/v1/tokens/list", gone, Some(""))._1 shouldBe 401
          // At once, with no time to write anything behind
          a.kill()
          (kept, gone)
        }
      withHost(s3) { b =>
        // The token, and the grant of its user
        b.query(token, read) shouldContain finished
        b.send("/v1/tokens/list", revoked, Some(""))._1 shouldBe 401
        b.query(root, "from sales.main.seven") shouldContain finished
        b.rpc(_.ProjectApi.listProjects).map(_.name) shouldBe List("etl")
        eventually("the schedule")(b.server.output.contains("Scheduled 1 flow(s) of etl"))
        val events = b.rpc(_.AccessApi.listAuditEvents(AuditEventListRequest(limit = 1000))).events
        Seq("grant", "create_token", "revoke_token").foreach { kind =>
          events.map(_.kind) shouldContain kind
        }
        events.filter(_.kind == "grant").map(_.user) shouldBe List("root")
        b.rpc(_.JobApi.listJobs(JobListRequest())).jobs.size > 1 shouldBe true
        // And it can change them
        b.query(root, "revoke read on table wvlet.main.orders from user alice") shouldContain
          finished
        b.query(token, read).contains(finished) shouldBe false
      }
    }
  }

  test("count what an org read on another server, which took over or replaced its host") {
    withS3 { s3 =>
      def host(): Host = Host(
        s3,
        Map("server.jsonc" -> """{"stateStore": "s3://state/wvlet", "maxOrgInputPerDay": "10KB"}""")
      )
      val large                       = "from orders agg o_totalprice.sum as s"
      def usageOn(h: Host)            = h.send("/v1/usage", root, Some("{}"))._2
      def refusedBy(h: Host): Boolean =
        val answer = h.query(root, "from [[1]] as t(x)")
        answer.contains("RESOURCE_EXHAUSTED") && answer.contains("maxOrgInputPerDay")
      withHost(host()) { a =>
        // The control
        a.query(root, "from [[1]] as t(x)") shouldContain finished
        a.query(root, large) shouldContain "maxOrgInputPerDay"
        refusedBy(a) shouldBe true
        // The end of a query is recorded right after its answer
        eventually("the end of both queries") {
          a.rpc(_.JobApi.listJobs(JobListRequest())).jobs.count(_.state.isFinished) == 2
        }
        val used = usageOn(a)
        used shouldContain "\"queries\":2"
        used shouldContain "\"inputBytes\":"
        withHost(host()) { b =>
          refusedBy(b) shouldBe true
          usageOn(b) shouldBe used
          eventually("the first server to notice")(a.send("/ready")._1 == 503)
          a.kill()
          b.kill()
        }
        withHost(host()) { c =>
          refusedBy(c) shouldBe true
          usageOn(c) shouldBe used
        }
      }
    }
  }

  test("go on with the tables of projects when the profile keeps them in a bucket") {
    withS3 { s3 =>
      // A location that nobody has a grant on, so that only the server reads its files
      def host(): Host = Host(
        s3,
        Map("locations.jsonc" -> """{"locations": {"tables": {"path": "s3://state/tables/"}}}"""),
        """, "lstore": "s3://state/tables/main""""
      )
      val answers = "from answers select x * 2 as y"
      withHost(host()) { a =>
        a.deploy()
        // Runs of projects check the tables of the engine under this name, also for an admin
        a.query(root, "grant usage on catalog memory to user root") shouldContain finished
        a.query(root, "grant usage on schema memory.main to user root") shouldContain finished
        a.query(root, "grant create on schema memory.main to user root") shouldContain finished
        a.rpc(_.FlowApi.startRun(FlowApi.FlowStartRequest("fill", Some("etl"))))
        eventually("the flow run") {
          a.rpc(_.FlowApi.listRuns(FlowApi.FlowRunListRequest(project = Some("etl"))))
            .exists(_.state == FlowRunRecord.STATE_SUCCESS)
        }
        a.rowsOf(root, answers) shouldContain "[84]"
        a.kill()
      }
      withHost(host()) { b =>
        b.rowsOf(root, answers) shouldContain "[84]"
        b.query(alice, answers) shouldContain "PERMISSION_DENIED"
        s3.store.keys.exists(_.startsWith("s3://state/tables/main/")) shouldBe true
        val file = "tables/main/x.json"
        s3.store.put(ObjectUri("state", file), """{"v": 1}""".getBytes("UTF-8"))
        b.query(alice, s"from 's3://state/${file}'") shouldContain "PERMISSION_DENIED"
        // The control
        b.query(root, s"from 's3://state/${file}'") shouldContain finished
        b.query(root, "grant read on table wvlet.main.answers to user alice") shouldContain finished
        b.rowsOf(alice, answers) shouldContain "[84]"
      }
    }
  }

  test("stop answering once another server took over, also after a pause, and write nothing") {
    withS3 { s3 =>
      withHost(s3) { a =>
        val (id, token) = a.newToken(alice)
        a.send("/v1/tokens/list", token, Some(""))._1 shouldBe 200
        a.signal("STOP")
        val pausedAt = System.currentTimeMillis()
        withHost(s3) { b =>
          b.revoke(id)
          b.query(root, "grant read on table wvlet.main.orders to user alice") shouldContain
            finished
          val state = s3.store.keys.filter(_.contains("/wvlet/state/"))
          // It may trust its last look for so long
          val trusted = StateOwnership.CheckMillis + 500
          Thread.sleep((pausedAt + trusted - System.currentTimeMillis()).max(0))
          a.signal("CONT")
          // The first request after the pause already
          a.send("/v1/tokens/list", token, Some(""))._1 shouldBe 503
          a.send("/v1/tokens/list", root, Some(""))._1 shouldBe 503
          a.query(root, "revoke read on table wvlet.main.orders from user alice") shouldContain
            "Another server took over"
          a.send("/ready")._1 shouldBe 503
          // A supervisor leaves it alone
          a.send("/health")._1 shouldBe 200
          a.server.process.isAlive shouldBe true
          s3.store.keys.filter(_.contains("/wvlet/state/")) shouldBe state
          b.query(alice, read) shouldContain finished
          b.send("/ready")._1 shouldBe 200
        }
      }
    }
  }

  test("stop answering without a pause too, when another server starts") {
    withS3 { s3 =>
      withHost(s3) { a =>
        a.send("/ready")._1 shouldBe 200
        withHost(s3) { b =>
          eventually("the first server to notice")(a.send("/ready")._1 == 503)
          a.send("/v1/tokens/list", root, Some(""))._1 shouldBe 503
          b.send("/ready")._1 shouldBe 200
        }
      }
    }
  }

  test("leave the state to the server that has it when the settings of a new one have a mistake") {
    withS3 { s3 =>
      withHost(s3) { a =>
        for file <- Seq("databases.json", "queues.jsonc", "machines.jsonc", "access.json") do
          val before = s3.store.keys.filter(_.contains("/wvlet/state/"))
          val b      = Host(s3, Map(file -> "{oops"))
          try
            b.server.process.waitFor(60, TimeUnit.SECONDS) shouldBe true
            (b.server.process.exitValue() == 0) shouldBe false
          finally
            b.close()
          s3.store.keys.filter(_.contains("/wvlet/state/")) shouldBe before
        a.query(root, read) shouldContain finished
        a.newToken(alice)
      }
    }
  }

  test("let no query read the state") {
    withS3 { s3 =>
      s3.store.put(ObjectUri("state", "open/x.json"), """{"v": 1}""".getBytes("UTF-8"))
      withHost(s3) { a =>
        a.query(root, "grant read on table wvlet.main.orders to user alice") shouldContain finished
        val secret  = s3.store.keys.find(_.contains("/wvlet/audit/")).get
        val format  = s3.store.keys.find(_.endsWith("/wvlet/state/v1/format.json")).get
        val answers =
          for
            key  <- Seq(alice, root)
            path <- Seq(
              secret,
              format,
              "s3://state/wvlet/audit/*/*.jsonl",
              "s3://state//wvlet/state/v1/format.json",
              "s3a://state/wvlet/state/v1/format.json"
            )
          yield path -> a.query(key, s"from '${path}'")
        answers.filterNot(_._2.contains("PERMISSION_DENIED")) shouldBe Nil
        a.query(root, "from 's3://state/open/../wvlet/state/v1/format.json'") shouldContain
          "INVALID_ARGUMENT"
        a.query(
          root,
          "import database 's3://state/wvlet/state' as st\nfrom st.main.x"
        ) shouldContain "PERMISSION_DENIED"
        // The control
        a.query(root, "from 's3://state/open/x.json'") shouldContain finished
      }
    }
  }

  test("refuse to start on a state that lost a part, without touching the rest") {
    withS3 { s3 =>
      withHost(s3)(_.newToken(alice))
      val lost = s3.store.keys.filter(_.contains("/wvlet/state/"))
      lost.foreach(k => s3.store.delete(ObjectUri("state", k.stripPrefix("s3://state/"))))
      val left = s3.store.keys
      val h    = Host(s3)
      try
        h.server.process.waitFor(60, TimeUnit.SECONDS) shouldBe true
        (h.server.process.exitValue() == 0) shouldBe false
        h.server.output shouldContain "is lost"
        s3.store.keys shouldBe left
      finally
        h.close()
    }
  }

end ServerReplacementTest
