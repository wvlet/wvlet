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
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.frontend.FileApi.FileRequest
import wvlet.lang.api.v1.frontend.FrontendApi.{QueryCancelRequest, QueryInfoRequest}
import wvlet.lang.api.v1.frontend.FrontendRPC
import wvlet.lang.api.v1.task.TaskApi.PollRequest
import wvlet.lang.api.v1.query.{QueryDetailRequest, QueryListRequest, QueryRequest, QueryStatus}
import wvlet.lang.runner.connector.WvletServerClient
import wvlet.lang.server.auth.ApiKeyAuthenticator
import wvlet.lang.test.WvletDITest
import wvlet.uni.http.HttpServer
import wvlet.uni.io.{FileSystem, IOPath}
import wvlet.uni.util.ULID

/**
  * A server with per-user API keys and an access policy: each user's queries and sessions are their
  * own, org admins see their org's queries, and server-only APIs need an admin
  */
class WvletServerIdentityTest extends WvletDITest with Eventually:
  import WvletServerIdentityTest.*

  initDesign:
    _.add(
      WvletServer.testDesign(
        WvletServerConfig(apiKeys = Some(apiKeyFile), accessPolicy = Some(policyFile))
      )
    )

  private def withRpc[U](key: Option[String])(body: FrontendRPC.RPCSyncClient => U): U =
    val rpc = WvletServerClient.newRPCClient(s"http://localhost:${dep[HttpServer].localPort}", key)
    try body(rpc)
    finally rpc.close()

  private def submit(key: String, query: String = "from [[1], [2]] as t(a) select a"): String =
    withRpc(Some(key))(_.FrontendApi.submitQuery(QueryRequest(query = query)).queryId)

  private def listed(key: String): Set[String] =
    withRpc(Some(key))(_.FrontendApi.listQueries(QueryListRequest()).queries.map(_.queryId).toSet)

  private def awaitStatus(key: String, queryId: String): QueryStatus =
    withRpc(Some(key)) { rpc =>
      val info =
        eventuallyFound(s"the end of query ${queryId}") {
          Some(rpc.FrontendApi.getQueryInfo(QueryInfoRequest(queryId, "0"))).filter(
            _.status.isFinished
          )
        }
      info.status
    }

  /** Wait until the query runs, failing if it ended before */
  private def awaitRunning(key: String, queryId: String): Unit =
    withRpc(Some(key)) { rpc =>
      var status = rpc.FrontendApi.getQueryInfo(QueryInfoRequest(queryId, "0")).status
      while status != QueryStatus.RUNNING && !status.isFinished do
        Thread.sleep(5)
        status = rpc.FrontendApi.getQueryInfo(QueryInfoRequest(queryId, "0")).status
      status shouldBe QueryStatus.RUNNING
    }

  test("run queries as the user of the API key") {
    val id = submit(aliceKey)
    awaitStatus(aliceKey, id) shouldBe QueryStatus.FINISHED
    withRpc(Some(aliceKey))(_.FrontendApi.getQueryDetail(QueryDetailRequest(id)))
      .summary
      .user shouldBe Some("alice@example.com")
  }

  test("reject an unknown API key") {
    intercept[Exception](submit("not-a-key")).getMessage shouldContain "bearer token"
  }

  test("show and cancel a query only for its user, the org's admins, and server admins") {
    val id = submit(aliceKey)
    listed(aliceKey) shouldContain id
    listed(carolKey) shouldContain id // org admin of acme
    listed(rootKey) shouldContain id  // server admin
    listed(bobKey).contains(id) shouldBe false
    listed(daveKey).contains(id) shouldBe false

    withRpc(Some(bobKey)) { rpc =>
      // Another user's query is not found, so its id doesn't leak
      intercept[Exception](rpc.FrontendApi.getQueryDetail(QueryDetailRequest(id)))
        .getMessage shouldContain "not found"
      intercept[Exception](rpc.FrontendApi.getQueryInfo(QueryInfoRequest(id, "0")))
        .getMessage shouldContain "not found"
      intercept[Exception](rpc.FrontendApi.cancelQuery(QueryCancelRequest(id)))
        .getMessage shouldContain "not found"
    }
    awaitStatus(carolKey, id) shouldBe QueryStatus.FINISHED

    val long = submit(aliceKey, longQuery)
    awaitRunning(aliceKey, long)
    withRpc(Some(carolKey))(_.FrontendApi.cancelQuery(QueryCancelRequest(long)))
    awaitStatus(aliceKey, long) shouldBe QueryStatus.CANCELED
  }

  test("keep a query that was refused as failed when it is cancelled later") {
    // Org globex has no usage on the connection, which range() needs
    val id = submit(daveKey, longQuery)
    awaitStatus(daveKey, id) shouldBe QueryStatus.FAILED
    withRpc(Some(daveKey)) { rpc =>
      rpc.FrontendApi.cancelQuery(QueryCancelRequest(id)).status shouldBe QueryStatus.FAILED
      rpc
        .FrontendApi
        .getQueryDetail(QueryDetailRequest(id))
        .errors
        .map(_.message)
        .mkString shouldContain "no usage privilege on connection"
    }
  }

  test("keep the admin principal's queries from a user named admin") {
    val service = dep[QueryService]
    service.canSee(Principal("admin"), Principal.admin) shouldBe false
    service.canSee(Principal.admin, Principal("admin")) shouldBe true
  }

  test("count only visible queries in the list's facets") {
    submit(daveKey)
    val list = withRpc(Some(bobKey))(_.FrontendApi.listQueries(QueryListRequest()))
    list.totalMatched shouldBe list.queries.size
    list.queries.flatMap(_.user).toSet.subsetOf(Set("bob@example.com")) shouldBe true
    list.facets.statuses.map(_.count).sum shouldBe list.queries.size
  }

  test("deduplicate retries per user, not across users") {
    val request = QueryRequest(query = "from [[1]] as t(a) select a", requestId = ULID.newULID)
    val a1      = withRpc(Some(aliceKey))(_.FrontendApi.submitQuery(request).queryId)
    val a2      = withRpc(Some(aliceKey))(_.FrontendApi.submitQuery(request).queryId)
    val b       = withRpc(Some(bobKey))(_.FrontendApi.submitQuery(request).queryId)
    a2 shouldBe a1
    (b == a1) shouldBe false
    listed(bobKey) shouldContain b
  }

  test("fail queries of users whose org has no run_job") {
    val id = submit(eveKey)
    awaitStatus(eveKey, id) shouldBe QueryStatus.FAILED
    withRpc(Some(eveKey))(_.FrontendApi.getQueryDetail(QueryDetailRequest(id)))
      .errors
      .map(_.message)
      .mkString shouldContain "run_job on org initech"
  }

  test("let only server admins choose a profile") {
    val id =
      withRpc(Some(aliceKey))(
        _.FrontendApi
          .submitQuery(QueryRequest(query = "select 1", profile = Some("no-such")))
          .queryId
      )
    awaitStatus(aliceKey, id) shouldBe QueryStatus.FAILED
    withRpc(Some(aliceKey))(_.FrontendApi.getQueryDetail(QueryDetailRequest(id)))
      .errors
      .map(_.message)
      .mkString shouldContain "Only server admins"
  }

  test("keep server files and workers to server admins, and list only granted projects") {
    val poll = PollRequest(List("no-queue"), "worker1")
    withRpc(Some(aliceKey)) { rpc =>
      intercept[Exception](rpc.FileApi.listFiles(FileRequest("."))).getMessage shouldContain
        "server admins"
      intercept[Exception](rpc.TaskApi.poll(poll)).getMessage shouldContain "server admins"
      rpc.ProjectApi.listProjects shouldBe Nil
    }
    withRpc(Some(rootKey)) { rpc =>
      rpc.FileApi.listFiles(FileRequest("."))
      rpc.TaskApi.poll(poll).hasTask shouldBe false
    }
  }

  test("answer probes without a token, and metrics to signed-in callers only") {
    def get(path: String, key: Option[String] = None): (Int, String) =
      val b = java
        .net
        .http
        .HttpRequest
        .newBuilder(java.net.URI(s"http://localhost:${dep[HttpServer].localPort}${path}"))
      key.foreach(k => b.header("Authorization", s"Bearer ${k}"))
      val r = java
        .net
        .http
        .HttpClient
        .newHttpClient()
        .send(b.build(), java.net.http.HttpResponse.BodyHandlers.ofString())
      if path == "/metrics" && r.statusCode() == 200 then
        r.headers().firstValue("Content-Type").get() shouldContain "application/openmetrics-text"
      (r.statusCode(), r.body())

    get("/health")._1 shouldBe 200
    get("/ready")._1 shouldBe 200
    val (refused, body) = get("/metrics")
    refused shouldBe 401
    body.contains("wvlet_queries") shouldBe false
    get("/metrics", Some("not-a-key"))._1 shouldBe 401

    awaitStatus(aliceKey, submit(aliceKey)) shouldBe QueryStatus.FINISHED
    val (ok, text) = get("/metrics", Some(aliceKey))
    ok shouldBe 200
    "wvlet_queries_ended_total\\{status=\"finished\"\\} [1-9]"
      .r
      .findFirstIn(text)
      .isDefined shouldBe true
    text shouldContain "wvlet_queries_queued "
    text.endsWith("# EOF\n") shouldBe true
  }

end WvletServerIdentityTest

object WvletServerIdentityTest:
  // Runs for minutes unless it is cancelled
  private val longQuery =
    """from unnest(range(0, 200000)) as a(i)
      |join unnest(range(0, 200000)) as b(j) on i % 1000 < j % 999
      |agg _.count as n""".stripMargin

  val aliceKey = "alice-key-0123456789"
  val bobKey   = "bob-key-0123456789"
  val carolKey = "carol-key-0123456789"
  val eveKey   = "eve-key-0123456789"
  val daveKey  = "dave-key-0123456789"
  val rootKey  = "root-key-0123456789"

  private val dir = FileSystem.createTempDirectory("wvlet-identity-test")

  private[server] def write(name: String, content: String): String =
    val path = IOPath.parse(s"${dir}/${name}")
    FileSystem.writeString(path, content)
    path.toString

  private def key(k: String, user: String, org: String, admin: Boolean = false): String =
    s"""{"sha256": "${ApiKeyAuthenticator.sha256Hex(
        k
      )}", "user": "${user}", "org": "${org}", "admin": ${admin}}"""

  val apiKeyFile: String = write(
    "api-keys.json",
    Seq(
      key(aliceKey, "alice@example.com", "acme"),
      key(bobKey, "bob@example.com", "acme"),
      key(carolKey, "carol@example.com", "acme"),
      key(daveKey, "dave@example.com", "globex"),
      key(eveKey, "eve@example.com", "initech"),
      key(rootKey, "root", "acme", admin = true)
    ).mkString("""{"keys": [""", ",\n", "]}")
  )

  val policyFile: String = write(
    "access.json",
    """{"orgAdmins": {"acme": ["carol@example.com"]}, "grants": [
      {"privilege": "run_job", "on": "org acme", "to": "org acme"},
      {"privilege": "run_job", "on": "org globex", "to": "org globex"},
      {"privilege": "usage", "on": "connection wvlet", "to": "org acme"}
    ]}"""
  )

end WvletServerIdentityTest

/** The startup checks that keep a server from letting users in unchecked */
class WvletServerAuthConfigTest extends wvlet.uni.test.UniTest:
  import WvletServerIdentityTest.*

  private def check(config: WvletServerConfig): Unit = config.checkAuthentication(
    config.loadAuthenticators(),
    config.loadAccessControl()
  )

  test("listen beyond loopback only with authenticators that identify users") {
    intercept[WvletLangException] {
      check(WvletServerConfig(host = "0.0.0.0", authToken = Some("t")))
    }.getMessage shouldContain "oidcIssuer or api-keys.json"
    check(
      WvletServerConfig(
        host = "0.0.0.0",
        apiKeys = Some(apiKeyFile),
        accessPolicy = Some(policyFile)
      )
    )
    check(WvletServerConfig(authToken = Some("t")))
    check(WvletServerConfig())
  }

  test("require an access policy with per-user authenticators") {
    intercept[WvletLangException] {
      check(WvletServerConfig(apiKeys = Some(apiKeyFile)))
    }.getMessage shouldContain "need access.json"
  }

  test("require an audience with an OIDC issuer") {
    intercept[WvletLangException] {
      WvletServerConfig(oidcIssuer = Some("https://idp.example.com")).loadAuthenticators()
    }.getMessage shouldContain "oidcAudience"
  }

end WvletServerAuthConfigTest
