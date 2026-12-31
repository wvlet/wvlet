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

import wvlet.lang.access.*
import wvlet.lang.api.v1.access.AccessApi.AuditEventListRequest
import wvlet.lang.api.v1.access.AccessApi.GrantInfo
import wvlet.lang.api.v1.access.AccessApi.LoginConfig
import wvlet.lang.api.v1.frontend.FrontendApi.QueryInfoRequest
import wvlet.lang.api.v1.frontend.FrontendRPC
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.runner.connector.WvletServerClient
import wvlet.lang.server.auth.ApiKeyAuthenticator
import wvlet.lang.test.WvletDITest
import wvlet.lang.server.auth.Authenticator
import wvlet.uni.http.Http
import wvlet.uni.http.HttpMethod
import wvlet.uni.http.HttpServer
import wvlet.uni.http.Request
import wvlet.uni.http.RequestAttributes
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.weaver.Weaver

/**
  * [[AccessApiImpl]] on a server with API keys and a policy: who the caller is, the policy and the
  * audit log in each caller's scope, and the audit records of queries and grants
  */
class WvletServerAccessApiTest extends WvletDITest:
  import WvletServerAccessApiTest.*

  initDesign:
    _.add(
      WvletServer.testDesign(
        WvletServerConfig(apiKeys = Some(apiKeyFile), accessPolicy = Some(policyFile))
      )
    )

  private def baseUri: String = s"http://localhost:${dep[HttpServer].localPort}"

  private def withRpc[U](key: String)(body: FrontendRPC.RPCSyncClient => U): U =
    val rpc = WvletServerClient.newRPCClient(baseUri, Some(key))
    try body(rpc)
    finally rpc.close()

  private def run(key: String, query: String): (String, QueryStatus) =
    withRpc(key) { rpc =>
      val id   = rpc.FrontendApi.submitQuery(QueryRequest(query = query)).queryId
      var info = rpc.FrontendApi.getQueryInfo(QueryInfoRequest(id, "0"))
      while !info.status.isFinished do
        Thread.sleep(20)
        info = rpc.FrontendApi.getQueryInfo(QueryInfoRequest(id, info.pageToken))
      if info.status == QueryStatus.FAILED then
        debug(s"${query}: ${info.errors.map(_.message).mkString("; ")}")
      (id, info.status)
    }

  test("tell callers who they are") {
    val alice = withRpc(aliceKey)(_.AccessApi.whoAmI)
    alice.user shouldBe "alice@example.com"
    alice.org shouldBe Some("acme")
    alice.groups shouldBe List("analysts")
    alice.serverAdmin shouldBe false
    alice.accessControlled shouldBe true
    withRpc(carolKey)(_.AccessApi.whoAmI).orgAdmin shouldBe true
    withRpc(rootKey)(_.AccessApi.whoAmI).serverAdmin shouldBe true
  }

  test("show the whole policy to server admins only") {
    val all = withRpc(rootKey)(_.AccessApi.getAccessOverview)
    all.scope shouldBe "server"
    all.orgs.map(o => (o.name, o.admins)) shouldContain ("acme", List("carol@example.com"))
    all.groups.map(g => (g.name, g.members)) shouldBe List(("analysts", List("alice@example.com")))
    all.grants.map(_.grantee).toSet shouldContain "bob@example.com"

    val alice = withRpc(aliceKey)(_.AccessApi.getAccessOverview)
    alice.scope shouldBe "self"
    // Grants to her, her group, and her org, not to bob
    alice.grants.map(_.grantee).toSet shouldBe Set("alice@example.com", "analysts", "acme")

    val carol = withRpc(carolKey)(_.AccessApi.getAccessOverview)
    carol.scope shouldBe "org"
    carol.orgs.map(_.name) shouldBe List("acme")
    carol.grants.map(_.grantee).toSet shouldBe Set("acme")
  }

  test("show grants on objects a user owns") {
    val dave = withRpc(daveKey)(_.AccessApi.getAccessOverview)
    // dave owns wvlet.main.owned, so he sees bob's grant on it
    dave.grants.map(g => (g.objectName, g.grantee)) shouldContain
      ("wvlet.main.owned", "bob@example.com")
  }

  test("record allowed and denied decisions with their query, once per object") {
    run(rootKey, "from [[1]] as t(a) save to audited")._2 shouldBe QueryStatus.FINISHED
    val (allowedId, ok) = run(aliceKey, "from audited join audited as b on audited.a = b.a")
    ok shouldBe QueryStatus.FINISHED
    val (deniedId, denied) = run(bobKey, "from audited")
    denied shouldBe QueryStatus.FAILED

    val events =
      withRpc(rootKey)(
        _.AccessApi.listAuditEvents(AuditEventListRequest(objectName = Some("wvlet.main.audited")))
      ).events
    val alices = events.filter(e => e.queryId.contains(allowedId) && e.privilege == "read")
    alices.map(e => (e.user, e.allowed)) shouldBe List(("alice@example.com", true))
    events.filter(_.queryId.contains(deniedId)).map(e => (e.user, e.privilege, e.allowed)) shouldBe
      List(("bob@example.com", "read", false))

    // Users see their own events, org admins their org's
    withRpc(bobKey)(_.AccessApi.listAuditEvents(AuditEventListRequest()))
      .events
      .map(_.user)
      .toSet shouldBe Set("bob@example.com")
    withRpc(carolKey)(_.AccessApi.listAuditEvents(AuditEventListRequest(deniedOnly = true)))
      .events
      .exists(_.queryId.contains(deniedId)) shouldBe true
    withRpc(daveKey)(_.AccessApi.listAuditEvents(AuditEventListRequest()))
      .events
      .exists(_.org.contains("acme")) shouldBe false
    // Nor does a user of the server admin's name see the admin's
    withRpc(rootNamesakeKey)(_.AccessApi.listAuditEvents(AuditEventListRequest())).events shouldBe
      Nil
    // The server admin's own events are not the org's
    withRpc(carolKey)(_.AccessApi.listAuditEvents(AuditEventListRequest()))
      .events
      .exists(_.user == "root") shouldBe false
  }

  test("record a denied run_job") {
    run(daveKey, "from [[1]] as t(a)")._2 shouldBe QueryStatus.FAILED
    withRpc(daveKey)(_.AccessApi.listAuditEvents(AuditEventListRequest(limit = 1)))
      .events
      .map(e => (e.privilege, e.objectKind, e.objectName, e.allowed)) shouldBe
      List(("run_job", "org", "globex", false))
  }

  test("record grants and revokes") {
    for (kind, to) <- Seq("grant" -> "to", "revoke" -> "from") do
      run(rootKey, s"${kind} read on table wvlet.main.audited ${to} user 'dave@example.com'")
        ._2 shouldBe QueryStatus.FINISHED
      val e =
        withRpc(rootKey)(_.AccessApi.listAuditEvents(AuditEventListRequest(limit = 1))).events.head
      (e.kind, e.privilege, e.objectName, e.grantee) shouldBe
        (kind, "read", "wvlet.main.audited", Some("user dave@example.com"))
  }

  test("send the parts of a name with dots, and go on without them") {
    val access = InMemoryAccessControl(
      AccessPolicy(grants =
        List(
          Grant(
            Privilege.read,
            SecurableObject.schema("wvlet", "sales.eu"),
            Grantee.User("bob@example.com")
          )
        )
      )
    )
    val admin = RequestAttributes.empty.updated(Authenticator.identity, Principal.admin)
    val grant =
      AccessApiImpl(access, dep[AccessAuditLog], dep[ProjectStore])
        .getAccessOverview(admin)
        .grants
        .head
    grant.objectParts shouldBe Some(List("wvlet", "sales.eu"))

    // A client that doesn't know the field, and a server that doesn't send it
    val json = Weaver.of[GrantInfo].toJson(grant)
    json shouldContain "objectParts"
    val old = Weaver.of[GrantInfoBefore].fromJson(json)
    old shouldBe GrantInfoBefore("read", "schema", "wvlet.sales.eu", "user", "bob@example.com")
    Weaver.of[GrantInfo].fromJson(Weaver.of[GrantInfoBefore].toJson(old)) shouldBe
      grant.copy(objectParts = None)
  }

  test("answer 404 to the login configuration without sign-in") {
    val client = Http.client.noRetry.newSyncClient
    try
      intercept[Exception](
        client.send(Request(method = HttpMethod.GET, uri = s"${baseUri}/v1/auth/login-config"))
      ).getMessage shouldContain "Not Found"
    finally client.close()
  }

end WvletServerAccessApiTest

object WvletServerAccessApiTest:
  /** GrantInfo as clients knew it before it had the parts of the name */
  private case class GrantInfoBefore(
      privilege: String,
      objectKind: String,
      objectName: String,
      granteeKind: String,
      grantee: String
  )

  val aliceKey        = "alice-key-0123456789"
  val bobKey          = "bob-key-0123456789"
  val carolKey        = "carol-key-0123456789"
  val daveKey         = "dave-key-0123456789"
  val rootKey         = "root-key-0123456789"
  val rootNamesakeKey = "namesake-key-0123456789"

  private val dir = FileSystem.createTempDirectory("wvlet-access-api-test")

  private def write(name: String, content: String): String =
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
      key(rootKey, "root", "acme", admin = true),
      key(rootNamesakeKey, "root", "acme")
    ).mkString("""{"keys": [""", ",\n", "]}")
  )

  val policyFile: String = write(
    "access.json",
    """{
      |  "orgAdmins": {"acme": ["carol@example.com"]},
      |  "groups": {"analysts": ["alice@example.com"]},
      |  "grants": [
      |    {"privilege": "run_job", "on": "org acme", "to": "org acme"},
      |    {"privilege": "usage", "on": "catalog wvlet", "to": "org acme"},
      |    {"privilege": "usage", "on": "schema wvlet.main", "to": "group analysts"},
      |    {"privilege": "read", "on": "table wvlet.main.audited", "to": "user alice@example.com"},
      |    {"privilege": "usage", "on": "schema wvlet.main", "to": "user bob@example.com"},
      |    {"privilege": "ownership", "on": "table wvlet.main.owned", "to": "user dave@example.com"},
      |    {"privilege": "read", "on": "table wvlet.main.owned", "to": "user bob@example.com"}
      |  ]
      |}""".stripMargin
  )

end WvletServerAccessApiTest
