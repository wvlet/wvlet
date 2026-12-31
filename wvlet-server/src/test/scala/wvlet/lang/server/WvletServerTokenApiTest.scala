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

import wvlet.lang.server.auth.ApiTokens
import wvlet.lang.test.WvletDITest
import wvlet.uni.http.HttpServer
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*

import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse

/** API tokens over HTTP, on a server with two orgs */
class WvletServerTokenApiTest extends WvletDITest:
  import WvletServerIdentityTest.*

  initDesign:
    _.add(
      WvletServer.testDesign(
        WvletServerConfig(
          apiKeys = Some(apiKeyFile),
          accessPolicy = Some(
            write(
              "token-access.json",
              """{"admins": ["service/acme/deployer"], "orgAdmins": {"acme": ["carol@example.com"]},
                "grants": [{"privilege": "run_job", "on": "org acme", "to": "org acme"}]}"""
            )
          )
        )
      )
    )

  private val http = HttpClient.newHttpClient()

  private val spec = OpenApiCheck(
    JSON
      .parse(FileSystem.readString(IOPath.parse("website/static/openapi.json")))
      .asInstanceOf[JSONObject]
  )

  /** Post, and check the answer against the OpenAPI file */
  private def post(
      path: String,
      body: String = "",
      key: String = aliceKey,
      status: Int = 200,
      scheme: String = "Bearer"
  ): JSONObject =
    val r = http.send(
      HttpRequest
        .newBuilder(URI.create(s"http://127.0.0.1:${dep[HttpServer].localPort}${path}"))
        .header("Authorization", s"${scheme} ${key}")
        .POST(HttpRequest.BodyPublishers.ofString(body))
        .build(),
      HttpResponse.BodyHandlers.ofString()
    )
    if r.statusCode() != status then
      fail(s"${path} answered ${r.statusCode()}, not ${status}: ${r.body()}")
    if TokenHttpApi.handles(path) then
      val template = path.replaceFirst("/v1/tokens/[^/]+/revoke", "/v1/tokens/{tokenId}/revoke")
      spec.problemsOfResponse(template, status, r.body()) shouldBe Nil
    JSON.parse(r.body()).asInstanceOf[JSONObject]

  private def text(o: JSONObject, name: String): String =
    o.get(name) match
      case Some(JSONString(s)) =>
        s
      case other =>
        fail(s"no ${name}: ${other}")

  private def create(fields: String = "", key: String = aliceKey, status: Int = 200): JSONObject =
    post("/v1/tokens", s"""{"name":"job"${fields}}""", key, status)

  private def codeOf(o: JSONObject): String = text(
    o.get("error").get.asInstanceOf[JSONObject],
    "code"
  )

  private def idsOf(key: String): Set[String] =
    post("/v1/tokens/list", key = key).get("tokens").get match
      case JSONArray(ts) =>
        ts.map(t => text(t.asInstanceOf[JSONObject], "id")).toSet
      case _ =>
        Set.empty

  private val query = """{"query":"select 1 as a","waitMillis":30000}"""

  test("run a query with a token, until it is revoked") {
    val t     = create(""","expiresInDays":7""")
    val token = text(t, "token")
    spec.requestFields("/v1/tokens") shouldBe TokenHttpApi.CreateFields.toSet
    spec.requestLimits("/v1/tokens", "name") shouldBe
      Map("minLength" -> 1L, "maxLength" -> ApiTokens.MaxNameLength.toLong)
    spec.requestLimits("/v1/tokens", "expiresInDays") shouldBe
      Map(
        "minimum" -> 1L,
        "maximum" -> ApiTokens.MaxLifetime.toDays,
        "default" -> ApiTokens.DefaultLifetime.toDays
      )
    text(post("/v1/queries", query, token), "status") shouldBe "FINISHED"
    // Also the RPC, which the UI and the CLI use
    post("/wvlet.lang.api.v1.access.AccessApi/whoAmI", """{"request":{}}""", token).get(
      "user"
    ) shouldBe Some(JSONString("alice@example.com"))
    idsOf(aliceKey) shouldContain text(t, "id")
    // The list never has the secret
    post("/v1/tokens/list").toJSON.contains(token.split("_", 3).last) shouldBe false
    val revoked = post(s"/v1/tokens/${text(t, "id")}/revoke")
    text(revoked, "revokedBy") shouldBe "alice@example.com"
    codeOf(post("/v1/queries", query, token, 401)) shouldBe "UNAUTHENTICATED"
    // The control: the user is still welcome
    text(post("/v1/queries", query), "status") shouldBe "FINISHED"
  }

  test("don't let a token make another, but let it revoke itself") {
    val t     = create()
    val token = text(t, "token")
    codeOf(create(key = token, status = 403)) shouldBe "PERMISSION_DENIED"
    codeOf(create(""","service":"etl"""", token, 403)) shouldBe "PERMISSION_DENIED"
    // Nor the token of an org's admin
    val carols = text(create(key = carolKey), "token")
    codeOf(create(""","service":"etl"""", carols, 403)) shouldBe "PERMISSION_DENIED"
    // However the scheme is written: the server may take it or not, but never makes a token
    val body = """{"name":"job","service":"etl"}"""
    Seq("bearer" -> carols, "BEARER" -> carols).foreach { (scheme, key) =>
      val sent = scala.util.Try(post("/v1/tokens", body, key, 403, scheme)).toOption
      if sent.isEmpty then
        post("/v1/tokens", body, key, 401, scheme)
    }
    create(""","service":"etl"""", carolKey)
    post(s"/v1/tokens/${text(t, "id")}/revoke", key = token)
    post("/v1/tokens/list", key = token, status = 401)
  }

  test("answer for another's token like for one that doesn't exist") {
    val id = text(create(), "id")
    for key <- Seq(bobKey, daveKey) do
      val others  = post(s"/v1/tokens/${id}/revoke", key = key, status = 404)
      val unknown = post("/v1/tokens/nosuchtoken/revoke", key = key, status = 404)
      others.toJSON.replace(id, "<id>") shouldBe unknown.toJSON.replace("nosuchtoken", "<id>")
      idsOf(key).contains(id) shouldBe false
    // The org's admin and the server's see it
    idsOf(carolKey) shouldContain id
    idsOf(rootKey) shouldContain id
    // Seeing it, carol may stop it
    text(post(s"/v1/tokens/${id}/revoke", key = carolKey), "revokedBy") shouldBe "carol@example.com"
  }

  test("leave the service accounts of an org to its admin") {
    val service = ""","service":"reports""""
    codeOf(create(service, aliceKey, 403)) shouldBe "PERMISSION_DENIED"
    // Another org's admin, by naming the org
    codeOf(create(s"""${service},"org":"globex"""", carolKey, 403)) shouldBe "PERMISSION_DENIED"
    codeOf(create(s"""${service},"org":"acme"""", daveKey, 403)) shouldBe "PERMISSION_DENIED"
    codeOf(create(""","org":"globex"""", carolKey, 400)) shouldBe "INVALID_ARGUMENT"
    // The policy made this one a server admin
    codeOf(create(""","service":"deployer"""", carolKey, 403)) shouldBe "PERMISSION_DENIED"
    create(""","service":"deployer"""", rootKey)
    val t = create(service, carolKey)
    text(t, "user") shouldBe "service/acme/reports"
    text(post("/v1/queries", query, text(t, "token")), "status") shouldBe "FINISHED"
    // It isn't an admin, though carol is
    idsOf(text(t, "token")) shouldBe Set(text(t, "id"))
    text(create(s"""${service},"org":"globex"""", rootKey), "user") shouldBe
      "service/globex/reports"
  }

  test("write what happens to tokens to the audit log") {
    val t  = create()
    val id = text(t, "id")
    post(s"/v1/tokens/${id}/revoke", key = carolKey)
    post("/v1/tokens/list", key = text(t, "token"), status = 401)
    val events =
      dep[AccessAuditLog]
        .list(
          wvlet.lang.api.v1.access.AccessApi.AuditEventListRequest(objectName = Some(id)),
          _ => true
        )
        .events
        .reverse
    events.map(e => (e.kind, e.user, e.allowed)) shouldBe
      List(
        ("create_token", "alice@example.com", true),
        ("revoke_token", "carol@example.com", true),
        ("use_token", "alice@example.com", false)
      )
  }

  test("refuse requests it doesn't understand") {
    Seq(
      "{}",
      """{"name":""}""",
      """{"name":"a","days":3}""",
      """{"name":"a","expiresInDays":0}""",
      """{"name":"a","expiresInDays":366}"""
    ).foreach(b => codeOf(post("/v1/tokens", b, status = 400)) shouldBe "INVALID_ARGUMENT")
  }

end WvletServerTokenApiTest
