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

/** `/v1/usage` on a server with two orgs */
class WvletServerUsageApiTest extends WvletDITest:
  import WvletServerIdentityTest.*

  initDesign:
    _.add(
      WvletServer.testDesign(
        WvletServerConfig(
          workDir = QueryInputLimitTest.newProjectDir(),
          apiKeys = Some(apiKeyFile),
          accessPolicy = Some(policyFile),
          maxOrgInputPerDay = Some("1GB")
        )
      )
    )

  private val http = HttpClient.newHttpClient()

  private val spec = OpenApiCheck(
    JSON
      .parse(FileSystem.readString(IOPath.parse("website/static/openapi.json")))
      .asInstanceOf[JSONObject]
  )

  private def post(path: String, body: String, key: String, status: Int = 200): JSONObject =
    val r = http.send(
      HttpRequest
        .newBuilder(URI.create(s"http://127.0.0.1:${dep[HttpServer].localPort}${path}"))
        .header("Authorization", s"Bearer ${key}")
        .POST(HttpRequest.BodyPublishers.ofString(body))
        .build(),
      HttpResponse.BodyHandlers.ofString()
    )
    if r.statusCode() != status then
      fail(s"${path} answered ${r.statusCode()}, not ${status}: ${r.body()}")
    if path == UsageHttpApi.BasePath then
      spec.problemsOfResponse(path, status, r.body()) shouldBe Nil
    JSON.parse(r.body()).asInstanceOf[JSONObject]

  private def rows(answer: JSONObject): Seq[JSONObject] = answer
    .get("usage")
    .get
    .asInstanceOf[JSONArray]
    .v
    .map(_.asInstanceOf[JSONObject])

  private def usersSeenBy(key: String): Set[String] =
    rows(post("/v1/usage", "", key)).map(_.get("user").get.asInstanceOf[JSONString].v).toSet

  test("show users their own usage, and admins that of their org or of all") {
    spec.requestFields("/v1/usage") shouldBe UsageHttpApi.Fields.toSet
    val query = """{"query":"from [[1], [2]] as t(a) select a","waitMillis":30000}"""
    Seq(aliceKey, bobKey, daveKey).foreach(post("/v1/queries", query, _))
    // A query's end is recorded right after its rows are there
    val deadline = System.currentTimeMillis() + 10000
    while usersSeenBy(rootKey).size < 3 && System.currentTimeMillis() < deadline do
      Thread.sleep(10)
    usersSeenBy(aliceKey) shouldBe Set("alice@example.com")
    usersSeenBy(daveKey) shouldBe Set("dave@example.com")
    usersSeenBy(carolKey) shouldBe Set("alice@example.com", "bob@example.com")
    usersSeenBy(rootKey) shouldBe Set("alice@example.com", "bob@example.com", "dave@example.com")
    val a = post("/v1/usage", "{}", aliceKey)
    a.get("limits") shouldBe Some(JSONObject(Seq("maxOrgInputPerDay" -> JSONLong(1L << 30))))
    rows(a).map(_.get("queries")) shouldBe Seq(Some(JSONLong(1)))
  }

  test("refuse days that aren't, and ranges that are too long") {
    def refused(body: String): String = post("/v1/usage", body, rootKey, 400).toJSON
    refused("""{"from":"../../x"}""") shouldContain "from must be a day"
    refused("""{"to":"2027-02-30"}""") shouldContain "isn't a day"
    refused("""{"from":"2027-01-02","to":"2027-01-01"}""") shouldContain "1 to 92"
    refused("""{"from":"2020-01-01"}""") shouldContain "1 to 92"
    refused("""{"user":"bob@example.com"}""") shouldContain "user"
    post("/v1/usage", """{"from":"2027-01-01","to":"2027-01-31"}""", rootKey)
    post("/v1/usage", "{}", "wrong", 401)
  }

end WvletServerUsageApiTest
