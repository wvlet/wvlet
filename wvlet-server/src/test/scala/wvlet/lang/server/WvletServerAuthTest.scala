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

import wvlet.lang.runner.TableRows
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.runner.connector.WvletServerClient
import wvlet.lang.runner.connector.WvletStatementClient
import wvlet.lang.test.WvletDITest
import wvlet.uni.http.HttpException
import wvlet.uni.http.HttpServer

/**
  * End-to-end tests for bearer-token authentication on the wvlet server: RPC requests must carry
  * `Authorization: Bearer <token>` when the server is started with an auth token, while static Web
  * UI assets stay reachable without one.
  */
class WvletServerAuthTest extends WvletDITest:

  private val serverToken = "test-secret-token"

  initDesign:
    _.add(WvletServer.testDesign(WvletServerConfig(authToken = Some(serverToken))))

  private def withClient[U](token: Option[String])(body: WvletServerClient => U): U =
    val server = dep[HttpServer]
    val client = WvletServerClient(s"http://localhost:${server.localPort}", token = token)
    try body(client)
    finally client.close()

  test("accept queries carrying the correct bearer token") {
    withClient(Some(serverToken)) { client =>
      val result = client.runQuery("from [[1], [2]] as t(a) select a")
      result match
        case t: TableRows =>
          t.totalRows shouldBe 2
        case other =>
          fail(s"Expected TableRows, got: ${other}")
    }
  }

  test("reject queries without a token") {
    withClient(None) { client =>
      val e = intercept[Exception] {
        client.runQuery("select 1")
      }
      e.getMessage shouldContain "bearer token"
    }
  }

  test("reject queries with a wrong token") {
    withClient(Some("wrong-token")) { client =>
      val e = intercept[Exception] {
        client.runQuery("select 1")
      }
      e.getMessage shouldContain "bearer token"
    }
  }

  test("pass non-RPC paths to the static web UI without a token") {
    val server                 = dep[HttpServer]
    val http                   = java.net.http.HttpClient.newHttpClient()
    def get(path: String): Int = http
      .send(
        java
          .net
          .http
          .HttpRequest
          .newBuilder(java.net.URI.create(s"http://localhost:${server.localPort}${path}"))
          .GET()
          .build(),
        java.net.http.HttpResponse.BodyHandlers.discarding()
      )
      .statusCode()
    // No web/ folder in tests: the static handler answers, with 404 instead of an RPC error
    get("/assets/no-such-file.js") shouldBe 404
    // An RPC route still requires POST
    get("/wvlet.lang.api.v1.frontend.FrontendApi/status") shouldBe 400
    // The native protocol is POST only, and never answered by the web UI
    get("/v1/statement") shouldBe 405
    get("/v1/statement/q/s/batch/0") shouldBe 405
  }

  test("reject native protocol requests without a token") {
    val client = WvletStatementClient(s"http://localhost:${dep[HttpServer].localPort}")
    try
      val e = intercept[WvletLangException](client.execute("select 1"))
      e.statusCode shouldBe StatusCode.UNAUTHENTICATED
    finally
      client.close()
  }

  test("accept native protocol requests carrying the token") {
    val client = WvletStatementClient(
      s"http://localhost:${dep[HttpServer].localPort}",
      token = Some(serverToken)
    )
    try
      val r = client.execute("from [[1], [2]] as t(a)")
      try r.rows.size shouldBe 2
      finally r.close()
    finally
      client.close()
  }

  test("ask for the token of each request") {
    @volatile
    var token  = "expired"
    val url    = s"http://localhost:${dep[HttpServer].localPort}"
    val client = WvletStatementClient(url, tokenSource = Some(() => Some(token)))
    val rpc    = WvletServerClient.newRPCClient(url, () => Some(token))
    try
      intercept[WvletLangException](client.execute("select 1")).statusCode shouldBe
        StatusCode.UNAUTHENTICATED
      intercept[HttpException](rpc.FrontendApi.status).statusCode shouldBe Some(401)
      token = serverToken
      client.execute("select 1").close()
      rpc.FrontendApi.status
    finally
      rpc.close()
      client.close()
  }

end WvletServerAuthTest
