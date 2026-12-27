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

import wvlet.lang.api.WvletLangException
import wvlet.lang.access.AccessControl
import wvlet.lang.test.WvletDITest
import wvlet.uni.http.{HttpServer, Response}
import wvlet.uni.rx.Rx

import java.io.{ByteArrayOutputStream, IOException}
import java.net.{InetSocketAddress, NetworkInterface, Socket}
import java.nio.charset.StandardCharsets.ISO_8859_1
import java.util.zip.GZIPOutputStream
import scala.jdk.CollectionConverters.*
import scala.util.Using

/**
  * What the running server exposes before a token is checked: the address it listens on, the Host
  * names it answers, and the request bodies it reads.
  */
class WvletServerHttpTest extends WvletDITest:

  private val token = "test-secret-token"

  initDesign:
    _.add(WvletServer.testDesign(WvletServerConfig(authToken = Some(token))))

  private val rpcPath = "/wvlet.lang.api.v1.frontend.FrontendApi/status"

  /** The status codes of the responses to a raw request */
  private def statuses(head: Seq[String], body: Array[Byte] = Array.emptyByteArray): List[Int] =
    Using.resource(Socket("127.0.0.1", dep[HttpServer].localPort)) { socket =>
      socket.setSoTimeout(10000)
      val out = socket.getOutputStream
      out.write((head :+ "Connection: close").mkString("", "\r\n", "\r\n\r\n").getBytes(ISO_8859_1))
      out.write(body)
      out.flush()
      val response = String(socket.getInputStream.readAllBytes(), ISO_8859_1)
      """HTTP/1\.1 (\d+)""".r.findAllMatchIn(response).map(_.group(1).toInt).toList
    }

  private def post(body: Array[Byte], headers: String*): List[Int] = statuses(
    Seq(s"POST ${rpcPath} HTTP/1.1", "Host: localhost", s"Content-Length: ${body.length}") ++
      headers,
    body
  )

  private def gzip(size: Int): Array[Byte] =
    val out = ByteArrayOutputStream()
    Using.resource(GZIPOutputStream(out))(_.write(Array.fill[Byte](size)(' ')))
    out.toByteArray

  private val authorization = s"Authorization: Bearer ${token}"
  private val unauthorized  = List(401)

  test("listen only on the loopback address") {
    val port     = dep[HttpServer].localPort
    val external = NetworkInterface
      .getNetworkInterfaces
      .asScala
      .filter(i => i.isUp && !i.isLoopback && !i.isPointToPoint)
      .flatMap(_.getInetAddresses.asScala)
      .collectFirst { case a: java.net.Inet4Address =>
        a
      }
    dep[HttpServer].localAddress shouldBe s"127.0.0.1:${port}"
    external.foreach { address =>
      // Refused, or dropped by a firewall
      intercept[IOException] {
        Using.resource(Socket()) {
          _.connect(InetSocketAddress(address, port), 1000)
        }
      }
    }
  }

  test("reject a Host that is not a loopback name") {
    statuses(Seq("GET /assets/x.js HTTP/1.1", "Host: evil.example")) shouldBe List(403)
    statuses(Seq("GET /assets/x.js HTTP/1.1", "Host: localhost")) shouldBe List(404)
    // A valid token doesn't open the server to other host names
    statuses(
      Seq(s"POST ${rpcPath} HTTP/1.1", "Host: evil.example", authorization, "Content-Length: 0")
    ) shouldBe List(403)
  }

  test("accept a body up to the limit, as sent and decompressed") {
    val max = WvletServer.MaxRequestBodyBytes
    post("""{"request":{}}""".getBytes(ISO_8859_1), authorization) shouldBe List(200)
    // Within the limits, the missing token answers
    post(Array.fill[Byte](max)(' ')) shouldBe unauthorized
    post(gzip(max), "Content-Encoding: gzip") shouldBe unauthorized
    post(gzip(max + 1), "Content-Encoding: gzip") shouldBe List(413)
    post(gzip(16 * 1024 * 1024), "Content-Encoding: gzip") shouldBe List(413)
  }

  test("reject a declared body over the limit before reading it") {
    statuses(
      Seq(
        s"POST ${rpcPath} HTTP/1.1",
        "Host: localhost",
        s"Content-Length: ${WvletServer.MaxRequestBodyBytes + 1}"
      )
    ) shouldBe List(413)
  }

  test("check the token of every POST path form and method") {
    for path <- Seq(rpcPath, s"${rpcPath}?x=1", s"/${rpcPath}", s"http://localhost${rpcPath}") do
      statuses(Seq(s"POST ${path} HTTP/1.1", "Host: localhost", "Content-Length: 0")) shouldBe
        unauthorized
    for method <- Seq("GET", "PUT", "DELETE", "PATCH") do
      statuses(
        Seq(s"${method} ${rpcPath} HTTP/1.1", "Host: localhost", "Content-Length: 0")
      ) shouldBe List(400)
  }

  test("read a request with two framing headers once") {
    // Transfer-Encoding frames it, and the bytes after the body are never a second request
    val body = "0\r\n\r\n" + s"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"
    statuses(
      Seq(
        s"POST ${rpcPath} HTTP/1.1",
        "Host: localhost",
        "Transfer-Encoding: chunked",
        s"Content-Length: ${body.length}"
      ),
      body.getBytes(ISO_8859_1)
    ) shouldBe unauthorized
  }

  test("refuse an older JDK with the versions in the message") {
    WvletServer.requireJdk(WvletServer.MinJdkVersion)
    val e = intercept[WvletLangException](WvletServer.requireJdk(21))
    e.getMessage shouldContain "JDK 25"
    e.getMessage shouldContain "JDK 21"
  }

end WvletServerHttpTest

/** A server on loopback with `--allowed-host`, as behind a proxy */
class WvletServerAllowedHostTest extends WvletDITest:
  private val config = WvletServerConfig(
    authToken = Some("test-secret-token"),
    allowedHosts = Seq("wvlet.example.com", "*.internal.example")
  )

  initDesign:
    _.add(WvletServer.testDesign(config))

  private def status(host: String): Int =
    Using.resource(Socket("127.0.0.1", dep[HttpServer].localPort)) { socket =>
      socket.setSoTimeout(10000)
      val request = Seq("GET /ready HTTP/1.1", s"Host: ${host}", "Connection: close")
      socket.getOutputStream.write(request.mkString("", "\r\n", "\r\n\r\n").getBytes(ISO_8859_1))
      String(socket.getInputStream.readAllBytes(), ISO_8859_1).split(" ")(1).toInt
    }

  test("answer the allowed host names beside loopback, and no other") {
    for host <- Seq(
        "wvlet.example.com",
        "WVLET.example.com:443",
        "a.internal.example",
        "localhost:1"
      )
    do
      (host, status(host)) shouldBe (host, 200)
    for host <- Seq("evil.example", "x.wvlet.example.com", "internal.example", "10.0.0.5") do
      (host, status(host)) shouldBe (host, 403)
  }

  test("limit a server on another address to loopback and the names it is given") {
    def hosts(names: String*) =
      WvletServer
        .httpServerConfig(0, _ => Rx.single(Response.ok), "0.0.0.0", names)
        .effectiveAllowedHosts
    hosts() shouldBe Seq("*")
    hosts("wvlet.example.com").contains("*") shouldBe false
    hosts("wvlet.example.com").toSet.intersect(Set("localhost", "wvlet.example.com")).size shouldBe
      2
  }

  test("need authentication and names") {
    def errorOf(c: WvletServerConfig): String =
      intercept[WvletLangException](
        c.checkAuthentication(c.loadAuthenticators(), AccessControl.allowAll)
      ).getMessage
    errorOf(config.copy(authToken = None)) shouldContain "--allowed-host needs WVLET_SERVER_TOKEN"
    for name <- Seq("*", "*.", "https://wvlet.example.com", "wvlet.example.com:443", "a b", "") do
      errorOf(config.copy(allowedHosts = Seq(name))) shouldContain "is not a host name"
  }

end WvletServerAllowedHostTest

/** A server without a token, which any web page open on this host can send requests to */
class WvletServerCrossSiteTest extends WvletDITest:

  initDesign:
    _.add(WvletServer.testDesign)

  private val rpcPath = "/wvlet.lang.api.v1.frontend.FrontendApi/status"

  /** The status of a POST by a page of another site, or by a client, to this server */
  private def post(path: String, body: String, headers: String*): Int =
    val port = dep[HttpServer].localPort
    Using.resource(Socket("127.0.0.1", port)) { socket =>
      socket.setSoTimeout(10000)
      val head =
        Seq(
          s"POST ${path} HTTP/1.1",
          s"Host: localhost:${port}",
          "Content-Type: text/plain",
          s"Content-Length: ${body.length}",
          "Connection: close"
        ) ++ headers
      socket.getOutputStream.write(head.mkString("", "\r\n", "\r\n\r\n").getBytes(ISO_8859_1))
      socket.getOutputStream.write(body.getBytes(ISO_8859_1))
      String(socket.getInputStream.readAllBytes(), ISO_8859_1).split(" ")(1).toInt
    }

  private val requests = Seq(
    "/v1/statement" -> """{"query":"select 1"}""",
    rpcPath         -> """{"request":{}}"""
  )

  test("refuse a POST from a page of another site or port") {
    val port = dep[HttpServer].localPort
    for
      (path, body) <- requests
      headers      <- Seq(
        Seq("Origin: https://evil.example"),
        Seq("Origin: https://evil.example", "Sec-Fetch-Site: cross-site"),
        Seq("Origin: http://localhost:3000", "Sec-Fetch-Site: same-site"),
        Seq("Origin: http://localhost:3000"),
        Seq(s"Origin: http://evil.example:${port}"),
        Seq("Origin: null"),
        Seq("Sec-Fetch-Site: cross-site")
      )
    do
      (path, headers, post(path, body, headers*)) shouldBe (path, headers, 403)
  }

  test("answer a POST from the server's own pages and from clients that aren't browsers") {
    val port = dep[HttpServer].localPort
    for
      (path, body) <- requests
      headers      <- Seq(
        Nil,
        Seq(s"Origin: http://localhost:${port}"),
        Seq(s"Origin: http://localhost:${port}", "Sec-Fetch-Site: same-origin"),
        // A development proxy, or one that sends the server's own address as the Host
        Seq("Origin: http://localhost:5173", "Sec-Fetch-Site: same-origin"),
        // fetch of Node.js
        Seq("Sec-Fetch-Mode: cors")
      )
    do
      (path, headers, post(path, body, headers*)) shouldBe (path, headers, 200)
  }

end WvletServerCrossSiteTest
