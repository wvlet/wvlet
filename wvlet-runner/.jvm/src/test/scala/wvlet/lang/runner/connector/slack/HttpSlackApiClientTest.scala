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
package wvlet.lang.runner.connector.slack

import com.sun.net.httpserver.HttpServer
import wvlet.lang.connector.slack.HttpSlackApiClient
import wvlet.uni.test.UniTest

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.*

/** Requests to Slack over HTTP, against a local server */
class HttpSlackApiClientTest extends UniTest:

  /** The forms that a server receives, which answers with the statuses in turn, then with 200 */
  private def received(statuses: Int*)(body: HttpSlackApiClient => Unit): List[String] =
    val forms  = ConcurrentLinkedQueue[String]()
    val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext(
      "/",
      exchange =>
        val status = statuses.lift(forms.size).getOrElse(200)
        forms.add(String(exchange.getRequestBody.readAllBytes(), UTF_8))
        val answer = """{"ok": true}""".getBytes(UTF_8)
        exchange.sendResponseHeaders(status, answer.length)
        exchange.getResponseBody.write(answer)
        exchange.close()
    )
    server.start()
    try body(HttpSlackApiClient("token", s"http://127.0.0.1:${server.getAddress.getPort}"))
    finally server.stop(0)
    forms.asScala.toList

  test("post a message once, also when the answer is an error") {
    received(500)(client => intercept[Exception](client.postMessage("C1", "hello & bye"))) shouldBe
      List("channel=C1&text=hello+%26+bye")
  }

  test("post a message again after the rate limit refused it") {
    received(429)(_.postMessage("C1", "hello")).size shouldBe 2
  }

  test("read again after an error of the server") {
    received(500)(client => client.listUsers() shouldBe Nil).size shouldBe 2
  }

end HttpSlackApiClientTest
