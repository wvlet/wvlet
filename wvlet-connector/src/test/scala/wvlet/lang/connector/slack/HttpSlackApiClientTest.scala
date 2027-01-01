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
package wvlet.lang.connector.slack

import com.sun.net.httpserver.HttpServer
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

import java.net.InetSocketAddress
import java.net.URLDecoder
import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.*

/** The Slack client against a local HTTP server */
class HttpSlackApiClientTest extends UniTest:
  // Answers each request with `answer`, given the method and the form's fields, and with the
  // statuses in turn, then with 200
  private def withServer[A](statuses: Int*)(answer: (String, Map[String, String]) => String)(
      body: (HttpSlackApiClient, () => Seq[Map[String, String]]) => A
  ): A =
    val requests = ConcurrentLinkedQueue[Map[String, String]]()
    val server   = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext(
      "/",
      ex =>
        val form =
          String(ex.getRequestBody.readAllBytes(), "UTF-8")
            .split('&')
            .filter(_.nonEmpty)
            .map { kv =>
              val i = kv.indexOf('=')
              kv.take(i) -> URLDecoder.decode(kv.drop(i + 1), "UTF-8")
            }
            .toMap
        val status = statuses.lift(requests.size).getOrElse(200)
        requests.add(form)
        val bytes = answer(ex.getRequestURI.getPath.stripPrefix("/"), form).getBytes("UTF-8")
        ex.sendResponseHeaders(status, bytes.length)
        ex.getResponseBody.write(bytes)
        ex.close()
    )
    server.start()
    try body(
        HttpSlackApiClient("t", s"http://127.0.0.1:${server.getAddress.getPort}"),
        () => requests.asScala.toSeq
      )
    finally server.stop(0)

  end withServer

  private def messages(texts: Seq[String], cursor: String): String =
    s"""{"ok":true,"messages":[${texts
        .map(t => s"""{"user":"U1","text":"${t}","ts":"1.0"}""")
        .mkString(",")}],"response_metadata":{"next_cursor":"${cursor}"}}"""

  test("should read the pages of a list by their cursors, up to the limit") {
    withServer() { (_, form) =>
      form.get("cursor") match
        case None =>
          messages(Seq("a", "b"), "c=2")
        case Some(_) =>
          messages(Seq("c", "d"), "")
    } { (slack, requests) =>
      slack.channelHistory("C1", 10).map(_.text) shouldBe List("a", "b", "c", "d")
      requests().map(_.get("cursor")) shouldBe Seq(None, Some("c=2"))
      slack.channelHistory("C1", 3).map(_.text) shouldBe List("a", "b", "c")
      // The first page is enough
      slack.channelHistory("C1", 2).map(_.text) shouldBe List("a", "b")
      requests().size shouldBe 5
    }
  }

  test("should stop at a cursor that repeats") {
    withServer()((_, _) => messages(Seq("a"), "same")) { (slack, requests) =>
      slack.channelHistory("C1", 10).map(_.text) shouldBe List("a", "a")
      requests().size shouldBe 2
    }
  }

  test("should fail with the error that Slack names") {
    withServer()((_, _) => """{"ok":false,"error":"missing_scope"}""") { (slack, _) =>
      val e = intercept[WvletLangException](slack.listUsers())
      e.getMessage shouldContain "users.list failed: missing_scope"
      e.getCause shouldBe SlackApiError("missing_scope")
    }
  }

  private def ok(method: String, form: Map[String, String]): String = """{"ok":true}"""

  test("should post a message once, also when the answer is an error") {
    withServer(500)(ok) { (slack, requests) =>
      intercept[Exception](slack.postMessage("C1", "hello & bye"))
      requests() shouldBe Seq(Map("channel" -> "C1", "text" -> "hello & bye"))
    }
  }

  test("should post a message again after the rate limit refused it") {
    withServer(429)(ok) { (slack, requests) =>
      slack.postMessage("C1", "hello")
      requests().size shouldBe 2
    }
  }

  test("should read again after an error of the server") {
    withServer(500)(ok) { (slack, requests) =>
      slack.listUsers() shouldBe Nil
      requests().size shouldBe 2
    }
  }

end HttpSlackApiClientTest
