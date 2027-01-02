/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.engine.catalog

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.exec.CancelledQuery
import wvlet.uni.http.Http
import wvlet.uni.http.HttpAsyncChannel
import wvlet.uni.http.HttpChannel
import wvlet.uni.http.HttpChannelFactory
import wvlet.uni.http.HttpClientConfig
import wvlet.uni.http.HttpMethod
import wvlet.uni.http.Request
import wvlet.uni.http.Response
import wvlet.uni.rx.Rx
import wvlet.uni.test.UniTest

import java.io.IOException
import java.net.http.HttpTimeoutException
import java.util.concurrent.CompletionException
import java.util.concurrent.atomic.AtomicInteger
import javax.net.ssl.SSLHandshakeException

class RemoteHttpTest extends UniTest:
  private def closed = IOException("connection closed locally")

  /** Sends a request whose first `failures` attempts end with `error`; the outcome and attempts */
  private def send(
      method: HttpMethod,
      failures: Int,
      error: => IOException,
      async: Boolean,
      wrap: HttpClientConfig => HttpClientConfig = RemoteHttp.retryingReads,
      url: String = "http://localhost/x",
      headers: Seq[(String, String)] = Nil
  ): (Either[Throwable, Int], Int) =
    val sent               = AtomicInteger()
    def answer(): Response =
      if sent.incrementAndGet() <= failures then
        throw error
      Response.ok
    val failing =
      new HttpChannelFactory:
        override def newChannel: HttpChannel =
          new HttpChannel:
            override def send(r: Request, c: HttpClientConfig): Response = answer()
        override def newAsyncChannel: HttpAsyncChannel =
          new HttpAsyncChannel:
            override def send(r: Request, c: HttpClientConfig): Rx[Response] = Rx
              .single(())
              .map { _ =>
                // As the JDK's async client reports it
                try
                  answer()
                catch
                  case e: IOException =>
                    throw CompletionException(e)
              }
            override def sendStreaming(r: Request, c: HttpClientConfig): Rx[Array[Byte]] = Rx.empty
    val config  = wrap(Http.client.withChannelFactory(failing))
    val request = headers.foldLeft(Request(method, url))((r, h) => r.setHeader(h._1, h._2))
    val result  =
      try
        Right(
          if async then
            config.newAsyncClient.send(request).await.statusCode
          else
            config.newSyncClient.send(request).statusCode
        )
      catch
        case e: CompletionException =>
          Left(e.getCause)
        case e: Exception =>
          Left(e)
    (result, sent.get())

  end send

  for async <- Seq(false, true) do
    val client =
      if async then
        "async"
      else
        "sync"

    test(s"should send a read again after lost connections (${client})") {
      send(HttpMethod.GET, 2, closed, async) shouldBe (Right(200), 3)
      send(HttpMethod.HEAD, 2, closed, async) shouldBe (Right(200), 3)
    }

    test(s"should raise the error itself after the last attempt (${client})") {
      val (result, sent) = send(HttpMethod.GET, 100, closed, async)
      result.left.map(_.getMessage) shouldBe Left("connection closed locally")
      sent shouldBe 4
    }

    test(
      s"should send a write, a timed out read, and one with a bad certificate once (${client})"
    ) {
      send(HttpMethod.PUT, 1, closed, async)._2 shouldBe 1
      for e <- Seq(SSLHandshakeException("untrusted"), HttpTimeoutException("too late")) do
        val (result, sent) = send(HttpMethod.GET, 1, e, async)
        result.left.map(_.getMessage) shouldBe Left(e.getMessage)
        sent shouldBe 1
    }

    test(s"should send only plain puts of files that are named as new again (${client})") {
      val newFiles = RemoteHttp.retryingNewFiles(_: HttpClientConfig)(_.endsWith("/new"))
      def sent(url: String, method: HttpMethod = HttpMethod.PUT, headers: (String, String)*) =
        send(method, 1, closed, async, newFiles, s"http://localhost${url}", headers)._2
      sent("/new") shouldBe 2
      sent("/old") shouldBe 1
      sent("/new", HttpMethod.POST) shouldBe 1
      sent("/new", HttpMethod.PUT, "If-None-Match" -> "*") shouldBe 1
      sent("/new", HttpMethod.PUT, "if-match" -> "v1") shouldBe 1
      sent("/x?partNumber=1&uploadId=/new") shouldBe 1
    }

  end for

  test("should send a read again, but not a new file, once the query is cancelled") {
    def sent(method: HttpMethod, wrap: HttpClientConfig => HttpClientConfig): Int =
      var n = 0
      intercept[WvletLangException] {
        CancelledQuery.run { token =>
          token.cancel()
          n = send(method, 1, closed, async = false, wrap)._2
        }
      }.statusCode shouldBe StatusCode.QUERY_CANCELLED
      n
    sent(HttpMethod.GET, RemoteHttp.retryingReads) shouldBe 2
    sent(HttpMethod.PUT, RemoteHttp.retryingNewFiles(_)(_ => true)) shouldBe 1
  }

end RemoteHttpTest
