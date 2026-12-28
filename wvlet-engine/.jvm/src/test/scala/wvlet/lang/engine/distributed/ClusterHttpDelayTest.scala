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
package wvlet.lang.engine.distributed

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.ByteBuffer
import java.util.concurrent.Flow

/** How the cluster's HTTP servers and clients write large bodies */
class ClusterHttpDelayTest extends UniTest:
  test("should answer 20 KB without waiting for a delayed ACK") {
    // In a JVM of its own, as another test's server may be the first one of this JVM
    val p = ProcessBuilder(
      s"${System.getProperty("java.home")}/bin/java",
      "-cp",
      WorkerLauncher.LocalProcess.currentClasspath,
      "wvlet.lang.engine.distributed.ClusterHttpDelay"
    ).redirectErrorStream(true).start()
    val out = String(p.getInputStream.readAllBytes())
    p.waitFor()
    val millis = out
      .linesIterator
      .collectFirst { case s"median: ${ms}" =>
        ms.toLong
      }
    // Linux delays an ACK by 40 ms
    if !millis.exists(_ < 30L) then
      fail(out)
  }

  test("should send bodies of any size whole, in large pieces and in the JDK's") {
    val server = ClusterHttp.Server(
      "127.0.0.1",
      0,
      ClusterToken("t"),
      "test",
      (_, _, _, body) => ClusterHttp.Reply(200, body)
    )
    try
      val uri = URI.create(s"http://127.0.0.1:${server.boundPort}/x")
      for
        client <- Seq(
          ClusterHttp.Client(ClusterToken("t")),
          ClusterHttp.Client(ClusterToken("t"), writesLarge = false),
          ClusterHttp.BlockingClient(ClusterToken("t"))
        )
        size <- Seq(0, 1, 65_535, 65_536, 65_537, 131_072, 1_000_000)
      do
        val body = Array.tabulate(size)(i => (i * 31 + i / 257).toByte)
        java.util.Arrays.equals(client.send("POST", uri, body, 10_000), body) shouldBe true
    finally
      server.close()
  }

  private val clients = Seq[ClusterToken => ClusterHttp.Requests](
    ClusterHttp.Client(_),
    ClusterHttp.BlockingClient(_)
  )

  test("should report errors the same way from both clients") {
    val server = ClusterHttp.Server(
      "127.0.0.1",
      0,
      ClusterToken("t"),
      "test",
      (_, path, _, _) =>
        path.head match
          case "fails" =>
            throw StatusCode.TABLE_NOT_FOUND.newException("no such page")
          case "missing" =>
            ClusterHttp.Reply(404, Array.emptyByteArray)
          case _ =>
            Thread.sleep(2_000)
            ClusterHttp.Reply(200, Array.emptyByteArray)
    )
    try
      for client <- clients do
        def get(path: String, token: String = "t", timeoutMillis: Long = 10_000) = client(
          ClusterToken(token)
        ).send(
          "GET",
          URI.create(s"http://127.0.0.1:${server.boundPort}/${path}"),
          Array.emptyByteArray,
          timeoutMillis
        )
        val e = intercept[WvletLangException](get("fails"))
        e.statusCode shouldBe StatusCode.TABLE_NOT_FOUND
        e.getMessage shouldContain "no such page"
        intercept[WvletLangException](get("fails", token = "other")).statusCode shouldBe
          StatusCode.PERMISSION_DENIED
        intercept[java.io.IOException](get("missing"))
        intercept[java.io.IOException](get("slow", timeoutMillis = 100))
    finally server.close()
  }

  test("should read an answer again over a connection the server closed") {
    def serve(port: Int) = ClusterHttp.Server(
      "127.0.0.1",
      port,
      ClusterToken("t"),
      "test",
      (_, _, _, body) => ClusterHttp.Reply(200, body)
    )
    val client = ClusterHttp.BlockingClient(ClusterToken("t"))
    val first  = serve(0)
    val port   = first.boundPort
    def post() =
      client
        .send("POST", URI.create(s"http://127.0.0.1:${port}/x"), Array[Byte](1, 2), 10_000)
        .toSeq
    post() shouldBe Seq[Byte](1, 2)
    first.close()
    // The kept connection is dead, but the client finds out only as it sends
    val second = serve(port)
    try post() shouldBe Seq[Byte](1, 2)
    finally second.close()
    intercept[java.io.IOException](post())
  }

  test("should publish a large body in pieces as they are asked for") {
    val body   = Array.tabulate(ClusterHttp.WriteBytes * 2 + 5)(_.toByte)
    val pieces = Seq.newBuilder[Array[Byte]]
    var done   = 0
    var sub    = Option.empty[Flow.Subscription]
    val p      = ClusterHttp.largeWrites(body)
    p.contentLength() shouldBe body.length.toLong
    p.subscribe(
      new Flow.Subscriber[ByteBuffer]:
        def onSubscribe(s: Flow.Subscription): Unit = sub = Some(s)
        def onNext(b: ByteBuffer): Unit             =
          val a = new Array[Byte](b.remaining())
          b.get(a)
          pieces += a
        def onError(e: Throwable): Unit = throw e
        def onComplete(): Unit          = done += 1
    )
    sub.get.request(1)
    pieces.result().map(_.length) shouldBe Seq(ClusterHttp.WriteBytes)
    done shouldBe 0
    // Must end, though its demand never does
    sub.get.request(Long.MaxValue)
    pieces.result().map(_.length) shouldBe Seq(ClusterHttp.WriteBytes, ClusterHttp.WriteBytes, 5)
    pieces.result().flatten shouldBe body.toSeq
    done shouldBe 1
  }

end ClusterHttpDelayTest

/**
  * Prints the median time of a 20 KB reply, after the first calls, which are acknowledged at once
  */
object ClusterHttpDelay:
  def main(args: Array[String]): Unit =
    val server = ClusterHttp.Server(
      "127.0.0.1",
      0,
      ClusterToken("t"),
      "test",
      (_, _, _, _) => ClusterHttp.Reply(200, new Array[Byte](20_000))
    )
    try
      val client  = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()
      val request = HttpRequest
        .newBuilder(URI.create(s"http://127.0.0.1:${server.boundPort}/x"))
        .header("Authorization", "Bearer t")
        .build()
      val millis = (0 until 30).map { _ =>
        val start = System.nanoTime()
        val r     = client.send(request, HttpResponse.BodyHandlers.ofByteArray())
        assert(r.statusCode == 200 && r.body.length == 20_000, s"status ${r.statusCode}")
        (System.nanoTime() - start) / 1_000_000L
      }
      println(s"median: ${millis.drop(10).sorted.apply(10)}")
    finally
      server.close()
    System.exit(0)
