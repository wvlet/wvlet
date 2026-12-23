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

import wvlet.uni.test.UniTest

import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse

/** The time the cluster's HTTP servers take to send a reply of more than one write */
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
