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
    val token  = ClusterToken("t")
    val server = ClusterHttp.Server(
      "127.0.0.1",
      0,
      token,
      "test",
      (_, _, _, _) => ClusterHttp.Reply(200, new Array[Byte](20_000))
    )
    try
      val client  = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()
      val request = HttpRequest
        .newBuilder(URI.create(s"http://127.0.0.1:${server.boundPort}/x"))
        .header("Authorization", s"Bearer t")
        .build()
      val millis = (0 until 30).map { _ =>
        val start = System.nanoTime()
        val r     = client.send(request, HttpResponse.BodyHandlers.ofByteArray())
        r.statusCode shouldBe 200
        r.body.length shouldBe 20_000
        (System.nanoTime() - start) / 1_000_000L
      }
      // Linux delays an ACK by 40 ms. The first calls of a connection are acknowledged at once
      (millis.drop(10).sorted.apply(10) < 30L) shouldBe true
    finally
      server.close()
  }

end ClusterHttpDelayTest
