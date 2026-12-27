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

import com.sun.net.httpserver.HttpServer
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

import java.io.File
import java.net.InetAddress
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/** What a worker in a container does by itself: finding its address, and ending without a server */
class EcsTaskAddressTest extends UniTest:
  private def metadata(mode: String, addresses: String) =
    s"""{"DockerId": "x", "Networks": [{"NetworkMode": "${mode}", ${addresses}
        "PrivateDNSName": "ip-10-0-2-106.ec2.internal"}], "Limits": {"CPU": 2}}"""

  test("should take the private address of a task with a network interface of its own") {
    EcsTaskAddress.find(Map.empty) shouldBe None
    EcsTaskAddress.addressOf(metadata("awsvpc", "\"IPv4Addresses\": [\"10.0.2.106\"],")) shouldBe
      Some("10.0.2.106")
    // Other hosts can't reach this one
    EcsTaskAddress.addressOf(metadata("bridge", "\"IPv4Addresses\": [\"172.17.0.2\"],")) shouldBe
      None
    intercept[WvletLangException](EcsTaskAddress.addressOf(metadata("awsvpc", "")))
      .getMessage shouldContain "--advertise"
  }

  test("should ask for the metadata again, and say why it can't be read") {
    val calls  = AtomicInteger()
    val server = HttpServer.create(InetSocketAddress(InetAddress.getLoopbackAddress, 0), 0)
    server.createContext(
      "/",
      x =>
        val body = metadata("awsvpc", "\"IPv4Addresses\": [\"10.0.2.106\"],").getBytes(UTF_8)
        if calls.incrementAndGet() == 2 then
          x.sendResponseHeaders(200, body.length)
          x.getResponseBody.write(body)
        else
          x.sendResponseHeaders(500, -1)
        x.close()
    )
    server.start()
    val env = Map(
      EcsTaskAddress.MetadataEnv -> s"http://localhost:${server.getAddress.getPort}/v4/1"
    )
    try
      EcsTaskAddress.find(env, pauseMillis = 1) shouldBe Some("10.0.2.106")
      intercept[WvletLangException](EcsTaskAddress.find(env, pauseMillis = 1))
        .getMessage shouldContain "HTTP 500"
    finally
      server.stop(0)
  }

  test("should end a worker whose coordinator doesn't answer") {
    val config = ClusterWorkerConfig("http://127.0.0.1:1")
      .withId(s"silent-${System.nanoTime()}")
      .withHost("127.0.0.1")
      .withAdvertisedHost("127.0.0.1")
      .withMaxSilenceMillis(500)
    ClusterWorkerConfig.parse(config.args) shouldBe config
    val log = File(s"target/worker-silence/${config.resolvedId}.log")
    val w   = WorkerLauncher.LocalProcess().launch(config, "token", log)
    try
      w.process.waitFor(60, TimeUnit.SECONDS) shouldBe true
      w.process.exitValue() shouldBe 1
      scala.io.Source.fromFile(log).mkString shouldContain "its coordinator hasn't answered"
    finally
      w.kill()
  }

end EcsTaskAddressTest
