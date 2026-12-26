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
package wvlet.lang.runner.connector

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

import java.net.InetAddress
import java.net.ServerSocket
import java.util.concurrent.atomic.AtomicInteger

class WvletStatementClientRetryTest extends UniTest:

  test("should retry a batch fetch whose connection closes without an answer") {
    val server   = ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"))
    val accepted = AtomicInteger(0)
    val acceptor = Thread(() =>
      try
        while true do
          val s = server.accept()
          accepted.incrementAndGet()
          // Read the request's first bytes, then close without answering
          s.getInputStream.read(new Array[Byte](1024))
          s.close()
      catch
        case _: java.io.IOException =>
          ()
    )
    acceptor.setDaemon(true)
    acceptor.start()
    val client = WvletStatementClient(
      s"http://localhost:${server.getLocalPort}",
      reconnectMillis = 1000
    )
    try
      val e = intercept[WvletLangException](client.fetch("q", "slug", 1))
      e.statusCode shouldBe StatusCode.INTERNAL_ERROR
      e.getCause.isInstanceOf[WvletStatementClient.ConnectionFailure] shouldBe true
      accepted.get() >= 3 shouldBe true
    finally
      client.close()
      server.close()
  }

end WvletStatementClientRetryTest
