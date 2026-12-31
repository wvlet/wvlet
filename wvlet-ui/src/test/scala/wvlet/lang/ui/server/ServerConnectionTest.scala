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
package wvlet.lang.ui.server

import org.scalajs.dom
import wvlet.lang.api.v1.access.AccessApi.WhoAmI
import wvlet.uni.http.HttpException
import wvlet.uni.http.HttpStatus
import wvlet.uni.http.Response
import wvlet.uni.test.UniTest
import wvlet.uni.weaver.Weaver

import scala.concurrent.Future
import scala.concurrent.Promise
import scala.scalajs.concurrent.JSExecutionContext.Implicits.queue
import scala.scalajs.js

class ServerConnectionTest extends UniTest:
  import ServerConnection.renewalWaitMillis

  private val rejected = HttpException.fromResponse(Response(HttpStatus.Unauthorized_401))

  private def after(millis: Int): Future[Unit] =
    val p = Promise[Unit]()
    js.timers.setTimeout(millis)(p.success(()))
    p.future

  /** Runs `body` with a server that accepts only the token `good` */
  private def withServer[A](body: ServerConnection => Future[A]): Future[A] =
    val window   = js.Dynamic.global.window
    val original = window.fetch
    val fake: js.Function2[js.Any, dom.RequestInit, js.Promise[dom.Response]] =
      (_, init) =>
        val isGood = dom.Headers(init.headers.get).get("Authorization") == "Bearer good"
        js.Promise
          .resolve[dom.Response](
            dom.Response(
              if isGood then
                Weaver.of[WhoAmI].toJson(WhoAmI("ann"))
              else
                "{}"
              ,
              new dom.ResponseInit:
                status =
                  if isGood then
                    200
                  else
                    401
                headers = js.Dictionary("Content-Type" -> "application/json")
            )
          )
    window.fetch = fake
    val conn = ServerConnection()
    body(conn).andThen { case _ =>
      conn.signOut()
      window.fetch = original
    }

  test("should not ask for a token again when a call sent before it is rejected") {
    withServer { conn =>
      conn.setToken("good")
      conn.errorMessage(rejected) shouldBe "The server requires a token"
      after(200).map { _ =>
        conn.needsToken.get shouldBe false
        conn.identity.get.map(_.user) shouldBe Some("ann")
      }
    }
  }

  test("should ask for a token when the server rejects the current one") {
    withServer { conn =>
      conn.setToken("wrong")
      conn.errorMessage(rejected)
      after(200).map(_ => conn.needsToken.get shouldBe true)
    }
  }

  test("should tell what the server doesn't have from other errors") {
    def http(s: HttpStatus) = HttpException.fromResponse(Response(s))
    ServerConnection.isNotFound(http(HttpStatus.NotFound_404)) shouldBe true
    ServerConnection.isNotFound(http(HttpStatus.Forbidden_403)) shouldBe false
    ServerConnection.isNotFound(IllegalStateException("not found")) shouldBe false
  }

  test("should renew a token before its end, but not over and over") {
    val minute = 60_000L
    renewalWaitMillis(60 * minute, 0) shouldBe 59 * minute
    renewalWaitMillis(60 * minute, 10 * minute) shouldBe 49 * minute
    renewalWaitMillis(minute, 0) shouldBe minute / 2
    // Reloaded after its end
    renewalWaitMillis(minute, 5 * minute) shouldBe 0
    // Dead on arrival
    renewalWaitMillis(0, 0) shouldBe 5000
    renewalWaitMillis(30L * 24 * 60 * minute, 0) shouldBe ServerConnection.MaxWaitMillis
  }

end ServerConnectionTest
