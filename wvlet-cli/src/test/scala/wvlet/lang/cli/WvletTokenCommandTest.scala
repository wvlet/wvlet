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
package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.server.WvletServer
import wvlet.lang.server.WvletServerConfig
import wvlet.lang.server.auth.AuthenticatorTest
import wvlet.uni.http.HttpServer
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.json.JSON.*
import wvlet.uni.test.UniTest

/** `wvlet server token` after `wvlet server login`, on a server with a fake identity provider */
class WvletTokenCommandTest extends UniTest:

  test("make a token after a sign-in, use it, and revoke it") {
    AuthenticatorTest.withIdp { idp =>
      val dir    = FileSystem.createTempDirectory("wvlet-token-test")
      val policy = IOPath.parse(s"${dir}/access.json")
      FileSystem.writeString(policy, """{"grants": []}""")
      val config = WvletServerConfig(
        oidcIssuer = Some(idp.issuer),
        oidcCliClientId = Some("wvlet-cli"),
        accessPolicy = Some(policy.toString)
      )
      WvletServer
        .testDesign(config)
        .build[HttpServer] { server =>
          val url   = s"http://localhost:${server.localPort}"
          val login = ServerLogin(s"${dir}/credentials")
          login.login(url, _ => ())
          def post(token: Option[String], path: String, fields: (String, JSONValue)*) =
            WvletTokenCommand.post(url, token, path, JSONObject(fields))
          def text(o: JSONObject, name: String) = o.get(name).get.asInstanceOf[JSONString].v

          val made  = post(login.savedToken(url), "", "name" -> JSONString("nightly"))
          val token = Some(text(made, "token"))
          val id    = text(made, "id")
          login.whoAmI(url, token).user shouldBe "alice@example.com"
          WvletTokenCommand.describe(made).split("\t").take(3).toList shouldBe
            List(id, "nightly", "alice@example.com")

          val usage = ServerHttpApi.post(url, token, "/v1/usage", JSONObject(Nil))
          WvletCliCommands.usageLines(usage).head shouldContain "input_bytes"

          def refusal(body: => Any) = intercept[WvletLangException](body).statusCode
          refusal(post(token, "", "name" -> JSONString("b"))) shouldBe StatusCode.PERMISSION_DENIED
          refusal(post(token, "/other/revoke")) shouldBe StatusCode.TOKEN_NOT_FOUND
          WvletTokenCommand.describe(post(token, s"/${id}/revoke")) shouldContain "revoked"
          refusal(post(token, "/list")) shouldBe StatusCode.UNAUTHENTICATED
        }
    }
  }

  test("mark numbers that no engine reported") {
    val rows = wvlet
      .uni
      .json
      .JSON
      .parse("""{"usage":[
          {"day":"2027-01-31","user":"a","queries":2,"inputBytes":5,"queriesWithoutInputBytes":1,
           "queriesWithoutCpuMillis":2}]}""")
      .asInstanceOf[JSONObject]
    WvletCliCommands.usageLines(rows).last shouldBe "2027-01-31\t-\ta\t2\t5+\t?"
  }

  test("explain that a server without users has no tokens") {
    WvletServer
      .testDesign
      .build[HttpServer] { server =>
        val command = WvletTokenCommand(WvletCliGlobalOption())
        val option  = WvletProjectServerOption().withServer(s"http://localhost:${server.localPort}")
        intercept[WvletLangException] {
          command.create(option, "a")
        }.getMessage shouldContain "has no users"
      }
  }

end WvletTokenCommandTest
