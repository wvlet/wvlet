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

import wvlet.lang.api.WvletLangException
import wvlet.lang.server.WvletServer
import wvlet.lang.server.WvletServerConfig
import wvlet.lang.server.auth.AuthenticatorTest
import wvlet.uni.http.HttpServer
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

/**
  * `wvlet server login` end to end: a server with OIDC sign-in, a fake identity provider that
  * approves the device code at once, and the saved tokens refreshed and sent as the bearer token
  */
class ServerLoginTest extends UniTest:

  test("name a server's saved sign-in by host and port") {
    ServerLogin.credentialKey("http://localhost:9090") shouldBe "localhost_9090"
    ServerLogin.credentialKey("https://Wvlet.Example.com/") shouldBe "wvlet.example.com_443"
    ServerLogin.credentialKey("http://[::1]:8080") shouldBe "__1_8080"
    ServerLogin.credentialKey("https://h/a") shouldBe "h_443_a"
    ServerLogin.credentialKey("https://h/b/") shouldBe "h_443_b"
  }

  test("sign in with the device flow, send the ID token, refresh it, and sign out") {
    AuthenticatorTest.withIdp { idp =>
      val dir    = FileSystem.createTempDirectory("wvlet-login-test")
      val policy = IOPath.parse(s"${dir}/access.json")
      FileSystem.writeString(policy, """{"grants": []}""")
      val config = WvletServerConfig(
        oidcIssuer = Some(idp.issuer),
        oidcClientId = Some("wvlet-ui"),
        oidcCliClientId = Some("wvlet-cli"),
        accessPolicy = Some(policy.toString)
      )
      WvletServer
        .testDesign(config)
        .build[HttpServer] { server =>
          val url   = s"http://localhost:${server.localPort}"
          val login = ServerLogin(s"${dir}/credentials")
          login.loginConfig(url).flatMap(_.cliClientId) shouldBe Some("wvlet-cli")
          login.savedToken(url) shouldBe None

          // Tokens expiring within the refresh leeway (60 s)
          idp.tokenLifetimeSeconds = 30
          var shown = ""
          val me    = login.login(url, shown = _)
          shown shouldContain "WVLT-0001"
          me.user shouldBe "alice@example.com"
          login.lastServer shouldBe Some(url)
          // Signing out of another server keeps it
          login.logout("http://other.example.com") shouldBe false
          login.lastServer shouldBe Some(url)

          // An ID token about to expire is refreshed before it is sent
          idp.tokenLifetimeSeconds = 3600
          val before = idp.refreshes.get()
          login.whoAmI(url, login.savedToken(url)).user shouldBe "alice@example.com"
          idp.refreshes.get() shouldBe before + 1

          // A long command asks for the token of each request
          idp.tokenLifetimeSeconds = 30
          login.login(url, _ => ())
          idp.tokenLifetimeSeconds = 31
          val source = login.tokenSource(url)
          val first  = source()
          idp.tokenLifetimeSeconds = 3600
          val second = source()
          second shouldNotBe first
          login.whoAmI(url, second).user shouldBe "alice@example.com"
          val refreshes = idp.refreshes.get()
          source() shouldBe second
          idp.refreshes.get() shouldBe refreshes

          // One that can't be refreshed is sent as it is
          idp.tokenLifetimeSeconds = 30
          login.login(url, _ => ())
          val stuck = login.tokenSource(url)
          val sent  = stuck()
          login.logout(url) shouldBe true
          stuck() shouldBe sent
          idp.tokenLifetimeSeconds = 3600
          login.login(url, _ => ())

          // Another process refreshes the ID token between this one's read and its refresh
          val tokenFile = s"${dir}/credentials/${ServerLogin.credentialKey(url)}.json"
          idp.idTokenLifetimeSeconds = Some(30)
          login.login(url, _ => ())
          val old = FileSystem.readString(IOPath.parse(tokenFile))
          idp.idTokenLifetimeSeconds = None
          val byOther = login.savedToken(url)
          val renewed = FileSystem.readString(IOPath.parse(tokenFile))
          FileSystem.writeString(IOPath.parse(tokenFile), old)
          idp.onRefresh = () => FileSystem.writeString(IOPath.parse(tokenFile), renewed)
          login.savedToken(url) shouldBe byOther

          login.logout(url) shouldBe true
          login.savedToken(url) shouldBe None
          login.lastServer shouldBe None
          login.logout(url) shouldBe false
        }
    }
  }

  test("explain that a server without sign-in takes API keys") {
    WvletServer
      .testDesign(WvletServerConfig())
      .build[HttpServer] { server =>
        val url   = s"http://localhost:${server.localPort}"
        val login = ServerLogin(FileSystem.createTempDirectory("wvlet-login-test").toString)
        login.loginConfig(url) shouldBe None
        intercept[WvletLangException](login.login(url, _ => ())).getMessage shouldContain "API key"
      }
  }

end ServerLoginTest
