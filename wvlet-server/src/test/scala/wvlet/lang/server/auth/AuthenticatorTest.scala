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
package wvlet.lang.server.auth

import wvlet.lang.access.Principal
import wvlet.lang.api.WvletLangException
import wvlet.uni.http.{Http, HttpServer, Response, ServiceException}
import wvlet.uni.io.{FileSystem, IOPath}
import wvlet.uni.rx.Rx
import wvlet.uni.test.UniTest

import java.math.BigInteger
import java.nio.charset.StandardCharsets.UTF_8
import java.security.interfaces.{RSAPrivateCrtKey, RSAPublicKey}
import java.security.{KeyPairGenerator, Signature}
import java.util.Base64
import scala.util.Try

class AuthenticatorTest extends UniTest:
  import AuthenticatorTest.*

  private def principalOf(a: Authenticator, token: String): Option[Try[Principal]] = a
    .authenticate(token)
    .map(rx => Try(rx.await))

  test("map the static token to the admin, and leave other tokens to the next authenticator") {
    val a = StaticTokenAuthenticator("secret")
    principalOf(a, "secret").map(_.get) shouldBe Some(Principal.admin)
    principalOf(a, "other") shouldBe None
    a.identifiesUsers shouldBe false
    a.toString shouldNotContain "secret"
  }

  test("map an API key to its user by the key's SHA-256") {
    val key = "wv-test-key-1"
    val a   = ApiKeyAuthenticator(
      Seq(
        ApiKeyEntry(
          sha256 = ApiKeyAuthenticator.sha256Hex(key).toUpperCase,
          user = "etl-bot",
          groups = Seq("etl"),
          org = Some("acme")
        )
      )
    )
    principalOf(a, key).map(_.get) shouldBe
      Some(Principal("etl-bot", Set("etl"), Some("acme"), isAdmin = false))
    principalOf(a, "wv-test-key-2") shouldBe None
  }

  test("reject an API key file entry that is not a SHA-256 digest") {
    intercept[WvletLangException] {
      ApiKeyAuthenticator(Seq(ApiKeyEntry(sha256 = "wv-test-key-1", user = "etl-bot")))
    }.getMessage shouldContain "etl-bot"
  }

  test("reject API key file entries that share a SHA-256") {
    val h = ApiKeyAuthenticator.sha256Hex("k")
    intercept[WvletLangException] {
      ApiKeyAuthenticator(Seq(ApiKeyEntry(h, "alice"), ApiKeyEntry(h.toUpperCase, "bob")))
    }.getMessage shouldContain "same SHA-256"
  }

  test("read API keys from a JSON file, and fail on a missing one") {
    val dir  = FileSystem.createTempDirectory("wvlet-api-keys")
    val path = IOPath.parse(s"${dir}/api-keys.json")
    FileSystem.writeString(
      path,
      s"""{
         |  // The admin key of CI
         |  "keys": [{"sha256": "${ApiKeyAuthenticator.sha256Hex(
          "k"
        )}", "user": "ci", "admin": true}]
         |}""".stripMargin
    )
    val a = ApiKeyAuthenticator.load(path.toString)
    principalOf(a, "k").map(_.get) shouldBe Some(Principal("ci", isAdmin = true))
    intercept[WvletLangException] {
      ApiKeyAuthenticator.load(s"${dir}/missing.json")
    }
  }

  test("reject a token no authenticator issues") {
    val chain = Authenticator.chain(Seq(StaticTokenAuthenticator("secret")))
    intercept[ServiceException](chain("other").await).getMessage shouldContain "bearer token"
  }

  test("verify OIDC tokens with the provider's published keys and map their claims") {
    withIdp { idp =>
      val a = OidcAuthenticator(
        idp.issuer,
        "wvlet",
        OidcClaimMapping().withOrgClaim("tenant").withOrg("default-org")
      )
      a.identifiesUsers shouldBe true
      val token = idp.token(
        s""""email":"alice@example.com","groups":["analysts","dev"],"tenant":"acme""""
      )
      principalOf(a, token).map(_.get) shouldBe
        Some(Principal("alice@example.com", Set("analysts", "dev"), Some("acme")))

      // The fixed org applies when the token names none; `sub` stands in for a missing user claim
      principalOf(a, idp.token(""""sub":"u-42"""")).map(_.get) shouldBe
        Some(Principal("u-42", org = Some("default-org")))

      // Not a JWT: left to the other authenticators
      principalOf(a, "opaque-api-key") shouldBe None
    }
  }

  test("reject expired OIDC tokens and tokens for another audience or issuer") {
    withIdp { idp =>
      val a = OidcAuthenticator(idp.issuer, "wvlet", OidcClaimMapping())
      def rejected(token: String): Boolean = principalOf(a, token).exists(_.isFailure)
      rejected(idp.token(""""email":"a@example.com"""", expiresIn = -3600)) shouldBe true
      // An unverified email could be anyone's, an admin's included
      rejected(idp.token(""""email":"a@example.com","email_verified":false""")) shouldBe true
      rejected(idp.token(""""email":"a@example.com","email_verified":true""")) shouldBe false
      rejected(idp.token(""""email":"a@example.com"""", audience = "other")) shouldBe true
      rejected(
        idp.token(""""email":"a@example.com"""", issuer = "https://evil.example.com")
      ) shouldBe true
      // Signed by a key the provider doesn't publish
      rejected(
        withIdp(other => other.token(""""email":"a@example.com"""", issuer = idp.issuer))
      ) shouldBe true
    }
  }

end AuthenticatorTest

object AuthenticatorTest:
  private def b64(bytes: Array[Byte]): String = Base64
    .getUrlEncoder
    .withoutPadding
    .encodeToString(bytes)

  private def unsigned(n: BigInteger): String =
    val bytes = n.toByteArray
    b64(
      if bytes.length > 1 && bytes(0) == 0 then
        bytes.drop(1)
      else
        bytes
    )

  /**
    * An OpenID provider on loopback: discovery, a JWKS with one RSA key, and token signing. Its
    * device authorization endpoint approves at once: the first poll of the token endpoint gets an
    * ID token for [[deviceClaims]], expiring in [[tokenLifetimeSeconds]]
    */
  class FakeIdp(server: HttpServer, privateKey: RSAPrivateCrtKey):
    def issuer: String = s"http://127.0.0.1:${server.localPort}"

    @volatile
    var deviceClaims: String = """"email":"alice@example.com""""

    @volatile
    var tokenLifetimeSeconds: Long = 3600

    /** The lifetime of ID tokens, when it differs from that of access tokens */
    @volatile
    var idTokenLifetimeSeconds: Option[Long] = None

    /** Runs before the answer to a refresh */
    @volatile
    var onRefresh: () => Unit = () => ()

    val refreshes = java.util.concurrent.atomic.AtomicInteger(0)

    // Each refresh token works once
    private val usedRefreshTokens = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()

    private[auth] def tokenResponse(form: Map[String, String]): Response =
      form.get("grant_type") match
        case Some("urn:ietf:params:oauth:grant-type:device_code")
            if form.get("device_code").contains("dc-1") =>
          tokens(form.getOrElse("client_id", ""), s"rt-${refreshes.get() + 1}")
        case Some("refresh_token") if form.get("refresh_token").exists(isFirstUse) =>
          val n = refreshes.incrementAndGet()
          tokens(form.getOrElse("client_id", ""), s"rt-${n + 1}")
        case _ =>
          Response.badRequest.withJsonContent("""{"error":"invalid_grant"}""")

    private def isFirstUse(refreshToken: String): Boolean =
      onRefresh()
      refreshToken.startsWith("rt-") && usedRefreshTokens.add(refreshToken)

    private def tokens(clientId: String, refreshToken: String): Response =
      val id = token(
        deviceClaims,
        audience = clientId,
        expiresIn = idTokenLifetimeSeconds.getOrElse(tokenLifetimeSeconds)
      )
      Response
        .ok
        .withJsonContent(
          s"""{"access_token":"at-opaque","token_type":"Bearer","expires_in":${tokenLifetimeSeconds},""" +
            s""""refresh_token":"${refreshToken}","id_token":"${id}"}"""
        )

    def token(
        claims: String,
        audience: String = "wvlet",
        issuer: String = issuer,
        expiresIn: Long = 3600
    ): String =
      val now     = System.currentTimeMillis() / 1000
      val header  = b64("""{"alg":"RS256","typ":"JWT","kid":"k1"}""".getBytes(UTF_8))
      val payload = b64(
        s"""{"iss":"${issuer}","aud":"${audience}","iat":${now},"exp":${now +
            expiresIn},${claims}}""".getBytes(UTF_8)
      )
      val signer = Signature.getInstance("SHA256withRSA")
      signer.initSign(privateKey)
      signer.update(s"${header}.${payload}".getBytes(UTF_8))
      s"${header}.${payload}.${b64(signer.sign())}"

  end FakeIdp

  def withIdp[A](body: FakeIdp => A): A =
    val gen = KeyPairGenerator.getInstance("RSA")
    gen.initialize(2048)
    val pair       = gen.generateKeyPair()
    val publicKey  = pair.getPublic.asInstanceOf[RSAPublicKey]
    val privateKey = pair.getPrivate.asInstanceOf[RSAPrivateCrtKey]
    val jwks       =
      s"""{"keys":[{"kty":"RSA","use":"sig","alg":"RS256","kid":"k1","n":"${unsigned(
          publicKey.getModulus
        )}","e":"${unsigned(publicKey.getPublicExponent)}"}]}"""
    var issuer          = ""
    var idpRef: FakeIdp = null
    val server          = Http
      .server
      .withName("fake-idp")
      .withPort(0)
      .withRxHandler { request =>
        request.path match
          case "/.well-known/openid-configuration" =>
            Rx.single(
              Response
                .ok
                .withJsonContent(
                  s"""{"issuer":"${issuer}","jwks_uri":"${issuer}/keys",""" +
                    s""""token_endpoint":"${issuer}/token",""" +
                    s""""device_authorization_endpoint":"${issuer}/device"}"""
                )
            )
          case "/device" =>
            Rx.single(
              Response
                .ok
                .withJsonContent(
                  s"""{"device_code":"dc-1","user_code":"WVLT-0001",""" +
                    s""""verification_uri":"${issuer}/activate","expires_in":600,"interval":1}"""
                )
            )
          case "/token" =>
            val form = wvlet
              .uni
              .http
              .Request
              .parseQueryString(request.content.asString.getOrElse(""))
              .map((k, vs) => k -> vs.headOption.getOrElse(""))
            Rx.single(idpRef.tokenResponse(form))
          case "/keys" =>
            Rx.single(Response.ok.withJsonContent(jwks))
          case _ =>
            Rx.single(Response.notFound)
      }
      .start()
    try
      val idp = FakeIdp(server, privateKey)
      issuer = idp.issuer
      idpRef = idp
      body(idp)
    finally
      server.stop()

  end withIdp

end AuthenticatorTest
