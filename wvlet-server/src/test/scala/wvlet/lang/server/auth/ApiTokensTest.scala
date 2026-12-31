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
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.rx.Rx
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.PosixFilePermissions
import scala.concurrent.duration.*
import scala.util.Try

class ApiTokensTest extends UniTest:

  /** Signs in whoever `signIns` has for a bearer token, as an identity provider would */
  private class Provider extends Authenticator:
    var signIns: Map[String, Principal]                             = Map.empty
    override def identifiesUsers: Boolean                           = true
    override def authenticate(token: String): Option[Rx[Principal]] = signIns
      .get(token)
      .map(Rx.single(_))

    var issuedAt: Map[String, Long]                          = Map.empty
    override def issuedAtMillis(token: String): Option[Long] = issuedAt.get(token)

  private class Audit extends TokenAudit:
    var events: Seq[(String, String, Boolean)] = Nil
    override def tokenEvent(kind: String, by: Principal, t: TokenRecord, allowed: Boolean): Unit =
      events = events :+ (kind, by.user, allowed)

  private class FailingStore extends TokenStore:
    var isFull                            = false
    var data                              = TokenData()
    override def load(): TokenData        = data
    override def save(d: TokenData): Unit =
      if isFull then
        throw java.io.IOException("No space left on device")
      data = d

  private class Fixture:
    val file: Path = Files.createTempDirectory("wvlet-tokens").resolve("api-tokens.json")
    var now: Long  = 1_800_000_000_000L
    val provider   = Provider()
    val audit      = Audit()
    var keys       = Seq(
      ApiKeyEntry("a" * 64, "kim", Seq("eng", "ops"), Some("acme"), admin = true),
      ApiKeyEntry("b" * 64, "kim", Seq("eng"), Some("acme"))
    )

    def open(store: TokenStore = FileTokenStore(file)): ApiTokens =
      val t = ApiTokens(
        store,
        Seq(ApiKeyAuthenticator(keys), provider),
        audit,
        nowMillis = () => now
      )
      t.load()
      t

    var tokens: ApiTokens = open()

    val alice = Principal("alice", Set("eng"), Some("acme"))
    provider.signIns = Map("alice-jwt" -> alice)

    def as(token: String): Option[Principal] = Try(tokens.authenticateAny(token).await).toOption

    def create(
        by: Principal = alice,
        credential: Credential = Credential.SignIn,
        lifetime: FiniteDuration = 10.days,
        service: Option[String] = None
    ): (String, TokenRecord) = tokens.create(by, credential, "job", lifetime, service, by.org)

  end Fixture

  private def refusal(body: => Any): StatusCode = intercept[WvletLangException](body).statusCode

  test("act as the user until the token expires") {
    val f = Fixture()
    f.as("alice-jwt") shouldBe Some(f.alice)
    val (token, record) = f.create()
    token.startsWith(s"wvt_${record.id}_") shouldBe true
    f.as(token) shouldBe Some(f.alice)
    f.now += 10.days.toMillis - 1
    f.as(token) shouldBe Some(f.alice)
    f.now += 1
    f.as(token) shouldBe None
    f.as(token) shouldBe None
    // Told once a minute, however often a program tries
    f.audit.events shouldBe Seq(("create_token", "alice", true), ("use_token", "alice", false))
    f.now += 1.minute.toMillis
    f.as(token) shouldBe None
    f.audit.events.size shouldBe 3
  }

  test("refuse a revoked token at its next use, also after a restart") {
    val f = Fixture()
    f.as("alice-jwt")
    val (token, record) = f.create()
    val (other, _)      = f.create()
    f.as(token).isDefined shouldBe true
    f.tokens.revoke(f.alice, record.id, _ => false) shouldBe None
    f.as(token).isDefined shouldBe true
    f.tokens.revoke(f.alice, record.id, _ => true).flatMap(_.revokedBy) shouldBe Some("alice")
    f.as(token) shouldBe None
    f.tokens = f.open()
    f.as(token) shouldBe None
    f.as(other) shouldBe Some(f.alice)
  }

  test("refuse a token whose id is right and whose secret isn't") {
    val f = Fixture()
    f.as("alice-jwt")
    val (token, record) = f.create()
    Seq(token.dropRight(1), s"${token}x", s"wvt_${record.id}_", s"wvt_${record.id}", "wvt_")
      .foreach {
        f.as(_) shouldBe None
      }
    f.as(token).isDefined shouldBe true
    // Guesses aren't uses of the token
    f.audit.events.size shouldBe 1
  }

  test("store no secret, for the server's user only") {
    val f = Fixture()
    f.as("alice-jwt")
    val (token, _) = f.create()
    val stored     = Files.readString(f.file)
    stored.contains(token.split("_", 3).last) shouldBe false
    stored shouldContain ApiKeyAuthenticator.sha256Hex(token)
    PosixFilePermissions.toString(Files.getPosixFilePermissions(f.file)) shouldBe "rw-------"
  }

  test("follow the user's rights, and stop when the user is away for 30 days") {
    val f = Fixture()
    f.as("alice-jwt")
    val (token, _) = f.create(lifetime = 300.days)
    // Alice leaves a group
    f.provider.signIns = Map("alice-jwt" -> f.alice.copy(groups = Set.empty))
    f.as("alice-jwt")
    f.as(token).map(_.groups) shouldBe Some(Set.empty)
    // Uses of the token don't show that the provider still knows her
    f.now += 29.days.toMillis
    f.as(token).isDefined shouldBe true
    f.now += 1.day.toMillis
    f.as(token) shouldBe None
    f.tokens = f.open()
    f.as(token) shouldBe None
    f.as("alice-jwt")
    f.as(token).isDefined shouldBe true
    // She moves to another org, where the token has no business
    f.provider.signIns = Map("alice-jwt" -> f.alice.copy(org = Some("globex")))
    f.as("alice-jwt")
    f.as(token) shouldBe None
  }

  test("give a token of a key no more than all keys of the user have, while there is one") {
    val f          = Fixture()
    val kim        = Principal("kim", Set("eng", "ops"), Some("acme"), isAdmin = true)
    val (token, _) = f.create(kim, Credential.ApiKey)
    f.as(token) shouldBe Some(Principal("kim", Set("eng"), Some("acme")))
    f.keys = Seq(ApiKeyEntry("b" * 64, "kim", Seq("eng"), Some("globex")))
    f.tokens = f.open()
    f.as(token) shouldBe None
  }

  test("don't let a token or the server's own token make a user's token") {
    val f = Fixture()
    f.as("alice-jwt")
    refusal(f.create(credential = Credential.ApiToken)) shouldBe StatusCode.PERMISSION_DENIED
    refusal(f.create(Principal.admin, Credential.ServerToken)) shouldBe StatusCode.INVALID_ARGUMENT
    refusal(f.create(lifetime = 366.days)) shouldBe StatusCode.INVALID_ARGUMENT
    f.create(lifetime = 365.days)
    f.tokens.credentialOf("alice-jwt") shouldBe Some(Credential.SignIn)
    f.tokens.credentialOf("wvt_x_y") shouldBe Some(Credential.ApiToken)
    f.tokens.credentialOf("unknown") shouldBe None
  }

  test("keep the names of service accounts for their tokens") {
    val f          = Fixture()
    val (token, _) = f.create(service = Some("etl"))
    f.as(token) shouldBe Some(Principal("service/acme/etl", Set.empty, Some("acme")))
    f.provider.signIns = Map("evil" -> Principal("service/acme/etl", Set.empty, Some("acme")))
    f.as("evil") shouldBe None
    Seq("", "a/b", "x" * 65).foreach { n =>
      refusal(f.create(service = Some(n))) shouldBe StatusCode.INVALID_ARGUMENT
    }
  }

  test("don't start without a file that can't be read") {
    val f = Fixture()
    f.create()
    val saved = Files.readString(f.file)
    Seq("{", """{"formatVersion":2,"tokens":[],"users":[]}""").foreach { broken =>
      Files.writeString(f.file, broken)
      refusal(f.open()) shouldBe StatusCode.INVALID_ARGUMENT
    }
    Files.writeString(f.file, saved)
    f.open().list(_ => true).size shouldBe 1
  }

  test("report a revocation that isn't stored as failed") {
    val f = Fixture()
    f.as("alice-jwt")
    val failing = FailingStore()
    val tokens  = f.open(failing)
    tokens.authenticateAny("alice-jwt").await
    val (token, record) = tokens.create(f.alice, Credential.SignIn, "a", 1.day, None, None)
    failing.isFull = true
    intercept[java.io.IOException](tokens.revoke(f.alice, record.id, _ => true))
    // A use is still let in although it can't be recorded
    tokens.authenticateAny(token).await shouldBe f.alice
    failing.isFull = false
    tokens.revoke(f.alice, record.id, _ => true).isDefined shouldBe true
    intercept[Exception](tokens.authenticateAny(token).await)
  }

  test("learn nothing from a sign-in older than the last one") {
    val f    = Fixture()
    val less = f.alice.copy(groups = Set.empty)
    f.provider.signIns = Map("old" -> f.alice, "new" -> less)
    f.provider.issuedAt = Map("old" -> (f.now - 60000), "new" -> f.now)
    f.as("new")
    val (token, _) = f.create()
    // The old token itself is valid until it expires
    f.as("old") shouldBe Some(f.alice)
    f.as(token) shouldBe Some(less)
    f.now += 2.hours.toMillis
    f.as("old")
    f.as(token) shouldBe Some(less)
  }

  test("store a sign-in later when the disk was full") {
    val f       = Fixture()
    val failing = FailingStore()
    val tokens  = f.open(failing)
    tokens.authenticateAny("alice-jwt").await
    val (token, _) = tokens.create(f.alice, Credential.SignIn, "ci", 1.day, None, None)
    val less       = f.alice.copy(groups = Set.empty)
    f.provider.signIns = Map("alice-jwt" -> less)
    failing.isFull = true
    tokens.authenticateAny("alice-jwt").await
    // Lost rights count at once, stored or not
    tokens.authenticateAny(token).await shouldBe less
    failing.isFull = false
    failing.data.users.map(_.groups) shouldBe Seq(Seq("eng"))
    f.now += 1.minute.toMillis
    tokens.authenticateAny("alice-jwt").await
    failing.data.users.map(_.groups) shouldBe Seq(Nil)
  }

  test("keep a bounded number of tokens, live and ended") {
    val f                                    = Fixture()
    val store                                = FailingStore()
    val tokens                               = f.open(store)
    def make(service: Option[String] = None) = tokens.create(
      f.alice,
      Credential.SignIn,
      "a",
      1.day,
      service,
      f.alice.org
    )
    for _ <- 1 to 3 * ApiTokens.MaxTokensPerUser do
      f.now += 1
      tokens.revoke(f.alice, make()._2.id, _ => true)
    store.data.tokens.size <= ApiTokens.MaxTokensPerUser + 1 shouldBe true
    for _ <- 1 to ApiTokens.MaxTokensPerUser do
      make()
    refusal(make()) shouldBe StatusCode.RESOURCE_EXHAUSTED
    // Service accounts have a limit of their own, whatever their names
    for i <- 1 to ApiTokens.MaxServiceTokensPerOrg do
      make(Some(s"s${i}"))
    refusal(make(Some("one-more"))) shouldBe StatusCode.RESOURCE_EXHAUSTED
  }

  test("let no token in before the store is loaded") {
    val f = Fixture()
    f.as("alice-jwt")
    val (token, _) = f.create()
    val early      = ApiTokens(FileTokenStore(f.file), Seq(f.provider), nowMillis = () => f.now)
    // Nor may a sign-in write over what isn't read yet
    val before = Files.readString(f.file)
    early.authenticateAny("alice-jwt").await
    Files.readString(f.file) shouldBe before
    intercept[Exception](early.authenticateAny(token).await)
    early.load()
    early.authenticateAny(token).await shouldBe f.alice
  }

end ApiTokensTest
