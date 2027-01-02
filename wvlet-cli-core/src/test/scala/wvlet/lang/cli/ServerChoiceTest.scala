package wvlet.lang.cli

import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.uni.test.UniTest

/** Which server a command talks to, and where `WVLET_SERVER_TOKEN` goes */
class ServerChoiceTest extends UniTest:
  private val named = "https://named.example.com"
  private val login = "https://login.example.com"

  private val profile = Profile(
    name = "prod",
    connectors = Seq(
      ConnectorConfig(
        name = "w",
        `type` = "wvlet",
        host = Some("profile.example.com"),
        properties = Map("token" -> "profile-token")
      )
    )
  )

  private def choose(
      server: Option[String] = None,
      profileName: Option[String] = None,
      env: Map[String, String] = Map.empty,
      lastSignIn: Option[String] = None
  ): ServerChoice = ServerChoice.choose(
    server,
    profileName,
    (env + (ServerChoice.TokenEnv -> "env-token")).get,
    lastSignIn,
    _ => profile
  )

  test("should use --server before everything else, with the token of the environment") {
    val c = choose(
      server = Some(s"${named}/"),
      profileName = Some("prod"),
      env = Map(ServerChoice.UrlEnv -> "https://other.example.com"),
      lastSignIn = Some(login)
    )
    c.url shouldBe named
    c.token shouldBe Some("env-token")
  }

  test("should use the profile of -p before the environment, with the profile's token") {
    val c = choose(
      profileName = Some("prod"),
      env = Map(ServerChoice.UrlEnv -> named),
      lastSignIn = Some(login)
    )
    c.url shouldBe "https://profile.example.com:443"
    c.token shouldBe Some("profile-token")
  }

  test("should use WVLET_SERVER_URL before the last sign-in, with the token of the environment") {
    val c = choose(env = Map(ServerChoice.UrlEnv -> named), lastSignIn = Some(login))
    c.url shouldBe named
    c.token shouldBe Some("env-token")
    c.describe shouldContain ServerChoice.UrlEnv
  }

  test("should use the last sign-in without the token of the environment") {
    val c = choose(lastSignIn = Some(login))
    c.url shouldBe login
    c.token shouldBe None
    c.describe shouldContain "last wvlet server login"
    c.describe shouldContain "WVLET_SERVER_TOKEN is sent only to"
  }

  test("should use the server on this computer without the token of the environment") {
    val c = choose()
    c.url shouldBe "http://localhost:9090"
    c.token shouldBe None
  }

  test("should not mention the token when there is none") {
    val c = ServerChoice.choose(None, None, _ => None, None)
    c.describe shouldNotContain ServerChoice.TokenEnv
  }

  test("should refuse a profile that isn't a wvlet server") {
    intercept[WvletLangException] {
      ServerChoice.choose(None, Some("duck"), _ => None, None, _ => Profile.defaultDuckDBProfile)
    }.getMessage shouldContain "profile 'duck' isn't a wvlet server"
  }

  test("should say why it could not reach the server, and how to go on") {
    // Nothing listens on port 1
    Seq(Seq("job", "list"), Seq("project", "list"), Seq("token", "list"), Seq("whoami")).foreach {
      command =>
        val args    = Seq("server") ++ command ++ Seq("--server", "http://127.0.0.1:1")
        val message =
          intercept[Exception](WvletCli.execute(WvletCli.launcher, args.toArray)).getMessage
        message shouldContain
          "Could not reach the wvlet server at http://127.0.0.1:1 (from --server): "
        message shouldContain ServerChoice.UrlEnv
    }
  }

end ServerChoiceTest
