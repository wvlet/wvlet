package wvlet.lang.cli

import wvlet.lang.api.WvletLangException
import wvlet.lang.runner.connector.ProjectClient
import wvlet.lang.runner.connector.WvletStatementClient
import wvlet.uni.test.UniTest

import scala.scalajs.js

/** What the npm CLI needs to reach a server, where `sys.env` is empty */
class NodeServerAccessTest extends UniTest:
  private val env = js.Dynamic.global.process.env.asInstanceOf[js.Dictionary[String]]

  private def withEnv(name: String, value: String)(body: => Unit): Unit =
    val before = env.get(name)
    env(name) = value
    try body
    finally
      before match
        case Some(v) =>
          env(name) = v
        case None =>
          env.remove(name)

  test("read the token and the deployer from the environment") {
    val option = WvletProjectServerOption(server = Some("http://localhost:1/"))
    withEnv(WvletProjectServerOption.TokenEnv, "token-1") {
      option.endpoint shouldBe ("http://localhost:1", Some("token-1"))
    }
    withEnv("GITHUB_ACTOR", "alice")(ProjectClient.detectDeployer shouldBe Some("alice"))
    withEnv("GITHUB_SHA", "abc123")(ProjectClient.detectGitCommit(".") shouldBe Some("abc123"))
  }

  test("send a query to a server") {
    val client = WvletStatementClient("http://127.0.0.1:1")
    try
      // Nothing listens there
      intercept[WvletLangException](client.execute("select 1")).getMessage shouldContain
        "Request to http://127.0.0.1:1"
    finally client.close()
  }

end NodeServerAccessTest
